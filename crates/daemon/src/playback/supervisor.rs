//! Late-binding playback backend supervisor managing Soloist lifetime and Connect registration.
//!
//! Replaces a plain deferred handle by combining immediate IPC cold-start attachment with
//! bounded restart backoff, clean child reaping, explicit Soloist disconnect handling, and
//! auditable Web API-driven registration recovery branches.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use smoothie_protocol::{DeviceId, PlaybackSettings, RepeatMode};
use tokio::sync::{broadcast, mpsc, watch};

use crate::playback::soloist::{SoloistBackend, SoloistConfig, download_soloist};
use crate::playback::{
    BackendEvent, BackendQueueSnapshot, PlaybackBackend, PlaybackError, RecoverySignal,
};

const SUPERVISOR_EVENT_CAPACITY: usize = 256;

/// Timing policy for supervising a local playback backend.
///
/// Every duration below defines a deterministic boundary:
/// - `initial_backoff` / `max_backoff`: exponential retry delay (`2x` per failure, capped at
///   `max_backoff`) after startup errors, unexpected disconnects, or stuck-unregistered restarts.
///   Any incoming `RecoverySignal` while waiting in `PendingStart` cancels the remaining wait,
///   resets backoff to `initial_backoff`, and retries immediately.
/// - `registration_grace`: shared startup and registration window. While `Running`, a paired
///   backend that remains unregistered past `registration_grace` is detached and restarted after
///   `backoff`. `RecoverySignal::WebApiMissingFromDevices` is ignored until the attached backend
///   exceeds `registration_grace`, preventing early `ListDevices` calls from interrupting boot.
/// - `webapi_drift_cooldown`: minimum spacing between Web API drift restarts
///   (`WebApiDeviceNotFound` and `WebApiMissingFromDevices`). Enforced as at least
///   `registration_grace` so a fresh restart always has time to register before another drift
///   signal can fire. Signals arriving within the cooldown are dropped.
/// - `min_nudge_age`: minimum attached age before `RecoverySignal::RetryIfUnregistered` can
///   restart an unregistered running backend, avoiding interruption of a healthy login in
///   progress. Exceeding `min_nudge_age` while paired and unregistered triggers an immediate
///   detach and restart; registered backends are untouched.
/// - `stable_reset_window`: continuous registered uptime required before resetting elevated
///   backoff to `initial_backoff` and re-arming one-shot mid-session expiry refresh. Losing
///   registration before this window elapses leaves backoff elevated.
#[derive(Debug, Clone, Copy)]
pub struct SupervisorPolicy {
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub registration_grace: Duration,
    pub webapi_drift_cooldown: Duration,
    pub min_nudge_age: Duration,
    pub stable_reset_window: Duration,
}

impl Default for SupervisorPolicy {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_secs(2),
            max_backoff: Duration::from_secs(30),
            registration_grace: Duration::from_secs(20),
            webapi_drift_cooldown: Duration::from_secs(30),
            min_nudge_age: Duration::from_secs(5),
            stable_reset_window: Duration::from_secs(60),
        }
    }
}

impl SupervisorPolicy {
    fn effective_max_backoff(&self) -> Duration {
        self.max_backoff.max(self.initial_backoff)
    }

    fn effective_webapi_cooldown(&self) -> Duration {
        self.webapi_drift_cooldown.max(self.registration_grace)
    }
}

/// Parameters passed to a supervised backend start factory on each launch attempt.
#[derive(Debug, Clone)]
pub struct StartAttempt {
    /// True when recovering from a mid-session `BackendEvent::Expired` exit code 10.
    pub refresh_expired: bool,
    /// Latest `PlaybackSettings` pushed via `Command::SetPlaybackSettings`, if updated at runtime.
    pub latest_settings: Option<PlaybackSettings>,
}

enum SupervisorCmd {
    RecoverySignal(RecoverySignal),
    UpdateSettings(PlaybackSettings),
}

struct SupervisorInner<B> {
    backend: RwLock<Option<B>>,
    event_tx: broadcast::Sender<BackendEvent>,
    cmd_tx: RwLock<Option<mpsc::UnboundedSender<SupervisorCmd>>>,
    shutting_down: AtomicBool,
}

/// Late-binding `PlaybackBackend` handle that also supervises the underlying backend's lifetime
/// and Spotify Connect registration.
pub struct Supervisor<B> {
    inner: Arc<SupervisorInner<B>>,
}

impl<B> Clone for Supervisor<B> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<B> Default for Supervisor<B>
where
    B: PlaybackBackend + Clone + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<B> Supervisor<B>
where
    B: PlaybackBackend + Clone + 'static,
{
    /// Creates an initially detached supervisor handle ready to accept event subscriptions.
    pub fn new() -> Self {
        let (event_tx, _) = broadcast::channel(SUPERVISOR_EVENT_CAPACITY);
        Self {
            inner: Arc::new(SupervisorInner {
                backend: RwLock::new(None),
                event_tx,
                cmd_tx: RwLock::new(None),
                shutting_down: AtomicBool::new(false),
            }),
        }
    }

    /// Returns a clone of the shared event sender so a concrete backend can publish directly
    /// into `SyncEngine`'s already-subscribed broadcast channel.
    pub fn event_sender(&self) -> broadcast::Sender<BackendEvent> {
        self.inner.event_tx.clone()
    }

    /// Attaches a running `PlaybackBackend` that publishes into [`Self::event_sender`],
    /// emits `Ready` if metadata is present, and requests initial playback state once bound.
    pub async fn attach(&self, backend: B) {
        let device_id = backend.device_id();
        let expires_in_days = backend.expires_in_days();

        {
            let mut slot = self.inner.backend.write().unwrap();
            *slot = Some(backend.clone());
        }

        if device_id.is_some() || expires_in_days.is_some() {
            let _ = self.inner.event_tx.send(BackendEvent::Ready {
                device_id,
                expires_in_days,
            });
        }
        let _ = backend.request_state().await;
    }

    /// Detaches and cleanly shuts down the currently attached backend, if any.
    ///
    /// When `notify_unregistered` is true, emits `BackendEvent::RegistrationChanged { registered: false }`
    /// so `SyncEngine` and `HealthTelemetry` observe teardown without flashing an error notice.
    pub async fn detach_and_shutdown(&self, notify_unregistered: bool) {
        let old = { self.inner.backend.write().unwrap().take() };
        if let Some(backend) = old {
            backend.shutdown().await;
            if notify_unregistered && !self.inner.shutting_down.load(Ordering::Acquire) {
                let _ = self
                    .inner
                    .event_tx
                    .send(BackendEvent::RegistrationChanged { registered: false });
            }
        }
    }

    /// Broadcasts a startup failure onto the event stream when background backend boot fails.
    pub fn emit_startup_failure(&self, err: &PlaybackError) {
        let ev = match err {
            PlaybackError::Expired => BackendEvent::Expired,
            other => BackendEvent::Disconnected {
                reason: other.to_string(),
            },
        };
        let _ = self.inner.event_tx.send(ev);
    }

    /// Spawns a generic supervision loop driving backend startup, crash recovery, stuck
    /// registration recovery, and Web API-reported drift recovery until `shutdown_rx` fires.
    pub fn spawn_supervised<F, Fut>(
        &self,
        policy: SupervisorPolicy,
        can_refresh_expired: bool,
        shutdown_rx: watch::Receiver<bool>,
        factory: F,
    ) -> tokio::task::JoinHandle<()>
    where
        F: FnMut(StartAttempt) -> Fut + Send + 'static,
        Fut: Future<Output = Result<B, PlaybackError>> + Send + 'static,
    {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        {
            *self.inner.cmd_tx.write().unwrap() = Some(cmd_tx);
        }
        let supervisor = self.clone();
        tokio::spawn(run_supervisor_loop(
            supervisor,
            policy,
            can_refresh_expired,
            shutdown_rx,
            cmd_rx,
            factory,
        ))
    }

    fn current(&self) -> Option<B> {
        self.inner.backend.read().unwrap().clone()
    }

    fn send_cmd(&self, cmd: SupervisorCmd) {
        if let Some(tx) = self.inner.cmd_tx.read().unwrap().as_ref() {
            let _ = tx.send(cmd);
        }
    }
}

impl Supervisor<SoloistBackend> {
    /// Spawns the production Soloist supervision loop managing initial boot, crash/WS recovery,
    /// mid-session expiry refresh, and Spotify Connect registration persistence.
    pub fn spawn_soloist(
        &self,
        mut cfg: SoloistConfig,
        shutdown_rx: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let can_refresh_expired =
            cfg.soloist_bin.is_none() && cfg.auto_download && cfg.builds_dir.is_some();
        let event_tx = self.event_sender();
        self.spawn_supervised(
            SupervisorPolicy::default(),
            can_refresh_expired,
            shutdown_rx,
            move |attempt| {
                if let Some(settings) = &attempt.latest_settings {
                    cfg.apply_playback_settings(settings);
                }
                let run_cfg = cfg.clone();
                let tx = event_tx.clone();
                async move {
                    if attempt.refresh_expired
                        && let Some(builds_dir) = run_cfg.builds_dir.as_deref()
                    {
                        tracing::warn!(
                            target: "daemon::soloist",
                            "Soloist expired mid-session; downloading a fresh build"
                        );
                        download_soloist(builds_dir, true).await?;
                    }
                    SoloistBackend::start(run_cfg, tx).await
                }
            },
        )
    }
}

enum LoopPhase {
    /// Waiting to launch a backend (immediately or after retry backoff).
    PendingStart { at: Instant, refresh_expired: bool },
    /// A backend is currently attached; tracks unregistered grace and stable-uptime reset.
    Running {
        attached_at: Instant,
        unregistered_since: Option<Instant>,
        registered_since: Option<Instant>,
    },
    /// Terminal non-retryable failure (`InvalidApiKey`, unrefreshable `Expired`, missing binary).
    Halted,
}

async fn run_supervisor_loop<B, F, Fut>(
    supervisor: Supervisor<B>,
    policy: SupervisorPolicy,
    can_refresh_expired: bool,
    mut shutdown_rx: watch::Receiver<bool>,
    mut cmd_rx: mpsc::UnboundedReceiver<SupervisorCmd>,
    mut factory: F,
) where
    B: PlaybackBackend + Clone + 'static,
    F: FnMut(StartAttempt) -> Fut + Send + 'static,
    Fut: Future<Output = Result<B, PlaybackError>> + Send + 'static,
{
    let mut event_rx = supervisor.subscribe();
    let mut phase = LoopPhase::PendingStart {
        at: Instant::now(),
        refresh_expired: false,
    };
    let mut backoff = policy.initial_backoff;
    let mut emitted_startup_failure = false;
    let mut refreshed_expired_once = false;
    let mut last_webapi_restart_at: Option<Instant> = None;
    let mut latest_settings: Option<PlaybackSettings> = None;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        match phase {
            LoopPhase::PendingStart {
                at,
                refresh_expired,
            } => {
                let now = Instant::now();
                if at > now {
                    let sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(at));
                    tokio::pin!(sleep);
                    let mut wake_now = false;
                    loop {
                        tokio::select! {
                            _ = wait_shutdown(&mut shutdown_rx) => return,
                            _ = &mut sleep => break,
                            Some(cmd) = cmd_rx.recv() => {
                                match cmd {
                                    SupervisorCmd::UpdateSettings(s) => latest_settings = Some(s),
                                    SupervisorCmd::RecoverySignal(reason) => {
                                        tracing::info!(
                                            target: "daemon::soloist",
                                            reason = reason.as_str(),
                                            "waking playback supervisor from backoff"
                                        );
                                        backoff = policy.initial_backoff;
                                        wake_now = true;
                                        break;
                                    }
                                }
                            }
                            ev = event_rx.recv() => {
                                // Discard stale events from a previously detached backend.
                                if matches!(ev, Err(broadcast::error::RecvError::Closed)) {
                                    return;
                                }
                            }
                        }
                    }
                    if wake_now {
                        phase = LoopPhase::PendingStart {
                            at: Instant::now(),
                            refresh_expired,
                        };
                        continue;
                    }
                }

                // Drain any buffered events from an earlier instance before spawning the next one.
                drain_event_rx(&mut event_rx);

                let attempt = StartAttempt {
                    refresh_expired,
                    latest_settings: latest_settings.clone(),
                };
                let start_res = tokio::select! {
                    _ = wait_shutdown(&mut shutdown_rx) => return,
                    res = factory(attempt) => res,
                };

                match start_res {
                    Ok(backend) => {
                        if *shutdown_rx.borrow() {
                            backend.shutdown().await;
                            return;
                        }
                        tracing::info!(
                            target: "daemon::app",
                            device_id = ?backend.device_id(),
                            expires_in_days = ?backend.expires_in_days(),
                            "local playback backend attached"
                        );
                        supervisor.attach(backend).await;
                        emitted_startup_failure = false;

                        let attached_at = Instant::now();
                        let (unregistered_since, registered_since) = if supervisor.is_registered() {
                            (None, Some(attached_at))
                        } else if supervisor.has_saved_credentials() {
                            (Some(attached_at), None)
                        } else {
                            (None, None)
                        };
                        phase = LoopPhase::Running {
                            attached_at,
                            unregistered_since,
                            registered_since,
                        };
                    }
                    Err(err) => {
                        let terminal = is_terminal_startup_error(&err);
                        tracing::warn!(
                            target: "daemon::app",
                            error = %err,
                            terminal,
                            retry_in_ms = if terminal { 0 } else { backoff.as_millis() as u64 },
                            "local playback backend unavailable"
                        );
                        if !emitted_startup_failure || terminal {
                            supervisor.emit_startup_failure(&err);
                            emitted_startup_failure = true;
                        }
                        if terminal {
                            phase = LoopPhase::Halted;
                        } else {
                            phase = LoopPhase::PendingStart {
                                at: Instant::now() + backoff,
                                refresh_expired: false,
                            };
                            backoff = next_backoff(backoff, policy.effective_max_backoff());
                        }
                    }
                }
            }
            LoopPhase::Running {
                attached_at,
                mut unregistered_since,
                mut registered_since,
            } => {
                let timer_deadline = if let Some(since) = unregistered_since {
                    Some((since + policy.registration_grace, true))
                } else if let Some(since) = registered_since
                    && (backoff > policy.initial_backoff || refreshed_expired_once)
                {
                    Some((since + policy.stable_reset_window, false))
                } else {
                    None
                };

                tokio::select! {
                    _ = wait_shutdown(&mut shutdown_rx) => return,
                    _ = sleep_until_opt(timer_deadline.map(|(d, _)| d)) => {
                        let is_registration_timeout = timer_deadline.is_some_and(|(_, is_reg)| is_reg);
                        if is_registration_timeout {
                            if supervisor.has_saved_credentials() && !supervisor.is_registered() {
                                tracing::warn!(
                                    target: "daemon::soloist",
                                    grace_secs = policy.registration_grace.as_secs(),
                                    retry_in_ms = backoff.as_millis() as u64,
                                    "paired Soloist failed to register with Spotify Connect; restarting"
                                );
                                supervisor.detach_and_shutdown(true).await;
                                phase = LoopPhase::PendingStart {
                                    at: Instant::now() + backoff,
                                    refresh_expired: false,
                                };
                                backoff = next_backoff(backoff, policy.effective_max_backoff());
                            } else {
                                unregistered_since = None;
                                if supervisor.is_registered() {
                                    registered_since.get_or_insert_with(Instant::now);
                                }
                                phase = LoopPhase::Running {
                                    attached_at,
                                    unregistered_since,
                                    registered_since,
                                };
                            }
                        } else {
                            if supervisor.is_registered() {
                                backoff = policy.initial_backoff;
                                refreshed_expired_once = false;
                            } else if supervisor.has_saved_credentials() {
                                unregistered_since.get_or_insert_with(Instant::now);
                            }
                            registered_since = None;
                            phase = LoopPhase::Running {
                                attached_at,
                                unregistered_since,
                                registered_since,
                            };
                        }
                    }
                    ev = event_rx.recv() => {
                        match ev {
                            Ok(BackendEvent::Disconnected { reason }) => {
                                tracing::warn!(
                                    target: "daemon::soloist",
                                    reason = %reason,
                                    retry_in_ms = backoff.as_millis() as u64,
                                    "supervised Soloist disconnected; scheduling restart"
                                );
                                supervisor.detach_and_shutdown(false).await;
                                phase = LoopPhase::PendingStart {
                                    at: Instant::now() + backoff,
                                    refresh_expired: false,
                                };
                                backoff = next_backoff(backoff, policy.effective_max_backoff());
                            }
                            Ok(BackendEvent::Expired) => {
                                supervisor.detach_and_shutdown(false).await;
                                if can_refresh_expired && !refreshed_expired_once {
                                    refreshed_expired_once = true;
                                    phase = LoopPhase::PendingStart {
                                        at: Instant::now(),
                                        refresh_expired: true,
                                    };
                                } else {
                                    phase = LoopPhase::Halted;
                                }
                            }
                            Ok(BackendEvent::RegistrationChanged { registered: true }) => {
                                unregistered_since = None;
                                registered_since.get_or_insert_with(Instant::now);
                                phase = LoopPhase::Running {
                                    attached_at,
                                    unregistered_since,
                                    registered_since,
                                };
                            }
                            Ok(BackendEvent::RegistrationChanged { registered: false })
                            | Ok(BackendEvent::AuthState {
                                logged_in: false,
                                is_active: false,
                            }) => {
                                if !supervisor.is_registered() {
                                    registered_since = None;
                                    if supervisor.has_saved_credentials() {
                                        unregistered_since.get_or_insert_with(Instant::now);
                                    }
                                }
                                phase = LoopPhase::Running {
                                    attached_at,
                                    unregistered_since,
                                    registered_since,
                                };
                            }
                            Ok(_) => {
                                phase = LoopPhase::Running {
                                    attached_at,
                                    unregistered_since,
                                    registered_since,
                                };
                            }
                            Err(broadcast::error::RecvError::Lagged(_)) => {
                                if !supervisor.is_connected() {
                                    supervisor.detach_and_shutdown(false).await;
                                    phase = LoopPhase::PendingStart {
                                        at: Instant::now() + backoff,
                                        refresh_expired: false,
                                    };
                                    backoff = next_backoff(backoff, policy.effective_max_backoff());
                                } else if supervisor.is_registered() {
                                    unregistered_since = None;
                                    registered_since.get_or_insert_with(Instant::now);
                                    phase = LoopPhase::Running {
                                        attached_at,
                                        unregistered_since,
                                        registered_since,
                                    };
                                } else {
                                    registered_since = None;
                                    if supervisor.has_saved_credentials() {
                                        unregistered_since.get_or_insert_with(Instant::now);
                                    }
                                    phase = LoopPhase::Running {
                                        attached_at,
                                        unregistered_since,
                                        registered_since,
                                    };
                                }
                            }
                            Err(broadcast::error::RecvError::Closed) => return,
                        }
                    }
                    Some(cmd) = cmd_rx.recv() => {
                        match cmd {
                            SupervisorCmd::UpdateSettings(s) => {
                                latest_settings = Some(s);
                                phase = LoopPhase::Running {
                                    attached_at,
                                    unregistered_since,
                                    registered_since,
                                };
                            }
                            SupervisorCmd::RecoverySignal(signal) => {
                                let should_restart = evaluate_running_recovery_signal(
                                    &supervisor,
                                    signal,
                                    attached_at,
                                    last_webapi_restart_at,
                                    &policy,
                                );
                                if should_restart {
                                    if matches!(
                                        signal,
                                        RecoverySignal::WebApiDeviceNotFound
                                            | RecoverySignal::WebApiMissingFromDevices
                                    ) {
                                        last_webapi_restart_at = Some(Instant::now());
                                    }
                                    backoff = policy.initial_backoff;
                                    tracing::warn!(
                                        target: "daemon::soloist",
                                        signal = signal.as_str(),
                                        "restarting Soloist in response to recovery signal"
                                    );
                                    supervisor.detach_and_shutdown(true).await;
                                    phase = LoopPhase::PendingStart {
                                        at: Instant::now(),
                                        refresh_expired: false,
                                    };
                                } else {
                                    phase = LoopPhase::Running {
                                        attached_at,
                                        unregistered_since,
                                        registered_since,
                                    };
                                }
                            }
                        }
                    }
                }
            }
            LoopPhase::Halted => {
                tokio::select! {
                    _ = wait_shutdown(&mut shutdown_rx) => return,
                    Some(cmd) = cmd_rx.recv() => {
                        if let SupervisorCmd::UpdateSettings(s) = cmd {
                            latest_settings = Some(s);
                        }
                    }
                }
            }
        }
    }
}

/// Evaluates whether an incoming `RecoverySignal` should restart a currently running backend.
fn evaluate_running_recovery_signal<B: PlaybackBackend + Clone + 'static>(
    supervisor: &Supervisor<B>,
    signal: RecoverySignal,
    attached_at: Instant,
    last_webapi_restart_at: Option<Instant>,
    policy: &SupervisorPolicy,
) -> bool {
    if !supervisor.has_saved_credentials() {
        return false;
    }

    let webapi_cooldown_ok =
        last_webapi_restart_at.is_none_or(|t| t.elapsed() >= policy.effective_webapi_cooldown());

    match signal {
        RecoverySignal::WebApiDeviceNotFound => {
            if !webapi_cooldown_ok {
                tracing::debug!(
                    target: "daemon::soloist",
                    signal = signal.as_str(),
                    "skipping Web API drift restart during cooldown"
                );
                return false;
            }
            true
        }
        RecoverySignal::WebApiMissingFromDevices => {
            if attached_at.elapsed() < policy.registration_grace {
                tracing::debug!(
                    target: "daemon::soloist",
                    signal = signal.as_str(),
                    "ignoring missing device from ListDevices during registration grace"
                );
                return false;
            }
            if !webapi_cooldown_ok {
                tracing::debug!(
                    target: "daemon::soloist",
                    signal = signal.as_str(),
                    "skipping Web API drift restart during cooldown"
                );
                return false;
            }
            true
        }
        RecoverySignal::RetryIfUnregistered { .. } => {
            !supervisor.is_registered() && attached_at.elapsed() >= policy.min_nudge_age
        }
    }
}

fn is_terminal_startup_error(err: &PlaybackError) -> bool {
    matches!(
        err,
        PlaybackError::InvalidApiKey | PlaybackError::BinaryNotFound(_) | PlaybackError::Expired
    )
}

fn next_backoff(current: Duration, max: Duration) -> Duration {
    current.saturating_mul(2).min(max)
}

fn drain_event_rx(rx: &mut broadcast::Receiver<BackendEvent>) {
    while let Ok(_) | Err(broadcast::error::TryRecvError::Lagged(_)) = rx.try_recv() {}
}

async fn sleep_until_opt(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await,
        None => std::future::pending::<()>().await,
    }
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

impl<B> PlaybackBackend for Supervisor<B>
where
    B: PlaybackBackend + Clone + 'static,
{
    fn device_id(&self) -> Option<DeviceId> {
        self.current().and_then(|b| b.device_id())
    }

    fn expires_in_days(&self) -> Option<i32> {
        self.current().and_then(|b| b.expires_in_days())
    }

    fn is_connected(&self) -> bool {
        self.current().is_some_and(|b| b.is_connected())
    }

    fn is_registered(&self) -> bool {
        self.current().is_some_and(|b| b.is_registered())
    }

    fn is_logged_in(&self) -> bool {
        self.current().is_some_and(|b| b.is_logged_in())
    }

    fn has_saved_credentials(&self) -> bool {
        self.current().is_some_and(|b| b.has_saved_credentials())
    }

    fn mark_unregistered(&self) {
        if let Some(b) = self.current() {
            b.mark_unregistered();
        }
    }

    fn report_recovery_signal(&self, signal: RecoverySignal) {
        self.send_cmd(SupervisorCmd::RecoverySignal(signal));
    }

    fn apply_settings(&self, settings: &PlaybackSettings) {
        self.send_cmd(SupervisorCmd::UpdateSettings(settings.clone()));
        if let Some(b) = self.current() {
            b.apply_settings(settings);
        }
    }

    fn subscribe(&self) -> broadcast::Receiver<BackendEvent> {
        self.inner.event_tx.subscribe()
    }

    async fn activate(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.activate().await
    }

    async fn deactivate(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.deactivate().await
    }

    async fn resume(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.resume().await
    }

    async fn pause(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.pause().await
    }

    async fn skip_next(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.skip_next().await
    }

    async fn skip_prev(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.skip_prev().await
    }

    async fn seek(&self, position_ms: u64) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.seek(position_ms).await
    }

    async fn set_volume(&self, pct: u8) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.set_volume(pct).await
    }

    async fn set_shuffle(&self, enabled: bool) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.set_shuffle(enabled).await
    }

    async fn set_repeat(&self, mode: RepeatMode) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.set_repeat(mode).await
    }

    async fn request_state(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.request_state().await
    }

    async fn fetch_queue(&self, limit: usize) -> Result<BackendQueueSnapshot, PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.fetch_queue(limit).await
    }

    async fn shutdown(&self) {
        self.inner.shutting_down.store(true, Ordering::Release);
        let backend = { self.inner.backend.write().unwrap().take() };
        if let Some(b) = backend {
            b.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use smoothie_protocol::AudioQuality;

    use super::*;

    #[derive(Clone)]
    struct FakeBackend {
        device_id: Option<DeviceId>,
        connected: Arc<AtomicBool>,
        registered: Arc<AtomicBool>,
        logged_in: Arc<AtomicBool>,
        paired: Arc<AtomicBool>,
        shutdowns: Arc<AtomicUsize>,
        event_tx: broadcast::Sender<BackendEvent>,
    }

    impl FakeBackend {
        fn new(
            id: &str,
            registered: bool,
            paired: bool,
            event_tx: broadcast::Sender<BackendEvent>,
        ) -> Self {
            Self {
                device_id: Some(DeviceId::from(id)),
                connected: Arc::new(AtomicBool::new(true)),
                registered: Arc::new(AtomicBool::new(registered)),
                logged_in: Arc::new(AtomicBool::new(registered)),
                paired: Arc::new(AtomicBool::new(paired)),
                shutdowns: Arc::new(AtomicUsize::new(0)),
                event_tx,
            }
        }
    }

    impl PlaybackBackend for FakeBackend {
        fn device_id(&self) -> Option<DeviceId> {
            self.device_id.clone()
        }

        fn expires_in_days(&self) -> Option<i32> {
            Some(60)
        }

        fn is_connected(&self) -> bool {
            self.connected.load(Ordering::Acquire)
        }

        fn is_registered(&self) -> bool {
            self.connected.load(Ordering::Acquire) && self.registered.load(Ordering::Acquire)
        }

        fn is_logged_in(&self) -> bool {
            self.connected.load(Ordering::Acquire) && self.logged_in.load(Ordering::Acquire)
        }

        fn has_saved_credentials(&self) -> bool {
            self.paired.load(Ordering::Acquire)
        }

        fn mark_unregistered(&self) {
            self.registered.store(false, Ordering::Release);
        }

        fn subscribe(&self) -> broadcast::Receiver<BackendEvent> {
            self.event_tx.subscribe()
        }

        async fn activate(&self) -> Result<(), PlaybackError> {
            Ok(())
        }
        async fn deactivate(&self) -> Result<(), PlaybackError> {
            Ok(())
        }
        async fn resume(&self) -> Result<(), PlaybackError> {
            Ok(())
        }
        async fn pause(&self) -> Result<(), PlaybackError> {
            Ok(())
        }
        async fn skip_next(&self) -> Result<(), PlaybackError> {
            Ok(())
        }
        async fn skip_prev(&self) -> Result<(), PlaybackError> {
            Ok(())
        }
        async fn seek(&self, _position_ms: u64) -> Result<(), PlaybackError> {
            Ok(())
        }
        async fn set_volume(&self, _pct: u8) -> Result<(), PlaybackError> {
            Ok(())
        }
        async fn set_shuffle(&self, _enabled: bool) -> Result<(), PlaybackError> {
            Ok(())
        }
        async fn set_repeat(&self, _mode: RepeatMode) -> Result<(), PlaybackError> {
            Ok(())
        }
        async fn request_state(&self) -> Result<(), PlaybackError> {
            Ok(())
        }
        async fn fetch_queue(&self, _limit: usize) -> Result<BackendQueueSnapshot, PlaybackError> {
            Ok(BackendQueueSnapshot::default())
        }
        async fn shutdown(&self) {
            self.connected.store(false, Ordering::Release);
            self.registered.store(false, Ordering::Release);
            self.shutdowns.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn fast_policy() -> SupervisorPolicy {
        SupervisorPolicy {
            initial_backoff: Duration::from_millis(15),
            max_backoff: Duration::from_millis(60),
            registration_grace: Duration::from_millis(55),
            webapi_drift_cooldown: Duration::from_millis(120),
            min_nudge_age: Duration::from_millis(25),
            stable_reset_window: Duration::from_millis(90),
        }
    }

    async fn wait_for_starts(starts: &AtomicUsize, target: usize, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if starts.load(Ordering::Acquire) >= target {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!(
            "timed out waiting for starts >= {target}, got {}",
            starts.load(Ordering::Acquire)
        );
    }

    #[tokio::test]
    async fn supervisor_retries_startup_failure_and_wakes_immediately_on_transport_recovery() {
        let sup = Supervisor::<FakeBackend>::new();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let starts = Arc::new(AtomicUsize::new(0));
        let starts_c = Arc::clone(&starts);
        let tx = sup.event_sender();

        let mut policy = fast_policy();
        // Long backoff proves the recovery signal wakes immediately instead of waiting for backoff.
        policy.initial_backoff = Duration::from_secs(10);
        policy.max_backoff = Duration::from_secs(10);

        let handle = sup.spawn_supervised(policy, false, shutdown_rx, move |_| {
            let n = starts_c.fetch_add(1, Ordering::AcqRel) + 1;
            let tx = tx.clone();
            async move {
                if n == 1 {
                    Err(PlaybackError::DownloadFailed("offline".to_owned()))
                } else {
                    Ok(FakeBackend::new("syn-dev-2", true, true, tx))
                }
            }
        });

        wait_for_starts(&starts, 1, Duration::from_secs(1)).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!sup.is_connected());

        // Signaling Web API transport recovery must cut through the 10s backoff immediately.
        sup.report_recovery_signal(RecoverySignal::RetryIfUnregistered {
            source: "web_api_transport_recovered",
        });
        wait_for_starts(&starts, 2, Duration::from_millis(500)).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(sup.is_connected());
        assert!(sup.is_registered());

        let _ = shutdown_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn supervisor_reaps_and_restarts_on_disconnect_and_propagates_settings() {
        let sup = Supervisor::<FakeBackend>::new();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let starts = Arc::new(AtomicUsize::new(0));
        let starts_c = Arc::clone(&starts);
        let first_shutdowns = Arc::new(AtomicUsize::new(0));
        let first_shutdowns_c = Arc::clone(&first_shutdowns);
        let seen_attempts = Arc::new(std::sync::Mutex::new(Vec::<StartAttempt>::new()));
        let seen_attempts_c = Arc::clone(&seen_attempts);
        let tx = sup.event_sender();

        let handle = sup.spawn_supervised(fast_policy(), false, shutdown_rx, move |attempt| {
            let n = starts_c.fetch_add(1, Ordering::AcqRel) + 1;
            seen_attempts_c.lock().unwrap().push(attempt);
            let tx = tx.clone();
            let first_sd = Arc::clone(&first_shutdowns_c);
            async move {
                let mut fb = FakeBackend::new(&format!("syn-dev-{n}"), true, true, tx);
                if n == 1 {
                    fb.shutdowns = first_sd;
                }
                Ok(fb)
            }
        });

        wait_for_starts(&starts, 1, Duration::from_secs(1)).await;
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert!(sup.is_connected());

        let updated = PlaybackSettings {
            quality: AudioQuality::Lossless,
            normalize: false,
            audio_device: Some("dac-0".to_owned()),
            initial_volume: 65,
            cache_size_mb: 1024,
        };
        sup.apply_settings(&updated);

        let _ = sup.event_sender().send(BackendEvent::Disconnected {
            reason: "simulated crash".to_owned(),
        });

        wait_for_starts(&starts, 2, Duration::from_secs(1)).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(first_shutdowns.load(Ordering::Acquire), 1);
        assert_eq!(
            sup.device_id().as_ref().map(DeviceId::as_str),
            Some("syn-dev-2")
        );
        {
            let attempts = seen_attempts.lock().unwrap();
            assert_eq!(attempts.len(), 2);
            assert_eq!(attempts[1].latest_settings.as_ref(), Some(&updated));
        }

        let _ = shutdown_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn supervisor_restarts_paired_stuck_unregistered_but_never_restarts_unpaired() {
        // 1. Paired backend that stays unregistered must be restarted after registration_grace.
        let sup_paired = Supervisor::<FakeBackend>::new();
        let (shut1_tx, shut1_rx) = watch::channel(false);
        let starts1 = Arc::new(AtomicUsize::new(0));
        let starts1_c = Arc::clone(&starts1);
        let tx1 = sup_paired.event_sender();

        let h1 = sup_paired.spawn_supervised(fast_policy(), false, shut1_rx, move |_| {
            let n = starts1_c.fetch_add(1, Ordering::AcqRel) + 1;
            let tx = tx1.clone();
            async move { Ok(FakeBackend::new(&format!("paired-{n}"), n >= 2, true, tx)) }
        });

        wait_for_starts(&starts1, 2, Duration::from_secs(1)).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(sup_paired.is_registered());
        let _ = shut1_tx.send(true);
        let _ = h1.await;

        // 2. Unpaired backend must never be restart-looped while waiting for --pair-soloist.
        let sup_unpaired = Supervisor::<FakeBackend>::new();
        let (shut2_tx, shut2_rx) = watch::channel(false);
        let starts2 = Arc::new(AtomicUsize::new(0));
        let starts2_c = Arc::clone(&starts2);
        let tx2 = sup_unpaired.event_sender();

        let h2 = sup_unpaired.spawn_supervised(fast_policy(), false, shut2_rx, move |_| {
            starts2_c.fetch_add(1, Ordering::AcqRel);
            let tx = tx2.clone();
            async move { Ok(FakeBackend::new("unpaired-1", false, false, tx)) }
        });

        wait_for_starts(&starts2, 1, Duration::from_secs(1)).await;
        tokio::time::sleep(Duration::from_millis(140)).await;
        assert_eq!(starts2.load(Ordering::Acquire), 1);
        let _ = shut2_tx.send(true);
        let _ = h2.await;
    }

    #[tokio::test]
    async fn supervisor_refreshes_expired_once_then_halts() {
        let sup = Supervisor::<FakeBackend>::new();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let starts = Arc::new(AtomicUsize::new(0));
        let starts_c = Arc::clone(&starts);
        let refresh_flags = Arc::new(std::sync::Mutex::new(Vec::<bool>::new()));
        let refresh_flags_c = Arc::clone(&refresh_flags);
        let tx = sup.event_sender();

        let handle = sup.spawn_supervised(fast_policy(), true, shutdown_rx, move |attempt| {
            let n = starts_c.fetch_add(1, Ordering::AcqRel) + 1;
            refresh_flags_c
                .lock()
                .unwrap()
                .push(attempt.refresh_expired);
            let tx = tx.clone();
            async move { Ok(FakeBackend::new(&format!("exp-{n}"), true, true, tx)) }
        });

        wait_for_starts(&starts, 1, Duration::from_secs(1)).await;
        tokio::time::sleep(Duration::from_millis(15)).await;

        // First mid-session expiry triggers one refresh_expired=true restart.
        let _ = sup.event_sender().send(BackendEvent::Expired);
        wait_for_starts(&starts, 2, Duration::from_secs(1)).await;
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Second immediate expiry halts supervision instead of spinning.
        let _ = sup.event_sender().send(BackendEvent::Expired);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(starts.load(Ordering::Acquire), 2);
        assert_eq!(*refresh_flags.lock().unwrap(), vec![false, true]);
        assert!(!sup.is_connected());

        let _ = shutdown_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn supervisor_webapi_recovery_branches_enforce_grace_and_cooldown() {
        let sup = Supervisor::<FakeBackend>::new();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let starts = Arc::new(AtomicUsize::new(0));
        let starts_c = Arc::clone(&starts);
        let tx = sup.event_sender();

        let handle = sup.spawn_supervised(fast_policy(), false, shutdown_rx, move |_| {
            let n = starts_c.fetch_add(1, Ordering::AcqRel) + 1;
            let tx = tx.clone();
            async move { Ok(FakeBackend::new(&format!("wa-{n}"), true, true, tx)) }
        });

        wait_for_starts(&starts, 1, Duration::from_secs(1)).await;

        // 1. WebApiMissingFromDevices during registration_grace (55ms) must be ignored.
        sup.report_recovery_signal(RecoverySignal::WebApiMissingFromDevices);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(starts.load(Ordering::Acquire), 1);

        // 2. RetryIfUnregistered on a healthy registered backend is a no-op.
        sup.report_recovery_signal(RecoverySignal::RetryIfUnregistered {
            source: "web_api_transport_recovered",
        });
        tokio::time::sleep(Duration::from_millis(45)).await;
        assert_eq!(starts.load(Ordering::Acquire), 1);

        // 3. Past registration_grace (now >= 65ms), WebApiMissingFromDevices restarts Soloist.
        sup.report_recovery_signal(RecoverySignal::WebApiMissingFromDevices);
        wait_for_starts(&starts, 2, Duration::from_secs(1)).await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        // 4. Rapid WebApiDeviceNotFound within cooldown (120ms) is suppressed.
        sup.report_recovery_signal(RecoverySignal::WebApiDeviceNotFound);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(starts.load(Ordering::Acquire), 2);

        // 5. Once cooldown expires, WebApiDeviceNotFound restarts even if registered==true.
        tokio::time::sleep(Duration::from_millis(110)).await;
        sup.report_recovery_signal(RecoverySignal::WebApiDeviceNotFound);
        wait_for_starts(&starts, 3, Duration::from_secs(1)).await;

        let _ = shutdown_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn supervisor_respects_min_nudge_age_before_restarting_unregistered_backend() {
        let sup = Supervisor::<FakeBackend>::new();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let starts = Arc::new(AtomicUsize::new(0));
        let starts_c = Arc::clone(&starts);
        let tx = sup.event_sender();

        let mut policy = fast_policy();
        policy.registration_grace = Duration::from_secs(5);
        policy.min_nudge_age = Duration::from_millis(60);

        let handle = sup.spawn_supervised(policy, false, shutdown_rx, move |_| {
            let n = starts_c.fetch_add(1, Ordering::AcqRel) + 1;
            let tx = tx.clone();
            async move { Ok(FakeBackend::new(&format!("nudge-{n}"), n >= 2, true, tx)) }
        });

        wait_for_starts(&starts, 1, Duration::from_secs(1)).await;

        // Early nudge before min_nudge_age (60ms) must not interrupt an in-progress login.
        sup.report_recovery_signal(RecoverySignal::RetryIfUnregistered {
            source: "reconcile",
        });
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(starts.load(Ordering::Acquire), 1);

        // Once min_nudge_age is exceeded while still unregistered, nudge restarts immediately.
        tokio::time::sleep(Duration::from_millis(50)).await;
        sup.report_recovery_signal(RecoverySignal::RetryIfUnregistered {
            source: "reconcile",
        });
        wait_for_starts(&starts, 2, Duration::from_millis(500)).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(sup.is_registered());

        let _ = shutdown_tx.send(true);
        let _ = handle.await;
    }
}
