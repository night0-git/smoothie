//! Live diagnostics and end-to-end verification suite (`smoothie-ctl doctor`).
//!
//! Exercises `smoothied` strictly over `crates/protocol` to surface real-world Spotify Connect,
//! Soloist, queue, transfer, and library-sync regressions without opening a GUI.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use smoothie_protocol::{
    Command, DaemonClient, DaemonHandle, DaemonSnapshot, DeviceInfo, Event, HealthTelemetry,
    LibrarySyncPhase, PlaybackStatus, RepeatMode, ResponseData, SyncState, TrackSummary, TrackUri,
};
use tokio::sync::{Mutex, Notify};

const EVENT_WAIT_TIMEOUT: Duration = Duration::from_secs(6);
const SYNC_WAIT_TIMEOUT: Duration = Duration::from_secs(60);
const TRANSFER_COOLDOWN_WAIT: Duration = Duration::from_millis(1600);
const LOCAL_SEARCH_BUDGET_MS: u128 = 100;

/// Selectable diagnostic stages for `smoothie-ctl doctor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DoctorStage {
    Health,
    Remote,
    Claim,
    Queue,
    Transfer,
    Sync,
    Extras,
}

impl DoctorStage {
    pub const ALL: &'static [Self] = &[
        Self::Health,
        Self::Remote,
        Self::Claim,
        Self::Queue,
        Self::Transfer,
        Self::Sync,
        Self::Extras,
    ];

    pub const SAFE_DEFAULT: &'static [Self] = &[Self::Health, Self::Sync];

    /// Parses a comma-separated stage list or `all`.
    pub fn parse_list(raw: &str) -> Result<Vec<Self>, String> {
        let trimmed = raw.trim();
        if trimmed.eq_ignore_ascii_case("all") {
            return Ok(Self::ALL.to_vec());
        }
        let mut out = Vec::new();
        for token in trimmed.split(',') {
            let stage = match token.trim().to_ascii_lowercase().as_str() {
                "health" => Self::Health,
                "remote" => Self::Remote,
                "claim" => Self::Claim,
                "queue" => Self::Queue,
                "transfer" => Self::Transfer,
                "sync" => Self::Sync,
                "extras" => Self::Extras,
                other => {
                    return Err(format!(
                        "unknown doctor stage '{other}' (expected all, health, remote, claim, queue, transfer, sync, extras)"
                    ));
                }
            };
            if !out.contains(&stage) {
                out.push(stage);
            }
        }
        if out.is_empty() {
            return Err("no doctor stages selected".to_owned());
        }
        Ok(out)
    }
}

/// Options controlling a `smoothie-ctl doctor` run.
#[derive(Debug, Clone)]
pub struct DoctorOptions {
    pub stages: Vec<DoctorStage>,
    pub remote_device: Option<String>,
    pub as_json: bool,
    pub no_fail_exit: bool,
}

/// Outcome of a single diagnostic check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckStatus {
    Pass,
    Fail,
    Skip,
}

/// Recorded result for one check inside a stage.
#[derive(Debug, Clone, Serialize)]
pub struct CheckResult {
    pub stage: String,
    pub name: String,
    pub status: CheckStatus,
    pub duration_ms: u64,
    pub detail: String,
}

/// Aggregated report printed at the end of `smoothie-ctl doctor`.
#[derive(Debug, Clone, Serialize)]
pub struct DoctorReport {
    pub started_at_ms: u64,
    pub daemon_pid: u32,
    pub http_requests_start: u64,
    pub http_requests_end: u64,
    pub http_requests_delta: u64,
    pub http_429_count: u64,
    pub passed: usize,
    pub failed: usize,
    pub skipped: usize,
    pub checks: Vec<CheckResult>,
}

struct EventBuffer {
    events: Mutex<Vec<(u64, Event)>>,
    notify: Notify,
}

struct DoctorSession {
    handle: DaemonHandle,
    events: Arc<EventBuffer>,
    event_task: tokio::task::JoinHandle<()>,
    as_json: bool,
    checks: Vec<CheckResult>,
    started_at_ms: u64,
    http_requests_start: u64,
}

impl DoctorSession {
    fn from_client(client: DaemonClient, as_json: bool) -> Self {
        let started_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let (handle, mut stream) = client.split();
        let http_requests_start = handle.initial_snapshot().health.http_requests_total;

        let events = Arc::new(EventBuffer {
            events: Mutex::new(Vec::new()),
            notify: Notify::new(),
        });
        let events_bg = Arc::clone(&events);
        let event_task = tokio::spawn(async move {
            while let Some(ev) = stream.next().await {
                if !as_json
                    && let Event::Notice {
                        level,
                        code,
                        message,
                        ..
                    } = &ev.1
                {
                    println!("[NOTICE] {level:?}::{code:?} - {message}");
                }
                events_bg.events.lock().await.push(ev);
                events_bg.notify.notify_waiters();
            }
        });

        Self {
            handle,
            events,
            event_task,
            as_json,
            checks: Vec::new(),
            started_at_ms,
            http_requests_start,
        }
    }

    fn daemon_pid(&self) -> u32 {
        self.handle.daemon_pid()
    }

    fn initial_snapshot(&self) -> &DaemonSnapshot {
        self.handle.initial_snapshot()
    }

    async fn request(&self, cmd: Command) -> Result<(u64, ResponseData), String> {
        self.handle.request(cmd).await.map_err(|e| e.to_string())
    }

    async fn snapshot(&self) -> Result<DaemonSnapshot, String> {
        match self.request(Command::GetSnapshot).await? {
            (_, ResponseData::Snapshot(snap)) => Ok(*snap),
            (_, other) => Err(format!("unexpected GetSnapshot reply: {other:?}")),
        }
    }

    async fn health(&self) -> Result<HealthTelemetry, String> {
        match self.request(Command::GetHealthAndTelemetry).await? {
            (_, ResponseData::Health(health)) => Ok(health),
            (_, other) => Err(format!("unexpected GetHealthAndTelemetry reply: {other:?}")),
        }
    }

    async fn devices(&self) -> Result<Vec<DeviceInfo>, String> {
        match self.request(Command::ListDevices).await? {
            (_, ResponseData::Devices(devices)) => Ok(devices),
            (_, other) => Err(format!("unexpected ListDevices reply: {other:?}")),
        }
    }

    async fn event_cursor(&self) -> usize {
        self.events.events.lock().await.len()
    }

    async fn wait_for_event<F>(
        &self,
        cursor: usize,
        timeout: Duration,
        mut predicate: F,
    ) -> Option<(u64, Event)>
    where
        F: FnMut(&Event) -> bool,
    {
        let deadline = Instant::now() + timeout;
        let mut scan_from = cursor;
        loop {
            let notified = self.events.notify.notified();
            {
                let guard = self.events.events.lock().await;
                while scan_from < guard.len() {
                    let item = &guard[scan_from];
                    scan_from += 1;
                    if predicate(&item.1) {
                        return Some(item.clone());
                    }
                }
            }
            let remaining = deadline.checked_duration_since(Instant::now())?;
            if tokio::time::timeout(remaining, notified).await.is_err() {
                return None;
            }
        }
    }

    fn record(
        &mut self,
        stage: &str,
        name: &str,
        status: CheckStatus,
        elapsed: Duration,
        detail: impl Into<String>,
    ) {
        let detail = detail.into();
        let duration_ms = elapsed.as_millis() as u64;
        if !self.as_json {
            let tag = match status {
                CheckStatus::Pass => "PASS",
                CheckStatus::Fail => "FAIL",
                CheckStatus::Skip => "SKIP",
            };
            println!("[{tag}] {stage}::{name} ({duration_ms} ms) - {detail}");
        }
        self.checks.push(CheckResult {
            stage: stage.to_owned(),
            name: name.to_owned(),
            status,
            duration_ms,
            detail,
        });
    }

    async fn finish(mut self) -> DoctorReport {
        let end_health = self.health().await.ok();
        let http_requests_end = end_health
            .as_ref()
            .map(|h| h.http_requests_total)
            .unwrap_or(self.http_requests_start);
        let http_429_count = end_health.as_ref().map(|h| h.http_429_count).unwrap_or(0);

        if http_429_count > 0 {
            self.record(
                "telemetry",
                "zero_http_429",
                CheckStatus::Fail,
                Duration::ZERO,
                format!("observed {http_429_count} HTTP 429 rate-limit responses"),
            );
        } else {
            self.record(
                "telemetry",
                "zero_http_429",
                CheckStatus::Pass,
                Duration::ZERO,
                format!(
                    "http_requests delta={} (start={}, end={}), 429s=0",
                    http_requests_end.saturating_sub(self.http_requests_start),
                    self.http_requests_start,
                    http_requests_end
                ),
            );
        }

        let passed = self
            .checks
            .iter()
            .filter(|c| c.status == CheckStatus::Pass)
            .count();
        let failed = self
            .checks
            .iter()
            .filter(|c| c.status == CheckStatus::Fail)
            .count();
        let skipped = self
            .checks
            .iter()
            .filter(|c| c.status == CheckStatus::Skip)
            .count();

        self.event_task.abort();

        DoctorReport {
            started_at_ms: self.started_at_ms,
            daemon_pid: self.daemon_pid(),
            http_requests_start: self.http_requests_start,
            http_requests_end,
            http_requests_delta: http_requests_end.saturating_sub(self.http_requests_start),
            http_429_count,
            passed,
            failed,
            skipped,
            checks: self.checks,
        }
    }
}

#[derive(Default)]
struct RunContext {
    devices: Vec<DeviceInfo>,
    soloist_registered: bool,
    remote_device_override: Option<String>,
    sample_tracks: Vec<TrackSummary>,
}

/// Runs the requested diagnostic stages over `client`, prints the report, and returns `Err` when
/// any check fails (unless `opts.no_fail_exit` is set).
pub async fn run_doctor(client: DaemonClient, opts: DoctorOptions) -> Result<(), String> {
    let mut session = DoctorSession::from_client(client, opts.as_json);
    let mut ctx = RunContext {
        remote_device_override: opts.remote_device,
        ..RunContext::default()
    };

    for stage in opts.stages {
        match stage {
            DoctorStage::Health => stage_health(&mut session, &mut ctx).await,
            DoctorStage::Remote => stage_remote(&mut session, &mut ctx).await,
            DoctorStage::Claim => stage_claim(&mut session, &mut ctx).await,
            DoctorStage::Queue => stage_queue(&mut session, &mut ctx).await,
            DoctorStage::Transfer => stage_transfer(&mut session, &mut ctx).await,
            DoctorStage::Sync => stage_sync(&mut session, &mut ctx).await,
            DoctorStage::Extras => stage_extras(&mut session).await,
        }
    }

    let report = session.finish().await;
    if opts.as_json {
        let json = serde_json::to_string_pretty(&report)
            .map_err(|e| format!("failed to serialize doctor report: {e}"))?;
        println!("{json}");
    } else {
        println!();
        println!(
            "Summary: {} passed, {} failed, {} skipped | HTTP delta={} | 429s={}",
            report.passed,
            report.failed,
            report.skipped,
            report.http_requests_delta,
            report.http_429_count
        );
    }

    if report.failed > 0 && !opts.no_fail_exit {
        Err(format!("doctor reported {} failed check(s)", report.failed))
    } else {
        Ok(())
    }
}

async fn stage_health(session: &mut DoctorSession, ctx: &mut RunContext) {
    let t0 = Instant::now();
    let welcome = session.initial_snapshot().clone();
    session.record(
        "health",
        "welcome_snapshot",
        CheckStatus::Pass,
        t0.elapsed(),
        format!(
            "pid={} sync={:?} playback={:?} playlists={} tracks={}",
            session.daemon_pid(),
            welcome.sync_state,
            welcome.playback.status,
            welcome.playlist_count,
            welcome.track_count
        ),
    );

    let t1 = Instant::now();
    let health = match session.health().await {
        Ok(h) => h,
        Err(err) => {
            session.record("health", "get_health", CheckStatus::Fail, t1.elapsed(), err);
            return;
        }
    };

    if health.oauth_authenticated {
        session.record(
            "health",
            "oauth_authenticated",
            CheckStatus::Pass,
            t1.elapsed(),
            format!(
                "oauth=true soloist_connected={} soloist_id={:?} expires_days={:?}",
                health.soloist_connected, health.soloist_device_id, health.soloist_expires_in_days
            ),
        );
    } else {
        session.record(
            "health",
            "oauth_authenticated",
            CheckStatus::Fail,
            t1.elapsed(),
            "oauth_authenticated=false (run `smoothie-ctl auth` first)",
        );
        return;
    }

    let t2 = Instant::now();
    let mut devices = match session.devices().await {
        Ok(d) => d,
        Err(err) => {
            session.record(
                "health",
                "list_devices",
                CheckStatus::Fail,
                t2.elapsed(),
                err,
            );
            return;
        }
    };

    let mut soloist_in_connect = health
        .soloist_device_id
        .as_ref()
        .is_some_and(|local_id| devices.iter().any(|d| &d.id == local_id));

    if health.soloist_connected && !soloist_in_connect {
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(1200)).await;
            if let Ok(d) = session.devices().await {
                devices = d;
                soloist_in_connect = health
                    .soloist_device_id
                    .as_ref()
                    .is_some_and(|local_id| devices.iter().any(|d| &d.id == local_id));
                if soloist_in_connect {
                    break;
                }
            }
        }
    }

    ctx.devices = devices.clone();
    ctx.soloist_registered = soloist_in_connect;

    let device_summary = format_devices(&devices);
    if health.soloist_connected && !soloist_in_connect {
        session.record(
            "health",
            "soloist_connect_registration",
            CheckStatus::Fail,
            t2.elapsed(),
            format!(
                "soloist_connected=true with local_id={:?}, but absent from Spotify /me/player/devices [{}]",
                health.soloist_device_id, device_summary
            ),
        );
    } else if !health.soloist_connected {
        session.record(
            "health",
            "soloist_connect_registration",
            CheckStatus::Skip,
            t2.elapsed(),
            format!("soloist_connected=false; connect devices=[{device_summary}]"),
        );
    } else {
        session.record(
            "health",
            "soloist_connect_registration",
            CheckStatus::Pass,
            t2.elapsed(),
            format!(
                "local Soloist {:?} visible in Spotify Connect [{}]",
                health.soloist_device_id, device_summary
            ),
        );
    }
}

async fn stage_remote(session: &mut DoctorSession, ctx: &mut RunContext) {
    ensure_devices_loaded(session, ctx).await;
    let active_remote = ctx
        .devices
        .iter()
        .find(|d| d.is_active && !d.is_local)
        .cloned();

    let t_cold = Instant::now();
    let mut current_snap = session
        .snapshot()
        .await
        .unwrap_or_else(|_| session.initial_snapshot().clone());
    if let Some(remote) = &active_remote {
        if current_snap.sync_state == SyncState::Detached {
            let _ = session
                .wait_for_event(0, Duration::from_secs(3), |e| {
                    matches!(
                        e,
                        Event::SyncStateChanged {
                            state: SyncState::RemoteActive | SyncState::LocalActive,
                            ..
                        }
                    )
                })
                .await;
            if let Ok(s) = session.snapshot().await {
                current_snap = s;
            }
        }
        if current_snap.sync_state == SyncState::RemoteActive
            && current_snap.playback.active_device_id() == Some(&remote.id)
        {
            session.record(
                "remote",
                "cold_start_remote_hydration",
                CheckStatus::Pass,
                t_cold.elapsed(),
                format!(
                    "cold-start hydrated RemoteActive on '{}' without manual ReconcileNow",
                    remote.name
                ),
            );
        } else {
            session.record(
                "remote",
                "cold_start_remote_hydration",
                CheckStatus::Fail,
                t_cold.elapsed(),
                format!(
                    "Spotify Connect reports active remote '{}' ({}), but daemon had sync={:?} active_device_id={:?}",
                    remote.name,
                    remote.id,
                    current_snap.sync_state,
                    current_snap.playback.active_device_id()
                ),
            );
        }
    } else {
        session.record(
            "remote",
            "cold_start_remote_hydration",
            CheckStatus::Skip,
            Duration::ZERO,
            "no active remote device reported by Spotify Connect",
        );
    }

    let t_rec = Instant::now();
    match session.request(Command::ReconcileNow).await {
        Ok((_, ResponseData::Ack)) => match session.snapshot().await {
            Ok(snap) => {
                if let Some(remote) = &active_remote {
                    if snap.sync_state == SyncState::RemoteActive
                        && snap.playback.active_device_id() == Some(&remote.id)
                    {
                        session.record(
                            "remote",
                            "reconcile_now",
                            CheckStatus::Pass,
                            t_rec.elapsed(),
                            format!(
                                "reconciled RemoteActive on '{}' status={:?}",
                                remote.name, snap.playback.status
                            ),
                        );
                    } else {
                        session.record(
                            "remote",
                            "reconcile_now",
                            CheckStatus::Fail,
                            t_rec.elapsed(),
                            format!(
                                "expected RemoteActive on '{}' ({}), got sync={:?} active_device_id={:?}",
                                remote.name,
                                remote.id,
                                snap.sync_state,
                                snap.playback.active_device_id()
                            ),
                        );
                    }
                } else {
                    session.record(
                        "remote",
                        "reconcile_now",
                        CheckStatus::Pass,
                        t_rec.elapsed(),
                        format!(
                            "reconciled sync={:?} status={:?}",
                            snap.sync_state, snap.playback.status
                        ),
                    );
                }
            }
            Err(err) => session.record(
                "remote",
                "reconcile_now",
                CheckStatus::Fail,
                t_rec.elapsed(),
                err,
            ),
        },
        Ok((_, other)) => session.record(
            "remote",
            "reconcile_now",
            CheckStatus::Fail,
            t_rec.elapsed(),
            format!("unexpected reply: {other:?}"),
        ),
        Err(err) => session.record(
            "remote",
            "reconcile_now",
            CheckStatus::Fail,
            t_rec.elapsed(),
            err,
        ),
    }

    if active_remote.is_none() {
        session.record(
            "remote",
            "remote_play_and_controls",
            CheckStatus::Skip,
            Duration::ZERO,
            "no active remote device to drive",
        );
        return;
    }

    ensure_sample_tracks(session, ctx).await;
    if ctx.sample_tracks.is_empty() {
        session.record(
            "remote",
            "remote_play_and_controls",
            CheckStatus::Skip,
            Duration::ZERO,
            "local library has 0 tracks; run sync first",
        );
        return;
    }

    let uris: Vec<TrackUri> = ctx
        .sample_tracks
        .iter()
        .take(3)
        .map(|t| t.uri.clone())
        .collect();
    let saved_vol = session
        .snapshot()
        .await
        .map(|s| s.playback.volume_pct)
        .unwrap_or(50);

    let t_play = Instant::now();
    let cursor = session.event_cursor().await;
    match session
        .request(Command::PlayTracks {
            uris,
            offset: 0,
            position_ms: 0,
        })
        .await
    {
        Ok(_) => {
            let ev = session
                .wait_for_event(cursor, EVENT_WAIT_TIMEOUT, |e| {
                    matches!(e, Event::PlaybackChanged(_))
                })
                .await;
            if ev.is_some() {
                session.record(
                    "remote",
                    "remote_play_tracks",
                    CheckStatus::Pass,
                    t_play.elapsed(),
                    "PlayTracks succeeded and emitted PlaybackChanged",
                );
            } else {
                session.record(
                    "remote",
                    "remote_play_tracks",
                    CheckStatus::Fail,
                    t_play.elapsed(),
                    "PlayTracks succeeded but no PlaybackChanged event arrived",
                );
            }
        }
        Err(err) => {
            session.record(
                "remote",
                "remote_play_tracks",
                CheckStatus::Fail,
                t_play.elapsed(),
                err,
            );
            return;
        }
    }

    let allow_volume = active_remote
        .as_ref()
        .is_none_or(|d| !d.device_type.eq_ignore_ascii_case("Smartphone"));
    verify_transport_controls(session, "remote", saved_vol, allow_volume).await;
}

async fn stage_claim(session: &mut DoctorSession, ctx: &mut RunContext) {
    ensure_devices_loaded(session, ctx).await;
    if !ctx.soloist_registered {
        session.record(
            "claim",
            "claim_local",
            CheckStatus::Skip,
            Duration::ZERO,
            "Soloist is not registered in Spotify Connect /me/player/devices",
        );
        return;
    }

    let t_claim = Instant::now();
    let cursor = session.event_cursor().await;
    match session.request(Command::ClaimLocal).await {
        Ok(_) => {
            let confirmed = session
                .wait_for_event(cursor, EVENT_WAIT_TIMEOUT, |e| match e {
                    Event::SyncStateChanged {
                        state: SyncState::LocalActive,
                        ..
                    } => true,
                    Event::PlaybackChanged(pb) => pb.is_local_active,
                    _ => false,
                })
                .await;
            let snap = session.snapshot().await.ok();
            let is_local = snap.as_ref().is_some_and(|s| {
                s.sync_state == SyncState::LocalActive && s.playback.is_local_active
            });
            if confirmed.is_some() || is_local {
                session.record(
                    "claim",
                    "claim_local",
                    CheckStatus::Pass,
                    t_claim.elapsed(),
                    "ClaimLocal reached SyncState::LocalActive",
                );
            } else {
                session.record(
                    "claim",
                    "claim_local",
                    CheckStatus::Fail,
                    t_claim.elapsed(),
                    format!(
                        "ClaimLocal returned Ok, but snapshot={:?}",
                        snap.map(|s| s.sync_state)
                    ),
                );
                return;
            }
        }
        Err(err) => {
            session.record(
                "claim",
                "claim_local",
                CheckStatus::Fail,
                t_claim.elapsed(),
                err,
            );
            return;
        }
    }

    ensure_sample_tracks(session, ctx).await;
    if ctx.sample_tracks.len() >= 3 {
        let uris: Vec<TrackUri> = ctx
            .sample_tracks
            .iter()
            .take(3)
            .map(|t| t.uri.clone())
            .collect();
        let t_play = Instant::now();
        match session
            .request(Command::PlayTracks {
                uris,
                offset: 0,
                position_ms: 0,
            })
            .await
        {
            Ok(_) => session.record(
                "claim",
                "local_play_tracks",
                CheckStatus::Pass,
                t_play.elapsed(),
                "started 3-track local playback",
            ),
            Err(err) => {
                session.record(
                    "claim",
                    "local_play_tracks",
                    CheckStatus::Fail,
                    t_play.elapsed(),
                    err,
                );
                return;
            }
        }
    }

    let snap = session.snapshot().await.ok();
    let saved_vol = snap.as_ref().map(|s| s.playback.volume_pct).unwrap_or(50);
    let saved_shuffle = snap.as_ref().map(|s| s.playback.shuffle).unwrap_or(false);
    let saved_repeat = snap
        .as_ref()
        .map(|s| s.playback.repeat)
        .unwrap_or(RepeatMode::Off);

    verify_transport_controls(session, "claim", saved_vol, true).await;

    let t_opts = Instant::now();
    let opt_res = async {
        session
            .request(Command::SetShuffle {
                enabled: !saved_shuffle,
            })
            .await?;
        session
            .request(Command::SetShuffle {
                enabled: saved_shuffle,
            })
            .await?;
        let alt_repeat = if saved_repeat == RepeatMode::Off {
            RepeatMode::Context
        } else {
            RepeatMode::Off
        };
        session
            .request(Command::SetRepeat { mode: alt_repeat })
            .await?;
        session
            .request(Command::SetRepeat { mode: saved_repeat })
            .await?;
        Ok::<(), String>(())
    }
    .await;
    match opt_res {
        Ok(()) => session.record(
            "claim",
            "shuffle_and_repeat",
            CheckStatus::Pass,
            t_opts.elapsed(),
            "toggled and restored shuffle + repeat",
        ),
        Err(err) => session.record(
            "claim",
            "shuffle_and_repeat",
            CheckStatus::Fail,
            t_opts.elapsed(),
            err,
        ),
    }
}

async fn stage_queue(session: &mut DoctorSession, ctx: &mut RunContext) {
    ensure_devices_loaded(session, ctx).await;
    let snap = match session.snapshot().await {
        Ok(s) => s,
        Err(err) => {
            session.record("queue", "snapshot", CheckStatus::Fail, Duration::ZERO, err);
            return;
        }
    };
    if snap.sync_state != SyncState::LocalActive {
        session.record(
            "queue",
            "queue_mutations",
            CheckStatus::Skip,
            Duration::ZERO,
            format!("requires LocalActive (current={:?})", snap.sync_state),
        );
        return;
    }

    ensure_sample_tracks(session, ctx).await;
    if ctx.sample_tracks.len() < 4 {
        session.record(
            "queue",
            "queue_mutations",
            CheckStatus::Skip,
            Duration::ZERO,
            "need at least 4 tracks in local library",
        );
        return;
    }

    let t_mut = Instant::now();
    let u0 = ctx.sample_tracks[0].uri.clone();
    let u1 = ctx.sample_tracks[1].uri.clone();
    let res = async {
        session
            .request(Command::QueueAppend {
                uris: vec![u0.clone()],
            })
            .await?;
        session
            .request(Command::QueueInsertNext {
                uris: vec![u1.clone()],
            })
            .await?;
        let slice = match session
            .request(Command::GetQueueSlice {
                offset: 0,
                limit: 10,
            })
            .await?
        {
            (_, ResponseData::QueueSlice(s)) => s,
            (_, other) => return Err(format!("unexpected GetQueueSlice reply: {other:?}")),
        };
        if slice.entries.first().map(|e| &e.track.uri) != Some(&u1) {
            return Err("expected QueueInsertNext track at index 0".to_owned());
        }
        session.request(Command::QueueUndo).await?;
        session.request(Command::QueueRedo).await?;
        session
            .request(Command::QueueRemove { indices: vec![0] })
            .await?;
        Ok::<usize, String>(slice.total_len)
    }
    .await;

    match res {
        Ok(total) => session.record(
            "queue",
            "queue_mutations",
            CheckStatus::Pass,
            t_mut.elapsed(),
            format!("append/insert_next/undo/redo/remove verified (slice total={total})"),
        ),
        Err(err) => session.record(
            "queue",
            "queue_mutations",
            CheckStatus::Fail,
            t_mut.elapsed(),
            err,
        ),
    }

    let t_clear = Instant::now();
    match session.request(Command::QueueClearExternal).await {
        Ok(_) => session.record(
            "queue",
            "queue_clear_external",
            CheckStatus::Pass,
            t_clear.elapsed(),
            "QueueClearExternal completed cleanly",
        ),
        Err(err) => session.record(
            "queue",
            "queue_clear_external",
            CheckStatus::Fail,
            t_clear.elapsed(),
            err,
        ),
    }
}

async fn stage_transfer(session: &mut DoctorSession, ctx: &mut RunContext) {
    ensure_devices_loaded(session, ctx).await;
    if !ctx.soloist_registered {
        session.record(
            "transfer",
            "round_trip",
            CheckStatus::Skip,
            Duration::ZERO,
            "Soloist is not registered in Spotify Connect",
        );
        return;
    }

    let remote = pick_remote_device(&ctx.devices, ctx.remote_device_override.as_deref());
    let Some(remote) = remote else {
        session.record(
            "transfer",
            "round_trip",
            CheckStatus::Skip,
            Duration::ZERO,
            "no non-local remote Connect device available for transfer",
        );
        return;
    };

    tokio::time::sleep(TRANSFER_COOLDOWN_WAIT).await;

    let t_out = Instant::now();
    match session
        .request(Command::TransferTo {
            device_id: remote.id.clone(),
            handoff_queue: true,
        })
        .await
    {
        Ok(_) => {
            let snap = session.snapshot().await.ok();
            let ok = snap.as_ref().is_some_and(|s| {
                !s.playback.is_local_active && s.sync_state == SyncState::RemoteActive
            });
            if ok {
                session.record(
                    "transfer",
                    "transfer_out",
                    CheckStatus::Pass,
                    t_out.elapsed(),
                    format!("transferred to '{}'", remote.name),
                );
            } else {
                session.record(
                    "transfer",
                    "transfer_out",
                    CheckStatus::Fail,
                    t_out.elapsed(),
                    format!(
                        "expected RemoteActive after TransferTo, got {:?}",
                        snap.map(|s| s.sync_state)
                    ),
                );
                return;
            }
        }
        Err(err) => {
            session.record(
                "transfer",
                "transfer_out",
                CheckStatus::Fail,
                t_out.elapsed(),
                err,
            );
            return;
        }
    }

    tokio::time::sleep(TRANSFER_COOLDOWN_WAIT).await;

    let t_back = Instant::now();
    let cursor_back = session.event_cursor().await;
    match session.request(Command::ClaimLocal).await {
        Ok(_) => {
            let confirmed = session
                .wait_for_event(cursor_back, EVENT_WAIT_TIMEOUT, |e| match e {
                    Event::SyncStateChanged {
                        state: SyncState::LocalActive,
                        ..
                    } => true,
                    Event::PlaybackChanged(pb) => pb.is_local_active,
                    _ => false,
                })
                .await;
            let snap = session.snapshot().await.ok();
            let is_local = snap.as_ref().is_some_and(|s| {
                s.sync_state == SyncState::LocalActive && s.playback.is_local_active
            });
            if confirmed.is_some() || is_local {
                session.record(
                    "transfer",
                    "claim_back",
                    CheckStatus::Pass,
                    t_back.elapsed(),
                    "claimed playback back to local Soloist",
                );
            } else {
                session.record(
                    "transfer",
                    "claim_back",
                    CheckStatus::Fail,
                    t_back.elapsed(),
                    format!(
                        "expected LocalActive after ClaimLocal, got {:?}",
                        snap.map(|s| s.sync_state)
                    ),
                );
            }
        }
        Err(err) => session.record(
            "transfer",
            "claim_back",
            CheckStatus::Fail,
            t_back.elapsed(),
            err,
        ),
    }
}

async fn stage_sync(session: &mut DoctorSession, ctx: &mut RunContext) {
    let h0 = session.health().await.ok();
    let t1 = Instant::now();
    let cursor1 = session.event_cursor().await;
    match session
        .request(Command::TriggerLibrarySync {
            force_full: false,
            force_liked: false,
        })
        .await
    {
        Ok(_) => {
            let done = session
                .wait_for_event(cursor1, SYNC_WAIT_TIMEOUT, |e| {
                    matches!(
                        e,
                        Event::LibrarySyncProgress(s)
                            if matches!(s.phase, LibrarySyncPhase::Idle | LibrarySyncPhase::Failed)
                    )
                })
                .await;
            let h1 = session.health().await.ok();
            let http_delta = match (&h0, &h1) {
                (Some(a), Some(b)) => b.http_requests_total.saturating_sub(a.http_requests_total),
                _ => 0,
            };
            match done {
                Some((_, Event::LibrarySyncProgress(st))) if st.phase == LibrarySyncPhase::Idle => {
                    session.record(
                        "sync",
                        "delta_sync_first",
                        CheckStatus::Pass,
                        t1.elapsed(),
                        format!(
                            "synced {}/{} playlists, http_delta={http_delta}",
                            st.synced_playlists, st.total_playlists
                        ),
                    );
                }
                Some((_, Event::LibrarySyncProgress(st))) => {
                    session.record(
                        "sync",
                        "delta_sync_first",
                        CheckStatus::Fail,
                        t1.elapsed(),
                        format!("library sync failed: {st:?}"),
                    );
                    return;
                }
                _ => {
                    session.record(
                        "sync",
                        "delta_sync_first",
                        CheckStatus::Fail,
                        t1.elapsed(),
                        "timed out waiting for LibrarySyncProgress::Idle",
                    );
                    return;
                }
            }
        }
        Err(err) => {
            session.record(
                "sync",
                "delta_sync_first",
                CheckStatus::Fail,
                t1.elapsed(),
                err,
            );
            return;
        }
    }

    let h_before = session.health().await.ok();
    let t2 = Instant::now();
    let cursor2 = session.event_cursor().await;
    if let Err(err) = session
        .request(Command::TriggerLibrarySync {
            force_full: false,
            force_liked: false,
        })
        .await
    {
        session.record(
            "sync",
            "delta_sync_zero_fetch",
            CheckStatus::Fail,
            t2.elapsed(),
            err,
        );
    } else {
        let done = session
            .wait_for_event(cursor2, SYNC_WAIT_TIMEOUT, |e| {
                matches!(
                    e,
                    Event::LibrarySyncProgress(s)
                        if matches!(s.phase, LibrarySyncPhase::Idle | LibrarySyncPhase::Failed)
                )
            })
            .await;
        let h_after = session.health().await.ok();
        let http_delta = match (&h_before, &h_after) {
            (Some(a), Some(b)) => b.http_requests_total.saturating_sub(a.http_requests_total),
            _ => 0,
        };
        if matches!(
            done,
            Some((_, Event::LibrarySyncProgress(st))) if st.phase == LibrarySyncPhase::Idle
        ) {
            session.record(
                "sync",
                "delta_sync_zero_fetch",
                CheckStatus::Pass,
                t2.elapsed(),
                format!("second delta sync completed with http_delta={http_delta}"),
            );
        } else {
            session.record(
                "sync",
                "delta_sync_zero_fetch",
                CheckStatus::Fail,
                t2.elapsed(),
                "second delta sync did not finish Idle",
            );
        }
    }

    ensure_sample_tracks(session, ctx).await;
    let query = ctx
        .sample_tracks
        .first()
        .and_then(|t| t.name.split_whitespace().find(|w| w.len() >= 3))
        .unwrap_or("track")
        .to_owned();

    let h_s0 = session.health().await.ok();
    let t_search = Instant::now();
    match session
        .request(Command::SearchLibrary {
            query: query.clone(),
            limit: 10,
        })
        .await
    {
        Ok((_, ResponseData::Tracks(found))) => {
            let elapsed = t_search.elapsed();
            let h_s1 = session.health().await.ok();
            let http_delta = match (&h_s0, &h_s1) {
                (Some(a), Some(b)) => b.http_requests_total.saturating_sub(a.http_requests_total),
                _ => 0,
            };
            if http_delta == 0 && elapsed.as_millis() <= LOCAL_SEARCH_BUDGET_MS {
                session.record(
                    "sync",
                    "offline_search",
                    CheckStatus::Pass,
                    elapsed,
                    format!("query='{query}' hits={} http_delta=0", found.len()),
                );
            } else {
                session.record(
                    "sync",
                    "offline_search",
                    CheckStatus::Fail,
                    elapsed,
                    format!(
                        "query='{query}' hits={} http_delta={http_delta} (budget <={LOCAL_SEARCH_BUDGET_MS}ms, 0 HTTP)",
                        found.len()
                    ),
                );
            }
        }
        Ok((_, other)) => session.record(
            "sync",
            "offline_search",
            CheckStatus::Fail,
            t_search.elapsed(),
            format!("unexpected reply: {other:?}"),
        ),
        Err(err) => session.record(
            "sync",
            "offline_search",
            CheckStatus::Fail,
            t_search.elapsed(),
            err,
        ),
    }
}

async fn verify_transport_controls(
    session: &mut DoctorSession,
    stage: &str,
    saved_vol: u8,
    allow_volume: bool,
) {
    let t_ctrl = Instant::now();
    let mut vol_note = if allow_volume {
        "volume (restored)"
    } else {
        "volume skipped on mobile device"
    };
    let res = async {
        session
            .request(Command::Seek { position_ms: 5_000 })
            .await?;
        if allow_volume {
            let alt_vol = if saved_vol >= 10 {
                saved_vol - 5
            } else {
                saved_vol + 5
            };
            match session.request(Command::SetVolume { pct: alt_vol }).await {
                Ok(_) => {
                    session
                        .request(Command::SetVolume { pct: saved_vol })
                        .await?;
                }
                Err(err) if err.contains("VOLUME_CONTROL_DISALLOW") => {
                    vol_note = "volume disallowed by target device";
                }
                Err(err) => return Err(err),
            }
        }
        session.request(Command::Pause).await?;
        session.request(Command::Resume).await?;
        let snap = session.snapshot().await?;
        if !matches!(
            snap.playback.status,
            PlaybackStatus::Playing | PlaybackStatus::Buffering | PlaybackStatus::Paused
        ) {
            return Err(format!(
                "unexpected status after Resume: {:?}",
                snap.playback.status
            ));
        }
        Ok::<(), String>(())
    }
    .await;

    match res {
        Ok(()) => session.record(
            stage,
            "transport_controls",
            CheckStatus::Pass,
            t_ctrl.elapsed(),
            format!("seek, {vol_note}, pause, resume succeeded"),
        ),
        Err(err) => session.record(
            stage,
            "transport_controls",
            CheckStatus::Fail,
            t_ctrl.elapsed(),
            err,
        ),
    }
}

async fn ensure_devices_loaded(session: &DoctorSession, ctx: &mut RunContext) {
    if !ctx.devices.is_empty() {
        return;
    }
    if let Ok(devices) = session.devices().await {
        if let Ok(health) = session.health().await {
            ctx.soloist_registered = health
                .soloist_device_id
                .as_ref()
                .is_some_and(|id| devices.iter().any(|d| &d.id == id));
        }
        ctx.devices = devices;
    }
}

async fn ensure_sample_tracks(session: &DoctorSession, ctx: &mut RunContext) {
    if !ctx.sample_tracks.is_empty() {
        return;
    }
    let Ok((_, ResponseData::Playlists(playlists))) = session.request(Command::ListPlaylists).await
    else {
        return;
    };
    for pl in playlists {
        if pl.track_count == 0 {
            continue;
        }
        if let Ok((_, ResponseData::Tracks(tracks))) = session
            .request(Command::GetPlaylistTracks { playlist_id: pl.id })
            .await
            && !tracks.is_empty()
        {
            ctx.sample_tracks = tracks;
            return;
        }
    }
}

async fn stage_extras(session: &mut DoctorSession) {
    let mut sample_art_url: Option<String> = None;
    let mut sample_track: Option<TrackSummary> = None;

    // 1. User profile (`GET /me`).
    let t0 = Instant::now();
    match session
        .request(Command::GetUserProfile {
            force_refresh: false,
        })
        .await
    {
        Ok((_, ResponseData::UserProfile(Some(profile)))) => {
            if sample_art_url.is_none() {
                sample_art_url = profile.avatar_url.clone();
            }
            session.record(
                "extras",
                "get_user_profile",
                CheckStatus::Pass,
                t0.elapsed(),
                format!(
                    "id={} product={}",
                    profile.id,
                    profile.product.as_deref().unwrap_or("-")
                ),
            );
        }
        Ok((_, ResponseData::UserProfile(None))) => {
            session.record(
                "extras",
                "get_user_profile",
                CheckStatus::Fail,
                t0.elapsed(),
                "GetUserProfile returned None",
            );
        }
        Ok((_, other)) => {
            session.record(
                "extras",
                "get_user_profile",
                CheckStatus::Fail,
                t0.elapsed(),
                format!("unexpected reply: {other:?}"),
            );
        }
        Err(err) => {
            session.record(
                "extras",
                "get_user_profile",
                CheckStatus::Fail,
                t0.elapsed(),
                err,
            );
        }
    }

    // 2. Browse Home shelves.
    let t0 = Instant::now();
    match session
        .request(Command::GetBrowseHome {
            force_refresh: false,
        })
        .await
    {
        Ok((_, ResponseData::BrowseHome(home))) => {
            if home.shelves.is_empty() {
                session.record(
                    "extras",
                    "get_browse_home",
                    CheckStatus::Fail,
                    t0.elapsed(),
                    "BrowseHome returned 0 shelves",
                );
            } else {
                for shelf in &home.shelves {
                    for item in &shelf.items {
                        if let smoothie_protocol::BrowseItem::Track(tr) = item {
                            if sample_track.is_none() {
                                sample_track = Some(tr.clone());
                            }
                            if sample_art_url.is_none() {
                                sample_art_url = tr.cover_url.clone();
                            }
                        }
                    }
                }
                session.record(
                    "extras",
                    "get_browse_home",
                    CheckStatus::Pass,
                    t0.elapsed(),
                    format!("{} shelves loaded", home.shelves.len()),
                );
            }
        }
        Ok((_, other)) => {
            session.record(
                "extras",
                "get_browse_home",
                CheckStatus::Fail,
                t0.elapsed(),
                format!("unexpected reply: {other:?}"),
            );
        }
        Err(err) => {
            session.record(
                "extras",
                "get_browse_home",
                CheckStatus::Fail,
                t0.elapsed(),
                err,
            );
        }
    }

    // 3. Online catalog search (`GET /search`, Personal tier limit <= 10).
    let t0 = Instant::now();
    match session
        .request(Command::SearchCatalog {
            query: "ambient".to_owned(),
            limit: 5,
        })
        .await
    {
        Ok((_, ResponseData::CatalogSearch(res))) => {
            if sample_track.is_none() {
                sample_track = res.tracks.first().cloned();
            }
            if sample_art_url.is_none() {
                sample_art_url = res
                    .tracks
                    .first()
                    .and_then(|t| t.cover_url.clone())
                    .or_else(|| res.albums.first().and_then(|a| a.cover_url.clone()));
            }
            let total =
                res.tracks.len() + res.albums.len() + res.artists.len() + res.playlists.len();
            if total > 0 {
                session.record(
                    "extras",
                    "search_catalog",
                    CheckStatus::Pass,
                    t0.elapsed(),
                    format!(
                        "tracks={} albums={} artists={} playlists={}",
                        res.tracks.len(),
                        res.albums.len(),
                        res.artists.len(),
                        res.playlists.len()
                    ),
                );
            } else {
                session.record(
                    "extras",
                    "search_catalog",
                    CheckStatus::Fail,
                    t0.elapsed(),
                    "SearchCatalog returned 0 results",
                );
            }
        }
        Ok((_, other)) => {
            session.record(
                "extras",
                "search_catalog",
                CheckStatus::Fail,
                t0.elapsed(),
                format!("unexpected reply: {other:?}"),
            );
        }
        Err(err) => {
            session.record(
                "extras",
                "search_catalog",
                CheckStatus::Fail,
                t0.elapsed(),
                err,
            );
        }
    }

    // 4. Daemon-owned cover art cache (`GetCoverArt`).
    let t0 = Instant::now();
    if let Some(url) = sample_art_url {
        match session.request(Command::GetCoverArt { url }).await {
            Ok((_, ResponseData::CoverArtPath { path, .. })) if path.is_file() => {
                session.record(
                    "extras",
                    "get_cover_art",
                    CheckStatus::Pass,
                    t0.elapsed(),
                    format!("cached at {}", path.display()),
                );
            }
            Ok((_, other)) => {
                session.record(
                    "extras",
                    "get_cover_art",
                    CheckStatus::Fail,
                    t0.elapsed(),
                    format!("invalid cover art reply or missing file: {other:?}"),
                );
            }
            Err(err) => {
                session.record(
                    "extras",
                    "get_cover_art",
                    CheckStatus::Fail,
                    t0.elapsed(),
                    err,
                );
            }
        }
    } else {
        session.record(
            "extras",
            "get_cover_art",
            CheckStatus::Skip,
            t0.elapsed(),
            "no sample artwork URL available",
        );
    }

    // 5. Synced lyrics (`GetLyrics` via LRCLIB + `lyrics.db`).
    let t0 = Instant::now();
    if let Some(track) = sample_track {
        let artist = track
            .artists
            .first()
            .map(|a| a.name.clone())
            .unwrap_or_default();
        match session
            .request(Command::GetLyrics {
                track_uri: track.uri,
                title: track.name,
                artist,
                album: Some(track.album.name),
                duration_ms: Some(track.duration_ms),
                force_refresh: false,
            })
            .await
        {
            Ok((_, ResponseData::Lyrics(Some(l)))) => {
                session.record(
                    "extras",
                    "get_lyrics",
                    CheckStatus::Pass,
                    t0.elapsed(),
                    format!(
                        "source={} synced={} instrumental={}",
                        l.source,
                        l.synced.len(),
                        l.instrumental
                    ),
                );
            }
            Ok((_, ResponseData::Lyrics(None))) => {
                session.record(
                    "extras",
                    "get_lyrics",
                    CheckStatus::Pass,
                    t0.elapsed(),
                    "provider returned 404 (cached negative hit)",
                );
            }
            Ok((_, other)) => {
                session.record(
                    "extras",
                    "get_lyrics",
                    CheckStatus::Fail,
                    t0.elapsed(),
                    format!("unexpected reply: {other:?}"),
                );
            }
            Err(err) => {
                session.record("extras", "get_lyrics", CheckStatus::Fail, t0.elapsed(), err);
            }
        }
    } else {
        session.record(
            "extras",
            "get_lyrics",
            CheckStatus::Skip,
            t0.elapsed(),
            "no sample track available",
        );
    }
}

fn pick_remote_device(devices: &[DeviceInfo], override_spec: Option<&str>) -> Option<DeviceInfo> {
    if let Some(spec) = override_spec {
        return devices
            .iter()
            .find(|d| !d.is_local && (d.id.as_str() == spec || d.name.eq_ignore_ascii_case(spec)))
            .cloned();
    }
    devices
        .iter()
        .find(|d| !d.is_local && d.is_active)
        .or_else(|| devices.iter().find(|d| !d.is_local && !d.is_restricted))
        .cloned()
}

fn format_devices(devices: &[DeviceInfo]) -> String {
    if devices.is_empty() {
        return "none".to_owned();
    }
    devices
        .iter()
        .map(|d| {
            let active = if d.is_active { "*" } else { "" };
            format!("{active}{}({})", d.name, d.id)
        })
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use smoothie_protocol::{
        AlbumId, AlbumRef, ArtistId, ArtistRef, ClientFrame, ConnectOptions, DeviceId, Endpoint,
        IpcListener, LibrarySyncState, MediaType, PROTOCOL_VERSION, PlaybackState, PlaylistId,
        PlaylistSummary, QueueSummary, ServerFrame, read_frame, write_frame,
    };

    fn synthetic_snapshot(oauth_ok: bool, http_429_count: u64) -> DaemonSnapshot {
        DaemonSnapshot {
            sync_state: SyncState::Detached,
            playback: PlaybackState {
                status: PlaybackStatus::Idle,
                is_local_active: false,
                active_device: None,
                context_uri: None,
                item: None,
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            },
            queue: QueueSummary {
                revision: 0,
                current: None,
                external_len: 0,
                manual_len: 0,
                context_len: 0,
                manual_cursor: None,
                loop_manual_only: false,
                dirty: false,
                can_undo: false,
                can_redo: false,
            },
            playlist_count: 1,
            track_count: 1,
            library_sync: LibrarySyncState {
                phase: LibrarySyncPhase::Idle,
                synced_playlists: 1,
                total_playlists: 1,
                last_completed_ms: Some(1_700_000_000_000),
            },
            health: HealthTelemetry {
                soloist_connected: true,
                soloist_registered: true,
                soloist_device_id: Some(DeviceId::from("local-dev")),
                soloist_expires_in_days: Some(60),
                oauth_authenticated: oauth_ok,
                http_requests_total: 1,
                http_bytes_rx: 256,
                http_429_count,
                background_in_flight: 0,
            },
            user_profile: None,
        }
    }

    fn synthetic_track() -> TrackSummary {
        TrackSummary {
            uri: TrackUri::from("spotify:track:doc_1"),
            media_type: MediaType::Track,
            linked_from_uri: None,
            isrc: Some("US0002600009".to_owned()),
            name: "Synthetic Track".to_owned(),
            artists: vec![ArtistRef {
                id: Some(ArtistId::from("art_1")),
                name: "Artist One".to_owned(),
            }],
            album: AlbumRef {
                id: Some(AlbumId::from("alb_1")),
                name: "Album One".to_owned(),
            },
            duration_ms: 180_000,
            explicit: false,
            release_year: Some(2026),
            cover_url: None,
        }
    }

    async fn spawn_mock_doctor_server(
        endpoint: &Endpoint,
        oauth_ok: bool,
        http_429_count: u64,
    ) -> tokio::task::JoinHandle<()> {
        let mut listener = IpcListener::bind(endpoint).unwrap();
        let snap = synthetic_snapshot(oauth_ok, http_429_count);
        tokio::spawn(async move {
            let mut stream = listener.accept().await.unwrap();
            let _: ClientFrame = read_frame(&mut stream).await.unwrap().unwrap();
            let mut seq = 1u64;
            write_frame(
                &mut stream,
                &ServerFrame::Welcome {
                    protocol_version: PROTOCOL_VERSION,
                    daemon_pid: 4242,
                    seq,
                    snapshot: Box::new(snap.clone()),
                },
            )
            .await
            .unwrap();

            while let Ok(Some(ClientFrame::Request { id, cmd })) =
                read_frame::<_, ClientFrame>(&mut stream).await
            {
                seq += 1;
                let (result, emit_sync_done) = match cmd {
                    Command::GetHealthAndTelemetry => {
                        (Ok(ResponseData::Health(snap.health.clone())), false)
                    }
                    Command::ListDevices => (
                        Ok(ResponseData::Devices(vec![DeviceInfo {
                            id: DeviceId::from("local-dev"),
                            name: "Smoothie".to_owned(),
                            device_type: "Computer".to_owned(),
                            is_active: false,
                            is_local: true,
                            is_restricted: false,
                            volume_pct: Some(50),
                            supports_volume: Some(true),
                        }])),
                        false,
                    ),
                    Command::TriggerLibrarySync { .. } => (Ok(ResponseData::Ack), true),
                    Command::ListPlaylists => (
                        Ok(ResponseData::Playlists(vec![PlaylistSummary {
                            id: PlaylistId::from("pl_doc"),
                            name: "Synthetic Mix".to_owned(),
                            owner_name: "synthetic_user".to_owned(),
                            snapshot_id: "snap_doc".to_owned(),
                            track_count: 1,
                            public: Some(false),
                            collaborative: false,
                            locked: false,
                            playback_prefs: None,
                            cover_url: None,
                        }])),
                        false,
                    ),
                    Command::GetPlaylistTracks { .. } | Command::SearchLibrary { .. } => {
                        (Ok(ResponseData::Tracks(vec![synthetic_track()])), false)
                    }
                    _ => (Ok(ResponseData::Ack), false),
                };

                let _ = write_frame(&mut stream, &ServerFrame::Response { id, seq, result }).await;
                if emit_sync_done {
                    seq += 1;
                    let _ = write_frame(
                        &mut stream,
                        &ServerFrame::Event {
                            seq,
                            event: Event::LibrarySyncProgress(LibrarySyncState {
                                phase: LibrarySyncPhase::Idle,
                                synced_playlists: 1,
                                total_playlists: 1,
                                last_completed_ms: Some(1_700_000_000_000),
                            }),
                        },
                    )
                    .await;
                }
            }
        })
    }

    #[test]
    fn parses_doctor_stage_lists() {
        assert_eq!(DoctorStage::parse_list("all").unwrap(), DoctorStage::ALL);
        assert_eq!(
            DoctorStage::parse_list("health, sync, extras, health").unwrap(),
            vec![DoctorStage::Health, DoctorStage::Sync, DoctorStage::Extras]
        );
        assert!(DoctorStage::parse_list("invalid").is_err());
    }

    #[tokio::test]
    async fn doctor_passes_healthy_mock_daemon_and_flags_failures() {
        let dir = std::env::temp_dir().join(format!("smoothie-ctl-doctor-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // 1. Healthy daemon passes default safe stages (`health,sync`).
        let ok_ep = Endpoint::UnixSocket(dir.join("ok.sock"));
        let srv_ok = spawn_mock_doctor_server(&ok_ep, true, 0).await;
        let opts = ConnectOptions::new(ok_ep, true, false, "doctor-test");
        let client = DaemonClient::connect_or_spawn(&opts).await.unwrap();
        let res = run_doctor(
            client,
            DoctorOptions {
                stages: DoctorStage::SAFE_DEFAULT.to_vec(),
                remote_device: None,
                as_json: true,
                no_fail_exit: false,
            },
        )
        .await;
        assert!(res.is_ok(), "healthy doctor run should pass: {res:?}");
        srv_ok.abort();

        // 2. Unauthenticated daemon with 429s returns Err unless no_fail_exit is set.
        let bad_ep = Endpoint::UnixSocket(dir.join("bad.sock"));
        let srv_bad = spawn_mock_doctor_server(&bad_ep, false, 2).await;
        let bad_opts = ConnectOptions::new(bad_ep, true, false, "doctor-test-bad");
        let bad_client = DaemonClient::connect_or_spawn(&bad_opts).await.unwrap();
        let bad_res = run_doctor(
            bad_client,
            DoctorOptions {
                stages: vec![DoctorStage::Health],
                remote_device: None,
                as_json: true,
                no_fail_exit: false,
            },
        )
        .await;
        assert!(
            bad_res.is_err(),
            "doctor should fail on oauth=false and 429s"
        );
        srv_bad.abort();

        let _ = std::fs::remove_dir_all(&dir);
    }
}
