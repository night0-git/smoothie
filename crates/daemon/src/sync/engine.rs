//! Explicit Spotify Connect synchronization, transfer, and playback state machine.

use std::time::{Duration, Instant};

use smoothie_protocol::{
    ContextPlaybackPrefs, ContextUri, DeviceId, DeviceInfo, Event, MediaType, NoticeCode,
    NoticeLevel, Offset, PlaybackState, PlaybackStatus, PlaylistId, PositionAnchor, QueueLayer,
    QueueSummary, RepeatMode, SessionSnapshotSummary, SyncState, TrackSummary, TrackUri,
};
use tokio::sync::mpsc;

use crate::builder::{
    BuilderError, DIRECT_URI_PLAY_LIMIT, QueueBuilder, plan_naive_replace,
    track_matches_uri_or_relink, tracks_match_isrc, tracks_match_relink,
};
use crate::net::{NetClient, NetError, PriorityLane};
use crate::playback::{BackendEvent, BackendQueueSource, PlaybackBackend, RecoverySignal};
use crate::store::{ContextResumeWrite, NewSessionSnapshot, PersistedQueueItem};
use crate::sync::state::{
    SyncConfig, SyncError, is_synthetic_webapi_context, now_epoch_ms, project_anchor_ms,
};

/// Expiry warning threshold in days for time-limited Soloist builds.
const SOLOIST_EXPIRY_WARNING_DAYS: i32 = 14;

/// Grace window in which a delayed `TrackChanged` from a clean `next`/`prev` skip
/// is reconciled without flushing queue edits made after the skip was sent.
const CLEAN_SKIP_GRACE: Duration = Duration::from_secs(3);

/// Bounded timeout waiting for Soloist to confirm restored volume and pause state
/// after draining external queue entries.
const RESTORE_SETTLE_TIMEOUT: Duration = Duration::from_secs(2);

/// Deferred local per-context preferences queued by `play_context` until Soloist confirms both
/// the target context and a ready (`Playing` / `Paused`) playback status.
struct PendingContextPrefs {
    context_uri: ContextUri,
    prefs: ContextPlaybackPrefs,
    context_confirmed: bool,
    status_confirmed: bool,
}

/// Deterministic Connect sync engine coordinating `PlaybackBackend`, `NetClient`, and `QueueBuilder`.
pub struct SyncEngine<B, N> {
    backend: B,
    net: N,
    cfg: SyncConfig,
    sync_state: SyncState,
    playback: PlaybackState,
    queue: QueueBuilder,
    last_transfer_at: Option<Instant>,
    claiming_started_at: Option<Instant>,
    scratch_playlist_id: Option<PlaylistId>,
    expiry_warning_emitted: bool,
    backend_logged_in: bool,
    /// True when `loop_manual_only` temporarily turned shuffle off so shuffle is restored once
    /// manual looping exits and any remaining manual tracks finish draining.
    restore_shuffle_after_loop_manual: bool,
    /// Saved shuffle/repeat preferences queued by `play_context` for local playback so they are
    /// applied via Soloist WS after the new context finishes loading rather than racing `PUT /play`.
    pending_context_prefs: Option<PendingContextPrefs>,
    /// Deadline until which an incoming `TrackChanged` is treated as the delayed result of a
    /// clean local `next`/`prev` skip rather than a boundary flush trigger.
    pending_clean_skip_until: Option<Instant>,
    event_tx: mpsc::UnboundedSender<Event>,
}

impl<B, N> SyncEngine<B, N>
where
    B: PlaybackBackend,
    N: NetClient,
{
    /// Creates a new `SyncEngine` emitting outbound `smoothie_protocol::Event` notifications onto `event_tx`.
    pub fn new(
        backend: B,
        net: N,
        cfg: SyncConfig,
        scratch_playlist_id: Option<PlaylistId>,
        event_tx: mpsc::UnboundedSender<Event>,
    ) -> Self {
        Self {
            backend,
            net,
            cfg,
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
            queue: QueueBuilder::new(),
            last_transfer_at: None,
            claiming_started_at: None,
            scratch_playlist_id,
            expiry_warning_emitted: false,
            backend_logged_in: false,
            restore_shuffle_after_loop_manual: false,
            pending_context_prefs: None,
            pending_clean_skip_until: None,
            event_tx,
        }
    }

    /// Returns the current deterministic sync FSM state.
    pub fn sync_state(&self) -> SyncState {
        self.sync_state
    }

    /// Returns the latest playback state model.
    pub fn playback_state(&self) -> &PlaybackState {
        &self.playback
    }

    /// Borrows the local layered queue engine immutably.
    pub fn queue(&self) -> &QueueBuilder {
        &self.queue
    }

    /// Borrows the local layered queue engine mutably.
    pub fn queue_mut(&mut self) -> &mut QueueBuilder {
        &mut self.queue
    }

    /// Returns the cached reusable scratch playlist ID, if one has been created.
    pub fn scratch_playlist_id(&self) -> Option<&PlaylistId> {
        self.scratch_playlist_id.as_ref()
    }

    /// Borrows the underlying playback backend.
    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// Borrows the underlying Web API client.
    pub fn net(&self) -> &N {
        &self.net
    }

    /// Projects the current track playback position forward to `now_epoch_ms()`.
    pub fn projected_position_ms(&self) -> u64 {
        let raw = self
            .playback
            .position
            .map(|a| project_anchor_ms(a, now_epoch_ms()))
            .unwrap_or(0);
        match self
            .playback
            .item
            .as_ref()
            .map(|t| t.duration_ms)
            .filter(|&d| d > 0)
        {
            Some(dur) => raw.min(dur),
            None => raw,
        }
    }

    /// Captures a `NewSessionSnapshot` representing the active session for SQLite persistence.
    pub fn capture_session_snapshot(
        &self,
        label: String,
        device_name: Option<String>,
    ) -> Option<NewSessionSnapshot> {
        let track = self.playback.item.clone()?;
        let mut queue_items = Vec::new();
        for tr in self.queue.external_queue() {
            queue_items.push(PersistedQueueItem {
                layer: QueueLayer::ExternalQueue,
                uri: tr.uri.clone(),
            });
        }
        for tr in self.queue.manual_queue() {
            queue_items.push(PersistedQueueItem {
                layer: QueueLayer::Manual,
                uri: tr.uri.clone(),
            });
        }
        for tr in self.queue.context_queue() {
            queue_items.push(PersistedQueueItem {
                layer: QueueLayer::Context,
                uri: tr.uri.clone(),
            });
        }
        Some(NewSessionSnapshot {
            label,
            device_name,
            context_uri: self.playback.context_uri.clone(),
            track,
            position_ms: self.projected_position_ms(),
            queue: queue_items,
            shuffle: self.playback.shuffle,
            repeat: self.playback.repeat,
            loop_manual_only: self.queue.loop_manual_only(),
            saved_at_ms: now_epoch_ms(),
        })
    }

    /// Captures durable per-context resume state (shuffle, repeat, last track, position,
    /// and upcoming queue) whenever local playback is attached to a non-synthetic `ContextUri`.
    ///
    /// Skipped when `SyncState != LocalActive` so merely observing a remote Connect device never
    /// overwrites locally saved per-context preferences or resume checkpoints on shutdown.
    pub fn capture_context_resume_state(&self) -> Option<(ContextUri, ContextResumeWrite)> {
        if self.sync_state != SyncState::LocalActive {
            return None;
        }
        let ctx = self.playback.context_uri.clone()?;
        if is_synthetic_webapi_context(Some(&ctx)) {
            return None;
        }
        let mut queue_items = Vec::new();
        for tr in self.queue.manual_queue() {
            queue_items.push(PersistedQueueItem {
                layer: QueueLayer::Manual,
                uri: tr.uri.clone(),
            });
        }
        for tr in self.queue.context_queue() {
            queue_items.push(PersistedQueueItem {
                layer: QueueLayer::Context,
                uri: tr.uri.clone(),
            });
        }
        Some((
            ctx,
            ContextResumeWrite {
                shuffle: self.playback.shuffle,
                repeat: self.playback.repeat,
                last_track_uri: self.playback.item.as_ref().map(|t| t.uri.clone()),
                last_position_ms: self.projected_position_ms(),
                queue: queue_items,
                loop_manual_only: self.queue.loop_manual_only(),
            },
        ))
    }

    /// Processes an asynchronous event pushed by `PlaybackBackend`.
    pub async fn on_backend_event(&mut self, event: BackendEvent) {
        match event {
            BackendEvent::Ready {
                device_id,
                expires_in_days,
            } => {
                if self.playback.is_local_active
                    && let Some(id) = device_id
                {
                    self.playback.active_device = Some(self.local_active_device_info(id));
                }
                if let Some(days) = expires_in_days
                    && days <= SOLOIST_EXPIRY_WARNING_DAYS
                    && !self.expiry_warning_emitted
                {
                    self.expiry_warning_emitted = true;
                    self.emit_always(Event::Notice {
                        level: NoticeLevel::Warning,
                        code: NoticeCode::SoloistExpiringSoon,
                        message: format!("Soloist build expires in {days} days"),
                        retry_after_secs: None,
                    });
                }
            }
            BackendEvent::AuthState {
                logged_in,
                is_active,
            } => {
                let session_dropped = self.backend_logged_in && !logged_in;
                let unpaired = !logged_in && !self.backend.has_saved_credentials();
                self.backend_logged_in = logged_in || is_active;
                tracing::debug!(
                    target: "daemon::sync",
                    logged_in,
                    is_active,
                    session_dropped,
                    unpaired,
                    registered = self.backend.is_registered(),
                    "auth_state updated"
                );
                if session_dropped || unpaired {
                    self.emit_always(Event::Notice {
                        level: NoticeLevel::Warning,
                        code: NoticeCode::AuthRequired,
                        message: "Soloist backend is not paired or logged in".to_owned(),
                        retry_after_secs: None,
                    });
                }
                if is_active {
                    self.apply_local_active_confirmed();
                    if self.maybe_apply_pending_context_prefs().await {
                        self.emit_playback_changed();
                    }
                }
            }
            BackendEvent::RegistrationChanged { registered } => {
                tracing::debug!(
                    target: "daemon::sync",
                    registered,
                    connected = self.backend.is_connected(),
                    sync_state = ?self.sync_state,
                    "backend registration state changed"
                );
                if !registered && !self.backend.is_connected() {
                    // Supervisor detached the local backend for a clean recovery restart.
                    self.detach_local_backend();
                }
            }
            BackendEvent::DeviceChanged { is_active } => {
                tracing::debug!(
                    target: "daemon::sync",
                    is_active,
                    sync_state = ?self.sync_state,
                    local_device_id = ?self.backend.device_id().map(|d| d.as_str().to_owned()),
                    "device_changed received"
                );
                if is_active {
                    self.apply_local_active_confirmed();
                    if self.maybe_apply_pending_context_prefs().await {
                        self.emit_playback_changed();
                    }
                } else {
                    self.apply_local_deactivated();
                }
            }
            BackendEvent::PlaybackState(snap) => {
                let has_remote_device = self
                    .playback
                    .active_device
                    .as_ref()
                    .is_some_and(|d| !d.is_local);

                let prev_shuffle = self.playback.shuffle;
                let prev_repeat = self.playback.repeat;
                self.playback.status = snap.status;
                self.playback.is_local_active = snap.is_active;
                self.playback.context_uri = snap.context_uri;
                self.playback.item = self.preserve_track_metadata(snap.item);
                self.playback.position = snap.position;
                // Soloist reports its own local mixer volume when inactive; only apply volume
                // from active local snapshots so inactive pushes never clobber remote volume.
                if snap.is_active {
                    self.playback.volume_pct = snap.volume_pct;
                }
                if snap.is_active
                    || (!has_remote_device && self.sync_state != SyncState::RemoteActive)
                {
                    if snap.is_active
                        && snap.shuffle
                        && !prev_shuffle
                        && self.queue.loop_manual_only()
                    {
                        // Yield to an external Connect client enabling shuffle instead of fighting
                        // it. Leave `manual_queue` intact rather than draining it until we decide
                        // whether external shuffle should clear queued manual tracks.
                        self.restore_shuffle_after_loop_manual = false;
                        if self.queue.clear_loop_manual_only() {
                            self.emit_queue_changed();
                        }
                    }
                    self.playback.shuffle = snap.shuffle;
                    self.playback.repeat = snap.repeat;
                }

                tracing::debug!(
                    target: "daemon::sync",
                    status = ?self.playback.status,
                    is_active = snap.is_active,
                    shuffle = self.playback.shuffle,
                    prev_shuffle,
                    repeat = ?self.playback.repeat,
                    prev_repeat = ?prev_repeat,
                    context = ?self.playback.context_uri.as_ref().map(|c| c.as_str()),
                    track = ?self.playback.item.as_ref().map(|t| t.uri.as_str()),
                    "playback_state applied"
                );

                if snap.is_active {
                    self.backend_logged_in = true;
                    let local_id = self.backend.device_id();
                    self.playback.active_device =
                        local_id.map(|id| self.local_active_device_info(id));
                    if self.sync_state != SyncState::TransferringOut {
                        self.set_sync_state(SyncState::LocalActive);
                    }
                    if let Some(pending) = self.pending_context_prefs.as_mut()
                        && self.playback.context_uri.as_ref() == Some(&pending.context_uri)
                    {
                        pending.context_confirmed = true;
                        pending.status_confirmed = matches!(
                            self.playback.status,
                            PlaybackStatus::Playing | PlaybackStatus::Paused
                        );
                    }
                    let _ = self.maybe_apply_pending_context_prefs().await;
                } else {
                    if self.playback.active_device_id() == self.backend.device_id().as_ref() {
                        self.playback.active_device = None;
                    }
                    if self.sync_state != SyncState::ClaimingLocal {
                        let next = if self.playback.item.is_some()
                            || self.playback.status != PlaybackStatus::Idle
                        {
                            SyncState::RemoteActive
                        } else {
                            self.playback.active_device = None;
                            SyncState::Detached
                        };
                        self.set_sync_state(next);
                    }
                }
                self.emit_playback_changed();
            }
            BackendEvent::PlaybackStatusChanged(status) => {
                // Never promote ClaimingLocal -> LocalActive on status alone; wait for is_active.
                let projected = self.projected_position_ms();
                self.playback.status = status;
                if self.playback.position.is_some() || status == PlaybackStatus::Playing {
                    self.playback.position = Some(self.anchor_now(projected));
                }
                if let Some(pending) = self.pending_context_prefs.as_mut() {
                    pending.status_confirmed =
                        matches!(status, PlaybackStatus::Playing | PlaybackStatus::Paused);
                }
                let _ = self.maybe_apply_pending_context_prefs().await;
                self.emit_playback_changed();
            }
            BackendEvent::TrackChanged(item) => {
                let item = self.preserve_track_metadata(item);
                let uri_changed =
                    self.playback.item.as_ref().map(|t| &t.uri) != item.as_ref().map(|t| &t.uri);
                tracing::debug!(
                    target: "daemon::sync",
                    uri = ?item.as_ref().map(|t| t.uri.as_str()),
                    sync_state = ?self.sync_state,
                    queue_dirty = self.queue.is_dirty(),
                    uri_changed,
                    "track_changed"
                );
                self.playback.item = item.clone();
                if uri_changed {
                    self.playback.position = item.as_ref().map(|_| self.anchor_now(0));
                }
                self.emit_playback_changed();

                if self.sync_state == SyncState::LocalActive
                    && let Some(track) = &item
                {
                    let from_clean_skip = uri_changed
                        && self
                            .pending_clean_skip_until
                            .take()
                            .is_some_and(|until| Instant::now() <= until);
                    if uri_changed && self.queue.is_dirty() && !from_clean_skip {
                        tracing::info!(
                            target: "daemon::sync",
                            uri = %track.uri,
                            "flushing dirty local queue at track boundary"
                        );
                        if let Err(err) = self.flush_dirty_queue_at_boundary(track).await {
                            tracing::warn!(
                                target: "daemon::sync",
                                uri = %track.uri,
                                error = %err,
                                "failed to flush dirty local queue at track boundary"
                            );
                        } else {
                            self.maybe_restore_shuffle_after_manual_drain().await;
                        }
                    } else if self.queue.reconcile_backend_track(track) {
                        self.emit_queue_changed();
                        self.maybe_restore_shuffle_after_manual_drain().await;
                    }
                }
            }
            BackendEvent::ContextChanged(context_uri) => {
                if let Some(pending) = self.pending_context_prefs.as_mut() {
                    if context_uri.as_ref() == Some(&pending.context_uri) {
                        pending.context_confirmed = true;
                    } else {
                        self.pending_context_prefs = None;
                    }
                }
                self.playback.context_uri = context_uri;
                let _ = self.maybe_apply_pending_context_prefs().await;
                self.emit_playback_changed();
            }
            BackendEvent::PositionSync(anchor) => {
                self.playback.position = Some(anchor);
                self.emit_always(Event::PositionCorrected(anchor));
            }
            BackendEvent::OptionsChanged { shuffle, repeat } => {
                let prev_shuffle = self.playback.shuffle;
                tracing::debug!(
                    target: "daemon::sync",
                    prev_shuffle,
                    shuffle,
                    prev_repeat = ?self.playback.repeat,
                    repeat = ?repeat,
                    "options_changed applied"
                );
                if shuffle && !prev_shuffle && self.queue.loop_manual_only() {
                    // Yield to an external Connect client enabling shuffle instead of fighting it.
                    // Leave `manual_queue` intact rather than draining it until we decide whether
                    // external shuffle should clear queued manual tracks.
                    self.restore_shuffle_after_loop_manual = false;
                    if self.queue.clear_loop_manual_only() {
                        self.emit_queue_changed();
                    }
                }
                self.playback.shuffle = shuffle;
                self.playback.repeat = repeat;
                self.emit_playback_changed();
            }
            BackendEvent::VolumeChanged(vol) => {
                if !self.playback.is_local_active {
                    tracing::debug!(
                        target: "daemon::sync",
                        volume = vol,
                        sync_state = ?self.sync_state,
                        "ignoring local volume_changed while local backend is inactive"
                    );
                    return;
                }
                self.playback.volume_pct = vol;
                if let Some(dev) = self.playback.active_device.as_mut() {
                    dev.volume_pct = Some(vol);
                }
                self.emit_playback_changed();
            }
            BackendEvent::QueueChanged(snap) => {
                if matches!(
                    self.sync_state,
                    SyncState::RemoteActive | SyncState::ClaimingLocal | SyncState::LocalActive
                ) && !self.queue.is_dirty()
                {
                    let (ext, ctx) = split_backend_queue(snap.upcoming);
                    // Preserve local layering and longer synthetic queues against Spotify's
                    // flattened ~20-track upcoming snapshot.
                    let preserve_local = match self.sync_state {
                        SyncState::LocalActive | SyncState::ClaimingLocal => {
                            self.queue.has_local_layering()
                                || (is_synthetic_webapi_context(self.playback.context_uri.as_ref())
                                    && self.queue.context_queue().len() > ctx.len())
                        }
                        SyncState::RemoteActive => {
                            self.queue.has_local_layering()
                                && self
                                    .queue
                                    .matches_flattened_remote(self.playback.item.as_ref(), &ctx)
                        }
                        _ => false,
                    };
                    let prev_rev = self.queue.summary().revision;
                    if preserve_local {
                        self.queue.sync_external_only(ext);
                    } else {
                        self.queue.sync_from_remote(
                            self.playback.context_uri.clone(),
                            self.playback.item.clone(),
                            ext,
                            ctx,
                        );
                    }
                    if self.queue.summary().revision != prev_rev {
                        self.emit_queue_changed();
                    }
                }
            }
            BackendEvent::CommandFailed { command, message } => {
                tracing::warn!(
                    target: "daemon::sync",
                    command = %command,
                    message = %message,
                    sync_state = ?self.sync_state,
                    "backend command failed"
                );
                if self.sync_state == SyncState::ClaimingLocal
                    && (command == "activate" || command == "unknown")
                {
                    let has_remote = self
                        .playback
                        .active_device
                        .as_ref()
                        .is_some_and(|d| !d.is_local)
                        || self.playback.item.is_some()
                        || !matches!(self.playback.status, PlaybackStatus::Idle);
                    self.set_sync_state(if has_remote {
                        SyncState::RemoteActive
                    } else {
                        SyncState::Detached
                    });
                }
                self.emit_always(Event::Notice {
                    level: NoticeLevel::Warning,
                    code: NoticeCode::TransferRejected,
                    message: format!("backend command `{command}` failed: {message}"),
                    retry_after_secs: None,
                });
            }
            BackendEvent::Expired => {
                tracing::error!(
                    target: "daemon::sync",
                    "Soloist build expired; detaching local backend"
                );
                self.detach_local_backend();
                self.emit_always(Event::Notice {
                    level: NoticeLevel::Error,
                    code: NoticeCode::SoloistExpired,
                    message: "Soloist build has expired and must be updated".to_owned(),
                    retry_after_secs: None,
                });
            }
            BackendEvent::Disconnected { reason } => {
                tracing::warn!(
                    target: "daemon::sync",
                    reason = %reason,
                    "local playback backend disconnected; detaching"
                );
                self.detach_local_backend();
                self.emit_always(Event::Notice {
                    level: NoticeLevel::Warning,
                    code: NoticeCode::TransferRejected,
                    message: format!("local playback backend disconnected: {reason}"),
                    retry_after_secs: None,
                });
            }
        }
    }

    /// Claims active Spotify Connect playback onto the local backend.
    ///
    /// - Standard contexts use local WS `activate` (`0` HTTP calls).
    /// - Synthetic `spotify:webapi:...` contexts bypass both WS `activate` and
    ///   `PUT /me/player`, calling `PUT /me/player/play` directly with owned queue tracks
    ///   or Soloist's mirrored `get_queue(0)` context window.
    pub async fn claim_local(&mut self) -> Result<(), SyncError> {
        self.expire_stale_claim();
        if self.sync_state == SyncState::LocalActive {
            return Ok(());
        }
        if !self.backend.is_connected()
            || (!self.backend_logged_in && !self.backend.is_registered())
        {
            return Err(SyncError::LocalDeviceUnavailable);
        }
        self.ensure_transfer_allowed()?;

        let prev_state = self.sync_state;
        // Spotify Web API `GET /me/player` returns `context: null` for `spotify:webapi:...`
        // queues, so a track playing with no context URI must also bypass WS `activate`.
        let use_direct_uris_claim = is_synthetic_webapi_context(self.playback.context_uri.as_ref())
            || (self.playback.context_uri.is_none() && self.playback.item.is_some());
        tracing::info!(
            target: "daemon::sync",
            from = ?prev_state,
            direct_uris_claim = use_direct_uris_claim,
            context = ?self.playback.context_uri.as_ref().map(|c| c.as_str()),
            "claiming local playback"
        );
        self.set_sync_state(SyncState::ClaimingLocal);
        self.pending_clean_skip_until = None;

        let result = if use_direct_uris_claim {
            self.claim_synthetic_webapi_context().await
        } else {
            self.backend.activate().await.map_err(SyncError::from)
        };

        if let Err(err) = result {
            tracing::warn!(
                target: "daemon::sync",
                error = %err,
                restoring = ?prev_state,
                "claim_local failed"
            );
            self.set_sync_state(prev_state);
            return Err(err);
        }
        self.last_transfer_at = Some(Instant::now());
        Ok(())
    }

    /// Transfers active playback to an external Connect `device_id`.
    ///
    /// When `handoff_queue` is true and local queue edits exist, materializes up to
    /// `DIRECT_URI_PLAY_LIMIT` tracks in a single `PUT /me/player/play` call, falling back
    /// to a single reusable private scratch playlist only for oversized queues.
    pub async fn transfer_to(
        &mut self,
        target_device_id: &DeviceId,
        handoff_queue: bool,
    ) -> Result<Option<PlaylistId>, SyncError> {
        self.expire_stale_claim();
        if self.backend.device_id().as_ref() == Some(target_device_id) {
            self.claim_local().await?;
            return Ok(self.scratch_playlist_id.clone());
        }
        self.ensure_transfer_allowed()?;

        let prev_state = self.sync_state;
        let was_playing = self.playback.status == PlaybackStatus::Playing;
        let position_ms = self.projected_position_ms();

        self.set_sync_state(SyncState::TransferringOut);
        self.restore_shuffle_after_loop_manual = false;
        self.pending_context_prefs = None;
        self.pending_clean_skip_until = None;

        let has_custom_queue = handoff_queue
            && (self.queue.is_dirty()
                || !self.queue.manual_queue().is_empty()
                || self.queue.loop_manual_only());

        tracing::info!(
            target: "daemon::sync",
            target_device = %target_device_id,
            handoff_queue,
            has_custom_queue,
            was_playing,
            position_ms,
            "transferring playback out"
        );

        let mut player_device_not_found = false;
        let outcome: Result<(), SyncError> = async {
            if !has_custom_queue {
                if let Err(err) = self
                    .net
                    .transfer_playback(target_device_id, was_playing)
                    .await
                {
                    player_device_not_found = is_device_not_found(&err);
                    return Err(err.into());
                }
                return Ok(());
            }

            let tracks = self.queue.materialized_tracks(usize::MAX, true);
            if tracks.is_empty() {
                if let Err(err) = self
                    .net
                    .transfer_playback(target_device_id, was_playing)
                    .await
                {
                    player_device_not_found = is_device_not_found(&err);
                    return Err(err.into());
                }
                return Ok(());
            }

            let uris: Vec<TrackUri> = tracks.iter().map(|t| t.uri.clone()).collect();
            if uris.len() <= DIRECT_URI_PLAY_LIMIT {
                if let Err(err) = self
                    .net
                    .play_uris(Some(target_device_id), &uris, 0, position_ms)
                    .await
                {
                    player_device_not_found = is_device_not_found(&err);
                    return Err(err.into());
                }
            } else {
                let scratch_id = self.ensure_scratch_playlist().await?;
                let plan = plan_naive_replace(&uris);
                self.net
                    .apply_playlist_write_plan(&scratch_id, None, &plan)
                    .await?;

                let anchor_offset = self
                    .playback
                    .item
                    .as_ref()
                    .and_then(|cur| {
                        tracks
                            .iter()
                            .position(|t| tracks_match_relink(t, cur) || tracks_match_isrc(t, cur))
                    })
                    .unwrap_or(0);
                let ctx_uri = ContextUri::from(format!("spotify:playlist:{}", scratch_id.as_str()));
                let anchor_off = tracks
                    .get(anchor_offset)
                    .map(|t| {
                        Offset::Uri(t.linked_from_uri.clone().unwrap_or_else(|| t.uri.clone()))
                    })
                    .unwrap_or(Offset::Position(anchor_offset));
                if let Err(err) = self
                    .net
                    .play_context(
                        Some(target_device_id),
                        &ctx_uri,
                        Some(&anchor_off),
                        position_ms,
                    )
                    .await
                {
                    player_device_not_found = is_device_not_found(&err);
                    return Err(err.into());
                }
            }

            if !was_playing && let Err(err) = self.net.pause(Some(target_device_id)).await {
                player_device_not_found = is_device_not_found(&err);
                return Err(err.into());
            }
            self.queue.mark_clean();
            Ok(())
        }
        .await;

        match outcome {
            Ok(()) => {
                self.last_transfer_at = Some(Instant::now());
                self.playback.is_local_active = false;
                if self.playback.active_device_id() != Some(target_device_id) {
                    self.playback.active_device = Some(DeviceInfo {
                        id: target_device_id.clone(),
                        name: String::new(),
                        device_type: String::new(),
                        is_active: true,
                        is_local: false,
                        is_restricted: false,
                        volume_pct: None,
                        supports_volume: None,
                    });
                }
                self.set_sync_state(SyncState::RemoteActive);
                self.emit_playback_changed();
                Ok(self.scratch_playlist_id.clone())
            }
            Err(err) => {
                tracing::warn!(
                    target: "daemon::sync",
                    target_device = %target_device_id,
                    error = %err,
                    restoring = ?prev_state,
                    "transfer_to failed"
                );
                if player_device_not_found {
                    if prev_state == SyncState::LocalActive
                        && self.playback.active_device_id() == self.backend.device_id().as_ref()
                    {
                        self.set_sync_state(prev_state);
                    } else {
                        self.handle_device_not_found(Some(target_device_id)).await;
                    }
                } else {
                    self.set_sync_state(prev_state);
                }
                Err(err)
            }
        }
    }

    /// Performs a bounded Web API reconciliation against `GET /me/player` and updates local state.
    pub async fn reconcile_now(&mut self) -> Result<(), SyncError> {
        let prev_state = self.sync_state;
        self.pending_clean_skip_until = None;
        self.set_sync_state(SyncState::Reconciling);

        let remote = match self.net.get_playback_state(PriorityLane::Reconcile).await {
            Ok(state) => state,
            Err(err) => {
                self.set_sync_state(prev_state);
                return Err(err.into());
            }
        };

        self.apply_reconciled_playback(remote);
        Ok(())
    }

    /// Applies an asynchronous startup `GET /me/player` snapshot when the engine is `Detached`
    /// or holding an unattributed `RemoteActive` snapshot (no `active_device` yet), preventing
    /// late HTTP replies from overwriting live local playback or already-attributed remote state.
    pub fn hydrate_if_detached(&mut self, remote: Option<crate::net::RemotePlayback>) {
        let can_hydrate = self.sync_state == SyncState::Detached
            || (self.sync_state == SyncState::RemoteActive
                && self.playback.active_device.is_none());
        if can_hydrate && remote.is_some() {
            self.apply_reconciled_playback(remote);
        }
    }

    fn apply_reconciled_playback(&mut self, remote: Option<crate::net::RemotePlayback>) {
        match remote {
            None => {
                self.playback.status = PlaybackStatus::Idle;
                self.playback.is_local_active = false;
                self.playback.active_device = None;
                self.set_sync_state(SyncState::Detached);
            }
            Some(r) => {
                let local_id = self.backend.device_id();
                let is_local = self.backend.is_connected()
                    && r.device
                        .as_ref()
                        .is_some_and(|d| local_id.as_ref() == Some(&d.id));
                self.playback.status = if r.is_playing {
                    PlaybackStatus::Playing
                } else {
                    PlaybackStatus::Paused
                };
                self.playback.is_local_active = is_local;
                // `GET /me/player` reports `context: null` for `spotify:webapi:...` sessions;
                // preserve the synthetic context pushed by Soloist when reconciling the same item.
                let keep_synthetic_ctx = r.context_uri.is_none()
                    && is_synthetic_webapi_context(self.playback.context_uri.as_ref())
                    && self.playback.item.as_ref().map(|t| &t.uri)
                        == r.item.as_ref().map(|t| &t.uri);
                if !keep_synthetic_ctx {
                    self.playback.context_uri = r.context_uri;
                }
                self.playback.item = r.item;
                // Spotify Web API `timestamp` reflects when playback state last changed, while
                // `progress_ms` is already current at fetch time; anchor to `now_epoch_ms()`.
                self.playback.position = Some(PositionAnchor {
                    position_ms: r.progress_ms,
                    timestamp_ms: now_epoch_ms(),
                    speed: if r.is_playing { 1.0 } else { 0.0 },
                });
                self.playback.shuffle = r.shuffle;
                self.playback.repeat = r.repeat;
                if let Some(vol) = r.device.as_ref().and_then(|d| d.volume_pct) {
                    self.playback.volume_pct = vol;
                }
                self.playback.active_device = r.device.map(|mut dev| {
                    dev.is_local = is_local;
                    dev.is_active = true;
                    dev
                });
                self.set_sync_state(if is_local {
                    SyncState::LocalActive
                } else {
                    SyncState::RemoteActive
                });
            }
        }

        self.emit_playback_changed();
    }

    /// Starts playback of explicit `tracks` at `offset` and `position_ms`, syncing `QueueBuilder`.
    pub async fn play_tracks(
        &mut self,
        tracks: Vec<TrackSummary>,
        offset: usize,
        position_ms: u64,
    ) -> Result<(), SyncError> {
        if tracks.is_empty() {
            return Err(SyncError::InvalidArgument(
                "play_tracks requires at least one track".to_owned(),
            ));
        }
        let clamped_offset = offset.min(tracks.len() - 1);
        let uris: Vec<TrackUri> = tracks.iter().map(|t| t.uri.clone()).collect();
        let target_dev = self.preferred_playback_device_id();
        self.pending_context_prefs = None;
        self.pending_clean_skip_until = None;

        let win_start = if clamped_offset >= DIRECT_URI_PLAY_LIMIT {
            clamped_offset
        } else {
            0
        };
        let win_end = (win_start + DIRECT_URI_PLAY_LIMIT).min(uris.len());
        let send_offset = clamped_offset - win_start;
        let send_uris = &uris[win_start..win_end];

        if let Err(err) = self
            .net
            .play_uris(target_dev.as_ref(), send_uris, send_offset, position_ms)
            .await
        {
            if is_device_not_found(&err) {
                self.handle_device_not_found(target_dev.as_ref()).await;
                if let Some(local_id) = self.fallback_local_device_id(target_dev.as_ref()) {
                    if let Err(retry_err) = self
                        .net
                        .play_uris(Some(&local_id), send_uris, send_offset, position_ms)
                        .await
                    {
                        if is_device_not_found(&retry_err) {
                            self.handle_device_not_found(Some(&local_id)).await;
                        }
                        return Err(retry_err.into());
                    }
                } else {
                    return Err(err.into());
                }
            } else {
                return Err(err.into());
            }
        }

        let should_restore_shuffle =
            std::mem::replace(&mut self.restore_shuffle_after_loop_manual, false);
        let current = tracks[clamped_offset].clone();
        let upcoming = tracks[clamped_offset + 1..].to_vec();
        self.queue
            .load_context(None, Some(current.clone()), upcoming);
        self.playback.item = Some(current);
        self.playback.context_uri = None;
        self.playback.status = PlaybackStatus::Playing;
        self.playback.position = Some(self.anchor_now(position_ms));
        self.emit_playback_changed();
        self.emit_queue_changed();
        if should_restore_shuffle && !self.playback.shuffle {
            let _ = self.set_shuffle(true).await;
        }
        Ok(())
    }

    /// Starts context playback (playlist/album/artist) and optionally applies saved
    /// per-context shuffle/repeat preferences.
    pub async fn play_context(
        &mut self,
        context_uri: ContextUri,
        offset: Option<Offset>,
        position_ms: u64,
        saved_prefs: Option<ContextPlaybackPrefs>,
        context_tracks: Option<Vec<TrackSummary>>,
    ) -> Result<(), SyncError> {
        let target_dev = self.preferred_playback_device_id();
        self.pending_context_prefs = None;
        self.pending_clean_skip_until = None;
        // Spotify evaluates `offset.position` against its filtered playable context, which drifts
        // when hidden, unplayable, or skipped items precede the requested index. Resolve in-bounds
        // positions to the track's URI so playback lands on the requested item, leaving
        // out-of-bounds positions untouched.
        let wire_offset = match (&offset, context_tracks.as_deref()) {
            (Some(Offset::Position(pos)), Some(tracks)) => tracks
                .get(*pos)
                .map(|t| Offset::Uri(t.linked_from_uri.clone().unwrap_or_else(|| t.uri.clone())))
                .or_else(|| offset.clone()),
            _ => offset.clone(),
        };
        let mut effective_target = target_dev.clone();
        if let Err(err) = self
            .net
            .play_context(
                target_dev.as_ref(),
                &context_uri,
                wire_offset.as_ref(),
                position_ms,
            )
            .await
        {
            if is_device_not_found(&err) {
                self.handle_device_not_found(target_dev.as_ref()).await;
                if let Some(local_id) = self.fallback_local_device_id(target_dev.as_ref()) {
                    match self
                        .net
                        .play_context(
                            Some(&local_id),
                            &context_uri,
                            wire_offset.as_ref(),
                            position_ms,
                        )
                        .await
                    {
                        Ok(()) => {
                            effective_target = Some(local_id);
                        }
                        Err(retry_err) => {
                            if is_device_not_found(&retry_err) {
                                self.handle_device_not_found(Some(&local_id)).await;
                            }
                            return Err(retry_err.into());
                        }
                    }
                } else {
                    return Err(err.into());
                }
            } else {
                return Err(err.into());
            }
        }

        let should_restore_shuffle =
            std::mem::replace(&mut self.restore_shuffle_after_loop_manual, false);
        if let Some(tracks) = context_tracks
            && !tracks.is_empty()
        {
            let idx = match &offset {
                Some(Offset::Uri(uri)) => tracks
                    .iter()
                    .position(|t| track_matches_uri_or_relink(t, uri))
                    .unwrap_or(0),
                Some(Offset::Position(pos)) => *pos,
                None => 0,
            }
            .min(tracks.len() - 1);
            let current = tracks[idx].clone();
            let upcoming = tracks[idx + 1..].to_vec();
            self.queue
                .load_context(Some(context_uri.clone()), Some(current.clone()), upcoming);
            self.playback.item = Some(current);
            self.emit_queue_changed();
        } else {
            self.queue
                .load_context(Some(context_uri.clone()), None, Vec::new());
            self.playback.item = None;
            self.emit_queue_changed();
        }

        self.playback.context_uri = Some(context_uri.clone());
        self.playback.status = PlaybackStatus::Playing;
        self.playback.position = Some(self.anchor_now(position_ms));

        let effective_prefs = saved_prefs.or_else(|| {
            (should_restore_shuffle && !self.playback.shuffle).then_some(ContextPlaybackPrefs {
                shuffle: true,
                repeat: self.playback.repeat,
                last_track_uri: None,
                last_position_ms: 0,
                has_saved_queue: false,
            })
        });
        if let Some(prefs) = effective_prefs {
            let targets_local = self.backend.is_connected()
                && effective_target.is_some()
                && effective_target == self.backend.device_id();
            if targets_local {
                // Defer shuffle/repeat until Soloist confirms the new context and ready playback
                // status so context initialization never overwrites an early toggle.
                self.pending_context_prefs = Some(PendingContextPrefs {
                    context_uri,
                    prefs,
                    context_confirmed: false,
                    status_confirmed: false,
                });
            } else {
                let _ = self.set_shuffle(prefs.shuffle).await;
                let _ = self.set_repeat(prefs.repeat).await;
            }
        }
        self.emit_playback_changed();
        Ok(())
    }

    /// Pauses active playback (local WS when `LocalActive`, Web API when remote).
    pub async fn pause(&mut self) -> Result<(), SyncError> {
        self.expire_stale_claim();
        match self.resolve_transport_route()? {
            TransportRoute::Local => self.backend.pause().await?,
            TransportRoute::Remote(target) => {
                if let Err(err) = self.net.pause(target.as_ref()).await {
                    if is_device_not_found(&err) {
                        self.handle_device_not_found(target.as_ref()).await;
                    } else if is_restriction_violated(&err) {
                        let _ = self.reconcile_now().await;
                    }
                    return Err(err.into());
                }
                if self.sync_state == SyncState::RemoteActive && self.playback.item.is_some() {
                    let projected = self.projected_position_ms();
                    self.playback.status = PlaybackStatus::Paused;
                    self.playback.position = Some(self.anchor_now(projected));
                    self.emit_playback_changed();
                }
            }
        }
        Ok(())
    }

    /// Resumes active playback (local WS when `LocalActive`, Web API when remote).
    pub async fn resume(&mut self) -> Result<(), SyncError> {
        self.expire_stale_claim();
        match self.resolve_transport_route()? {
            TransportRoute::Local => self.backend.resume().await?,
            TransportRoute::Remote(target) => {
                if let Err(err) = self.net.resume(target.as_ref()).await {
                    if is_device_not_found(&err) {
                        self.handle_device_not_found(target.as_ref()).await;
                    } else if is_restriction_violated(&err) {
                        let _ = self.reconcile_now().await;
                    }
                    return Err(err.into());
                }
                if self.sync_state == SyncState::RemoteActive && self.playback.item.is_some() {
                    let projected = self.projected_position_ms();
                    self.playback.status = PlaybackStatus::Playing;
                    self.playback.position = Some(self.anchor_now(projected));
                    self.emit_playback_changed();
                }
            }
        }
        Ok(())
    }

    /// Toggles between playing and paused.
    pub async fn toggle_play(&mut self) -> Result<(), SyncError> {
        if self.playback.status == PlaybackStatus::Playing {
            self.pause().await
        } else {
            self.resume().await
        }
    }

    /// Skips to the next track, flushing pending local queue edits immediately if dirty.
    pub async fn next(&mut self) -> Result<(), SyncError> {
        self.expire_stale_claim();
        match self.resolve_transport_route()? {
            TransportRoute::Local => {
                // When server-side external queue entries remain ahead of local layers, delegate
                // directly to `skip_next` so Spotify pops `source: "queue"` without double-playing.
                if self.queue.is_dirty() && self.queue.external_queue().is_empty() {
                    let prev_queue = self.queue.clone();
                    if self.queue.advance_next().is_some() {
                        self.pending_clean_skip_until = None;
                        if let Err(err) = self.flush_local_queue(0).await {
                            self.queue = prev_queue;
                            return Err(err);
                        }
                        self.emit_queue_changed();
                        self.maybe_restore_shuffle_after_manual_drain().await;
                        return Ok(());
                    }
                }
                let was_clean = !self.queue.is_dirty();
                self.backend.skip_next().await?;
                if was_clean {
                    self.pending_clean_skip_until = Some(Instant::now() + CLEAN_SKIP_GRACE);
                }
            }
            TransportRoute::Remote(target) => {
                if let Err(err) = self.net.next_track(target.as_ref()).await {
                    if is_device_not_found(&err) {
                        self.handle_device_not_found(target.as_ref()).await;
                    }
                    return Err(err.into());
                }
            }
        }
        Ok(())
    }

    /// Steps to the previous track.
    pub async fn prev(&mut self) -> Result<(), SyncError> {
        self.expire_stale_claim();
        match self.resolve_transport_route()? {
            TransportRoute::Local => {
                if self.queue.is_dirty() {
                    let prev_queue = self.queue.clone();
                    if self.queue.step_prev().is_some() {
                        self.pending_clean_skip_until = None;
                        if let Err(err) = self.flush_local_queue(0).await {
                            self.queue = prev_queue;
                            return Err(err);
                        }
                        self.emit_queue_changed();
                        self.maybe_restore_shuffle_after_manual_drain().await;
                        return Ok(());
                    }
                }
                let was_clean = !self.queue.is_dirty();
                self.backend.skip_prev().await?;
                if was_clean {
                    self.pending_clean_skip_until = Some(Instant::now() + CLEAN_SKIP_GRACE);
                }
            }
            TransportRoute::Remote(target) => {
                if let Err(err) = self.net.prev_track(target.as_ref()).await {
                    if is_device_not_found(&err) {
                        self.handle_device_not_found(target.as_ref()).await;
                    }
                    return Err(err.into());
                }
            }
        }
        Ok(())
    }

    /// Seeks to `position_ms`.
    pub async fn seek(&mut self, position_ms: u64) -> Result<(), SyncError> {
        self.expire_stale_claim();
        match self.resolve_transport_route()? {
            TransportRoute::Local => self.backend.seek(position_ms).await?,
            TransportRoute::Remote(target) => {
                if let Err(err) = self.net.seek(target.as_ref(), position_ms).await {
                    if is_device_not_found(&err) {
                        self.handle_device_not_found(target.as_ref()).await;
                    }
                    return Err(err.into());
                }
            }
        }
        let anchor = self.anchor_now(position_ms);
        self.playback.position = Some(anchor);
        self.emit_always(Event::PositionCorrected(anchor));
        Ok(())
    }

    /// Sets volume percentage (`0..=100`).
    pub async fn set_volume(&mut self, pct: u8) -> Result<(), SyncError> {
        self.expire_stale_claim();
        let clamped = pct.min(100);
        match self.resolve_transport_route()? {
            TransportRoute::Local => self.backend.set_volume(clamped).await?,
            TransportRoute::Remote(target) => {
                if let Err(err) = self.net.set_volume(target.as_ref(), clamped).await {
                    if is_device_not_found(&err) {
                        self.handle_device_not_found(target.as_ref()).await;
                    }
                    return Err(err.into());
                }
                self.playback.volume_pct = clamped;
                if let Some(dev) = &mut self.playback.active_device {
                    dev.volume_pct = Some(clamped);
                }
                self.emit_playback_changed();
            }
        }
        Ok(())
    }

    /// Toggles shuffle mode.
    ///
    /// Rejected while `loop_manual_only` is active because Spotify shuffles across the repeated
    /// manual-loop URI list.
    pub async fn set_shuffle(&mut self, enabled: bool) -> Result<(), SyncError> {
        self.expire_stale_claim();
        self.ensure_not_transferring()?;
        if self.queue.loop_manual_only() {
            return Err(SyncError::InvalidArgument(
                "shuffle is locked while loop_manual_only is enabled".to_owned(),
            ));
        }
        self.restore_shuffle_after_loop_manual = false;
        self.apply_shuffle_transport(enabled).await
    }

    async fn apply_shuffle_transport(&mut self, enabled: bool) -> Result<(), SyncError> {
        self.expire_stale_claim();
        self.ensure_not_transferring()?;
        self.pending_context_prefs = None;
        if self.playback.shuffle == enabled {
            return Ok(());
        }
        let route = self.resolve_transport_route()?;
        tracing::debug!(
            target: "daemon::sync",
            enabled,
            prev_shuffle = self.playback.shuffle,
            route = ?route,
            "set_shuffle"
        );
        match route {
            TransportRoute::Local => self.backend.set_shuffle(enabled).await?,
            TransportRoute::Remote(target) => {
                if let Err(err) = self.net.set_shuffle(target.as_ref(), enabled).await {
                    if is_device_not_found(&err) {
                        self.handle_device_not_found(target.as_ref()).await;
                    }
                    return Err(err.into());
                }
            }
        }
        self.playback.shuffle = enabled;
        self.emit_playback_changed();
        Ok(())
    }

    /// Toggles `loop_manual_only`, temporarily turning shuffle off when entering manual loop and
    /// restoring it once manual looping exits and any remaining manual tracks finish draining.
    pub async fn set_loop_manual_only(&mut self, enabled: bool) -> Result<QueueSummary, SyncError> {
        if self.queue.loop_manual_only() == enabled {
            return Ok(self.queue.summary());
        }
        if enabled {
            self.disable_shuffle_for_loop_manual().await?;
        }
        let summary = self.queue.set_loop_manual_only(enabled);
        self.emit_queue_changed();
        if !enabled {
            self.maybe_restore_shuffle_after_manual_drain().await;
        }
        Ok(summary)
    }

    /// Undoes the last local queue edit and keeps shuffle synchronized if `loop_manual_only` flipped.
    pub async fn queue_undo(&mut self) -> Result<QueueSummary, BuilderError> {
        let prev_loop_manual = self.queue.loop_manual_only();
        let summary = self.queue.undo()?;
        self.emit_queue_changed();
        self.reconcile_loop_manual_shuffle(prev_loop_manual).await;
        Ok(summary)
    }

    /// Redoes the last undone local queue edit and keeps shuffle synchronized if `loop_manual_only` flipped.
    pub async fn queue_redo(&mut self) -> Result<QueueSummary, BuilderError> {
        let prev_loop_manual = self.queue.loop_manual_only();
        let summary = self.queue.redo()?;
        self.emit_queue_changed();
        self.reconcile_loop_manual_shuffle(prev_loop_manual).await;
        Ok(summary)
    }

    /// Resumes a hydrated session snapshot, materializing its layered queue and restoring
    /// shuffle/repeat state without allowing shuffle to scramble a `loop_manual_only` URI list.
    pub async fn resume_session_snapshot(
        &mut self,
        summary: SessionSnapshotSummary,
        manual_tracks: Vec<TrackSummary>,
        context_tracks: Vec<TrackSummary>,
    ) -> Result<(), SyncError> {
        let mut materialize_builder = QueueBuilder::new();
        materialize_builder.restore_checkpoint(
            summary.context_uri.clone(),
            Some(summary.track.clone()),
            manual_tracks.clone(),
            context_tracks.clone(),
            None,
            summary.loop_manual_only,
        );
        let play_list = materialize_builder.materialized_tracks(DIRECT_URI_PLAY_LIMIT, false);

        if summary.loop_manual_only {
            let _ = self.disable_shuffle_for_loop_manual().await;
        }
        // Clear any prior pending restore before `play_tracks` so it does not re-enable shuffle
        // on top of a resumed `loop_manual_only` session.
        self.restore_shuffle_after_loop_manual = false;

        self.play_tracks(play_list, 0, summary.position_ms).await?;

        let _ = self.queue.restore_checkpoint(
            summary.context_uri,
            Some(summary.track),
            manual_tracks,
            context_tracks,
            None,
            summary.loop_manual_only,
        );
        self.emit_queue_changed();

        if summary.loop_manual_only {
            self.restore_shuffle_after_loop_manual = summary.shuffle;
        } else {
            let _ = self.set_shuffle(summary.shuffle).await;
        }
        let _ = self.set_repeat(summary.repeat).await;
        Ok(())
    }

    async fn reconcile_loop_manual_shuffle(&mut self, prev_loop_manual: bool) {
        let now_loop_manual = self.queue.loop_manual_only();
        if now_loop_manual == prev_loop_manual {
            return;
        }
        if now_loop_manual {
            let _ = self.disable_shuffle_for_loop_manual().await;
        } else {
            self.maybe_restore_shuffle_after_manual_drain().await;
        }
    }

    async fn disable_shuffle_for_loop_manual(&mut self) -> Result<(), SyncError> {
        if !self.playback.shuffle {
            return Ok(());
        }
        self.apply_shuffle_transport(false).await?;
        self.restore_shuffle_after_loop_manual = true;
        Ok(())
    }

    async fn maybe_restore_shuffle_after_manual_drain(&mut self) {
        if !self.restore_shuffle_after_loop_manual
            || self.queue.loop_manual_only()
            || self.queue.has_local_layering()
        {
            return;
        }
        self.restore_shuffle_after_loop_manual = false;
        if !self.playback.shuffle {
            let _ = self.set_shuffle(true).await;
        }
    }

    /// Sets repeat mode (`Off`, `Context`, `Track`).
    pub async fn set_repeat(&mut self, mode: RepeatMode) -> Result<(), SyncError> {
        self.expire_stale_claim();
        self.ensure_not_transferring()?;
        self.pending_context_prefs = None;
        if self.playback.repeat == mode {
            return Ok(());
        }
        match self.resolve_transport_route()? {
            TransportRoute::Local => self.backend.set_repeat(mode).await?,
            TransportRoute::Remote(target) => {
                if let Err(err) = self.net.set_repeat(target.as_ref(), mode).await {
                    if is_device_not_found(&err) {
                        self.handle_device_not_found(target.as_ref()).await;
                    }
                    return Err(err.into());
                }
            }
        }
        self.playback.repeat = mode;
        self.emit_playback_changed();
        Ok(())
    }

    async fn maybe_apply_pending_context_prefs(&mut self) -> bool {
        if self.sync_state == SyncState::LocalActive
            && matches!(
                self.playback.status,
                PlaybackStatus::Playing | PlaybackStatus::Paused
            )
            && let Some(pending) = self.pending_context_prefs.as_ref()
            && pending.context_confirmed
            && pending.status_confirmed
            && self.playback.context_uri.as_ref() == Some(&pending.context_uri)
            && let Some(pending) = self.pending_context_prefs.take()
        {
            self.apply_local_context_prefs(pending.prefs).await;
            return true;
        }
        false
    }

    async fn apply_local_context_prefs(&mut self, prefs: ContextPlaybackPrefs) {
        tracing::debug!(
            target: "daemon::sync",
            shuffle = prefs.shuffle,
            repeat = ?prefs.repeat,
            "applying deferred per-context prefs on local backend"
        );
        if !self.queue.loop_manual_only() {
            if self.playback.shuffle != prefs.shuffle
                && let Err(err) = self.backend.set_shuffle(prefs.shuffle).await
            {
                tracing::warn!(
                    target: "daemon::sync",
                    error = %err,
                    "failed applying deferred shuffle preference"
                );
            } else {
                self.playback.shuffle = prefs.shuffle;
            }
        }
        if self.playback.repeat != prefs.repeat
            && let Err(err) = self.backend.set_repeat(prefs.repeat).await
        {
            tracing::warn!(
                target: "daemon::sync",
                error = %err,
                "failed applying deferred repeat preference"
            );
        } else {
            self.playback.repeat = prefs.repeat;
        }
    }

    /// Drains immutable external Spotify `source: "queue"` entries on the active local
    /// backend while muting volume and deterministically suppressing transient IPC broadcasts
    /// until the original track, position, and volume are restored.
    ///
    /// Returns the number of external queue entries drained.
    pub async fn clear_external_queue(&mut self) -> Result<usize, SyncError> {
        if self.sync_state != SyncState::LocalActive {
            return Err(SyncError::NotLocalActive);
        }
        let local_id = self
            .backend
            .device_id()
            .ok_or(SyncError::LocalDeviceUnavailable)?;
        self.pending_clean_skip_until = None;

        let live_queue = self.backend.fetch_queue(0).await?;
        let ext_count = live_queue
            .upcoming
            .iter()
            .filter(|e| e.source == BackendQueueSource::ExternalQueue)
            .count();

        if ext_count == 0 {
            self.queue.clear_external();
            self.emit_queue_changed();
            return Ok(0);
        }

        let saved_volume = self.playback.volume_pct;
        let was_playing = self.playback.status == PlaybackStatus::Playing;
        let saved_pos_ms = self.projected_position_ms();
        let saved_item = self.playback.item.clone();
        let mut restore_uris = self.queue.materialized_uris(DIRECT_URI_PLAY_LIMIT, false);
        if restore_uris.is_empty()
            && let Some(cur) = &saved_item
        {
            restore_uris.push(cur.uri.clone());
        }

        // Subscribe before sending commands so no track_changed event can slip past.
        let mut rx = self.backend.subscribe();

        let drain_result: Result<(), SyncError> = async {
            self.backend.set_volume(0).await?;

            for _ in 0..ext_count {
                self.backend.skip_next().await?;
                self.wait_for_any_track_change(&mut rx).await?;
            }

            if let Some(target_uri) = restore_uris.first().cloned() {
                self.net
                    .play_uris(Some(&local_id), &restore_uris, 0, saved_pos_ms)
                    .await?;
                self.wait_for_track_match(&mut rx, &target_uri).await?;
            }
            Ok(())
        }
        .await;

        match drain_result {
            Ok(()) => {
                // Subscribe before issuing restore commands so confirmation events cannot race.
                let mut restore_rx = self.backend.subscribe();
                if !was_playing {
                    let _ = self.backend.pause().await;
                }
                if saved_volume > 0 {
                    let _ = self.backend.set_volume(saved_volume).await;
                }

                let mut need_volume = saved_volume > 0;
                let mut need_pause = !was_playing;
                if need_volume || need_pause {
                    let _ = tokio::time::timeout(
                        RESTORE_SETTLE_TIMEOUT.min(self.cfg.confirm_timeout),
                        async {
                            while need_volume || need_pause {
                                match restore_rx.recv().await {
                                    Ok(BackendEvent::VolumeChanged(v)) if v == saved_volume => {
                                        need_volume = false;
                                    }
                                    Ok(BackendEvent::PlaybackStatusChanged(
                                        PlaybackStatus::Paused,
                                    )) => {
                                        need_pause = false;
                                    }
                                    Ok(BackendEvent::PlaybackState(s)) if s.is_active => {
                                        if s.volume_pct == saved_volume {
                                            need_volume = false;
                                        }
                                        if s.status == PlaybackStatus::Paused {
                                            need_pause = false;
                                        }
                                    }
                                    Ok(
                                        BackendEvent::DeviceChanged { is_active: false }
                                        | BackendEvent::Expired
                                        | BackendEvent::Disconnected { .. },
                                    )
                                    | Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                        break;
                                    }
                                    Ok(_)
                                    | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                        continue;
                                    }
                                }
                            }
                        },
                    )
                    .await;
                }

                self.playback.volume_pct = saved_volume;
                if let Some(dev) = self.playback.active_device.as_mut()
                    && dev.is_local
                {
                    dev.volume_pct = Some(saved_volume);
                }
                if let Some(item) = saved_item {
                    self.playback.item = Some(item);
                }
                self.playback.status = if was_playing {
                    PlaybackStatus::Playing
                } else {
                    PlaybackStatus::Paused
                };
                self.playback.position = Some(self.anchor_now(saved_pos_ms));
                self.queue.clear_external();
                self.queue.mark_clean();
                self.emit_playback_changed();
                self.emit_queue_changed();
                Ok(ext_count)
            }
            Err(err) => {
                // Pause before unmuting when the session started paused so failed drains never
                // leak audible playback.
                if !was_playing {
                    let _ = self.backend.pause().await;
                }
                let _ = self.backend.set_volume(saved_volume).await;
                self.playback.volume_pct = saved_volume;
                if let Some(dev) = self.playback.active_device.as_mut()
                    && dev.is_local
                {
                    dev.volume_pct = Some(saved_volume);
                }
                if let SyncError::Net(ref net_err) = err
                    && is_device_not_found(net_err)
                {
                    self.handle_device_not_found(Some(&local_id)).await;
                } else {
                    self.emit_playback_changed();
                }
                self.emit_queue_changed();
                Err(err)
            }
        }
    }

    async fn claim_synthetic_webapi_context(&mut self) -> Result<(), SyncError> {
        if !self.backend.is_connected() {
            return Err(SyncError::LocalDeviceUnavailable);
        }
        let local_id = self
            .backend
            .device_id()
            .ok_or(SyncError::LocalDeviceUnavailable)?;
        let position_ms = self.projected_position_ms();

        let uris = self.collect_uris_for_synthetic_claim().await?;
        if uris.is_empty() {
            return Err(SyncError::InvalidArgument(
                "cannot claim synthetic webapi context without a current track".to_owned(),
            ));
        }

        self.net
            .play_uris(Some(&local_id), &uris, 0, position_ms)
            .await?;
        Ok(())
    }

    async fn collect_uris_for_synthetic_claim(&mut self) -> Result<Vec<TrackUri>, SyncError> {
        // Reuse our local QueueBuilder tracks when they already track the active item.
        if let Some(cur) = &self.playback.item {
            let owned = self.queue.materialized_tracks(DIRECT_URI_PLAY_LIMIT, false);
            if let Some(idx) = owned
                .iter()
                .position(|t| tracks_match_relink(t, cur) || tracks_match_isrc(t, cur))
            {
                return Ok(owned[idx..].iter().map(|t| t.uri.clone()).collect());
            }
        }

        // Otherwise pull Soloist's mirrored Connect queue window (zero Web API read calls).
        let mirrored = self.backend.fetch_queue(0).await?;
        let (ext, ctx) = split_backend_queue(mirrored.upcoming);
        let mut uris = Vec::with_capacity(1 + ctx.len());
        if let Some(cur) = &self.playback.item {
            uris.push(cur.uri.clone());
        }
        for tr in &ctx {
            if uris.len() >= DIRECT_URI_PLAY_LIMIT {
                break;
            }
            uris.push(tr.uri.clone());
        }

        self.queue.sync_from_remote(
            self.playback.context_uri.clone(),
            self.playback.item.clone(),
            ext,
            ctx,
        );
        Ok(uris)
    }

    async fn flush_dirty_queue_at_boundary(
        &mut self,
        backend_track: &TrackSummary,
    ) -> Result<(), SyncError> {
        let prev_queue = self.queue.clone();
        // Advance local queue once if we moved past the previous current track.
        let still_on_current = self
            .queue
            .current()
            .is_some_and(|cur| tracks_match_relink(cur, backend_track));
        if !still_on_current {
            let _ = self.queue.advance_next();
        }
        if let Err(err) = self.flush_local_queue(0).await {
            self.queue = prev_queue;
            return Err(err);
        }
        self.emit_queue_changed();
        Ok(())
    }

    async fn flush_local_queue(&mut self, position_ms: u64) -> Result<(), SyncError> {
        let local_id = self
            .backend
            .device_id()
            .ok_or(SyncError::LocalDeviceUnavailable)?;
        let uris = self.queue.materialized_uris(DIRECT_URI_PLAY_LIMIT, false);
        if uris.is_empty() {
            self.queue.mark_clean();
            return Ok(());
        }
        if self.queue.loop_manual_only() && self.playback.shuffle {
            self.disable_shuffle_for_loop_manual().await?;
        }
        if let Err(err) = self
            .net
            .play_uris(Some(&local_id), &uris, 0, position_ms)
            .await
        {
            if is_device_not_found(&err) {
                self.handle_device_not_found(Some(&local_id)).await;
            }
            return Err(err.into());
        }
        self.queue.mark_clean();
        Ok(())
    }

    async fn ensure_scratch_playlist(&mut self) -> Result<PlaylistId, SyncError> {
        if let Some(id) = &self.scratch_playlist_id {
            return Ok(id.clone());
        }
        let created = self
            .net
            .create_playlist(
                &self.cfg.scratch_playlist_name,
                "Managed by Smoothie for oversized queue handoffs",
                false,
            )
            .await?;
        self.scratch_playlist_id = Some(created.id.clone());
        Ok(created.id)
    }

    async fn wait_for_any_track_change(
        &mut self,
        rx: &mut tokio::sync::broadcast::Receiver<BackendEvent>,
    ) -> Result<(), SyncError> {
        let timeout = self.cfg.confirm_timeout;
        let ev = tokio::time::timeout(timeout, async {
            loop {
                match rx.recv().await {
                    Ok(e @ BackendEvent::TrackChanged(_)) => return Ok(e),
                    Ok(BackendEvent::DeviceChanged { is_active: false }) => {
                        return Err(SyncError::NotLocalActive);
                    }
                    Ok(BackendEvent::Expired) => {
                        return Err(SyncError::Playback(crate::playback::PlaybackError::Expired));
                    }
                    Ok(BackendEvent::Disconnected { .. }) => {
                        return Err(SyncError::Playback(
                            crate::playback::PlaybackError::Disconnected,
                        ));
                    }
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err(SyncError::Playback(
                            crate::playback::PlaybackError::Disconnected,
                        ));
                    }
                }
            }
        })
        .await
        .map_err(|_| {
            SyncError::Playback(crate::playback::PlaybackError::Timeout(
                "waiting for skip_next track change".to_owned(),
            ))
        })??;

        if let BackendEvent::TrackChanged(item) = ev {
            self.playback.item = item;
        }
        Ok(())
    }

    async fn wait_for_track_match(
        &mut self,
        rx: &mut tokio::sync::broadcast::Receiver<BackendEvent>,
        target_uri: &TrackUri,
    ) -> Result<(), SyncError> {
        let timeout = self.cfg.confirm_timeout;
        let matched = tokio::time::timeout(timeout, async {
            loop {
                match rx.recv().await {
                    Ok(BackendEvent::TrackChanged(Some(tr)))
                        if track_matches_uri_or_relink(&tr, target_uri) =>
                    {
                        return Ok(tr);
                    }
                    Ok(BackendEvent::PlaybackState(snap)) => {
                        if let Some(tr) = snap.item
                            && track_matches_uri_or_relink(&tr, target_uri)
                        {
                            return Ok(tr);
                        }
                    }
                    Ok(BackendEvent::DeviceChanged { is_active: false }) => {
                        return Err(SyncError::NotLocalActive);
                    }
                    Ok(BackendEvent::Expired) => {
                        return Err(SyncError::Playback(crate::playback::PlaybackError::Expired));
                    }
                    Ok(BackendEvent::Disconnected { .. }) => {
                        return Err(SyncError::Playback(
                            crate::playback::PlaybackError::Disconnected,
                        ));
                    }
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err(SyncError::Playback(
                            crate::playback::PlaybackError::Disconnected,
                        ));
                    }
                }
            }
        })
        .await
        .map_err(|_| {
            SyncError::Playback(crate::playback::PlaybackError::Timeout(
                "waiting for restored track confirmation".to_owned(),
            ))
        })??;

        self.playback.item = Some(matched);
        Ok(())
    }

    fn ensure_not_transferring(&self) -> Result<(), SyncError> {
        if matches!(
            self.sync_state,
            SyncState::ClaimingLocal | SyncState::TransferringOut
        ) {
            return Err(SyncError::TransferInFlight);
        }
        Ok(())
    }

    fn resolve_transport_route(&self) -> Result<TransportRoute, SyncError> {
        self.ensure_not_transferring()?;
        let route = if self.sync_state == SyncState::LocalActive {
            TransportRoute::Local
        } else {
            // Only target a known remote active device; never fall back to an inactive local
            // Soloist device_id on control-only transport commands (pause/resume/skip/etc.).
            TransportRoute::Remote(
                self.playback
                    .active_device
                    .as_ref()
                    .filter(|d| !d.is_local)
                    .map(|d| d.id.clone()),
            )
        };
        tracing::debug!(
            target: "daemon::sync",
            sync_state = ?self.sync_state,
            route = ?route,
            active_device = ?self.playback.active_device_id().map(DeviceId::as_str),
            local_device = ?self.backend.device_id().map(|d| d.as_str().to_owned()),
            backend_logged_in = self.backend_logged_in,
            backend_registered = self.backend.is_registered(),
            "resolved transport route"
        );
        Ok(route)
    }

    fn ensure_transfer_allowed(&self) -> Result<(), SyncError> {
        self.ensure_not_transferring()?;
        if let Some(last) = self.last_transfer_at
            && last.elapsed() < self.cfg.transfer_cooldown
        {
            return Err(SyncError::TransferInFlight);
        }
        Ok(())
    }

    fn preferred_playback_device_id(&self) -> Option<DeviceId> {
        if self.sync_state == SyncState::LocalActive {
            self.backend.device_id()
        } else {
            self.playback.active_device_id().cloned().or_else(|| {
                if self.backend_logged_in && self.backend.is_registered() {
                    self.backend.device_id()
                } else {
                    None
                }
            })
        }
    }

    fn local_active_device_info(&self, id: DeviceId) -> DeviceInfo {
        DeviceInfo {
            id,
            name: "Smoothie".to_owned(),
            device_type: "Computer".to_owned(),
            is_active: true,
            is_local: true,
            is_restricted: false,
            volume_pct: Some(self.playback.volume_pct),
            supports_volume: Some(true),
        }
    }

    fn apply_local_active_confirmed(&mut self) {
        self.backend_logged_in = true;
        self.playback.is_local_active = true;
        let local_id = self.backend.device_id();
        self.playback.active_device = local_id.map(|id| self.local_active_device_info(id));
        self.set_sync_state(SyncState::LocalActive);
        self.emit_playback_changed();
    }

    fn apply_local_deactivated(&mut self) {
        self.playback.is_local_active = false;
        if self.playback.active_device_id() == self.backend.device_id().as_ref() {
            self.playback.active_device = None;
        }
        let next = if self.playback.item.is_some() || self.playback.status != PlaybackStatus::Idle {
            SyncState::RemoteActive
        } else {
            SyncState::Detached
        };
        self.set_sync_state(next);
        self.emit_playback_changed();
    }

    fn fallback_local_device_id(&self, failed_target: Option<&DeviceId>) -> Option<DeviceId> {
        if !(self.backend_logged_in && self.backend.is_registered()) {
            return None;
        }
        let local_id = self.backend.device_id()?;
        if failed_target == Some(&local_id) {
            return None;
        }
        Some(local_id)
    }

    async fn handle_device_not_found(&mut self, target_dev: Option<&DeviceId>) {
        let local_id = self.backend.device_id();
        let targets_local = self.sync_state == SyncState::LocalActive
            || (target_dev.is_some() && target_dev == local_id.as_ref());

        tracing::warn!(
            target: "daemon::sync",
            target_device = ?target_dev.map(DeviceId::as_str),
            targets_local,
            sync_state = ?self.sync_state,
            "player transport returned 404 device not found; resetting stale device state"
        );

        self.restore_shuffle_after_loop_manual = false;
        self.pending_context_prefs = None;
        self.playback.is_local_active = false;
        if targets_local {
            // Do not call `backend.request_state()` after a local 404: an evicted Soloist can
            // still reply `is_active: true` over local WS and bounce the FSM back into a broken
            // `LocalActive` loop. Clear registration and let the supervisor restart it cleanly.
            if self
                .playback
                .active_device
                .as_ref()
                .is_some_and(|d| d.is_local)
                || self.playback.active_device_id() == local_id.as_ref()
            {
                self.playback.active_device = None;
            }
            self.backend.mark_unregistered();
            self.set_sync_state(SyncState::Detached);
            self.emit_playback_changed();
            self.backend
                .report_recovery_signal(RecoverySignal::WebApiDeviceNotFound);
        } else {
            self.playback.active_device = None;
            self.set_sync_state(SyncState::Detached);
            self.emit_playback_changed();
        }
    }

    fn detach_local_backend(&mut self) {
        self.backend_logged_in = false;
        self.playback.is_local_active = false;
        self.restore_shuffle_after_loop_manual = false;
        self.pending_context_prefs = None;
        self.pending_clean_skip_until = None;
        if self
            .playback
            .active_device
            .as_ref()
            .is_some_and(|d| !d.is_local)
        {
            self.set_sync_state(SyncState::RemoteActive);
        } else {
            if self
                .playback
                .active_device
                .as_ref()
                .is_some_and(|d| d.is_local)
                || self.playback.active_device_id() == self.backend.device_id().as_ref()
            {
                self.playback.active_device = None;
            }
            self.playback.status = PlaybackStatus::Idle;
            self.playback.position = None;
            self.set_sync_state(SyncState::Detached);
            self.emit_playback_changed();
        }
    }

    fn expire_stale_claim(&mut self) {
        if self.sync_state == SyncState::ClaimingLocal
            && self
                .claiming_started_at
                .is_some_and(|started| started.elapsed() >= self.cfg.confirm_timeout)
        {
            let has_remote = self
                .playback
                .active_device
                .as_ref()
                .is_some_and(|d| !d.is_local)
                || self.playback.item.is_some()
                || !matches!(self.playback.status, PlaybackStatus::Idle);
            tracing::warn!(
                target: "daemon::sync",
                timeout_ms = self.cfg.confirm_timeout.as_millis() as u64,
                "ClaimingLocal timed out without backend confirmation; restoring state"
            );
            self.set_sync_state(if has_remote {
                SyncState::RemoteActive
            } else {
                SyncState::Detached
            });
        }
    }

    fn set_sync_state(&mut self, next: SyncState) {
        if self.sync_state != next {
            tracing::info!(
                target: "daemon::sync",
                from = ?self.sync_state,
                to = ?next,
                active_device = ?self.playback.active_device_id().map(DeviceId::as_str),
                context = ?self.playback.context_uri.as_ref().map(|c| c.as_str()),
                "sync state transition"
            );
            self.sync_state = next;
            self.claiming_started_at = if next == SyncState::ClaimingLocal {
                Some(Instant::now())
            } else {
                None
            };
            self.emit_always(Event::SyncStateChanged {
                state: next,
                active_device_id: self.playback.active_device_id().cloned(),
                active_context_uri: self.playback.context_uri.clone(),
            });
        }
    }

    /// Soloist sometimes pushes a sparse remote `TrackSummary` (e.g. only `uri` and `duration_ms`),
    /// we find a match in hydrated lists to recover the metadta.
    fn preserve_track_metadata(&self, incoming: Option<TrackSummary>) -> Option<TrackSummary> {
        let mut next = incoming?;
        let sparse = next.name.is_empty() || next.artists.is_empty() || next.cover_url.is_none();
        if !sparse {
            return Some(next);
        }

        let fallback = self
            .playback
            .item
            .as_ref()
            .filter(|t| track_matches_uri_or_relink(t, &next.uri))
            .or_else(|| {
                self.queue
                    .current()
                    .filter(|t| track_matches_uri_or_relink(t, &next.uri))
            });

        // Fall back to upcoming queue layers when not found on playback.item or queue.current().
        let owned_fallback;
        let source = if let Some(found) = fallback {
            Some(found)
        } else {
            owned_fallback = self
                .queue
                .materialized_tracks(usize::MAX, true)
                .into_iter()
                .find(|t| track_matches_uri_or_relink(t, &next.uri));
            owned_fallback.as_ref()
        };

        if let Some(src) = source {
            if next.media_type == MediaType::Unknown && src.media_type != MediaType::Unknown {
                next.media_type = src.media_type;
            }
            if next.name.is_empty() && !src.name.is_empty() {
                next.name = src.name.clone();
            }
            if next.artists.is_empty() && !src.artists.is_empty() {
                next.artists = src.artists.clone();
            }
            if next.album.name.is_empty() && !src.album.name.is_empty() {
                next.album = src.album.clone();
            }
            if next.cover_url.is_none() && src.cover_url.is_some() {
                next.cover_url = src.cover_url.clone();
            }
            if next.isrc.is_none() && src.isrc.is_some() {
                next.isrc = src.isrc.clone();
            }
            if next.release_year.is_none() && src.release_year.is_some() {
                next.release_year = src.release_year;
            }
            if next.duration_ms == 0 && src.duration_ms > 0 {
                next.duration_ms = src.duration_ms;
            }
        }
        Some(next)
    }

    fn anchor_now(&self, position_ms: u64) -> PositionAnchor {
        PositionAnchor {
            position_ms,
            timestamp_ms: now_epoch_ms(),
            speed: if self.playback.status == PlaybackStatus::Playing {
                1.0
            } else {
                0.0
            },
        }
    }

    fn emit_playback_changed(&self) {
        self.emit_always(Event::PlaybackChanged(Box::new(self.playback.clone())));
    }

    fn emit_queue_changed(&self) {
        self.emit_always(Event::QueueChanged(self.queue.summary()));
    }

    fn emit_always(&self, event: Event) {
        let _ = self.event_tx.send(event);
    }
}

#[derive(Debug)]
enum TransportRoute {
    Local,
    Remote(Option<DeviceId>),
}

/// Returns true when a Spotify player transport endpoint returned HTTP 404 (such as
/// `DEVICE_NOT_FOUND` or `NO_ACTIVE_DEVICE`), indicating the targeted device is gone or inactive.
fn is_device_not_found(err: &NetError) -> bool {
    matches!(err, NetError::Api { status: 404, .. })
}

/// Returns true when Spotify rejected a player transport command with HTTP 403
/// `Restriction violated` (e.g., pausing an already-paused/idle device), indicating local
/// playback status has drifted from Spotify's actual state.
fn is_restriction_violated(err: &NetError) -> bool {
    matches!(
        err,
        NetError::Api { status: 403, message }
            if message.to_ascii_lowercase().contains("restriction violated")
    )
}

fn split_backend_queue(
    upcoming: Vec<crate::playback::BackendQueueItem>,
) -> (Vec<TrackSummary>, Vec<TrackSummary>) {
    let mut external = Vec::new();
    let mut context = Vec::new();
    for entry in upcoming {
        match entry.source {
            BackendQueueSource::ExternalQueue => external.push(entry.track),
            BackendQueueSource::Context => context.push(entry.track),
            BackendQueueSource::Autoplay | BackendQueueSource::Unknown => {}
        }
    }
    (external, context)
}
