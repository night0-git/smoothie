//! Explicit Spotify Connect synchronization, transfer, and playback state machine.

use std::time::Instant;

use protocol::{
    ContextPlaybackPrefs, ContextUri, DeviceId, DeviceInfo, Event, NoticeCode, NoticeLevel, Offset,
    PlaybackState, PlaybackStatus, PlaylistId, PositionAnchor, QueueLayer, RepeatMode, SyncState,
    TrackSummary, TrackUri,
};
use tokio::sync::broadcast::error::{RecvError, TryRecvError};
use tokio::sync::{broadcast, mpsc};
use tokio::time::{Instant as TokioInstant, timeout_at};

use crate::builder::{
    DIRECT_URI_PLAY_LIMIT, QueueBuilder, plan_naive_replace, track_matches_uri_or_relink,
    tracks_match_isrc, tracks_match_relink,
};
use crate::net::{NetClient, PriorityLane};
use crate::playback::{
    BackendEvent, BackendPlaybackSnapshot, BackendQueueSource, PlaybackBackend, PlaybackError,
};
use crate::store::{ContextResumeWrite, NewSessionSnapshot, PersistedQueueItem};
use crate::sync::state::{
    SyncConfig, SyncError, is_synthetic_webapi_context, now_epoch_ms, project_anchor_ms,
};

/// Expiry warning threshold in days for time-limited Soloist builds.
const SOLOIST_EXPIRY_WARNING_DAYS: i32 = 14;

/// Deterministic Connect sync engine coordinating `PlaybackBackend`, `NetClient`, and `QueueBuilder`.
pub struct SyncEngine<B, N> {
    backend: B,
    net: N,
    cfg: SyncConfig,
    sync_state: SyncState,
    playback: PlaybackState,
    queue: QueueBuilder,
    last_transfer_at: Option<Instant>,
    scratch_playlist_id: Option<PlaylistId>,
    expiry_warning_emitted: bool,
    backend_logged_in: bool,
    event_tx: mpsc::UnboundedSender<Event>,
}

impl<B, N> SyncEngine<B, N>
where
    B: PlaybackBackend,
    N: NetClient,
{
    /// Creates a new `SyncEngine` emitting outbound `protocol::Event` notifications onto `event_tx`.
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
            scratch_playlist_id,
            expiry_warning_emitted: false,
            backend_logged_in: false,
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
                }
            }
            BackendEvent::DeviceChanged { is_active } => {
                if is_active {
                    self.apply_local_active_confirmed();
                } else {
                    self.apply_local_deactivated();
                }
            }
            BackendEvent::PlaybackState(snap) => {
                self.playback.status = snap.status;
                self.playback.is_local_active = snap.is_active;
                self.playback.context_uri = snap.context_uri;
                self.playback.item = self.preserve_track_metadata(snap.item);
                self.playback.position = snap.position;
                self.playback.volume_pct = snap.volume_pct;
                self.playback.shuffle = snap.shuffle;
                self.playback.repeat = snap.repeat;

                if snap.is_active {
                    self.backend_logged_in = true;
                    let local_id = self.backend.device_id();
                    self.playback.active_device =
                        local_id.map(|id| self.local_active_device_info(id));
                    if self.sync_state != SyncState::TransferringOut {
                        self.set_sync_state(SyncState::LocalActive);
                    }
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
                self.emit_playback_changed();
            }
            BackendEvent::TrackChanged(item) => {
                let item = self.preserve_track_metadata(item);
                let uri_changed =
                    self.playback.item.as_ref().map(|t| &t.uri) != item.as_ref().map(|t| &t.uri);
                crate::log::debug(
                    "sync",
                    format!(
                        "TrackChanged uri={:?} sync={:?} queue_dirty={}",
                        item.as_ref().map(|t| t.uri.as_str()),
                        self.sync_state,
                        self.queue.is_dirty()
                    ),
                );
                self.playback.item = item.clone();
                if uri_changed {
                    self.playback.position = item.as_ref().map(|_| self.anchor_now(0));
                }
                self.emit_playback_changed();

                if self.sync_state == SyncState::LocalActive
                    && let Some(track) = &item
                {
                    if self.queue.is_dirty() {
                        crate::log::info(
                            "sync",
                            format!("flushing dirty local queue at track boundary {}", track.uri),
                        );
                        let _ = self.flush_dirty_queue_at_boundary(track).await;
                    } else if self.queue.reconcile_backend_track(track) {
                        self.emit_queue_changed();
                    }
                }
            }
            BackendEvent::ContextChanged(context_uri) => {
                self.playback.context_uri = context_uri;
                self.emit_playback_changed();
            }
            BackendEvent::PositionSync(anchor) => {
                self.playback.position = Some(anchor);
                self.emit_always(Event::PositionCorrected(anchor));
            }
            BackendEvent::OptionsChanged { shuffle, repeat } => {
                self.playback.shuffle = shuffle;
                self.playback.repeat = repeat;
                self.emit_playback_changed();
            }
            BackendEvent::VolumeChanged(vol) => {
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
                    self.queue.sync_from_remote(
                        self.playback.context_uri.clone(),
                        self.playback.item.clone(),
                        ext,
                        ctx,
                    );
                    self.emit_queue_changed();
                }
            }
            BackendEvent::CommandFailed { command, message } => {
                if self.sync_state == SyncState::ClaimingLocal {
                    self.set_sync_state(SyncState::RemoteActive);
                }
                self.emit_always(Event::Notice {
                    level: NoticeLevel::Warning,
                    code: NoticeCode::TransferRejected,
                    message: format!("backend command `{command}` failed: {message}"),
                    retry_after_secs: None,
                });
            }
            BackendEvent::Expired => {
                self.backend_logged_in = false;
                self.playback.is_local_active = false;
                if self.playback.active_device_id() == self.backend.device_id().as_ref() {
                    self.playback.active_device = None;
                }
                self.set_sync_state(SyncState::Detached);
                self.emit_always(Event::Notice {
                    level: NoticeLevel::Error,
                    code: NoticeCode::SoloistExpired,
                    message: "Soloist build has expired and must be updated".to_owned(),
                    retry_after_secs: None,
                });
            }
            BackendEvent::Disconnected { reason } => {
                self.backend_logged_in = false;
                self.playback.is_local_active = false;
                if self.playback.active_device_id() == self.backend.device_id().as_ref() {
                    self.playback.active_device = None;
                }
                self.set_sync_state(SyncState::Detached);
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
        if self.sync_state == SyncState::LocalActive {
            return Ok(());
        }
        self.ensure_transfer_allowed()?;

        let prev_state = self.sync_state;
        self.set_sync_state(SyncState::ClaimingLocal);
        self.last_transfer_at = Some(Instant::now());

        let result = if is_synthetic_webapi_context(self.playback.context_uri.as_ref()) {
            self.claim_synthetic_webapi_context().await
        } else {
            self.backend.activate().await.map_err(SyncError::from)
        };

        if let Err(err) = result {
            self.set_sync_state(prev_state);
            return Err(err);
        }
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
        if self.backend.device_id().as_ref() == Some(target_device_id) {
            self.claim_local().await?;
            return Ok(self.scratch_playlist_id.clone());
        }
        self.ensure_transfer_allowed()?;

        let prev_state = self.sync_state;
        let was_playing = self.playback.status == PlaybackStatus::Playing;
        let position_ms = self.projected_position_ms();

        self.set_sync_state(SyncState::TransferringOut);
        self.last_transfer_at = Some(Instant::now());

        let has_custom_queue = handoff_queue
            && (self.queue.is_dirty()
                || !self.queue.manual_queue().is_empty()
                || self.queue.loop_manual_only());

        let outcome: Result<(), SyncError> = async {
            if !has_custom_queue {
                self.net
                    .transfer_playback(target_device_id, was_playing)
                    .await?;
                return Ok(());
            }

            let tracks = self.queue.materialized_tracks(usize::MAX, true);
            if tracks.is_empty() {
                self.net
                    .transfer_playback(target_device_id, was_playing)
                    .await?;
                return Ok(());
            }

            let uris: Vec<TrackUri> = tracks.iter().map(|t| t.uri.clone()).collect();
            if uris.len() <= DIRECT_URI_PLAY_LIMIT {
                self.net
                    .play_uris(Some(target_device_id), &uris, 0, position_ms)
                    .await?;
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
                let anchor_off = Offset::Position(anchor_offset);
                self.net
                    .play_context(
                        Some(target_device_id),
                        &ctx_uri,
                        Some(&anchor_off),
                        position_ms,
                    )
                    .await?;
            }

            if !was_playing {
                self.net.pause(Some(target_device_id)).await?;
            }
            self.queue.mark_clean();
            Ok(())
        }
        .await;

        match outcome {
            Ok(()) => {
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
                self.set_sync_state(prev_state);
                Err(err)
            }
        }
    }

    /// Performs a bounded Web API reconciliation against `GET /me/player` and updates local state.
    pub async fn reconcile_now(&mut self) -> Result<(), SyncError> {
        let prev_state = self.sync_state;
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

    /// Applies an asynchronous startup `GET /me/player` snapshot only if the engine is still
    /// `Detached`, preventing late HTTP replies from overwriting live Soloist or client updates.
    pub fn hydrate_if_detached(&mut self, remote: Option<crate::net::RemotePlayback>) {
        if self.sync_state == SyncState::Detached && remote.is_some() {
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
                let is_local = r
                    .device
                    .as_ref()
                    .is_some_and(|d| local_id.as_ref() == Some(&d.id));
                self.playback.status = if r.is_playing {
                    PlaybackStatus::Playing
                } else {
                    PlaybackStatus::Paused
                };
                self.playback.is_local_active = is_local;
                self.playback.context_uri = r.context_uri;
                self.playback.item = r.item;
                self.playback.position = Some(PositionAnchor {
                    position_ms: r.progress_ms,
                    timestamp_ms: if r.timestamp_ms > 0 {
                        r.timestamp_ms
                    } else {
                        now_epoch_ms()
                    },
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

        let send_len = uris.len().min(DIRECT_URI_PLAY_LIMIT);
        let send_offset = clamped_offset.min(send_len.saturating_sub(1));
        self.net
            .play_uris(
                target_dev.as_ref(),
                &uris[..send_len],
                send_offset,
                position_ms,
            )
            .await?;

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
        self.net
            .play_context(
                target_dev.as_ref(),
                &context_uri,
                offset.as_ref(),
                position_ms,
            )
            .await?;

        if let Some(prefs) = saved_prefs {
            let _ = self.set_shuffle(prefs.shuffle).await;
            let _ = self.set_repeat(prefs.repeat).await;
        }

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
        }
        self.playback.context_uri = Some(context_uri);
        self.playback.status = PlaybackStatus::Playing;
        self.playback.position = Some(self.anchor_now(position_ms));
        self.emit_playback_changed();
        Ok(())
    }

    /// Pauses active playback (local WS when `LocalActive`, Web API when remote).
    pub async fn pause(&mut self) -> Result<(), SyncError> {
        match self.resolve_transport_route()? {
            TransportRoute::Local => self.backend.pause().await?,
            TransportRoute::Remote(target) => self.net.pause(target.as_ref()).await?,
        }
        Ok(())
    }

    /// Resumes active playback (local WS when `LocalActive`, Web API when remote).
    pub async fn resume(&mut self) -> Result<(), SyncError> {
        match self.resolve_transport_route()? {
            TransportRoute::Local => self.backend.resume().await?,
            TransportRoute::Remote(target) => self.net.resume(target.as_ref()).await?,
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
        match self.resolve_transport_route()? {
            TransportRoute::Local => {
                if self.queue.is_dirty() && self.queue.advance_next().is_some() {
                    self.flush_local_queue(0).await?;
                    self.emit_queue_changed();
                    return Ok(());
                }
                self.backend.skip_next().await?;
            }
            TransportRoute::Remote(target) => self.net.next_track(target.as_ref()).await?,
        }
        Ok(())
    }

    /// Steps to the previous track.
    pub async fn prev(&mut self) -> Result<(), SyncError> {
        match self.resolve_transport_route()? {
            TransportRoute::Local => {
                if self.queue.is_dirty() && self.queue.step_prev().is_some() {
                    self.flush_local_queue(0).await?;
                    self.emit_queue_changed();
                    return Ok(());
                }
                self.backend.skip_prev().await?;
            }
            TransportRoute::Remote(target) => self.net.prev_track(target.as_ref()).await?,
        }
        Ok(())
    }

    /// Seeks to `position_ms`.
    pub async fn seek(&mut self, position_ms: u64) -> Result<(), SyncError> {
        match self.resolve_transport_route()? {
            TransportRoute::Local => self.backend.seek(position_ms).await?,
            TransportRoute::Remote(target) => {
                self.net.seek(target.as_ref(), position_ms).await?;
            }
        }
        let anchor = self.anchor_now(position_ms);
        self.playback.position = Some(anchor);
        self.emit_always(Event::PositionCorrected(anchor));
        Ok(())
    }

    /// Sets volume percentage (`0..=100`).
    pub async fn set_volume(&mut self, pct: u8) -> Result<(), SyncError> {
        let clamped = pct.min(100);
        match self.resolve_transport_route()? {
            TransportRoute::Local => self.backend.set_volume(clamped).await?,
            TransportRoute::Remote(target) => {
                self.net.set_volume(target.as_ref(), clamped).await?;
            }
        }
        Ok(())
    }

    /// Toggles shuffle mode.
    pub async fn set_shuffle(&mut self, enabled: bool) -> Result<(), SyncError> {
        match self.resolve_transport_route()? {
            TransportRoute::Local => self.backend.set_shuffle(enabled).await?,
            TransportRoute::Remote(target) => {
                self.net.set_shuffle(target.as_ref(), enabled).await?;
            }
        }
        self.playback.shuffle = enabled;
        self.emit_playback_changed();
        Ok(())
    }

    /// Sets repeat mode (`Off`, `Context`, `Track`).
    pub async fn set_repeat(&mut self, mode: RepeatMode) -> Result<(), SyncError> {
        match self.resolve_transport_route()? {
            TransportRoute::Local => self.backend.set_repeat(mode).await?,
            TransportRoute::Remote(target) => {
                self.net.set_repeat(target.as_ref(), mode).await?;
            }
        }
        self.playback.repeat = mode;
        self.emit_playback_changed();
        Ok(())
    }

    /// Drains immutable external Spotify `source: "queue"` entries on the active local
    /// backend while muting volume and consuming transient backend events directly from
    /// the daemon's shared `backend_rx` so they cannot replay into normal reconciliation.
    ///
    /// Returns the number of external queue entries drained.
    pub async fn clear_external_queue(
        &mut self,
        backend_rx: &mut broadcast::Receiver<BackendEvent>,
    ) -> Result<usize, SyncError> {
        if self.sync_state != SyncState::LocalActive {
            return Err(SyncError::NotLocalActive);
        }

        let live_queue = self.backend.fetch_queue(0).await?;
        // Apply events that predate the mute (including the `fetch_queue` push itself) so
        // they cannot satisfy a subsequent skip confirmation.
        for _ in 0..backend_rx.len() {
            match backend_rx.try_recv() {
                Ok(event) => self.on_backend_event(event).await,
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Closed) => return Err(PlaybackError::Disconnected.into()),
                Err(TryRecvError::Lagged(_)) => {
                    let _ = self.backend.request_state().await;
                    return Err(PlaybackError::WebSocket(
                        "missed backend events before drain".to_owned(),
                    )
                    .into());
                }
            }
        }
        if self.sync_state != SyncState::LocalActive {
            return Err(SyncError::NotLocalActive);
        }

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

        let local_id = self
            .backend
            .device_id()
            .ok_or(SyncError::LocalDeviceUnavailable)?;
        let saved_volume = self.playback.volume_pct;
        let was_playing = matches!(
            self.playback.status,
            PlaybackStatus::Playing | PlaybackStatus::Buffering
        );
        let saved_pos_ms = self.projected_position_ms();
        let mut restore_uris = self.queue.materialized_uris(DIRECT_URI_PLAY_LIMIT, false);
        if restore_uris.is_empty()
            && let Some(cur) = &self.playback.item
        {
            restore_uris.push(cur.uri.clone());
        }

        let mut all_skips_confirmed = false;
        let drain_result: Result<(), SyncError> = async {
            self.backend.set_volume(0).await?;
            for _ in 0..ext_count {
                self.backend.skip_next().await?;
                self.wait_for_drain_confirmation(backend_rx, DrainWait::Skip)
                    .await?;
            }
            all_skips_confirmed = true;

            if let Some(target_uri) = restore_uris.first() {
                self.net
                    .play_uris(Some(&local_id), &restore_uris, 0, saved_pos_ms)
                    .await?;
                self.wait_for_drain_confirmation(backend_rx, DrainWait::RestoredTrack(target_uri))
                    .await?;
            }
            Ok(())
        }
        .await;

        // A skip can auto-resume paused playback even when restoring the original track fails.
        let pause_result = if !was_playing && self.sync_state == SyncState::LocalActive {
            self.backend.pause().await
        } else {
            Ok(())
        };
        let unmute_result = self.backend.set_volume(saved_volume).await;

        let expected_restore = if drain_result.is_ok() && pause_result.is_ok() {
            restore_uris.first().map(|uri| (uri, was_playing))
        } else {
            None
        };
        let reconcile_result = self
            .reconcile_after_drain(
                backend_rx,
                unmute_result.is_ok().then_some(saved_volume),
                expected_restore,
            )
            .await;

        let result = drain_result
            .and(pause_result.map_err(SyncError::from))
            .and(unmute_result.map_err(SyncError::from))
            .and(reconcile_result);

        if all_skips_confirmed {
            // The external entries were consumed even if restoring playback failed; preserve
            // pending local edits (`dirty`) unless the full restore succeeded.
            self.queue.clear_external();
            if result.is_ok() {
                self.queue.mark_clean();
            }
            self.emit_queue_changed();
        }
        result.map(|()| ext_count)
    }

    async fn reconcile_after_drain(
        &mut self,
        backend_rx: &mut broadcast::Receiver<BackendEvent>,
        expected_volume: Option<u8>,
        expected_restore: Option<(&TrackUri, bool)>,
    ) -> Result<(), SyncError> {
        // Drain events queued before `request_state()` so a stale snapshot cannot satisfy cleanup.
        let mut buffered = Ok(());
        for _ in 0..backend_rx.len() {
            match backend_rx.try_recv() {
                Ok(event) => {
                    if let Err(err) = self.route_drain_event(&mut DrainWait::Cleanup, event).await
                        && buffered.is_ok()
                    {
                        buffered = Err(err);
                    }
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Closed) => return Err(PlaybackError::Disconnected.into()),
                Err(TryRecvError::Lagged(_)) => continue,
            }
        }
        // Surface lifecycle errors (such as `Expired` or `Disconnected`) before checking state.
        buffered?;
        if self.sync_state != SyncState::LocalActive {
            return Err(SyncError::NotLocalActive);
        }

        self.backend.request_state().await?;
        let tracker = FinalStateTracker::new(expected_volume, expected_restore);
        self.wait_for_drain_confirmation(backend_rx, DrainWait::FinalState(Box::new(tracker)))
            .await
    }

    async fn wait_for_drain_confirmation(
        &mut self,
        backend_rx: &mut broadcast::Receiver<BackendEvent>,
        mut wait: DrainWait<'_>,
    ) -> Result<(), SyncError> {
        let deadline = TokioInstant::now() + self.cfg.confirm_timeout;
        loop {
            let received = timeout_at(deadline, backend_rx.recv()).await.map_err(|_| {
                PlaybackError::Timeout("waiting for external queue drain confirmation".to_owned())
            })?;
            let event = match received {
                Ok(event) => event,
                Err(RecvError::Closed) => return Err(PlaybackError::Disconnected.into()),
                Err(RecvError::Lagged(_)) => {
                    return Err(PlaybackError::WebSocket(
                        "missed backend events during drain".to_owned(),
                    )
                    .into());
                }
            };
            if self.route_drain_event(&mut wait, event).await? {
                return Ok(());
            }
        }
    }

    async fn route_drain_event(
        &mut self,
        wait: &mut DrainWait<'_>,
        event: BackendEvent,
    ) -> Result<bool, SyncError> {
        match (&event, &mut *wait) {
            (BackendEvent::Expired, _) => {
                self.on_backend_event(event).await;
                return Err(PlaybackError::Expired.into());
            }
            (BackendEvent::Disconnected { .. }, _) => {
                self.on_backend_event(event).await;
                return Err(PlaybackError::Disconnected.into());
            }
            (BackendEvent::DeviceChanged { is_active: false }, _) => {
                self.on_backend_event(event).await;
                return Err(SyncError::NotLocalActive);
            }
            (BackendEvent::PlaybackState(s), _) if !s.is_active => {
                self.on_backend_event(event).await;
                return Err(SyncError::NotLocalActive);
            }
            (BackendEvent::CommandFailed { command, message }, _)
                if matches!(
                    command.as_str(),
                    "skip_next" | "set_volume" | "pause" | "get_state"
                ) =>
            {
                return Err(PlaybackError::WebSocket(format!("{command}: {message}")).into());
            }
            (BackendEvent::TrackChanged(_), DrainWait::Skip) => return Ok(true),
            (BackendEvent::TrackChanged(Some(t)), DrainWait::RestoredTrack(uri))
                if track_matches_uri_or_relink(t, uri) =>
            {
                return Ok(true);
            }
            (BackendEvent::PlaybackState(s), DrainWait::RestoredTrack(uri))
                if s.item
                    .as_ref()
                    .is_some_and(|t| track_matches_uri_or_relink(t, uri)) =>
            {
                return Ok(true);
            }
            (
                BackendEvent::PlaybackState(_)
                | BackendEvent::VolumeChanged(_)
                | BackendEvent::PlaybackStatusChanged(_)
                | BackendEvent::TrackChanged(_),
                DrainWait::FinalState(tracker),
            ) => {
                if let Some(final_snap) = tracker.observe(event) {
                    self.on_backend_event(BackendEvent::PlaybackState(final_snap))
                        .await;
                    return Ok(true);
                }
            }
            (
                BackendEvent::Ready { .. }
                | BackendEvent::AuthState { .. }
                | BackendEvent::DeviceChanged { .. }
                | BackendEvent::OptionsChanged { .. }
                | BackendEvent::CommandFailed { .. },
                _,
            ) => self.on_backend_event(event).await,
            _ => {}
        }
        Ok(false)
    }

    async fn claim_synthetic_webapi_context(&mut self) -> Result<(), SyncError> {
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
        // Advance local queue once if we moved past the previous current track.
        let still_on_current = self
            .queue
            .current()
            .is_some_and(|cur| tracks_match_relink(cur, backend_track));
        if !still_on_current {
            let _ = self.queue.advance_next();
        }
        self.flush_local_queue(0).await?;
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
        self.net
            .play_uris(Some(&local_id), &uris, 0, position_ms)
            .await?;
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
        if self.sync_state == SyncState::LocalActive {
            Ok(TransportRoute::Local)
        } else {
            Ok(TransportRoute::Remote(self.preferred_playback_device_id()))
        }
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

    fn set_sync_state(&mut self, next: SyncState) {
        if self.sync_state != next {
            crate::log::info(
                "sync",
                format!(
                    "{:?} -> {:?} (active_device={:?})",
                    self.sync_state,
                    next,
                    self.playback.active_device_id().map(DeviceId::as_str)
                ),
            );
            self.sync_state = next;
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

enum TransportRoute {
    Local,
    Remote(Option<DeviceId>),
}

enum DrainWait<'a> {
    Skip,
    RestoredTrack(&'a TrackUri),
    Cleanup,
    FinalState(Box<FinalStateTracker<'a>>),
}

/// Reconciles the post-drain `get_state` snapshot with incremental `VolumeChanged`,
/// `PlaybackStatusChanged`, and `TrackChanged` pushes so async cleanup commands or
/// `Buffering` playback transitions do not cause spurious drain timeouts.
struct FinalStateTracker<'a> {
    expected_volume: Option<u8>,
    expected_restore: Option<(&'a TrackUri, bool)>,
    pending_snapshot: Option<BackendPlaybackSnapshot>,
    confirmed_volume: Option<u8>,
    confirmed_status: Option<PlaybackStatus>,
    confirmed_track: Option<TrackSummary>,
}

impl<'a> FinalStateTracker<'a> {
    fn new(expected_volume: Option<u8>, expected_restore: Option<(&'a TrackUri, bool)>) -> Self {
        Self {
            expected_volume,
            expected_restore,
            pending_snapshot: None,
            confirmed_volume: None,
            confirmed_status: None,
            confirmed_track: None,
        }
    }

    fn observe(&mut self, event: BackendEvent) -> Option<BackendPlaybackSnapshot> {
        match event {
            BackendEvent::PlaybackState(mut state) => {
                if let Some(vol) = self.confirmed_volume {
                    state.volume_pct = vol;
                }
                if let Some(status) = self.confirmed_status {
                    state.status = status;
                }
                if let Some(track) = &self.confirmed_track {
                    state.item = Some(track.clone());
                }
                self.pending_snapshot = Some(state);
            }
            BackendEvent::VolumeChanged(vol)
                if self.expected_volume.is_none_or(|expected| vol == expected) =>
            {
                self.confirmed_volume = Some(vol);
                if let Some(snap) = self.pending_snapshot.as_mut() {
                    snap.volume_pct = vol;
                }
            }
            BackendEvent::PlaybackStatusChanged(status)
                if self
                    .expected_restore
                    .is_none_or(|(_, playing)| status_matches_expected(status, playing)) =>
            {
                self.confirmed_status = Some(status);
                if let Some(snap) = self.pending_snapshot.as_mut() {
                    snap.status = status;
                }
            }
            BackendEvent::TrackChanged(Some(track))
                if self
                    .expected_restore
                    .is_none_or(|(uri, _)| track_matches_uri_or_relink(&track, uri)) =>
            {
                self.confirmed_track = Some(track.clone());
                if let Some(snap) = self.pending_snapshot.as_mut() {
                    snap.item = Some(track);
                }
            }
            _ => {}
        }

        let ready = self.pending_snapshot.as_ref().is_some_and(|snap| {
            self.expected_volume
                .is_none_or(|pct| snap.volume_pct == pct)
                && self.expected_restore.is_none_or(|(uri, playing)| {
                    snap.item
                        .as_ref()
                        .is_some_and(|track| track_matches_uri_or_relink(track, uri))
                        && status_matches_expected(snap.status, playing)
                })
        });
        if ready {
            self.pending_snapshot.take()
        } else {
            None
        }
    }
}

fn status_matches_expected(status: PlaybackStatus, expected_playing: bool) -> bool {
    if expected_playing {
        matches!(status, PlaybackStatus::Playing | PlaybackStatus::Buffering)
    } else {
        status == PlaybackStatus::Paused
    }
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
