//! Single-owner daemon state actor and typed `Command` router.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use smoothie_protocol::{
    AlbumRef, Command, ContextUri, DaemonSnapshot, Event, HealthTelemetry, IpcError,
    LibrarySyncPhase, LibrarySyncState, MediaType, NoticeCode, NoticeLevel, PlaylistId,
    PlaylistSummary, QueueLayer, ResponseData, TrackSummary, TrackUri,
};
use tokio::sync::{broadcast, mpsc, oneshot, watch};

use crate::builder::{
    DIRECT_URI_PLAY_LIMIT, QueueBuilder, StageManager, plan_naive_replace,
    track_matches_uri_or_relink,
};
use crate::ipc::sync_library::{LIKED_TRACKS_DELTA_TTL_MS, LibrarySyncMsg, spawn_library_sync};
use crate::ipc::{
    DaemonConfig, NetRuntime, map_builder_err, map_net_err, map_store_err, map_sync_err,
};
use crate::net::{NetError, PriorityLane};
use crate::playback::{BackendEvent, PlaybackBackend, RecoverySignal};
use crate::store::{PersistedQueueState, Store, StoredPlaylistTrack};
use crate::sync::{SyncEngine, is_synthetic_webapi_context, now_epoch_ms};

const MAX_SESSION_SNAPSHOTS_KEPT: usize = 50;

/// Internal asynchronous completions delivered back to `DaemonCore`.
pub(crate) enum InternalMsg {
    LibrarySync(LibrarySyncMsg),
    OAuthCompleted(Result<(), NetError>),
    InitialPlaybackHydrated(Option<crate::net::RemotePlayback>),
    LibraryMutationCompleted {
        reply_seq: u64,
        result: Result<ResponseData, IpcError>,
        reply: oneshot::Sender<(u64, Result<ResponseData, IpcError>)>,
    },
    PlaylistDetailsUpdated {
        playlist_id: PlaylistId,
        name: Option<String>,
        public: Option<bool>,
        reply_seq: u64,
        result: Result<ResponseData, IpcError>,
        reply: oneshot::Sender<(u64, Result<ResponseData, IpcError>)>,
    },
}

/// Single-owner actor holding SQLite storage, playlist stages, sync engine, and event fan-out.
pub(crate) struct DaemonCore<B, N> {
    store: Store,
    stages: StageManager,
    sync: SyncEngine<B, N>,
    sync_event_rx: mpsc::UnboundedReceiver<Event>,
    net: N,
    extras: crate::extras::ExtrasHub<N>,
    cfg: DaemonConfig,
    library_sync: LibrarySyncState,
    library_sync_running: bool,
    sync_changed_playlists: Vec<PlaylistId>,
    sync_pruned_any: bool,
    liked_mutation_gen: u64,
    sync_liked_mutation_gen: u64,
    pending_force_full: bool,
    seq: Arc<AtomicU64>,
    broadcast_tx: broadcast::Sender<(u64, Event)>,
    internal_tx: mpsc::UnboundedSender<InternalMsg>,
    shutdown_tx: watch::Sender<bool>,
    sync_task: Option<tokio::task::JoinHandle<()>>,
    oauth_task: Option<(tokio::task::JoinHandle<()>, tokio::task::AbortHandle)>,
    reconcile_task: Option<tokio::task::JoinHandle<()>>,
}

impl<B, N> DaemonCore<B, N>
where
    B: PlaybackBackend + 'static,
    N: NetRuntime,
{
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        store: Store,
        backend: B,
        net: N,
        cfg: DaemonConfig,
        seq: Arc<AtomicU64>,
        broadcast_tx: broadcast::Sender<(u64, Event)>,
        internal_tx: mpsc::UnboundedSender<InternalMsg>,
        extras_tx: mpsc::UnboundedSender<crate::extras::ExtrasMsg>,
        shutdown_tx: watch::Sender<bool>,
    ) -> Self {
        let scratch_id = store.get_scratch_playlist_id().ok().flatten();
        let last_completed_ms = store.get_last_library_sync_ms().ok().flatten();
        let (sync_event_tx, sync_event_rx) = mpsc::unbounded_channel();
        let sync = SyncEngine::new(
            backend,
            net.clone(),
            cfg.sync.clone(),
            scratch_id,
            sync_event_tx,
        );

        let extras = crate::extras::ExtrasHub::new(net.clone(), cfg.extras.clone(), extras_tx);

        Self {
            store,
            stages: StageManager::new(),
            sync,
            sync_event_rx,
            net,
            extras,
            cfg,
            library_sync: LibrarySyncState {
                phase: LibrarySyncPhase::Idle,
                synced_playlists: 0,
                total_playlists: 0,
                last_completed_ms,
            },
            library_sync_running: false,
            sync_changed_playlists: Vec::new(),
            sync_pruned_any: false,
            liked_mutation_gen: 0,
            sync_liked_mutation_gen: 0,
            pending_force_full: false,
            seq,
            broadcast_tx,
            internal_tx,
            shutdown_tx,
            sync_task: None,
            oauth_task: None,
            reconcile_task: None,
        }
    }

    /// Restores the last local queue checkpoint and cached profile from SQLite without touching
    /// the network.
    pub(crate) fn restore_cold_start_state(&mut self) {
        if let Ok(profile) = self.store.get_user_profile() {
            self.extras.hydrate_user_profile(profile);
        }

        let Ok(Some(checkpoint)) = self.store.load_queue_checkpoint() else {
            return;
        };
        let current = checkpoint
            .current
            .as_ref()
            .map(|u| self.hydrate_track_local(u));
        let manual = checkpoint
            .manual_queue
            .iter()
            .map(|u| self.hydrate_track_local(u))
            .collect();
        let context = checkpoint
            .context_queue
            .iter()
            .map(|u| self.hydrate_track_local(u))
            .collect();
        self.sync.queue_mut().restore_checkpoint(
            checkpoint.context_uri,
            current,
            manual,
            context,
            checkpoint.manual_cursor,
            checkpoint.loop_manual_only,
        );
    }

    /// Returns the current monotonic event sequence watermark.
    pub(crate) fn current_seq(&self) -> u64 {
        self.seq.load(Ordering::SeqCst)
    }

    /// Drains any pending events queued by `SyncEngine` and broadcasts them in order.
    pub(crate) fn drain_sync_events(&mut self) {
        while let Ok(ev) = self.sync_event_rx.try_recv() {
            self.emit_event(ev);
        }
    }

    /// Assigns the next monotonic `seq` and broadcasts `event` to all connected IPC clients.
    pub(crate) fn emit_event(&self, event: Event) -> u64 {
        let next = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let _ = self.broadcast_tx.send((next, event));
        next
    }

    /// Builds a consistent `(seq, DaemonSnapshot)` after draining pending sync events.
    pub(crate) async fn snapshot_with_seq(&mut self) -> (u64, DaemonSnapshot) {
        self.drain_sync_events();
        let seq = self.current_seq();
        let snap = self.build_snapshot().await;
        (seq, snap)
    }

    /// Forwards an incoming `BackendEvent` into `SyncEngine` and persists context state changes.
    pub(crate) async fn on_backend_event(&mut self, event: BackendEvent) {
        if tracing::enabled!(target: "daemon::ipc", tracing::Level::DEBUG) {
            let summary = match &event {
                BackendEvent::Ready {
                    device_id,
                    expires_in_days,
                } => format!("Ready(device_id={device_id:?}, expires_in_days={expires_in_days:?})"),
                BackendEvent::AuthState {
                    logged_in,
                    is_active,
                } => format!("AuthState(logged_in={logged_in}, is_active={is_active})"),
                BackendEvent::RegistrationChanged { registered } => {
                    format!("RegistrationChanged(registered={registered})")
                }
                BackendEvent::DeviceChanged { is_active } => {
                    format!("DeviceChanged(is_active={is_active})")
                }
                BackendEvent::PlaybackState(s) => format!(
                    "PlaybackState(active={}, status={:?}, shuffle={}, repeat={:?}, ctx={:?}, track={:?})",
                    s.is_active,
                    s.status,
                    s.shuffle,
                    s.repeat,
                    s.context_uri.as_ref().map(|c| c.as_str()),
                    s.item.as_ref().map(|t| t.uri.as_str())
                ),
                BackendEvent::PlaybackStatusChanged(st) => {
                    format!("PlaybackStatusChanged({st:?})")
                }
                BackendEvent::TrackChanged(t) => {
                    format!("TrackChanged({:?})", t.as_ref().map(|tr| tr.uri.as_str()))
                }
                BackendEvent::ContextChanged(c) => {
                    format!("ContextChanged({:?})", c.as_ref().map(|u| u.as_str()))
                }
                BackendEvent::PositionSync(a) => {
                    format!("PositionSync(pos={}ms, speed={})", a.position_ms, a.speed)
                }
                BackendEvent::OptionsChanged { shuffle, repeat } => {
                    format!("OptionsChanged(shuffle={shuffle}, repeat={repeat:?})")
                }
                BackendEvent::VolumeChanged(v) => format!("VolumeChanged({v})"),
                BackendEvent::QueueChanged(q) => {
                    format!(
                        "QueueChanged(prev={}, upcoming={})",
                        q.previous.len(),
                        q.upcoming.len()
                    )
                }
                BackendEvent::CommandFailed { command, message } => {
                    format!(
                        "CommandFailed({command}: {})",
                        crate::log::truncate_for_log(message)
                    )
                }
                BackendEvent::Expired => "Expired".to_owned(),
                BackendEvent::Disconnected { reason } => format!("Disconnected({reason})"),
            };
            tracing::debug!(target: "daemon::ipc", event = %summary, "backend event received");
        }
        // These lifecycle events change local backend availability, Connect registration, or
        // device metadata in `HealthTelemetry`; push `Event::HealthChanged` so clients update
        // without probing.
        let broadcast_health = matches!(
            event,
            BackendEvent::Ready { .. }
                | BackendEvent::RegistrationChanged { .. }
                | BackendEvent::Expired
                | BackendEvent::Disconnected { .. }
        );
        let prev_context = self.sync.playback_state().context_uri.clone();
        if let BackendEvent::ContextChanged(next_ctx) = &event
            && prev_context.is_some()
            && &prev_context != next_ctx
        {
            self.save_active_context_resume();
        }
        self.sync.on_backend_event(event).await;
        self.drain_sync_events();
        if broadcast_health {
            let health = self.health_telemetry().await;
            self.emit_event(Event::HealthChanged(health));
        }
    }

    /// Requests a fresh playback snapshot from the backend after event buffer lag.
    pub(crate) async fn request_backend_state(&mut self) {
        let _ = self.sync.backend().request_state().await;
    }

    /// Triggers background delta library synchronization when idle and authenticated.
    pub(crate) async fn maybe_start_auto_sync(&mut self) {
        if self.cfg.auto_sync_on_start && self.net.is_authenticated().await {
            let _ = self.trigger_library_sync(false);
        }
    }

    /// Spawns a non-blocking one-shot `GET /me/player` hydration when authenticated and `Detached`
    /// so already-active remote Connect devices surface immediately without delaying IPC bind.
    pub(crate) async fn maybe_start_initial_reconcile(&mut self) {
        if self.sync.sync_state() == smoothie_protocol::SyncState::Detached
            && self.net.is_authenticated().await
        {
            self.spawn_initial_reconcile();
        }
    }

    fn spawn_initial_reconcile(&mut self) {
        if let Some(handle) = self.reconcile_task.take() {
            handle.abort();
        }
        let net = self.net.clone();
        let internal_tx = self.internal_tx.clone();
        self.reconcile_task = Some(tokio::spawn(async move {
            if let Ok(state) = net.get_playback_state(PriorityLane::Reconcile).await {
                let _ = internal_tx.send(InternalMsg::InitialPlaybackHydrated(state));
            }
        }));
    }

    /// Routes `cmd` to an async utility service when enabled and matched, otherwise executes
    /// it directly on the core actor and replies on `reply`.
    ///
    /// Returns `true` when `Command::ShutdownDaemon` requested daemon exit.
    pub(crate) async fn dispatch_command(
        &mut self,
        cmd: Command,
        reply: oneshot::Sender<(u64, Result<ResponseData, IpcError>)>,
        backend_rx: &mut broadcast::Receiver<BackendEvent>,
        backend_open: &mut bool,
    ) -> bool {
        let (cmd, reply) = if let Command::UpdatePlaylistDetails {
            playlist_id,
            name,
            public,
            ..
        } = &cmd
        {
            match self.store.is_playlist_locked(playlist_id) {
                Ok(true) => {
                    let _ = reply.send((
                        self.current_seq(),
                        Err(IpcError::PlaylistLocked {
                            playlist_id: playlist_id.clone(),
                        }),
                    ));
                    return false;
                }
                Ok(false) | Err(crate::store::StoreError::NotFound(_)) => {}
                Err(err) => {
                    let _ = reply.send((self.current_seq(), Err(map_store_err(err))));
                    return false;
                }
            }
            let playlist_id = playlist_id.clone();
            let name = name.clone();
            let public = *public;
            let (inner_tx, inner_rx) = oneshot::channel();
            match self.extras.try_dispatch(cmd, self.current_seq(), inner_tx) {
                None => {
                    let internal_tx = self.internal_tx.clone();
                    tokio::spawn(async move {
                        if let Ok((reply_seq, result)) = inner_rx.await {
                            let _ = internal_tx.send(InternalMsg::PlaylistDetailsUpdated {
                                playlist_id,
                                name,
                                public,
                                reply_seq,
                                result,
                                reply,
                            });
                        }
                    });
                    return false;
                }
                Some((unhandled_cmd, _)) => (unhandled_cmd, reply),
            }
        } else if matches!(
            cmd,
            Command::SaveToLibrary { .. } | Command::RemoveFromLibrary { .. }
        ) {
            let (inner_tx, inner_rx) = oneshot::channel();
            match self.extras.try_dispatch(cmd, self.current_seq(), inner_tx) {
                None => {
                    let internal_tx = self.internal_tx.clone();
                    tokio::spawn(async move {
                        if let Ok((reply_seq, result)) = inner_rx.await {
                            let _ = internal_tx.send(InternalMsg::LibraryMutationCompleted {
                                reply_seq,
                                result,
                                reply,
                            });
                        }
                    });
                    return false;
                }
                Some((unhandled_cmd, _)) => (unhandled_cmd, reply),
            }
        } else {
            match self.extras.try_dispatch(cmd, self.current_seq(), reply) {
                None => return false,
                Some(unhandled) => unhandled,
            }
        };

        let cmd_debug = if tracing::enabled!(target: "daemon::ipc", tracing::Level::DEBUG) {
            Some(crate::log::truncate_for_log(&format!("{cmd:?}")))
        } else {
            None
        };
        let is_clear_external = matches!(cmd, Command::QueueClearExternal);
        let was_local_active = self.sync.sync_state() == smoothie_protocol::SyncState::LocalActive;
        let started = std::time::Instant::now();
        let (mut reply_seq, res, should_shutdown) = self.handle_command(cmd).await;
        if is_clear_external && was_local_active {
            let lagged = self
                .drain_clear_external_backend_events(backend_rx, backend_open)
                .await;
            if lagged || res.is_err() {
                self.request_backend_state().await;
            }
            reply_seq = self.current_seq();
        }
        let elapsed_ms = started.elapsed().as_millis() as u64;
        match &res {
            Ok(_) => {
                if let Some(label) = cmd_debug {
                    tracing::debug!(
                        target: "daemon::ipc",
                        cmd = %label,
                        seq = reply_seq,
                        elapsed_ms,
                        "ipc command ok"
                    );
                }
            }
            Err(err) => {
                let label = cmd_debug.unwrap_or_else(|| "command".to_owned());
                tracing::warn!(
                    target: "daemon::ipc",
                    cmd = %label,
                    seq = reply_seq,
                    elapsed_ms,
                    error = %err,
                    "ipc command failed"
                );
            }
        }
        let _ = reply.send((reply_seq, res));
        should_shutdown
    }

    /// Executes one client `Command` and returns `(reply_seq, result, should_shutdown)`.
    pub(crate) async fn handle_command(
        &mut self,
        cmd: Command,
    ) -> (u64, Result<ResponseData, IpcError>, bool) {
        let mut trigger_shutdown = false;
        let result = match cmd {
            // --- System & Auth ---
            Command::GetSnapshot => {
                self.drain_sync_events();
                Ok(ResponseData::Snapshot(Box::new(
                    self.build_snapshot().await,
                )))
            }
            Command::GetHealthAndTelemetry => {
                Ok(ResponseData::Health(self.health_telemetry().await))
            }
            Command::GetPlaybackSettings => self
                .store
                .get_playback_settings()
                .map(ResponseData::PlaybackSettings)
                .map_err(map_store_err),
            // Only reached when the corresponding `extras-*` feature is disabled in this build;
            // `ExtrasHub::try_dispatch` handles enabled extras commands before `handle_command`.
            Command::GetUserProfile { .. } => Err(IpcError::BackendUnavailable {
                detail: "extras-profile feature is disabled in this smoothied build".to_owned(),
            }),
            Command::GetCoverArt { .. } => Err(IpcError::BackendUnavailable {
                detail: "extras-art feature is disabled in this smoothied build".to_owned(),
            }),
            Command::GetLyrics { .. } => Err(IpcError::BackendUnavailable {
                detail: "extras-lyrics feature is disabled in this smoothied build".to_owned(),
            }),
            Command::GetBrowseHome { .. } => Err(IpcError::BackendUnavailable {
                detail: "extras-browse feature is disabled in this smoothied build".to_owned(),
            }),
            Command::GetAlbum { .. }
            | Command::GetArtist { .. }
            | Command::GetExternalPlaylist { .. }
            | Command::GetTrack { .. }
            | Command::SearchCatalog { .. } => Err(IpcError::BackendUnavailable {
                detail: "extras-catalog feature is disabled in this smoothied build".to_owned(),
            }),
            Command::GetRecentlyPlayed { .. }
            | Command::GetTopTracks { .. }
            | Command::GetTopArtists { .. }
            | Command::GetSavedAlbums { .. }
            | Command::GetFollowedArtists { .. }
            | Command::SaveToLibrary { .. }
            | Command::RemoveFromLibrary { .. }
            | Command::CheckLibraryContains { .. }
            | Command::UpdatePlaylistDetails { .. } => Err(IpcError::BackendUnavailable {
                detail: "extras-history feature is disabled in this smoothied build".to_owned(),
            }),
            Command::SetPlaybackSettings { mut settings } => {
                settings.initial_volume = settings.initial_volume.min(100);
                settings.audio_device = settings
                    .audio_device
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty());
                match self
                    .store
                    .save_playback_settings(&settings, now_epoch_ms())
                    .map_err(map_store_err)
                {
                    Ok(()) => {
                        self.sync.backend().apply_settings(&settings);
                        Ok(ResponseData::PlaybackSettings(settings))
                    }
                    Err(err) => Err(err),
                }
            }
            Command::StartOAuthLogin {
                client_id,
                redirect_uri,
            } => self.handle_start_oauth_login(client_id, redirect_uri).await,
            Command::ShutdownDaemon => {
                self.persist_runtime_state();
                trigger_shutdown = true;
                Ok(ResponseData::Ack)
            }

            // --- Transport ---
            Command::PlayTracks {
                uris,
                offset,
                position_ms,
            } => {
                self.save_active_context_resume();
                let tracks = self.hydrate_tracks(&uris).await;
                self.sync
                    .play_tracks(tracks, offset, position_ms)
                    .await
                    .map(|()| ResponseData::Ack)
                    .map_err(map_sync_err)
            }
            Command::PlayContext {
                context_uri,
                offset,
                position_ms,
                resume_saved,
                apply_saved_prefs,
            } => {
                self.handle_play_context(
                    context_uri,
                    offset,
                    position_ms,
                    resume_saved,
                    apply_saved_prefs,
                )
                .await
            }
            Command::Pause => self
                .sync
                .pause()
                .await
                .map(|()| ResponseData::Ack)
                .map_err(map_sync_err),
            Command::Resume => self
                .sync
                .resume()
                .await
                .map(|()| ResponseData::Ack)
                .map_err(map_sync_err),
            Command::TogglePlay => self
                .sync
                .toggle_play()
                .await
                .map(|()| ResponseData::Ack)
                .map_err(map_sync_err),
            Command::Next => self
                .sync
                .next()
                .await
                .map(|()| ResponseData::Ack)
                .map_err(map_sync_err),
            Command::Prev => self
                .sync
                .prev()
                .await
                .map(|()| ResponseData::Ack)
                .map_err(map_sync_err),
            Command::Seek { position_ms } => self
                .sync
                .seek(position_ms)
                .await
                .map(|()| ResponseData::Ack)
                .map_err(map_sync_err),
            Command::SetVolume { pct } => self
                .sync
                .set_volume(pct)
                .await
                .map(|()| ResponseData::Ack)
                .map_err(map_sync_err),
            Command::SetShuffle { enabled } => {
                let res = self
                    .sync
                    .set_shuffle(enabled)
                    .await
                    .map(|()| ResponseData::Ack)
                    .map_err(map_sync_err);
                if res.is_ok() {
                    self.persist_active_context_options();
                }
                res
            }
            Command::SetRepeat { mode } => {
                let res = self
                    .sync
                    .set_repeat(mode)
                    .await
                    .map(|()| ResponseData::Ack)
                    .map_err(map_sync_err);
                if res.is_ok() {
                    self.persist_active_context_options();
                }
                res
            }

            // --- Sync & Devices ---
            Command::ListDevices => self.handle_list_devices().await,
            Command::ClaimLocal => match self.sync.claim_local().await {
                Ok(()) => Ok(ResponseData::Ack),
                Err(err) => {
                    if matches!(err, crate::sync::SyncError::LocalDeviceUnavailable) {
                        self.sync.backend().report_recovery_signal(
                            RecoverySignal::RetryIfUnregistered {
                                source: "claim_local",
                            },
                        );
                    }
                    Err(map_sync_err(err))
                }
            },
            Command::TransferTo {
                device_id,
                handoff_queue,
            } => {
                self.save_active_context_resume();
                self.save_current_session_snapshot("Before transfer");
                match self.sync.transfer_to(&device_id, handoff_queue).await {
                    Ok(scratch_id) => {
                        if let Some(id) = scratch_id {
                            let _ = self.store.set_scratch_playlist_id(&id, now_epoch_ms());
                        }
                        Ok(ResponseData::Ack)
                    }
                    Err(err) => Err(map_sync_err(err)),
                }
            }
            Command::ReconcileNow => {
                if !self.sync.backend().is_registered() {
                    self.sync.backend().report_recovery_signal(
                        RecoverySignal::RetryIfUnregistered {
                            source: "reconcile",
                        },
                    );
                }
                self.sync
                    .reconcile_now()
                    .await
                    .map(|()| ResponseData::Ack)
                    .map_err(map_sync_err)
            }
            Command::ListSessionSnapshots => self
                .store
                .list_session_snapshots(MAX_SESSION_SNAPSHOTS_KEPT)
                .map(ResponseData::SessionSnapshots)
                .map_err(map_store_err),
            Command::ResumeSessionSnapshot { id } => self.handle_resume_session_snapshot(id).await,

            // --- Queue ---
            Command::GetQueueSlice { offset, limit } => Ok(ResponseData::QueueSlice(
                self.sync.queue().slice(offset, limit),
            )),
            Command::QueueInsertNext { uris } => {
                let tracks = self.hydrate_tracks(&uris).await;
                let summary = self.sync.queue_mut().insert_next(tracks);
                self.emit_event(Event::QueueChanged(summary.clone()));
                Ok(ResponseData::QueueSummary(summary))
            }
            Command::QueueAppend { uris } => {
                let tracks = self.hydrate_tracks(&uris).await;
                let summary = self.sync.queue_mut().append(tracks);
                self.emit_event(Event::QueueChanged(summary.clone()));
                Ok(ResponseData::QueueSummary(summary))
            }
            Command::QueueRemove { indices } => {
                match self.sync.queue_mut().remove_indices(&indices) {
                    Ok(summary) => {
                        self.emit_event(Event::QueueChanged(summary.clone()));
                        Ok(ResponseData::QueueSummary(summary))
                    }
                    Err(err) => Err(map_builder_err(err)),
                }
            }
            Command::QueueMove { from, to } => match self.sync.queue_mut().move_item(from, to) {
                Ok(summary) => {
                    self.emit_event(Event::QueueChanged(summary.clone()));
                    Ok(ResponseData::QueueSummary(summary))
                }
                Err(err) => Err(map_builder_err(err)),
            },
            Command::QueueTransform { ops } => {
                let summary = self.sync.queue_mut().transform(&ops);
                self.emit_event(Event::QueueChanged(summary.clone()));
                Ok(ResponseData::QueueSummary(summary))
            }
            Command::QueueSetLoopManual { enabled } => {
                let summary = self.sync.queue_mut().set_loop_manual_only(enabled);
                self.emit_event(Event::QueueChanged(summary.clone()));
                Ok(ResponseData::QueueSummary(summary))
            }
            Command::QueueClearExternal => self
                .sync
                .clear_external_queue()
                .await
                .map(|_| ResponseData::QueueSummary(self.sync.queue().summary()))
                .map_err(map_sync_err),
            Command::QueueUndo => match self.sync.queue_mut().undo() {
                Ok(summary) => {
                    self.emit_event(Event::QueueChanged(summary.clone()));
                    Ok(ResponseData::QueueSummary(summary))
                }
                Err(err) => Err(map_builder_err(err)),
            },
            Command::QueueRedo => match self.sync.queue_mut().redo() {
                Ok(summary) => {
                    self.emit_event(Event::QueueChanged(summary.clone()));
                    Ok(ResponseData::QueueSummary(summary))
                }
                Err(err) => Err(map_builder_err(err)),
            },
            Command::QueueSaveAsPlaylist { name, public } => {
                self.handle_queue_save_as_playlist(&name, public).await
            }

            // --- Library (Local SQLite) ---
            Command::SearchLibrary { query, limit } => self
                .store
                .search_tracks(&query, limit.clamp(1, 500))
                .map(ResponseData::Tracks)
                .map_err(map_store_err),
            Command::ListPlaylists => self
                .store
                .list_playlists()
                .map(ResponseData::Playlists)
                .map_err(map_store_err),
            Command::GetPlaylistTracks { playlist_id } => self
                .store
                .get_playlist_tracks(&playlist_id)
                .map(ResponseData::Tracks)
                .map_err(map_store_err),
            Command::GetLikedTracks => self
                .store
                .get_liked_tracks()
                .map(ResponseData::Tracks)
                .map_err(map_store_err),
            Command::TriggerLibrarySync { force_full } => self
                .trigger_library_sync(force_full)
                .map(|()| ResponseData::Ack),
            Command::SetPlaylistLocked {
                playlist_id,
                locked,
            } => self
                .store
                .set_playlist_locked(&playlist_id, locked)
                .map_err(map_store_err)
                .map(|()| {
                    self.stages.sync_lock_state(&playlist_id, locked);
                    self.emit_event(Event::PlaylistsUpdated {
                        changed_ids: vec![playlist_id],
                    });
                    ResponseData::Ack
                }),
            Command::GetContextPrefs { context_uri } => self
                .store
                .get_context_prefs(&context_uri)
                .map(ResponseData::ContextPrefs)
                .map_err(map_store_err),
            Command::SetContextPrefs { context_uri, prefs } => self
                .store
                .set_context_prefs(&context_uri, &prefs, now_epoch_ms())
                .map(|()| ResponseData::Ack)
                .map_err(map_store_err),

            // --- Playlist Staging ---
            Command::StageOpen { playlist_id } => self.handle_stage_open(playlist_id),
            Command::StageGetTracks {
                stage_id,
                offset,
                limit,
            } => self
                .stages
                .get(stage_id)
                .map(|s| ResponseData::Tracks(s.tracks_slice(offset, limit)))
                .map_err(map_builder_err),
            Command::StageTransform { stage_id, ops } => self
                .stages
                .get_mut(stage_id)
                .map(|s| ResponseData::Stage(s.apply_ops(&ops)))
                .map_err(map_builder_err),
            Command::StageSetOp {
                stage_id,
                op,
                other_playlist_id,
            } => match self.store.get_playlist_tracks(&other_playlist_id) {
                Ok(other_tracks) => self
                    .stages
                    .get_mut(stage_id)
                    .map(|s| ResponseData::Stage(s.apply_set_op(op, &other_tracks)))
                    .map_err(map_builder_err),
                Err(err) => Err(map_store_err(err)),
            },
            Command::StageUndo { stage_id } => self
                .stages
                .get_mut(stage_id)
                .and_then(|s| s.undo())
                .map(ResponseData::Stage)
                .map_err(map_builder_err),
            Command::StageRedo { stage_id } => self
                .stages
                .get_mut(stage_id)
                .and_then(|s| s.redo())
                .map(ResponseData::Stage)
                .map_err(map_builder_err),
            Command::StagePreviewDiff { stage_id } => self
                .stages
                .get(stage_id)
                .map(|s| ResponseData::StageDiff(s.diff_preview()))
                .map_err(map_builder_err),
            Command::StageCommit { stage_id } => self.handle_stage_commit(stage_id).await,
            Command::StageDiscard { stage_id } => self
                .stages
                .remove(stage_id)
                .map(|_| ResponseData::Ack)
                .map_err(map_builder_err),
        };

        self.drain_sync_events();
        let reply_seq = self.current_seq();
        (reply_seq, result, trigger_shutdown)
    }

    /// Signals shutdown after the caller's `ShutdownDaemon` reply has been sent.
    pub(crate) fn trigger_shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    /// Processes background task completion messages (delta library sync and OAuth callbacks).
    pub(crate) fn handle_internal(&mut self, msg: InternalMsg) {
        match msg {
            InternalMsg::LibrarySync(sync_msg) => self.handle_library_sync_msg(sync_msg),
            InternalMsg::OAuthCompleted(Ok(())) => {
                self.emit_event(Event::Notice {
                    level: NoticeLevel::Info,
                    code: NoticeCode::AuthRequired,
                    message: "Spotify OAuth authentication succeeded".to_owned(),
                    retry_after_secs: None,
                });
                self.extras.on_authenticated();
                let _ = self.trigger_library_sync(false);
                if self.sync.sync_state() == smoothie_protocol::SyncState::Detached {
                    self.spawn_initial_reconcile();
                }
            }
            InternalMsg::OAuthCompleted(Err(err)) => {
                self.emit_event(Event::Notice {
                    level: NoticeLevel::Error,
                    code: NoticeCode::AuthRequired,
                    message: format!("Spotify OAuth login failed: {err}"),
                    retry_after_secs: None,
                });
            }
            InternalMsg::InitialPlaybackHydrated(remote) => {
                self.sync.hydrate_if_detached(remote);
                self.drain_sync_events();
            }
            InternalMsg::LibraryMutationCompleted {
                reply_seq,
                result,
                reply,
            } => {
                if result.is_ok() {
                    self.liked_mutation_gen = self.liked_mutation_gen.wrapping_add(1);
                    let _ = self.store.clear_liked_tracks_synced_at_ms();
                }
                let _ = reply.send((reply_seq, result));
            }
            InternalMsg::PlaylistDetailsUpdated {
                playlist_id,
                name,
                public,
                reply_seq,
                result,
                reply,
            } => {
                let final_seq = if result.is_ok()
                    && self
                        .store
                        .update_playlist_details(&playlist_id, name.as_deref(), public)
                        .unwrap_or(false)
                {
                    let _ = self.store.rebuild_fts();
                    self.emit_event(Event::PlaylistsUpdated {
                        changed_ids: vec![playlist_id],
                    });
                    self.current_seq()
                } else {
                    reply_seq
                };
                let _ = reply.send((final_seq, result));
            }
        }
    }

    /// Discards transient playback, volume, track, and queue events buffered in `backend_rx`
    /// while `Command::QueueClearExternal` muted and skipped through Spotify's server-side queue,
    /// while still forwarding critical backend lifecycle events.
    ///
    /// Returns `true` if `backend_rx` lagged while draining so the caller can request a fresh
    /// playback snapshot.
    async fn drain_clear_external_backend_events(
        &mut self,
        backend_rx: &mut broadcast::Receiver<BackendEvent>,
        backend_open: &mut bool,
    ) -> bool {
        if !*backend_open {
            return false;
        }
        let mut lagged = false;
        loop {
            match backend_rx.try_recv() {
                Ok(ev) => match ev {
                    BackendEvent::Expired
                    | BackendEvent::Disconnected { .. }
                    | BackendEvent::AuthState { .. }
                    | BackendEvent::RegistrationChanged { .. }
                    | BackendEvent::Ready { .. }
                    | BackendEvent::DeviceChanged { .. } => {
                        self.on_backend_event(ev).await;
                    }
                    BackendEvent::PlaybackState(_)
                    | BackendEvent::PlaybackStatusChanged(_)
                    | BackendEvent::TrackChanged(_)
                    | BackendEvent::ContextChanged(_)
                    | BackendEvent::PositionSync(_)
                    | BackendEvent::OptionsChanged { .. }
                    | BackendEvent::VolumeChanged(_)
                    | BackendEvent::QueueChanged(_)
                    | BackendEvent::CommandFailed { .. } => {}
                },
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                    lagged = true;
                    tracing::warn!(
                        target: "daemon::ipc",
                        skipped,
                        "backend event channel lagged while draining QueueClearExternal transients"
                    );
                }
                Err(broadcast::error::TryRecvError::Closed) => {
                    tracing::warn!(target: "daemon::ipc", "backend event channel closed");
                    *backend_open = false;
                    break;
                }
            }
        }
        lagged
    }

    pub(crate) fn handle_extras_msg(&mut self, msg: crate::extras::ExtrasMsg) {
        match msg {
            crate::extras::ExtrasMsg::UserProfileFetched(profile) => {
                let _ = self.store.save_user_profile(&profile, now_epoch_ms());
                self.emit_event(Event::UserProfileUpdated(profile));
            }
        }
    }

    /// Persists active queue checkpoint, context resume state, and prunes old snapshots.
    pub(crate) fn persist_runtime_state(&mut self) {
        let now = now_epoch_ms();
        let queue = self.sync.queue();
        let checkpoint = PersistedQueueState {
            current: queue.current().map(|t| t.uri.clone()),
            context_uri: queue.context_uri().cloned(),
            manual_queue: queue.manual_queue().iter().map(|t| t.uri.clone()).collect(),
            context_queue: queue
                .context_queue()
                .iter()
                .map(|t| t.uri.clone())
                .collect(),
            manual_cursor: queue.manual_cursor(),
            loop_manual_only: queue.loop_manual_only(),
        };
        let _ = self.store.save_queue_checkpoint(&checkpoint, now);
        self.save_active_context_resume();
        let _ = self
            .store
            .prune_session_snapshots(MAX_SESSION_SNAPSHOTS_KEPT);
    }

    /// Aborts background worker tasks and shuts down the playback backend cleanly.
    pub(crate) async fn shutdown(mut self) {
        self.persist_runtime_state();
        if let Some(handle) = self.sync_task.take() {
            handle.abort();
        }
        if let Some((wrapper, login_abort)) = self.oauth_task.take() {
            login_abort.abort();
            wrapper.abort();
        }
        if let Some(handle) = self.reconcile_task.take() {
            handle.abort();
        }
        self.extras.shutdown();
        self.sync.backend().shutdown().await;
    }

    async fn build_snapshot(&mut self) -> DaemonSnapshot {
        let counts = self
            .store
            .library_counts()
            .unwrap_or(crate::store::LibraryCounts {
                playlists: 0,
                tracks: 0,
                liked_tracks: 0,
                session_snapshots: 0,
            });
        let user_profile = self.extras.cached_user_profile();
        DaemonSnapshot {
            sync_state: self.sync.sync_state(),
            playback: self.sync.playback_state().clone(),
            queue: self.sync.queue().summary(),
            playlist_count: counts.playlists,
            track_count: counts.tracks,
            library_sync: self.library_sync.clone(),
            health: self.health_telemetry().await,
            user_profile,
        }
    }

    async fn health_telemetry(&mut self) -> HealthTelemetry {
        let net_snap = self.net.telemetry_snapshot();
        let backend = self.sync.backend();
        HealthTelemetry {
            soloist_connected: backend.is_connected(),
            soloist_registered: backend.is_registered(),
            soloist_device_id: backend.device_id(),
            soloist_expires_in_days: backend.expires_in_days(),
            oauth_authenticated: self.net.is_authenticated().await,
            http_requests_total: net_snap.http_requests_total,
            http_bytes_rx: net_snap.http_bytes_rx,
            http_429_count: net_snap.http_429_count,
            background_in_flight: net_snap.background_in_flight,
        }
    }

    async fn handle_start_oauth_login(
        &mut self,
        client_id: Option<String>,
        redirect_uri: Option<String>,
    ) -> Result<ResponseData, IpcError> {
        let resolved_client_id = client_id
            .or_else(|| self.cfg.oauth_client_id.clone())
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| IpcError::InvalidArgument {
                detail: "missing Spotify client_id; pass --client-id or set SPOTIFY_CLIENT_ID"
                    .to_owned(),
            })?;
        let resolved_redirect_uri = redirect_uri
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| self.cfg.oauth_redirect_uri.clone());

        self.cfg.oauth_client_id = Some(resolved_client_id.clone());
        self.cfg.oauth_redirect_uri = resolved_redirect_uri.clone();

        // Cancel and drain any previous in-flight OAuth callback listener before re-binding
        // the redirect port so consecutive `auth` calls never fail with Address already in use.
        if let Some((wrapper, login_abort)) = self.oauth_task.take() {
            login_abort.abort();
            let _ = wrapper.await;
        }

        let (url, login_handle) = self
            .net
            .start_oauth_login(resolved_client_id, resolved_redirect_uri)
            .await
            .map_err(map_net_err)?;

        let login_abort = login_handle.abort_handle();
        let tx = self.internal_tx.clone();
        let wrapper = tokio::spawn(async move {
            match login_handle.await {
                Ok(res) => {
                    let _ = tx.send(InternalMsg::OAuthCompleted(res));
                }
                Err(err) if err.is_cancelled() => {}
                Err(err) => {
                    let _ = tx.send(InternalMsg::OAuthCompleted(Err(NetError::AuthFailed(
                        format!("oauth callback task failed: {err}"),
                    ))));
                }
            }
        });
        self.oauth_task = Some((wrapper, login_abort));

        Ok(ResponseData::OAuthUrl { url })
    }

    async fn handle_play_context(
        &mut self,
        context_uri: ContextUri,
        offset: Option<smoothie_protocol::Offset>,
        position_ms: u64,
        resume_saved: bool,
        apply_saved_prefs: bool,
    ) -> Result<ResponseData, IpcError> {
        // Only snapshot the previous context when switching away to a different one; otherwise
        // `PlayContext { resume_saved: true }` for the active context would clobber its own saved
        // resume checkpoint right before reading it.
        if self.sync.playback_state().context_uri.as_ref() != Some(&context_uri) {
            self.save_active_context_resume();
        }

        let saved_resume = self
            .store
            .get_context_resume_state(&context_uri)
            .map_err(map_store_err)?;
        let context_tracks = parse_playlist_context_id(&context_uri)
            .and_then(|pid| self.store.get_playlist_tracks(&pid).ok());
        let has_context_tracks = context_tracks.as_ref().is_some_and(|t| !t.is_empty());

        let mut eff_offset = offset;
        let mut eff_pos = position_ms;
        if resume_saved
            && eff_offset.is_none()
            && eff_pos == 0
            && let Some(resume) = &saved_resume
            && let Some(last_uri) = &resume.prefs.last_track_uri
            && let Some(tracks) = &context_tracks
            && let Some(track) = tracks
                .iter()
                .find(|t| track_matches_uri_or_relink(t, last_uri))
        {
            let uri = track
                .linked_from_uri
                .clone()
                .unwrap_or_else(|| track.uri.clone());
            eff_offset = Some(smoothie_protocol::Offset::Uri(uri));
            eff_pos = resume.prefs.last_position_ms;
        }

        let prefs_to_apply = if apply_saved_prefs {
            saved_resume.as_ref().map(|r| r.prefs.clone())
        } else {
            None
        };

        self.sync
            .play_context(
                context_uri.clone(),
                eff_offset,
                eff_pos,
                prefs_to_apply,
                context_tracks,
            )
            .await
            .map_err(map_sync_err)?;

        if resume_saved
            && let Some(resume) = saved_resume
            && (!resume.queue.is_empty() || resume.loop_manual_only)
        {
            let mut manual_uris = Vec::new();
            let mut context_uris = Vec::new();
            for item in &resume.queue {
                match item.layer {
                    QueueLayer::Manual => manual_uris.push(item.uri.clone()),
                    QueueLayer::Context => context_uris.push(item.uri.clone()),
                    QueueLayer::ExternalQueue => {}
                }
            }
            let manual_tracks = self.hydrate_tracks(&manual_uris).await;
            let saved_ctx_tracks = if context_uris.is_empty() {
                self.sync.queue().context_queue().to_vec()
            } else {
                self.hydrate_tracks(&context_uris).await
            };
            let default_ctx = self.sync.queue().context_queue();
            let saved_ctx_differs = has_context_tracks
                && !context_uris.is_empty()
                && (saved_ctx_tracks.len() != default_ctx.len()
                    || saved_ctx_tracks
                        .iter()
                        .zip(default_ctx.iter())
                        .any(|(a, b)| a.uri != b.uri));
            let should_mark_dirty =
                !manual_tracks.is_empty() || resume.loop_manual_only || saved_ctx_differs;
            let current = self.sync.playback_state().item.clone();
            let mut summary = self.sync.queue_mut().restore_checkpoint(
                Some(context_uri),
                current,
                manual_tracks,
                saved_ctx_tracks,
                None,
                resume.loop_manual_only,
            );
            if should_mark_dirty {
                self.sync.queue_mut().mark_dirty();
                summary = self.sync.queue().summary();
            }
            self.emit_event(Event::QueueChanged(summary));
        }

        Ok(ResponseData::Ack)
    }

    async fn handle_list_devices(&mut self) -> Result<ResponseData, IpcError> {
        let mut devices = self.net.list_devices().await.map_err(map_net_err)?;
        let local_id = self.sync.backend().device_id();
        let mut local_present = false;
        for dev in &mut devices {
            let is_local = local_id.as_ref() == Some(&dev.id);
            dev.is_local = is_local;
            if is_local {
                local_present = true;
            }
        }
        // `GET /me/player/devices` succeeded yet omitted our local Soloist device ID; let the
        // supervisor wake from backoff or restart a drifted Soloist once past grace and cooldown.
        if !local_present {
            self.sync
                .backend()
                .report_recovery_signal(RecoverySignal::WebApiMissingFromDevices);
        }
        Ok(ResponseData::Devices(devices))
    }

    async fn handle_resume_session_snapshot(
        &mut self,
        id: smoothie_protocol::SnapshotId,
    ) -> Result<ResponseData, IpcError> {
        let record = self
            .store
            .get_session_snapshot(id)
            .map_err(map_store_err)?
            .ok_or_else(|| IpcError::NotFound {
                detail: format!("session snapshot {}", id.0),
            })?;

        self.save_active_context_resume();

        let mut manual_uris = Vec::new();
        let mut context_uris = Vec::new();
        for item in &record.queue {
            match item.layer {
                QueueLayer::Manual => manual_uris.push(item.uri.clone()),
                QueueLayer::Context | QueueLayer::ExternalQueue => {
                    context_uris.push(item.uri.clone());
                }
            }
        }
        let manual_tracks = self.hydrate_tracks(&manual_uris).await;
        let context_tracks = self.hydrate_tracks(&context_uris).await;

        let mut materialize_builder = QueueBuilder::new();
        materialize_builder.restore_checkpoint(
            record.summary.context_uri.clone(),
            Some(record.summary.track.clone()),
            manual_tracks.clone(),
            context_tracks.clone(),
            None,
            record.summary.loop_manual_only,
        );
        let play_list = materialize_builder.materialized_tracks(DIRECT_URI_PLAY_LIMIT, false);

        self.sync
            .play_tracks(play_list, 0, record.summary.position_ms)
            .await
            .map_err(map_sync_err)?;

        let summary = self.sync.queue_mut().restore_checkpoint(
            record.summary.context_uri.clone(),
            Some(record.summary.track),
            manual_tracks,
            context_tracks,
            None,
            record.summary.loop_manual_only,
        );
        self.emit_event(Event::QueueChanged(summary));

        let _ = self.sync.set_shuffle(record.summary.shuffle).await;
        let _ = self.sync.set_repeat(record.summary.repeat).await;
        Ok(ResponseData::Ack)
    }

    async fn handle_queue_save_as_playlist(
        &mut self,
        name: &str,
        public: bool,
    ) -> Result<ResponseData, IpcError> {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err(IpcError::InvalidArgument {
                detail: "playlist name must not be empty".to_owned(),
            });
        }

        let tracks = self.sync.queue().save_as_playlist_tracks();
        let mut meta = self
            .net
            .create_playlist(trimmed, "Saved from Smoothie queue", public)
            .await
            .map_err(map_net_err)?;

        if !tracks.is_empty() {
            let uris: Vec<TrackUri> = tracks.iter().map(|t| t.uri.clone()).collect();
            let plan = plan_naive_replace(&uris);
            let final_snap = self
                .net
                .apply_playlist_write_plan(&meta.id, Some(&meta.snapshot_id), &plan)
                .await
                .map_err(map_net_err)?;
            meta.snapshot_id = final_snap;
        }

        let stored_items: Vec<StoredPlaylistTrack> = tracks
            .into_iter()
            .map(|track| StoredPlaylistTrack {
                track,
                added_at: None,
            })
            .collect();
        let track_count = stored_items.len() as u32;
        self.store
            .upsert_playlist_with_items(&meta, &stored_items, now_epoch_ms())
            .map_err(map_store_err)?;
        let _ = self.store.rebuild_fts();

        let summary = PlaylistSummary {
            id: meta.id.clone(),
            name: meta.name,
            owner_name: meta.owner_name,
            snapshot_id: meta.snapshot_id,
            track_count,
            public: meta.public,
            collaborative: meta.collaborative,
            locked: false,
            playback_prefs: None,
            cover_url: meta.cover_url,
        };
        self.emit_event(Event::PlaylistsUpdated {
            changed_ids: vec![meta.id],
        });
        Ok(ResponseData::PlaylistCreated(summary))
    }

    fn handle_stage_open(&mut self, playlist_id: PlaylistId) -> Result<ResponseData, IpcError> {
        let locked = self
            .store
            .is_playlist_locked(&playlist_id)
            .map_err(map_store_err)?;
        let tracks = self
            .store
            .get_playlist_tracks(&playlist_id)
            .map_err(map_store_err)?;
        let summary = self.stages.open(playlist_id, tracks, locked);
        Ok(ResponseData::Stage(summary))
    }

    async fn handle_stage_commit(
        &mut self,
        stage_id: smoothie_protocol::StageId,
    ) -> Result<ResponseData, IpcError> {
        let (playlist_id, plan, final_tracks) = {
            let stage = self.stages.get(stage_id).map_err(map_builder_err)?;
            let plan = stage.prepare_commit().map_err(map_builder_err)?;
            (
                stage.playlist_id().clone(),
                plan,
                stage.current_tracks().to_vec(),
            )
        };

        // Re-check SQLite lock directly as defense in depth before issuing any Web API write.
        if self
            .store
            .is_playlist_locked(&playlist_id)
            .map_err(map_store_err)?
        {
            return Err(IpcError::PlaylistLocked { playlist_id });
        }

        if plan.total_calls() > 0 {
            // Omit the SQLite snapshot_id on the first write op: `GET /me/playlists` edge caching
            // can lag behind `GET /playlists/{id}/items`, and Spotify treats `DELETE` with an
            // older `snapshot_id` as a silent HTTP 200 no-op if the item did not exist at that
            // older snapshot. Subsequent ops in the plan still chain the authoritative
            // `snapshot_id` returned by each write response.
            let new_snap = match self
                .net
                .apply_playlist_write_plan(&playlist_id, None, &plan)
                .await
            {
                Ok(snap) => snap,
                Err(NetError::PartialWritePlan {
                    completed_ops,
                    cause,
                    ..
                }) => {
                    if completed_ops > 0 {
                        let applied = completed_ops.min(plan.ops.len());
                        let _ = self
                            .stages
                            .advance_original_by_ops(stage_id, &plan.ops[..applied]);
                        let _ = self.store.clear_playlist_snapshot_id(&playlist_id);
                    }
                    return Err(map_net_err(*cause));
                }
                Err(err) => return Err(map_net_err(err)),
            };

            let stored_items: Vec<StoredPlaylistTrack> = final_tracks
                .into_iter()
                .map(|track| StoredPlaylistTrack {
                    track,
                    added_at: None,
                })
                .collect();
            self.store
                .commit_local_playlist_items(&playlist_id, &new_snap, &stored_items, now_epoch_ms())
                .map_err(map_store_err)?;

            self.emit_event(Event::PlaylistsUpdated {
                changed_ids: vec![playlist_id],
            });
        }

        let _ = self.stages.remove(stage_id);
        Ok(ResponseData::Ack)
    }

    fn trigger_library_sync(&mut self, force_full: bool) -> Result<(), IpcError> {
        if self.library_sync_running {
            if force_full {
                self.pending_force_full = true;
            }
            return Ok(());
        }
        let existing = self
            .store
            .stored_playlist_snapshots()
            .map_err(map_store_err)?;
        let liked_synced_at_ms = self
            .store
            .get_liked_tracks_synced_at_ms()
            .map_err(map_store_err)?;
        let now = now_epoch_ms();
        let skip_liked_tracks = !force_full
            && liked_synced_at_ms
                .is_some_and(|ts| now >= ts && now.saturating_sub(ts) < LIKED_TRACKS_DELTA_TTL_MS);

        self.library_sync_running = true;
        self.sync_liked_mutation_gen = self.liked_mutation_gen;
        self.sync_changed_playlists.clear();
        self.sync_pruned_any = false;
        self.library_sync.phase = LibrarySyncPhase::Running;
        self.library_sync.synced_playlists = 0;
        self.library_sync.total_playlists = existing.len() as u32;
        self.emit_event(Event::LibrarySyncProgress(self.library_sync.clone()));

        let (sync_tx, mut sync_rx) = mpsc::unbounded_channel();
        let internal_tx = self.internal_tx.clone();
        tokio::spawn(async move {
            while let Some(msg) = sync_rx.recv().await {
                if internal_tx.send(InternalMsg::LibrarySync(msg)).is_err() {
                    break;
                }
            }
        });

        self.sync_task = Some(spawn_library_sync(
            self.net.clone(),
            existing,
            force_full,
            skip_liked_tracks,
            sync_tx,
        ));
        Ok(())
    }

    fn handle_library_sync_msg(&mut self, msg: LibrarySyncMsg) {
        let now = now_epoch_ms();
        match msg {
            LibrarySyncMsg::Discovered {
                total_playlists,
                unchanged,
                live_ids,
            } => {
                self.library_sync.total_playlists = total_playlists;
                for pl in &unchanged {
                    let _ = self
                        .store
                        .touch_playlist_meta(&pl.meta, pl.track_count, now);
                }
                self.library_sync.synced_playlists = unchanged.len() as u32;
                if let Ok(pruned) = self.store.prune_removed_playlists(&live_ids)
                    && pruned > 0
                {
                    self.sync_pruned_any = true;
                }
                self.emit_event(Event::LibrarySyncProgress(self.library_sync.clone()));
            }
            LibrarySyncMsg::PlaylistFetched { meta, items } => {
                let pid = meta.id.clone();
                if self
                    .store
                    .upsert_playlist_with_items(&meta, &items, now)
                    .is_ok()
                {
                    self.sync_changed_playlists.push(pid);
                    self.library_sync.synced_playlists = self
                        .library_sync
                        .synced_playlists
                        .saturating_add(1)
                        .min(self.library_sync.total_playlists);
                }
                self.emit_event(Event::LibrarySyncProgress(self.library_sync.clone()));
            }
            LibrarySyncMsg::PlaylistFailed { playlist_id, error } => {
                self.emit_event(Event::Notice {
                    level: NoticeLevel::Warning,
                    code: NoticeCode::LibrarySyncFailed,
                    message: format!("failed to sync playlist {playlist_id}: {error}"),
                    retry_after_secs: None,
                });
            }
            LibrarySyncMsg::LikedTracksFetched { items } => {
                if self.liked_mutation_gen == self.sync_liked_mutation_gen
                    && self.store.replace_liked_tracks(&items).is_ok()
                {
                    let _ = self.store.set_liked_tracks_synced_at_ms(now);
                }
            }
            LibrarySyncMsg::Finished { completed_ms } => {
                let _ = self.store.rebuild_fts();
                let _ = self.store.set_last_library_sync_ms(completed_ms);
                self.library_sync.phase = LibrarySyncPhase::Idle;
                self.library_sync.last_completed_ms = Some(completed_ms);
                self.library_sync_running = false;
                self.emit_event(Event::LibrarySyncProgress(self.library_sync.clone()));

                let changed_ids = std::mem::take(&mut self.sync_changed_playlists);
                if !changed_ids.is_empty() || self.sync_pruned_any {
                    self.sync_pruned_any = false;
                    self.emit_event(Event::PlaylistsUpdated { changed_ids });
                }
                if std::mem::take(&mut self.pending_force_full) {
                    let _ = self.trigger_library_sync(true);
                }
            }
            LibrarySyncMsg::Failed { error } => {
                self.library_sync.phase = LibrarySyncPhase::Failed;
                self.library_sync_running = false;
                self.emit_event(Event::LibrarySyncProgress(self.library_sync.clone()));
                if !self.sync_changed_playlists.is_empty() || self.sync_pruned_any {
                    let _ = self.store.rebuild_fts();
                    let changed_ids = std::mem::take(&mut self.sync_changed_playlists);
                    self.sync_pruned_any = false;
                    self.emit_event(Event::PlaylistsUpdated { changed_ids });
                }
                self.emit_event(Event::Notice {
                    level: NoticeLevel::Warning,
                    code: NoticeCode::LibrarySyncFailed,
                    message: error,
                    retry_after_secs: None,
                });
                if std::mem::take(&mut self.pending_force_full) {
                    let _ = self.trigger_library_sync(true);
                }
            }
        }
    }

    fn save_active_context_resume(&mut self) {
        if let Some((ctx, write)) = self.sync.capture_context_resume_state() {
            let _ = self
                .store
                .save_context_resume_state(&ctx, &write, now_epoch_ms());
        }
    }

    fn persist_active_context_options(&mut self) {
        let pb = self.sync.playback_state();
        let Some(ctx) = pb.context_uri.as_ref() else {
            return;
        };
        if is_synthetic_webapi_context(Some(ctx)) {
            return;
        }
        let prefs = smoothie_protocol::ContextPlaybackPrefs {
            shuffle: pb.shuffle,
            repeat: pb.repeat,
            last_track_uri: None,
            last_position_ms: 0,
            has_saved_queue: false,
        };
        let _ = self.store.set_context_prefs(ctx, &prefs, now_epoch_ms());
    }

    fn save_current_session_snapshot(&mut self, label: &str) {
        if let Some(snap) = self.sync.capture_session_snapshot(label.to_owned(), None) {
            let _ = self.store.save_session_snapshot(&snap);
            let _ = self
                .store
                .prune_session_snapshots(MAX_SESSION_SNAPSHOTS_KEPT);
        }
    }

    fn hydrate_track_local(&self, uri: &TrackUri) -> TrackSummary {
        self.store
            .get_track_by_uri_or_relink(uri)
            .ok()
            .flatten()
            .unwrap_or_else(|| placeholder_track(uri))
    }

    async fn hydrate_tracks(&mut self, uris: &[TrackUri]) -> Vec<TrackSummary> {
        let mut out = Vec::with_capacity(uris.len());
        let mut fetched_to_cache = Vec::new();
        for uri in uris {
            if let Ok(Some(found)) = self.store.get_track_by_uri_or_relink(uri) {
                out.push(found);
                continue;
            }
            if let Some(track_id) = uri.as_str().strip_prefix("spotify:track:")
                && !track_id.is_empty()
                && let Ok(remote) = self
                    .net
                    .get_track(track_id, PriorityLane::Interactive)
                    .await
            {
                fetched_to_cache.push(remote.clone());
                out.push(remote);
                continue;
            }
            out.push(placeholder_track(uri));
        }
        if !fetched_to_cache.is_empty() {
            let _ = self.store.upsert_tracks(&fetched_to_cache);
        }
        out
    }
}

fn parse_playlist_context_id(ctx: &ContextUri) -> Option<PlaylistId> {
    ctx.as_str()
        .strip_prefix("spotify:playlist:")
        .filter(|s| !s.is_empty())
        .map(PlaylistId::from)
}

fn placeholder_track(uri: &TrackUri) -> TrackSummary {
    TrackSummary {
        uri: uri.clone(),
        media_type: MediaType::from_uri_and_entity(uri.as_str(), None),
        linked_from_uri: None,
        isrc: None,
        name: uri.as_str().to_owned(),
        artists: Vec::new(),
        album: AlbumRef {
            id: None,
            name: String::new(),
        },
        duration_ms: 0,
        explicit: false,
        release_year: None,
        cover_url: None,
    }
}
