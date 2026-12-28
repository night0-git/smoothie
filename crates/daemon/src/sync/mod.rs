//! Deterministic Spotify Connect synchronization, transfer, and playback state machine.
//!
//! Coordinates `PlaybackBackend`, `NetClient`, and `QueueBuilder` behind explicit states
//! (`Detached`, `RemoteActive`, `ClaimingLocal`, `LocalActive`, `TransferringOut`, `Reconciling`)
//! with single-in-flight transfer gating and zero-poll remote tracking.

pub mod engine;
pub mod state;

pub use engine::SyncEngine;
pub use state::{
    DEFAULT_CONFIRM_TIMEOUT, DEFAULT_TRANSFER_COOLDOWN, SCRATCH_PLAYLIST_NAME, SyncConfig,
    SyncError, is_synthetic_webapi_context, now_epoch_ms, project_anchor_ms,
};

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use smoothie_protocol::{
        AlbumId, AlbumRef, ArtistId, ArtistRef, ContextPlaybackPrefs, ContextUri, DeviceId,
        DeviceInfo, Event, MediaType, NoticeCode, PlaybackStatus, PlaylistId, PositionAnchor,
        RepeatMode, SyncState, TrackSummary, TrackUri,
    };
    use tokio::sync::{broadcast, mpsc};

    use super::*;
    use crate::builder::{DIRECT_URI_PLAY_LIMIT, WritePlan};
    use crate::net::{
        NetClient, NetError, PriorityLane, RemotePlayback, RemotePlaylistMeta, RemoteQueue,
    };
    use crate::playback::{
        BackendEvent, BackendPlaybackSnapshot, BackendQueueItem, BackendQueueSnapshot,
        BackendQueueSource, PlaybackBackend, PlaybackError,
    };
    use crate::store::{PlaylistWriteMeta, StoredPlaylistTrack};

    fn mk_track(id: &str) -> TrackSummary {
        TrackSummary {
            uri: TrackUri::from(format!("spotify:track:{id}")),
            media_type: MediaType::Track,
            linked_from_uri: None,
            isrc: None,
            name: format!("Track {id}"),
            artists: vec![ArtistRef {
                id: Some(ArtistId::from("art_1")),
                name: "Artist One".to_owned(),
            }],
            album: AlbumRef {
                id: Some(AlbumId::from("alb_1")),
                name: "Album One".to_owned(),
            },
            duration_ms: 200_000,
            explicit: false,
            release_year: Some(2025),
            cover_url: None,
        }
    }

    #[derive(Debug, Default)]
    struct MockBackendState {
        device_id: Option<DeviceId>,
        connected: bool,
        registered: bool,
        emit_restore_events: bool,
        activates: usize,
        fail_next_activate: bool,
        pauses: usize,
        skip_nexts: usize,
        request_states: usize,
        volumes: Vec<u8>,
        shuffles: Vec<bool>,
        repeats: Vec<RepeatMode>,
        call_log: Vec<String>,
        queue_snapshot: BackendQueueSnapshot,
        skip_tracks: Vec<TrackSummary>,
        skip_events: VecDeque<BackendEvent>,
        recovery_signals: Vec<crate::playback::RecoverySignal>,
    }

    #[derive(Clone)]
    struct MockBackend {
        state: Arc<Mutex<MockBackendState>>,
        event_tx: broadcast::Sender<BackendEvent>,
    }

    impl MockBackend {
        fn new(device_id: &str) -> Self {
            let (event_tx, _) = broadcast::channel(64);
            Self {
                state: Arc::new(Mutex::new(MockBackendState {
                    device_id: Some(DeviceId::from(device_id)),
                    connected: true,
                    registered: true,
                    emit_restore_events: true,
                    ..Default::default()
                })),
                event_tx,
            }
        }

        fn set_queue_snapshot(&self, snap: BackendQueueSnapshot) {
            self.state.lock().unwrap().queue_snapshot = snap;
        }

        fn set_skip_tracks(&self, tracks: Vec<TrackSummary>) {
            self.state.lock().unwrap().skip_tracks = tracks;
        }
    }

    impl PlaybackBackend for MockBackend {
        fn device_id(&self) -> Option<DeviceId> {
            self.state.lock().unwrap().device_id.clone()
        }

        fn expires_in_days(&self) -> Option<i32> {
            Some(60)
        }

        fn is_connected(&self) -> bool {
            self.state.lock().unwrap().connected
        }

        fn is_registered(&self) -> bool {
            let st = self.state.lock().unwrap();
            st.connected && st.registered
        }

        fn mark_unregistered(&self) {
            self.state.lock().unwrap().registered = false;
        }

        fn report_recovery_signal(&self, signal: crate::playback::RecoverySignal) {
            self.state.lock().unwrap().recovery_signals.push(signal);
        }

        fn subscribe(&self) -> broadcast::Receiver<BackendEvent> {
            self.event_tx.subscribe()
        }

        async fn activate(&self) -> Result<(), PlaybackError> {
            let mut st = self.state.lock().unwrap();
            st.activates += 1;
            if st.fail_next_activate {
                st.fail_next_activate = false;
                return Err(PlaybackError::WebSocket(
                    "simulated activate failure".to_owned(),
                ));
            }
            Ok(())
        }

        async fn deactivate(&self) -> Result<(), PlaybackError> {
            Ok(())
        }

        async fn resume(&self) -> Result<(), PlaybackError> {
            Ok(())
        }

        async fn pause(&self) -> Result<(), PlaybackError> {
            let emit = {
                let mut st = self.state.lock().unwrap();
                st.pauses += 1;
                st.call_log.push("pause".to_owned());
                st.emit_restore_events
            };
            if emit {
                let _ = self
                    .event_tx
                    .send(BackendEvent::PlaybackStatusChanged(PlaybackStatus::Paused));
            }
            Ok(())
        }

        async fn skip_next(&self) -> Result<(), PlaybackError> {
            let ev = {
                let mut st = self.state.lock().unwrap();
                st.skip_nexts += 1;
                st.call_log.push("skip_next".to_owned());
                if let Some(ev) = st.skip_events.pop_front() {
                    Some(ev)
                } else if st.skip_tracks.is_empty() {
                    None
                } else {
                    Some(BackendEvent::TrackChanged(Some(st.skip_tracks.remove(0))))
                }
            };
            if let Some(ev) = ev {
                let _ = self.event_tx.send(ev);
            }
            Ok(())
        }

        async fn skip_prev(&self) -> Result<(), PlaybackError> {
            Ok(())
        }

        async fn seek(&self, _position_ms: u64) -> Result<(), PlaybackError> {
            Ok(())
        }

        async fn set_volume(&self, pct: u8) -> Result<(), PlaybackError> {
            let emit = {
                let mut st = self.state.lock().unwrap();
                st.volumes.push(pct);
                st.call_log.push(format!("set_volume:{pct}"));
                st.emit_restore_events
            };
            if emit {
                let _ = self.event_tx.send(BackendEvent::VolumeChanged(pct));
            }
            Ok(())
        }

        async fn set_shuffle(&self, enabled: bool) -> Result<(), PlaybackError> {
            self.state.lock().unwrap().shuffles.push(enabled);
            Ok(())
        }

        async fn set_repeat(&self, mode: RepeatMode) -> Result<(), PlaybackError> {
            self.state.lock().unwrap().repeats.push(mode);
            Ok(())
        }

        async fn request_state(&self) -> Result<(), PlaybackError> {
            let mut st = self.state.lock().unwrap();
            st.request_states += 1;
            st.call_log.push("request_state".to_owned());
            Ok(())
        }

        async fn fetch_queue(&self, _limit: usize) -> Result<BackendQueueSnapshot, PlaybackError> {
            Ok(self.state.lock().unwrap().queue_snapshot.clone())
        }

        async fn shutdown(&self) {}
    }

    #[derive(Debug, Default)]
    struct MockNetState {
        transfers: Vec<(DeviceId, bool)>,
        fail_next_transfer: bool,
        transfer_err_queue: VecDeque<(u16, String)>,
        play_uris_calls: Vec<(Option<DeviceId>, Vec<TrackUri>, usize, u64)>,
        play_uris_err_queue: VecDeque<(u16, String)>,
        play_context_calls: Vec<(
            Option<DeviceId>,
            ContextUri,
            Option<smoothie_protocol::Offset>,
            u64,
        )>,
        play_context_err_queue: VecDeque<(u16, String)>,
        pauses: Vec<Option<DeviceId>>,
        pause_err_queue: VecDeque<(u16, String)>,
        resumes: Vec<Option<DeviceId>>,
        volumes: Vec<(Option<DeviceId>, u8)>,
        shuffles: Vec<(Option<DeviceId>, bool)>,
        repeats: Vec<(Option<DeviceId>, RepeatMode)>,
        created_playlists: usize,
        write_plans: usize,
        fail_next_play_uris: bool,
        remote_playback: Option<RemotePlayback>,
    }

    #[derive(Clone)]
    struct MockNet {
        state: Arc<Mutex<MockNetState>>,
        backend_tx: Option<broadcast::Sender<BackendEvent>>,
    }

    impl MockNet {
        fn new(backend_tx: Option<broadcast::Sender<BackendEvent>>) -> Self {
            Self {
                state: Arc::new(Mutex::new(MockNetState::default())),
                backend_tx,
            }
        }
    }

    impl NetClient for MockNet {
        async fn list_devices(&self) -> Result<Vec<DeviceInfo>, NetError> {
            Ok(Vec::new())
        }

        async fn get_current_user_profile(
            &self,
            _lane: PriorityLane,
        ) -> Result<smoothie_protocol::UserProfile, NetError> {
            Ok(smoothie_protocol::UserProfile {
                id: "synthetic_user".to_owned(),
                display_name: Some("Synthetic User".to_owned()),
                avatar_url: None,
                product: Some("premium".to_owned()),
                country: Some("US".to_owned()),
            })
        }

        async fn get_playback_state(
            &self,
            _lane: PriorityLane,
        ) -> Result<Option<RemotePlayback>, NetError> {
            Ok(self.state.lock().unwrap().remote_playback.clone())
        }

        async fn get_player_queue(&self, _lane: PriorityLane) -> Result<RemoteQueue, NetError> {
            Ok(RemoteQueue {
                currently_playing: None,
                queue: Vec::new(),
            })
        }

        async fn transfer_playback(
            &self,
            device_id: &DeviceId,
            play: bool,
        ) -> Result<(), NetError> {
            let mut st = self.state.lock().unwrap();
            if st.fail_next_transfer {
                st.fail_next_transfer = false;
                return Err(NetError::Api {
                    status: 502,
                    message: "simulated transfer error".to_owned(),
                });
            }
            if let Some((status, message)) = st.transfer_err_queue.pop_front() {
                return Err(NetError::Api { status, message });
            }
            st.transfers.push((device_id.clone(), play));
            Ok(())
        }

        async fn play_uris(
            &self,
            device_id: Option<&DeviceId>,
            uris: &[TrackUri],
            offset: usize,
            position_ms: u64,
        ) -> Result<(), NetError> {
            {
                let mut st = self.state.lock().unwrap();
                if st.fail_next_play_uris {
                    st.fail_next_play_uris = false;
                    return Err(NetError::Api {
                        status: 502,
                        message: "simulated error".to_owned(),
                    });
                }
                if let Some((status, message)) = st.play_uris_err_queue.pop_front() {
                    st.play_uris_calls.push((
                        device_id.cloned(),
                        uris.to_vec(),
                        offset,
                        position_ms,
                    ));
                    return Err(NetError::Api { status, message });
                }
                st.play_uris_calls
                    .push((device_id.cloned(), uris.to_vec(), offset, position_ms));
            }
            if let Some(tx) = &self.backend_tx
                && let Some(first) = uris.get(offset)
            {
                let mut tr = mk_track("restored");
                tr.uri = first.clone();
                let _ = tx.send(BackendEvent::TrackChanged(Some(tr)));
            }
            Ok(())
        }

        async fn play_context(
            &self,
            device_id: Option<&DeviceId>,
            context_uri: &ContextUri,
            offset: Option<&smoothie_protocol::Offset>,
            position_ms: u64,
        ) -> Result<(), NetError> {
            let mut st = self.state.lock().unwrap();
            st.play_context_calls.push((
                device_id.cloned(),
                context_uri.clone(),
                offset.cloned(),
                position_ms,
            ));
            if let Some((status, message)) = st.play_context_err_queue.pop_front() {
                return Err(NetError::Api { status, message });
            }
            Ok(())
        }

        async fn pause(&self, device_id: Option<&DeviceId>) -> Result<(), NetError> {
            let mut st = self.state.lock().unwrap();
            st.pauses.push(device_id.cloned());
            if let Some((status, message)) = st.pause_err_queue.pop_front() {
                return Err(NetError::Api { status, message });
            }
            Ok(())
        }

        async fn resume(&self, device_id: Option<&DeviceId>) -> Result<(), NetError> {
            self.state.lock().unwrap().resumes.push(device_id.cloned());
            Ok(())
        }

        async fn next_track(&self, _device_id: Option<&DeviceId>) -> Result<(), NetError> {
            Ok(())
        }

        async fn prev_track(&self, _device_id: Option<&DeviceId>) -> Result<(), NetError> {
            Ok(())
        }

        async fn seek(
            &self,
            _device_id: Option<&DeviceId>,
            _position_ms: u64,
        ) -> Result<(), NetError> {
            Ok(())
        }

        async fn set_volume(&self, device_id: Option<&DeviceId>, pct: u8) -> Result<(), NetError> {
            self.state
                .lock()
                .unwrap()
                .volumes
                .push((device_id.cloned(), pct));
            Ok(())
        }

        async fn set_shuffle(
            &self,
            device_id: Option<&DeviceId>,
            enabled: bool,
        ) -> Result<(), NetError> {
            self.state
                .lock()
                .unwrap()
                .shuffles
                .push((device_id.cloned(), enabled));
            Ok(())
        }

        async fn set_repeat(
            &self,
            device_id: Option<&DeviceId>,
            mode: RepeatMode,
        ) -> Result<(), NetError> {
            self.state
                .lock()
                .unwrap()
                .repeats
                .push((device_id.cloned(), mode));
            Ok(())
        }

        async fn get_recently_played(&self, _limit: usize) -> Result<Vec<TrackSummary>, NetError> {
            Ok(Vec::new())
        }

        async fn get_track(
            &self,
            track_id: &str,
            _lane: PriorityLane,
        ) -> Result<TrackSummary, NetError> {
            Ok(mk_track(track_id))
        }

        async fn fetch_album_tracks(
            &self,
            _album_id: &AlbumId,
            _lane: PriorityLane,
        ) -> Result<Vec<TrackSummary>, NetError> {
            Ok(Vec::new())
        }

        async fn list_user_playlists(
            &self,
            _lane: PriorityLane,
        ) -> Result<Vec<RemotePlaylistMeta>, NetError> {
            Ok(Vec::new())
        }

        async fn fetch_playlist_items(
            &self,
            _playlist_id: &PlaylistId,
            _lane: PriorityLane,
        ) -> Result<Vec<StoredPlaylistTrack>, NetError> {
            Ok(Vec::new())
        }

        async fn fetch_liked_tracks(
            &self,
            _lane: PriorityLane,
        ) -> Result<Vec<StoredPlaylistTrack>, NetError> {
            Ok(Vec::new())
        }

        async fn get_top_tracks(
            &self,
            _time_range: &str,
            _limit: usize,
            _lane: PriorityLane,
        ) -> Result<Vec<TrackSummary>, NetError> {
            Ok(Vec::new())
        }

        async fn get_top_artists(
            &self,
            _time_range: &str,
            _limit: usize,
            _lane: PriorityLane,
        ) -> Result<Vec<smoothie_protocol::ArtistSummary>, NetError> {
            Ok(Vec::new())
        }

        async fn get_saved_albums(
            &self,
            _limit: usize,
            _offset: usize,
            _lane: PriorityLane,
        ) -> Result<Vec<smoothie_protocol::AlbumSummary>, NetError> {
            Ok(Vec::new())
        }

        async fn get_followed_artists(
            &self,
            _limit: usize,
            _after: Option<&str>,
            _lane: PriorityLane,
        ) -> Result<smoothie_protocol::FollowedArtistsPage, NetError> {
            Ok(smoothie_protocol::FollowedArtistsPage {
                artists: Vec::new(),
                next_cursor: None,
            })
        }

        async fn get_album_detail(
            &self,
            _album_id: &AlbumId,
            _lane: PriorityLane,
        ) -> Result<smoothie_protocol::AlbumDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }

        async fn get_artist_detail(
            &self,
            _artist_id: &smoothie_protocol::ArtistId,
            _lane: PriorityLane,
        ) -> Result<smoothie_protocol::ArtistDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }

        async fn get_playlist_detail(
            &self,
            _playlist_id: &PlaylistId,
            _lane: PriorityLane,
        ) -> Result<smoothie_protocol::PlaylistDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }

        async fn search_catalog(
            &self,
            query: &str,
            _limit: usize,
            _lane: PriorityLane,
        ) -> Result<smoothie_protocol::CatalogSearchResults, NetError> {
            Ok(smoothie_protocol::CatalogSearchResults {
                query: query.to_owned(),
                tracks: Vec::new(),
                albums: Vec::new(),
                artists: Vec::new(),
                playlists: Vec::new(),
            })
        }

        async fn create_playlist(
            &self,
            name: &str,
            _description: &str,
            public: bool,
        ) -> Result<PlaylistWriteMeta, NetError> {
            let mut st = self.state.lock().unwrap();
            st.created_playlists += 1;
            Ok(PlaylistWriteMeta {
                id: PlaylistId::from(format!("scratch_{}", st.created_playlists)),
                name: name.to_owned(),
                owner_name: "owner-1".to_owned(),
                snapshot_id: "snap-init".to_owned(),
                public: Some(public),
                collaborative: false,
                cover_url: None,
            })
        }

        async fn apply_playlist_write_plan(
            &self,
            _playlist_id: &PlaylistId,
            _initial_snapshot_id: Option<&str>,
            _plan: &WritePlan,
        ) -> Result<String, NetError> {
            self.state.lock().unwrap().write_plans += 1;
            Ok("snap-written".to_owned())
        }

        async fn update_playlist_details(
            &self,
            _playlist_id: &PlaylistId,
            _name: Option<&str>,
            _description: Option<&str>,
            _public: Option<bool>,
        ) -> Result<(), NetError> {
            Ok(())
        }

        async fn save_to_library(&self, _uris: &[String]) -> Result<(), NetError> {
            Ok(())
        }

        async fn remove_from_library(&self, _uris: &[String]) -> Result<(), NetError> {
            Ok(())
        }

        async fn check_library_contains(&self, uris: &[String]) -> Result<Vec<bool>, NetError> {
            Ok(vec![false; uris.len()])
        }

        async fn search_tracks(
            &self,
            _query: &str,
            _limit: usize,
        ) -> Result<Vec<TrackSummary>, NetError> {
            Ok(Vec::new())
        }
    }

    fn drain_events(rx: &mut mpsc::UnboundedReceiver<Event>) -> Vec<Event> {
        let mut out = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            out.push(ev);
        }
        out
    }

    #[tokio::test]
    async fn standard_context_claim_uses_ws_activate_and_gates_on_is_active() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig {
                transfer_cooldown: Duration::from_secs(5),
                ..Default::default()
            },
            None,
            ev_tx,
        );

        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: false,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_1")),
                item: Some(mk_track("t0")),
                position: Some(PositionAnchor {
                    position_ms: 10_000,
                    timestamp_ms: 0,
                    speed: 0.0,
                }),
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);

        engine.claim_local().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::ClaimingLocal);
        assert_eq!(backend.state.lock().unwrap().activates, 1);
        assert!(net.state.lock().unwrap().play_uris_calls.is_empty());

        // Overlapping transfer while ClaimingLocal must be rejected.
        assert!(matches!(
            engine.transfer_to(&DeviceId::from("phone"), true).await,
            Err(SyncError::TransferInFlight)
        ));

        // Playing status alone must NOT promote ClaimingLocal -> LocalActive.
        engine
            .on_backend_event(BackendEvent::PlaybackStatusChanged(PlaybackStatus::Playing))
            .await;
        assert_eq!(engine.sync_state(), SyncState::ClaimingLocal);

        // DeviceChanged { is_active: true } confirms ownership.
        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        assert_eq!(engine.sync_state(), SyncState::LocalActive);

        // Cooldown blocks immediate back-to-back transfer.
        assert!(matches!(
            engine.transfer_to(&DeviceId::from("phone"), true).await,
            Err(SyncError::TransferInFlight)
        ));
    }

    #[tokio::test]
    async fn synthetic_webapi_context_claim_bypasses_activate_and_uses_mirrored_queue() {
        let backend = MockBackend::new("local-dev");
        backend.set_queue_snapshot(BackendQueueSnapshot {
            previous: Vec::new(),
            upcoming: vec![
                BackendQueueItem {
                    uid: "u1".to_owned(),
                    source: BackendQueueSource::Context,
                    track: mk_track("t1"),
                },
                BackendQueueItem {
                    uid: "u2".to_owned(),
                    source: BackendQueueSource::Context,
                    track: mk_track("t2"),
                },
            ],
        });
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig {
                transfer_cooldown: Duration::ZERO,
                ..Default::default()
            },
            None,
            ev_tx,
        );

        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Paused,
                is_active: false,
                context_uri: Some(ContextUri::from("spotify:webapi:opaque123")),
                item: Some(mk_track("t0")),
                position: Some(PositionAnchor {
                    position_ms: 33_000,
                    timestamp_ms: 0,
                    speed: 0.0,
                }),
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;

        engine.claim_local().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::ClaimingLocal);
        assert_eq!(backend.state.lock().unwrap().activates, 0);
        assert!(net.state.lock().unwrap().transfers.is_empty());

        let calls = &net.state.lock().unwrap().play_uris_calls;
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, Some(DeviceId::from("local-dev")));
        let uris: Vec<&str> = calls[0].1.iter().map(TrackUri::as_str).collect();
        assert_eq!(
            uris,
            vec!["spotify:track:t0", "spotify:track:t1", "spotify:track:t2"]
        );
        assert_eq!(calls[0].2, 0);
        assert_eq!(calls[0].3, 33_000);
    }

    #[tokio::test]
    async fn reconcile_preserves_synthetic_context_and_null_context_claim_uses_direct_play_uris() {
        let backend = MockBackend::new("local-dev");
        backend.set_queue_snapshot(BackendQueueSnapshot {
            previous: Vec::new(),
            upcoming: vec![BackendQueueItem {
                uid: "u1".to_owned(),
                source: BackendQueueSource::Context,
                track: mk_track("t1"),
            }],
        });
        let net = MockNet::new(None);
        net.state.lock().unwrap().remote_playback = Some(RemotePlayback {
            device: Some(DeviceInfo {
                id: DeviceId::from("remote-phone"),
                name: "Phone".to_owned(),
                device_type: "Smartphone".to_owned(),
                is_active: true,
                is_local: false,
                is_restricted: false,
                volume_pct: Some(80),
                supports_volume: Some(false),
            }),
            is_playing: true,
            progress_ms: 14_000,
            timestamp_ms: 0,
            shuffle: false,
            repeat: RepeatMode::Off,
            context_uri: None,
            item: Some(mk_track("t0")),
        });
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig {
                transfer_cooldown: Duration::ZERO,
                ..Default::default()
            },
            None,
            ev_tx,
        );

        // 1. Reconcile against `GET /me/player` returning `context: null` on an active remote track
        //    must still bypass WS `activate` when claiming locally.
        engine.reconcile_now().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        assert!(engine.playback_state().context_uri.is_none());

        engine.claim_local().await.unwrap();
        assert_eq!(backend.state.lock().unwrap().activates, 0);
        {
            let state = net.state.lock().unwrap();
            assert_eq!(state.play_uris_calls.len(), 1);
            assert_eq!(
                state.play_uris_calls[0].0,
                Some(DeviceId::from("local-dev"))
            );
            let uris: Vec<&str> = state.play_uris_calls[0]
                .1
                .iter()
                .map(TrackUri::as_str)
                .collect();
            assert_eq!(uris, vec!["spotify:track:t0", "spotify:track:t1"]);
        }

        // 2. When Soloist already pushed `spotify:webapi:...`, a subsequent `reconcile_now` with
        //    `context: null` on the same track must not erase the synthetic context URI.
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: false,
                context_uri: Some(ContextUri::from("spotify:webapi:opaque999")),
                item: Some(mk_track("t0")),
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        engine.reconcile_now().await.unwrap();
        assert_eq!(
            engine
                .playback_state()
                .context_uri
                .as_ref()
                .map(ContextUri::as_str),
            Some("spotify:webapi:opaque999")
        );
    }

    #[tokio::test]
    async fn transfer_out_selects_direct_uris_or_reusable_scratch_playlist() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig {
                transfer_cooldown: Duration::ZERO,
                ..Default::default()
            },
            None,
            ev_tx,
        );
        let phone = DeviceId::from("phone-1");

        // 1. Unmodified session -> standard PUT /me/player transfer.
        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        engine.transfer_to(&phone, true).await.unwrap();
        assert_eq!(net.state.lock().unwrap().transfers.len(), 1);
        assert!(net.state.lock().unwrap().play_uris_calls.is_empty());

        // 2. Local custom manual queue (<= 1,000 tracks) -> single-call PUT /me/player/play.
        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        engine
            .queue_mut()
            .load_context(None, Some(mk_track("cur")), vec![mk_track("c1")]);
        engine.queue_mut().insert_next(vec![mk_track("m1")]);
        engine.transfer_to(&phone, true).await.unwrap();
        assert_eq!(net.state.lock().unwrap().play_uris_calls.len(), 1);
        assert_eq!(net.state.lock().unwrap().created_playlists, 0);

        // 3. Oversized custom queue (> 1,000 tracks) -> creates and reuses scratch playlist.
        let big: Vec<TrackSummary> = (0..DIRECT_URI_PLAY_LIMIT + 5)
            .map(|i| mk_track(&format!("big{i}")))
            .collect();
        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        engine
            .queue_mut()
            .load_context(None, Some(mk_track("cur")), big.clone());
        engine.queue_mut().insert_next(vec![mk_track("m_big")]);
        let scratch1 = engine.transfer_to(&phone, true).await.unwrap();
        assert_eq!(scratch1, Some(PlaylistId::from("scratch_1")));
        assert_eq!(net.state.lock().unwrap().created_playlists, 1);
        assert_eq!(net.state.lock().unwrap().write_plans, 1);
        assert_eq!(net.state.lock().unwrap().play_context_calls.len(), 1);

        // Second oversized handoff reuses `scratch_1` without creating another playlist.
        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        engine
            .queue_mut()
            .load_context(None, Some(mk_track("cur")), big);
        engine.queue_mut().insert_next(vec![mk_track("m_big2")]);
        let scratch2 = engine.transfer_to(&phone, true).await.unwrap();
        assert_eq!(scratch2, Some(PlaylistId::from("scratch_1")));
        assert_eq!(net.state.lock().unwrap().created_playlists, 1);
        assert_eq!(net.state.lock().unwrap().write_plans, 2);
    }

    #[tokio::test]
    async fn clear_external_queue_mutes_drains_restores_and_suppresses_transients() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(Some(backend.event_tx.clone()));
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig {
                transfer_cooldown: Duration::ZERO,
                confirm_timeout: Duration::from_secs(2),
                ..Default::default()
            },
            None,
            ev_tx,
        );

        let cur = mk_track("cur");
        let e1 = mk_track("ext1");
        let e2 = mk_track("ext2");
        backend.set_queue_snapshot(BackendQueueSnapshot {
            previous: Vec::new(),
            upcoming: vec![
                BackendQueueItem {
                    uid: "u1".to_owned(),
                    source: BackendQueueSource::ExternalQueue,
                    track: e1.clone(),
                },
                BackendQueueItem {
                    uid: "u2".to_owned(),
                    source: BackendQueueSource::ExternalQueue,
                    track: e2.clone(),
                },
            ],
        });
        backend.set_skip_tracks(vec![e1.clone(), e2.clone()]);

        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: None,
                item: Some(cur.clone()),
                position: Some(PositionAnchor {
                    position_ms: 20_000,
                    timestamp_ms: 0,
                    speed: 0.0,
                }),
                volume_pct: 65,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        engine.queue_mut().sync_from_remote(
            None,
            Some(cur.clone()),
            vec![e1.clone(), e2.clone()],
            vec![mk_track("c1")],
        );
        let _ = drain_events(&mut ev_rx);

        let drained = engine.clear_external_queue().await.unwrap();
        assert_eq!(drained, 2);
        assert_eq!(backend.state.lock().unwrap().skip_nexts, 2);
        assert_eq!(backend.state.lock().unwrap().volumes, vec![0, 65]);
        assert_eq!(engine.queue().external_queue().len(), 0);
        assert_eq!(engine.playback_state().volume_pct, 65);

        let emitted = drain_events(&mut ev_rx);
        // Zero transient ext1/ext2 tracks should ever appear in broadcast events.
        for ev in &emitted {
            if let Event::PlaybackChanged(pb) = ev {
                let uri = pb.item.as_ref().map(|t| t.uri.as_str());
                assert_ne!(uri, Some("spotify:track:ext1"));
                assert_ne!(uri, Some("spotify:track:ext2"));
            }
        }
        assert!(emitted.iter().any(|e| matches!(
            e,
            Event::QueueChanged(q) if q.external_len == 0
        )));

        // Even when restore fails, volume must be restored deterministically.
        backend.set_skip_tracks(vec![e1.clone()]);
        backend.set_queue_snapshot(BackendQueueSnapshot {
            previous: Vec::new(),
            upcoming: vec![BackendQueueItem {
                uid: "u3".to_owned(),
                source: BackendQueueSource::ExternalQueue,
                track: e1,
            }],
        });
        net.state.lock().unwrap().fail_next_play_uris = true;
        backend.state.lock().unwrap().volumes.clear();
        assert!(engine.clear_external_queue().await.is_err());
        assert_eq!(backend.state.lock().unwrap().volumes, vec![0, 65]);
    }

    #[tokio::test]
    async fn dirty_queue_flushes_on_next_and_clean_reconciles_without_http() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            ev_tx,
        );

        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        engine.queue_mut().load_context(
            None,
            Some(mk_track("t0")),
            vec![mk_track("t1"), mk_track("t2")],
        );

        // Natural track advance reconciles locally with 0 HTTP calls.
        engine
            .on_backend_event(BackendEvent::TrackChanged(Some(mk_track("t1"))))
            .await;
        assert_eq!(
            engine.queue().current().unwrap().uri.as_str(),
            "spotify:track:t1"
        );
        assert!(net.state.lock().unwrap().play_uris_calls.is_empty());

        // Mid-track manual insert marks queue dirty; calling `next()` flushes in 1 HTTP call.
        engine.queue_mut().insert_next(vec![mk_track("m1")]);
        assert!(engine.queue().is_dirty());
        engine.next().await.unwrap();
        assert!(!engine.queue().is_dirty());
        assert_eq!(
            engine.queue().current().unwrap().uri.as_str(),
            "spotify:track:m1"
        );
        assert_eq!(net.state.lock().unwrap().play_uris_calls.len(), 1);

        // Expiry warning and expired notice fire cleanly.
        let _ = drain_events(&mut ev_rx);
        engine
            .on_backend_event(BackendEvent::Ready {
                device_id: Some(DeviceId::from("local-dev")),
                expires_in_days: Some(5),
            })
            .await;
        engine.on_backend_event(BackendEvent::Expired).await;
        assert_eq!(engine.sync_state(), SyncState::Detached);
        let notices: Vec<NoticeCode> = drain_events(&mut ev_rx)
            .into_iter()
            .filter_map(|e| match e {
                Event::Notice { code, .. } => Some(code),
                _ => None,
            })
            .collect();
        assert_eq!(
            notices,
            vec![NoticeCode::SoloistExpiringSoon, NoticeCode::SoloistExpired]
        );
    }

    #[tokio::test]
    async fn detached_playback_skips_unlogged_local_device_id() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            ev_tx,
        );

        // Before Soloist reports logged_in=true, Detached play must omit device_id
        // rather than targeting an unregistered local UUID.
        engine
            .on_backend_event(BackendEvent::AuthState {
                logged_in: false,
                is_active: false,
            })
            .await;
        engine
            .play_tracks(vec![mk_track("t1")], 0, 0)
            .await
            .unwrap();
        assert_eq!(net.state.lock().unwrap().play_uris_calls[0].0, None);

        // Once Soloist reports logged_in=true, Detached play can target local-dev.
        engine
            .on_backend_event(BackendEvent::AuthState {
                logged_in: true,
                is_active: false,
            })
            .await;
        engine
            .play_tracks(vec![mk_track("t2")], 0, 0)
            .await
            .unwrap();
        assert_eq!(
            net.state.lock().unwrap().play_uris_calls[1]
                .0
                .as_ref()
                .map(DeviceId::as_str),
            Some("local-dev")
        );
    }

    #[tokio::test]
    async fn sparse_remote_track_preserves_hydrated_metadata() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend, net, SyncConfig::default(), None, ev_tx);

        let mut hydrated = mk_track("t1");
        hydrated.cover_url = Some("https://example.invalid/cover.jpg".to_owned());
        engine
            .play_tracks(vec![hydrated.clone()], 0, 0)
            .await
            .unwrap();

        // Simulate Soloist pushing a sparse remote PlaybackState for the same URI.
        let sparse = TrackSummary {
            uri: hydrated.uri.clone(),
            media_type: MediaType::Track,
            linked_from_uri: None,
            isrc: None,
            name: String::new(),
            artists: Vec::new(),
            album: AlbumRef {
                id: None,
                name: String::new(),
            },
            duration_ms: 180_000,
            explicit: false,
            release_year: None,
            cover_url: None,
        };
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: false,
                context_uri: None,
                item: Some(sparse),
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;

        let item = engine.playback_state().item.as_ref().unwrap();
        assert_eq!(item.name, hydrated.name);
        assert_eq!(item.artists, hydrated.artists);
        assert_eq!(item.cover_url, hydrated.cover_url);
    }

    #[tokio::test]
    async fn claim_in_flight_gates_transport_and_syncs_clean_queue_on_switch_back() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            ev_tx,
        );

        // Remote phone is active with an empty queue.
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: false,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_ctx")),
                item: Some(mk_track("t1")),
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        assert!(engine.queue().context_queue().is_empty());

        // Claim local -> enters ClaimingLocal; transport commands mid-transfer fail fast
        // with TransferInFlight instead of issuing Web API calls against the remote device.
        engine.claim_local().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::ClaimingLocal);
        assert!(matches!(
            engine.next().await,
            Err(SyncError::TransferInFlight)
        ));
        assert!(matches!(
            engine.pause().await,
            Err(SyncError::TransferInFlight)
        ));
        assert!(net.state.lock().unwrap().pauses.is_empty());

        // Soloist pushes the restored context queue during ClaimingLocal -> synced cleanly.
        engine
            .on_backend_event(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![
                    BackendQueueItem {
                        uid: "u1".to_owned(),
                        source: BackendQueueSource::Context,
                        track: mk_track("t2"),
                    },
                    BackendQueueItem {
                        uid: "u2".to_owned(),
                        source: BackendQueueSource::Context,
                        track: mk_track("t3"),
                    },
                ],
            }))
            .await;
        assert_eq!(engine.queue().context_queue().len(), 2);

        // Confirm LocalActive: clean QueueChanged still updates, dirty local edits are preserved.
        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        assert_eq!(engine.sync_state(), SyncState::LocalActive);

        engine
            .on_backend_event(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![BackendQueueItem {
                    uid: "u3".to_owned(),
                    source: BackendQueueSource::Context,
                    track: mk_track("t4"),
                }],
            }))
            .await;
        assert_eq!(engine.queue().context_queue().len(), 1);
        assert_eq!(
            engine.queue().context_queue()[0].uri.as_str(),
            "spotify:track:t4"
        );

        // Local edit marks queue dirty -> subsequent backend QueueChanged must not clobber it.
        engine.queue_mut().insert_next(vec![mk_track("m1")]);
        assert!(engine.queue().is_dirty());
        engine
            .on_backend_event(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: Vec::new(),
            }))
            .await;
        assert_eq!(engine.queue().manual_queue().len(), 1);
        assert_eq!(engine.queue().context_queue().len(), 1);
    }

    #[tokio::test]
    async fn play_context_defers_local_prefs_until_context_plays() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            ev_tx,
        );
        engine
            .on_backend_event(BackendEvent::AuthState {
                logged_in: true,
                is_active: false,
            })
            .await;

        let ctx = ContextUri::from("spotify:playlist:pl_resume");
        let prefs = ContextPlaybackPrefs {
            shuffle: true,
            repeat: RepeatMode::Context,
            last_track_uri: Some(TrackUri::from("spotify:track:t2")),
            last_position_ms: 25_000,
            has_saved_queue: false,
        };
        engine
            .play_context(ctx.clone(), None, 25_000, Some(prefs), None)
            .await
            .unwrap();

        // Must not fire shuffle/repeat while still Detached or Buffering.
        assert!(backend.state.lock().unwrap().shuffles.is_empty());
        assert!(backend.state.lock().unwrap().repeats.is_empty());

        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Buffering,
                is_active: true,
                context_uri: Some(ctx.clone()),
                item: Some(mk_track("t2")),
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        assert!(backend.state.lock().unwrap().shuffles.is_empty());
        assert!(backend.state.lock().unwrap().repeats.is_empty());

        // Once Soloist reports Playing for the target context, apply saved prefs via local WS.
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: Some(ctx),
                item: Some(mk_track("t2")),
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        assert_eq!(backend.state.lock().unwrap().shuffles, vec![true]);
        assert_eq!(
            backend.state.lock().unwrap().repeats,
            vec![RepeatMode::Context]
        );
    }

    #[tokio::test]
    async fn delayed_track_changed_after_clean_skip_does_not_flush_mid_edit_queue() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            ev_tx,
        );

        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        engine.queue_mut().load_context(
            None,
            Some(mk_track("t0")),
            vec![mk_track("t1"), mk_track("t2")],
        );
        assert!(!engine.queue().is_dirty());

        // Clean skip_next leaves TrackChanged pending from the backend.
        engine.next().await.unwrap();
        assert_eq!(backend.state.lock().unwrap().skip_nexts, 1);

        // User starts editing the queue before the delayed TrackChanged arrives.
        engine.queue_mut().insert_next(vec![mk_track("m1")]);
        assert!(engine.queue().is_dirty());

        // Delayed TrackChanged for the clean skip must not prematurely flush the mid-edit queue.
        engine
            .on_backend_event(BackendEvent::TrackChanged(Some(mk_track("t1"))))
            .await;

        assert_eq!(
            net.state.lock().unwrap().play_uris_calls.len(),
            0,
            "delayed TrackChanged after a clean skip must not flush mid-edit queue"
        );
        assert!(engine.queue().is_dirty());
    }

    #[tokio::test]
    async fn failed_claim_and_transfer_do_not_engage_cooldown() {
        let cooldown_cfg = SyncConfig {
            transfer_cooldown: Duration::from_millis(1500),
            ..Default::default()
        };

        // 1. Failed claim_local must allow an immediate retry without hitting TransferInFlight.
        let backend_claim = MockBackend::new("local-dev");
        backend_claim.state.lock().unwrap().fail_next_activate = true;
        let net_claim = MockNet::new(None);
        let (ev_tx1, _ev_rx1) = mpsc::unbounded_channel();
        let mut claim_engine = SyncEngine::new(
            backend_claim.clone(),
            net_claim,
            cooldown_cfg.clone(),
            None,
            ev_tx1,
        );
        claim_engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: false,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_1")),
                item: Some(mk_track("t0")),
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        let first_claim = claim_engine.claim_local().await;
        assert!(first_claim.is_err());
        assert!(!matches!(first_claim, Err(SyncError::TransferInFlight)));
        let retry_claim = claim_engine.claim_local().await;

        // 2. Failed transfer_to must allow an immediate retry without hitting TransferInFlight.
        let backend_xfer = MockBackend::new("local-dev");
        let net_xfer = MockNet::new(None);
        net_xfer.state.lock().unwrap().fail_next_transfer = true;
        let (ev_tx2, _ev_rx2) = mpsc::unbounded_channel();
        let mut xfer_engine = SyncEngine::new(backend_xfer, net_xfer, cooldown_cfg, None, ev_tx2);
        xfer_engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        let target = DeviceId::from("phone-1");
        let first_xfer = xfer_engine.transfer_to(&target, false).await;
        assert!(first_xfer.is_err());
        assert!(!matches!(first_xfer, Err(SyncError::TransferInFlight)));
        let retry_xfer = xfer_engine.transfer_to(&target, false).await;

        assert!(
            retry_claim.is_ok() && retry_xfer.is_ok(),
            "failed transfers must not engage cooldown: retry_claim={retry_claim:?}, retry_xfer={retry_xfer:?}"
        );
    }

    #[tokio::test]
    async fn inactive_soloist_push_preserves_remote_volume_and_shuffle() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        net.state.lock().unwrap().remote_playback = Some(RemotePlayback {
            device: Some(DeviceInfo {
                id: DeviceId::from("remote-phone"),
                name: "Phone".to_owned(),
                device_type: "Smartphone".to_owned(),
                is_active: true,
                is_local: false,
                is_restricted: false,
                volume_pct: Some(60),
                supports_volume: Some(true),
            }),
            is_playing: true,
            progress_ms: 10_000,
            timestamp_ms: 0,
            shuffle: true,
            repeat: RepeatMode::Off,
            context_uri: Some(ContextUri::from("spotify:playlist:pl_remote")),
            item: Some(mk_track("t1")),
        });
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend, net, SyncConfig::default(), None, ev_tx);

        engine.reconcile_now().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        assert_eq!(engine.playback_state().volume_pct, 60);
        assert_eq!(
            engine
                .playback_state()
                .active_device
                .as_ref()
                .and_then(|d| d.volume_pct),
            Some(60)
        );
        assert!(engine.playback_state().shuffle);

        // Inactive Soloist pushes its own local volume and shuffle; neither may clobber remote state.
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: false,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_remote")),
                item: Some(mk_track("t1")),
                position: None,
                volume_pct: 75,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        engine
            .on_backend_event(BackendEvent::VolumeChanged(75))
            .await;

        let pb = engine.playback_state();
        let dev_vol = pb.active_device.as_ref().and_then(|d| d.volume_pct);
        assert!(
            pb.volume_pct == 60 && dev_vol == Some(60) && pb.shuffle,
            "inactive local pushes clobbered remote state: playback.volume_pct={}, active_device.volume_pct={:?}, shuffle={}",
            pb.volume_pct,
            dev_vol,
            pb.shuffle
        );
    }

    #[tokio::test]
    async fn remote_toggle_play_alternates_and_volume_updates_snapshot() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        net.state.lock().unwrap().remote_playback = Some(RemotePlayback {
            device: Some(DeviceInfo {
                id: DeviceId::from("remote-speaker"),
                name: "Speaker".to_owned(),
                device_type: "Speaker".to_owned(),
                is_active: true,
                is_local: false,
                is_restricted: false,
                volume_pct: Some(60),
                supports_volume: Some(true),
            }),
            is_playing: true,
            progress_ms: 5_000,
            timestamp_ms: 0,
            shuffle: false,
            repeat: RepeatMode::Off,
            context_uri: Some(ContextUri::from("spotify:playlist:pl_remote")),
            item: Some(mk_track("t1")),
        });
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend, net.clone(), SyncConfig::default(), None, ev_tx);

        engine.reconcile_now().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        assert_eq!(engine.playback_state().status, PlaybackStatus::Playing);

        engine.toggle_play().await.unwrap();
        engine.toggle_play().await.unwrap();
        engine.set_volume(40).await.unwrap();

        let (pause_count, resume_count, volume_calls) = {
            let st = net.state.lock().unwrap();
            (st.pauses.len(), st.resumes.len(), st.volumes.clone())
        };
        assert_eq!(
            volume_calls,
            vec![(Some(DeviceId::from("remote-speaker")), 40)]
        );
        let pb_vol = engine.playback_state().volume_pct;
        let dev_vol = engine
            .playback_state()
            .active_device
            .as_ref()
            .and_then(|d| d.volume_pct);
        assert!(
            pause_count == 1 && resume_count == 1 && pb_vol == 40 && dev_vol == Some(40),
            "expected 1 pause, 1 resume, volume=40; got pauses={pause_count}, resumes={resume_count}, playback.volume_pct={pb_vol}, active_device.volume_pct={dev_vol:?}"
        );
    }

    #[tokio::test]
    async fn noop_shuffle_repeat_and_matching_prefs_skip_redundant_commands() {
        // 1. LocalActive no-op set_shuffle / set_repeat must skip redundant backend commands.
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut local_engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            ev_tx,
        );
        local_engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_local")),
                item: Some(mk_track("t1")),
                position: None,
                volume_pct: 50,
                shuffle: true,
                repeat: RepeatMode::Context,
            }))
            .await;

        local_engine.set_shuffle(true).await.unwrap();
        local_engine.set_repeat(RepeatMode::Context).await.unwrap();
        let local_noop_shuffles = backend.state.lock().unwrap().shuffles.len();
        let local_noop_repeats = backend.state.lock().unwrap().repeats.len();

        // 2. RemoteActive no-op set_shuffle / set_repeat and matching play_context prefs must skip
        //    redundant Web API calls.
        let remote_backend = MockBackend::new("local-dev");
        let remote_net = MockNet::new(None);
        remote_net.state.lock().unwrap().remote_playback = Some(RemotePlayback {
            device: Some(DeviceInfo {
                id: DeviceId::from("remote-phone"),
                name: "Phone".to_owned(),
                device_type: "Smartphone".to_owned(),
                is_active: true,
                is_local: false,
                is_restricted: false,
                volume_pct: Some(50),
                supports_volume: Some(true),
            }),
            is_playing: true,
            progress_ms: 0,
            timestamp_ms: 0,
            shuffle: true,
            repeat: RepeatMode::Context,
            context_uri: Some(ContextUri::from("spotify:playlist:pl_remote")),
            item: Some(mk_track("t1")),
        });
        let (ev_tx2, _ev_rx2) = mpsc::unbounded_channel();
        let mut remote_engine = SyncEngine::new(
            remote_backend,
            remote_net.clone(),
            SyncConfig::default(),
            None,
            ev_tx2,
        );
        remote_engine.reconcile_now().await.unwrap();
        assert_eq!(remote_engine.sync_state(), SyncState::RemoteActive);

        remote_engine.set_shuffle(true).await.unwrap();
        remote_engine.set_repeat(RepeatMode::Context).await.unwrap();
        remote_engine
            .play_context(
                ContextUri::from("spotify:playlist:pl_same_prefs"),
                None,
                0,
                Some(ContextPlaybackPrefs {
                    shuffle: true,
                    repeat: RepeatMode::Context,
                    last_track_uri: None,
                    last_position_ms: 0,
                    has_saved_queue: false,
                }),
                None,
            )
            .await
            .unwrap();

        let (remote_shuffles, remote_repeats) = {
            let st = remote_net.state.lock().unwrap();
            (st.shuffles.len(), st.repeats.len())
        };
        assert!(
            local_noop_shuffles == 0
                && local_noop_repeats == 0
                && remote_shuffles == 0
                && remote_repeats == 0,
            "redundant shuffle/repeat commands were sent: local=({local_noop_shuffles}, {local_noop_repeats}), remote=({remote_shuffles}, {remote_repeats})"
        );
    }

    #[tokio::test]
    async fn local_disconnect_and_expiry_preserve_remote_active_state() {
        let make_remote_engine = || async {
            let backend = MockBackend::new("local-dev");
            let net = MockNet::new(None);
            net.state.lock().unwrap().remote_playback = Some(RemotePlayback {
                device: Some(DeviceInfo {
                    id: DeviceId::from("remote-phone"),
                    name: "Phone".to_owned(),
                    device_type: "Smartphone".to_owned(),
                    is_active: true,
                    is_local: false,
                    is_restricted: false,
                    volume_pct: Some(55),
                    supports_volume: Some(false),
                }),
                is_playing: true,
                progress_ms: 8_000,
                timestamp_ms: 0,
                shuffle: false,
                repeat: RepeatMode::Off,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_remote")),
                item: Some(mk_track("t1")),
            });
            let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
            let mut engine = SyncEngine::new(backend, net, SyncConfig::default(), None, ev_tx);
            engine.reconcile_now().await.unwrap();
            assert_eq!(engine.sync_state(), SyncState::RemoteActive);
            engine
        };

        let mut disconnected_engine = make_remote_engine().await;
        disconnected_engine
            .on_backend_event(BackendEvent::Disconnected {
                reason: "local socket closed".to_owned(),
            })
            .await;
        let state_after_disconnect = disconnected_engine.sync_state();
        let dev_after_disconnect = disconnected_engine
            .playback_state()
            .active_device_id()
            .cloned();

        let mut expired_engine = make_remote_engine().await;
        expired_engine.on_backend_event(BackendEvent::Expired).await;
        let state_after_expired = expired_engine.sync_state();
        let dev_after_expired = expired_engine.playback_state().active_device_id().cloned();

        let expected_dev = Some(DeviceId::from("remote-phone"));
        assert!(
            state_after_disconnect == SyncState::RemoteActive
                && dev_after_disconnect == expected_dev
                && state_after_expired == SyncState::RemoteActive
                && dev_after_expired == expected_dev,
            "local disconnect/expiry must preserve RemoteActive: after_disconnect=({state_after_disconnect:?}, {dev_after_disconnect:?}), after_expired=({state_after_expired:?}, {dev_after_expired:?})"
        );
    }

    #[tokio::test]
    async fn device_not_found_404_recovers_remote_and_falls_back_to_local_on_play() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        net.state.lock().unwrap().remote_playback = Some(RemotePlayback {
            device: Some(DeviceInfo {
                id: DeviceId::from("stale-phone"),
                name: "Phone".to_owned(),
                device_type: "Smartphone".to_owned(),
                is_active: true,
                is_local: false,
                is_restricted: false,
                volume_pct: Some(50),
                supports_volume: Some(true),
            }),
            is_playing: true,
            progress_ms: 5_000,
            timestamp_ms: 0,
            shuffle: false,
            repeat: RepeatMode::Off,
            context_uri: Some(ContextUri::from("spotify:playlist:pl_remote")),
            item: Some(mk_track("t1")),
        });
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            ev_tx,
        );

        engine
            .on_backend_event(BackendEvent::AuthState {
                logged_in: true,
                is_active: false,
            })
            .await;
        engine.reconcile_now().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        let _ = drain_events(&mut ev_rx);

        // 1. Remote transport 404 clears stale remote device -> Detached and emits PlaybackChanged.
        net.state
            .lock()
            .unwrap()
            .pause_err_queue
            .push_back((404, "NO_ACTIVE_DEVICE".to_owned()));
        assert!(engine.pause().await.is_err());
        assert_eq!(engine.sync_state(), SyncState::Detached);
        assert!(engine.playback_state().active_device.is_none());
        assert!(!engine.playback_state().is_local_active);
        assert!(
            drain_events(&mut ev_rx)
                .iter()
                .any(|e| matches!(e, Event::PlaybackChanged(pb) if pb.active_device.is_none()))
        );

        // 2. play_tracks targeting stale remote device falls back ONCE to local-dev on 404.
        engine.reconcile_now().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        net.state
            .lock()
            .unwrap()
            .play_uris_err_queue
            .push_back((404, "DEVICE_NOT_FOUND".to_owned()));
        engine
            .play_tracks(vec![mk_track("t2")], 0, 0)
            .await
            .unwrap();
        {
            let calls = &net.state.lock().unwrap().play_uris_calls;
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].0, Some(DeviceId::from("stale-phone")));
            assert_eq!(calls[1].0, Some(DeviceId::from("local-dev")));
        }

        // 3. play_context targeting stale remote device also falls back ONCE to local-dev and
        //    defers saved_prefs for the local backend.
        engine.reconcile_now().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        net.state
            .lock()
            .unwrap()
            .play_context_err_queue
            .push_back((404, "DEVICE_NOT_FOUND".to_owned()));
        let ctx = ContextUri::from("spotify:playlist:pl_fallback");
        engine
            .play_context(
                ctx.clone(),
                None,
                0,
                Some(ContextPlaybackPrefs {
                    shuffle: true,
                    repeat: RepeatMode::Context,
                    last_track_uri: None,
                    last_position_ms: 0,
                    has_saved_queue: false,
                }),
                None,
            )
            .await
            .unwrap();
        {
            let st = net.state.lock().unwrap();
            assert_eq!(st.play_context_calls.len(), 2);
            assert_eq!(
                st.play_context_calls[0].0,
                Some(DeviceId::from("stale-phone"))
            );
            assert_eq!(
                st.play_context_calls[1].0,
                Some(DeviceId::from("local-dev"))
            );
            assert!(st.shuffles.is_empty());
            assert!(st.repeats.is_empty());
        }
    }

    #[tokio::test]
    async fn device_not_found_404_demotes_stale_local_active_and_signals_supervisor() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            ev_tx,
        );

        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        assert_eq!(engine.sync_state(), SyncState::LocalActive);
        let _ = drain_events(&mut ev_rx);

        net.state
            .lock()
            .unwrap()
            .play_uris_err_queue
            .push_back((404, "DEVICE_NOT_FOUND".to_owned()));
        let err = engine.play_tracks(vec![mk_track("t1")], 0, 0).await;
        assert!(err.is_err());
        assert_eq!(engine.sync_state(), SyncState::Detached);
        assert!(!engine.playback_state().is_local_active);
        assert!(engine.playback_state().active_device.is_none());
        assert!(!backend.is_registered());
        assert_eq!(
            backend.state.lock().unwrap().request_states,
            0,
            "local 404 must not query get_state on an evicted Soloist that may still report is_active=true"
        );
        assert_eq!(
            backend.state.lock().unwrap().recovery_signals,
            vec![crate::playback::RecoverySignal::WebApiDeviceNotFound]
        );
        // Must NOT retry against the same local-dev that just returned 404.
        assert_eq!(net.state.lock().unwrap().play_uris_calls.len(), 1);
        assert!(
            drain_events(&mut ev_rx)
                .iter()
                .any(|e| matches!(e, Event::PlaybackChanged(pb) if !pb.is_local_active))
        );
    }

    #[tokio::test]
    async fn clear_external_queue_paused_error_pauses_before_unmute_and_aborts_on_deactivate() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(Some(backend.event_tx.clone()));
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig {
                confirm_timeout: Duration::from_secs(2),
                ..Default::default()
            },
            None,
            ev_tx,
        );

        let cur = mk_track("cur");
        let e1 = mk_track("ext1");
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Paused,
                is_active: true,
                context_uri: None,
                item: Some(cur.clone()),
                position: Some(PositionAnchor {
                    position_ms: 42_000,
                    timestamp_ms: 0,
                    speed: 0.0,
                }),
                volume_pct: 65,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        engine
            .queue_mut()
            .sync_from_remote(None, Some(cur), vec![e1.clone()], Vec::new());

        // 1. Error path while paused: must call pause() BEFORE set_volume(65).
        backend.set_queue_snapshot(BackendQueueSnapshot {
            previous: Vec::new(),
            upcoming: vec![BackendQueueItem {
                uid: "u1".to_owned(),
                source: BackendQueueSource::ExternalQueue,
                track: e1.clone(),
            }],
        });
        backend.set_skip_tracks(vec![e1.clone()]);
        net.state.lock().unwrap().fail_next_play_uris = true;
        backend.state.lock().unwrap().call_log.clear();

        assert!(engine.clear_external_queue().await.is_err());
        let log = backend.state.lock().unwrap().call_log.clone();
        let pause_pos = log
            .iter()
            .rposition(|s| s == "pause")
            .expect("pause must be called on error when paused");
        let unmute_pos = log
            .iter()
            .rposition(|s| s == "set_volume:65")
            .expect("volume must be restored");
        assert!(
            pause_pos < unmute_pos,
            "pause must precede unmute on failed paused drain: {log:?}"
        );

        // 2. DeviceChanged { is_active: false } during drain aborts immediately with NotLocalActive.
        backend
            .state
            .lock()
            .unwrap()
            .skip_events
            .push_back(BackendEvent::DeviceChanged { is_active: false });
        let aborted = engine.clear_external_queue().await;
        assert!(matches!(aborted, Err(SyncError::NotLocalActive)));
    }

    #[tokio::test]
    async fn clear_external_queue_waits_for_restore_confirmations_and_reanchors_position() {
        let backend = MockBackend::new("local-dev");
        backend.state.lock().unwrap().emit_restore_events = false;
        let net = MockNet::new(Some(backend.event_tx.clone()));
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig {
                confirm_timeout: Duration::from_secs(2),
                ..Default::default()
            },
            None,
            ev_tx,
        );

        let cur = mk_track("cur");
        let e1 = mk_track("ext1");
        backend.set_queue_snapshot(BackendQueueSnapshot {
            previous: Vec::new(),
            upcoming: vec![BackendQueueItem {
                uid: "u1".to_owned(),
                source: BackendQueueSource::ExternalQueue,
                track: e1.clone(),
            }],
        });
        backend.set_skip_tracks(vec![e1.clone()]);

        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Paused,
                is_active: true,
                context_uri: None,
                item: Some(cur.clone()),
                position: Some(PositionAnchor {
                    position_ms: 42_000,
                    timestamp_ms: 0,
                    speed: 0.0,
                }),
                volume_pct: 65,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        engine
            .queue_mut()
            .sync_from_remote(None, Some(cur), vec![e1], Vec::new());

        let tx = backend.event_tx.clone();
        let emitter = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            let _ = tx.send(BackendEvent::VolumeChanged(65));
            tokio::time::sleep(Duration::from_millis(25)).await;
            let _ = tx.send(BackendEvent::PlaybackStatusChanged(PlaybackStatus::Paused));
        });

        let started = std::time::Instant::now();
        let drained = engine.clear_external_queue().await.unwrap();
        let elapsed = started.elapsed();
        emitter.await.unwrap();

        assert_eq!(drained, 1);
        assert!(
            elapsed >= Duration::from_millis(40) && elapsed < Duration::from_secs(1),
            "expected deterministic wait for VolumeChanged + Paused, got {elapsed:?}"
        );
        assert_eq!(engine.playback_state().status, PlaybackStatus::Paused);
        let anchor = engine.playback_state().position.expect("anchor restored");
        assert_eq!(anchor.position_ms, 42_000);
        assert_eq!(anchor.speed, 0.0);
        assert!(anchor.timestamp_ms > 0);
    }

    #[tokio::test]
    async fn remote_active_propagates_updates_and_transitions_to_detached_on_idle() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        net.state.lock().unwrap().remote_playback = Some(RemotePlayback {
            device: Some(DeviceInfo {
                id: DeviceId::from("remote-phone"),
                name: "Phone".to_owned(),
                device_type: "Smartphone".to_owned(),
                is_active: true,
                is_local: false,
                is_restricted: false,
                volume_pct: Some(72),
                supports_volume: Some(true),
            }),
            is_playing: true,
            progress_ms: 5_000,
            timestamp_ms: 0,
            shuffle: true,
            repeat: RepeatMode::Context,
            context_uri: Some(ContextUri::from("spotify:playlist:pl_remote")),
            item: Some(mk_track("t1")),
        });
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend, net, SyncConfig::default(), None, ev_tx);

        engine.reconcile_now().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);

        // Remote advances to t2 and pauses; track/status propagate while remote volume/shuffle/repeat stay intact.
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Paused,
                is_active: false,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_remote")),
                item: Some(mk_track("t2")),
                position: Some(PositionAnchor {
                    position_ms: 1_000,
                    timestamp_ms: 0,
                    speed: 0.0,
                }),
                volume_pct: 15,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        assert_eq!(engine.playback_state().status, PlaybackStatus::Paused);
        assert_eq!(
            engine
                .playback_state()
                .item
                .as_ref()
                .map(|t| t.uri.as_str()),
            Some("spotify:track:t2")
        );
        assert_eq!(engine.playback_state().volume_pct, 72);
        assert!(engine.playback_state().shuffle);
        assert_eq!(engine.playback_state().repeat, RepeatMode::Context);

        // Remote stops completely (Idle + item: None) -> transitions RemoteActive -> Detached.
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Idle,
                is_active: false,
                context_uri: None,
                item: None,
                position: None,
                volume_pct: 15,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        assert_eq!(engine.sync_state(), SyncState::Detached);
        assert!(engine.playback_state().active_device.is_none());
    }

    #[tokio::test]
    async fn hydrate_if_detached_applies_authoritative_remote_over_unattributed_push() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend, net, SyncConfig::default(), None, ev_tx);

        // Cold-start inactive Soloist push arrives first without active_device attribution.
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: false,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_1")),
                item: Some(mk_track("t1")),
                position: None,
                volume_pct: 30,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        assert!(engine.playback_state().active_device.is_none());

        // Startup GET /me/player arrives with authoritative device, shuffle, and volume.
        engine.hydrate_if_detached(Some(RemotePlayback {
            device: Some(DeviceInfo {
                id: DeviceId::from("remote-phone"),
                name: "Phone".to_owned(),
                device_type: "Smartphone".to_owned(),
                is_active: true,
                is_local: false,
                is_restricted: false,
                volume_pct: Some(80),
                supports_volume: Some(true),
            }),
            is_playing: true,
            progress_ms: 12_000,
            timestamp_ms: 0,
            shuffle: true,
            repeat: RepeatMode::Context,
            context_uri: Some(ContextUri::from("spotify:playlist:pl_1")),
            item: Some(mk_track("t1")),
        }));

        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        assert_eq!(
            engine
                .playback_state()
                .active_device_id()
                .map(DeviceId::as_str),
            Some("remote-phone")
        );
        assert_eq!(engine.playback_state().volume_pct, 80);
        assert!(engine.playback_state().shuffle);
        assert_eq!(engine.playback_state().repeat, RepeatMode::Context);

        // Once attributed, a late stale hydration must NOT overwrite it.
        engine.hydrate_if_detached(Some(RemotePlayback {
            device: Some(DeviceInfo {
                id: DeviceId::from("other-dev"),
                name: "Other".to_owned(),
                device_type: "Speaker".to_owned(),
                is_active: true,
                is_local: false,
                is_restricted: false,
                volume_pct: Some(10),
                supports_volume: Some(true),
            }),
            is_playing: false,
            progress_ms: 0,
            timestamp_ms: 0,
            shuffle: false,
            repeat: RepeatMode::Off,
            context_uri: None,
            item: None,
        }));
        assert_eq!(
            engine
                .playback_state()
                .active_device_id()
                .map(DeviceId::as_str),
            Some("remote-phone")
        );
        assert_eq!(engine.playback_state().volume_pct, 80);
    }

    #[tokio::test]
    async fn reconcile_anchors_progress_to_now_not_stale_remote_timestamp() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        net.state.lock().unwrap().remote_playback = Some(RemotePlayback {
            device: Some(DeviceInfo {
                id: DeviceId::from("remote-phone"),
                name: "Phone".to_owned(),
                device_type: "Smartphone".to_owned(),
                is_active: true,
                is_local: false,
                is_restricted: false,
                volume_pct: Some(50),
                supports_volume: Some(true),
            }),
            is_playing: true,
            progress_ms: 15_000,
            timestamp_ms: now_epoch_ms().saturating_sub(60_000),
            shuffle: false,
            repeat: RepeatMode::Off,
            context_uri: None,
            item: Some(mk_track("t1")),
        });
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend, net, SyncConfig::default(), None, ev_tx);

        engine.reconcile_now().await.unwrap();
        let projected = engine.projected_position_ms();
        assert!(
            (15_000..17_000).contains(&projected),
            "projected position should stay near progress_ms (15000), got {projected}"
        );
    }

    #[tokio::test]
    async fn dirty_queue_guards_same_uri_failed_flush_and_external_queue_next() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            ev_tx,
        );

        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        engine.queue_mut().load_context(
            None,
            Some(mk_track("t0")),
            vec![mk_track("t1"), mk_track("t2")],
        );
        engine
            .on_backend_event(BackendEvent::TrackChanged(Some(mk_track("t0"))))
            .await;
        engine.queue_mut().insert_next(vec![mk_track("m1")]);
        assert!(engine.queue().is_dirty());

        // 1. Same-URI TrackChanged must NOT flush/restart the current track.
        engine
            .on_backend_event(BackendEvent::TrackChanged(Some(mk_track("t0"))))
            .await;
        assert!(net.state.lock().unwrap().play_uris_calls.is_empty());
        assert!(engine.queue().is_dirty());

        // 2. Failed flush_local_queue in next() preserves pre-advance queue state.
        net.state.lock().unwrap().fail_next_play_uris = true;
        assert!(engine.next().await.is_err());
        assert!(engine.queue().is_dirty());
        assert_eq!(
            engine.queue().current().map(|t| t.uri.as_str()),
            Some("spotify:track:t0")
        );
        assert_eq!(engine.queue().manual_queue().len(), 1);
        assert_eq!(
            engine.queue().manual_queue()[0].uri.as_str(),
            "spotify:track:m1"
        );

        // 3. Failed flush_local_queue at track boundary preserves queue state.
        net.state.lock().unwrap().fail_next_play_uris = true;
        engine
            .on_backend_event(BackendEvent::TrackChanged(Some(mk_track("t1"))))
            .await;
        assert!(engine.queue().is_dirty());
        assert_eq!(
            engine.queue().current().map(|t| t.uri.as_str()),
            Some("spotify:track:t0")
        );
        assert_eq!(engine.queue().manual_queue().len(), 1);

        // 4. Advance cleanly once so history is populated, then fail flush in prev().
        engine.next().await.unwrap();
        assert_eq!(
            engine.queue().current().map(|t| t.uri.as_str()),
            Some("spotify:track:m1")
        );
        engine.queue_mut().insert_next(vec![mk_track("m2")]);
        net.state.lock().unwrap().fail_next_play_uris = true;
        assert!(engine.prev().await.is_err());
        assert!(engine.queue().is_dirty());
        assert_eq!(
            engine.queue().current().map(|t| t.uri.as_str()),
            Some("spotify:track:m1")
        );

        // 5. Dirty queue with non-empty external_queue routes next() to backend.skip_next().
        engine.queue_mut().sync_from_remote(
            None,
            Some(mk_track("cur")),
            vec![mk_track("ext1")],
            vec![mk_track("c1")],
        );
        engine.queue_mut().insert_next(vec![mk_track("m3")]);
        let play_calls_before = net.state.lock().unwrap().play_uris_calls.len();
        let skips_before = backend.state.lock().unwrap().skip_nexts;

        engine.next().await.unwrap();
        assert_eq!(
            net.state.lock().unwrap().play_uris_calls.len(),
            play_calls_before
        );
        assert_eq!(backend.state.lock().unwrap().skip_nexts, skips_before + 1);
    }

    #[tokio::test]
    async fn pending_context_prefs_apply_on_incremental_playing_and_cancel_on_manual_shuffle() {
        // 1. Buffering -> PlaybackStatusChanged(Playing) applies deferred prefs.
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            ev_tx,
        );
        engine
            .on_backend_event(BackendEvent::AuthState {
                logged_in: true,
                is_active: false,
            })
            .await;

        let ctx = ContextUri::from("spotify:playlist:pl_inc");
        let prefs = ContextPlaybackPrefs {
            shuffle: true,
            repeat: RepeatMode::Context,
            last_track_uri: None,
            last_position_ms: 0,
            has_saved_queue: false,
        };
        engine
            .play_context(ctx.clone(), None, 0, Some(prefs.clone()), None)
            .await
            .unwrap();
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Buffering,
                is_active: true,
                context_uri: Some(ctx.clone()),
                item: Some(mk_track("t1")),
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        assert!(backend.state.lock().unwrap().shuffles.is_empty());

        engine
            .on_backend_event(BackendEvent::PlaybackStatusChanged(PlaybackStatus::Playing))
            .await;
        assert_eq!(backend.state.lock().unwrap().shuffles, vec![true]);
        assert_eq!(
            backend.state.lock().unwrap().repeats,
            vec![RepeatMode::Context]
        );

        // 2. Manual set_shuffle while Buffering cancels pending prefs (even when no-op false -> false).
        let backend2 = MockBackend::new("local-dev");
        let net2 = MockNet::new(None);
        let (ev_tx2, _ev_rx2) = mpsc::unbounded_channel();
        let mut engine2 =
            SyncEngine::new(backend2.clone(), net2, SyncConfig::default(), None, ev_tx2);
        engine2
            .on_backend_event(BackendEvent::AuthState {
                logged_in: true,
                is_active: false,
            })
            .await;
        engine2
            .play_context(ctx.clone(), None, 0, Some(prefs), None)
            .await
            .unwrap();
        engine2
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Buffering,
                is_active: true,
                context_uri: Some(ctx),
                item: Some(mk_track("t1")),
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;

        engine2.set_shuffle(false).await.unwrap();
        engine2
            .on_backend_event(BackendEvent::PlaybackStatusChanged(PlaybackStatus::Playing))
            .await;
        assert!(backend2.state.lock().unwrap().shuffles.is_empty());
        assert!(backend2.state.lock().unwrap().repeats.is_empty());
    }

    #[tokio::test]
    async fn disconnected_backend_blocks_local_reconcile_claim_and_clears_playback_on_detach() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig {
                transfer_cooldown: Duration::ZERO,
                ..Default::default()
            },
            None,
            ev_tx,
        );

        // 1. Detach from LocalActive resets status/position and emits PlaybackChanged.
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_1")),
                item: Some(mk_track("t1")),
                position: Some(PositionAnchor {
                    position_ms: 15_000,
                    timestamp_ms: now_epoch_ms(),
                    speed: 1.0,
                }),
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        assert_eq!(engine.sync_state(), SyncState::LocalActive);
        let _ = drain_events(&mut ev_rx);

        backend.state.lock().unwrap().connected = false;
        engine
            .on_backend_event(BackendEvent::Disconnected {
                reason: "ws closed".to_owned(),
            })
            .await;
        assert_eq!(engine.sync_state(), SyncState::Detached);
        assert_eq!(engine.playback_state().status, PlaybackStatus::Idle);
        assert!(engine.playback_state().position.is_none());
        assert!(engine.playback_state().active_device.is_none());
        assert!(drain_events(&mut ev_rx).iter().any(|e| matches!(
            e,
            Event::PlaybackChanged(pb) if pb.status == PlaybackStatus::Idle && pb.position.is_none()
        )));

        // 2. Reconcile while disconnected must NOT claim LocalActive even if device ID matches.
        net.state.lock().unwrap().remote_playback = Some(RemotePlayback {
            device: Some(DeviceInfo {
                id: DeviceId::from("local-dev"),
                name: "Smoothie".to_owned(),
                device_type: "Computer".to_owned(),
                is_active: true,
                is_local: false,
                is_restricted: false,
                volume_pct: Some(50),
                supports_volume: Some(true),
            }),
            is_playing: true,
            progress_ms: 5_000,
            timestamp_ms: 0,
            shuffle: false,
            repeat: RepeatMode::Off,
            context_uri: None,
            item: Some(mk_track("t1")),
        });
        engine.reconcile_now().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        assert!(!engine.playback_state().is_local_active);

        // 3. Synthetic/null-context claim_local while disconnected returns LocalDeviceUnavailable.
        let claim_err = engine.claim_local().await;
        assert!(matches!(claim_err, Err(SyncError::LocalDeviceUnavailable)));
        assert!(net.state.lock().unwrap().play_uris_calls.is_empty());
    }

    #[tokio::test]
    async fn play_tracks_windows_large_offset_and_command_failed_respects_command_and_origin() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            ev_tx,
        );

        // 1. play_tracks with 1,200 tracks at offset = 1100 sends window [1100..1200] with offset 0.
        let tracks: Vec<TrackSummary> = (0..1_200).map(|i| mk_track(&format!("t{i}"))).collect();
        engine.play_tracks(tracks, 1_100, 3_000).await.unwrap();
        {
            let calls = &net.state.lock().unwrap().play_uris_calls;
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].1.len(), 100);
            assert_eq!(calls[0].1[0].as_str(), "spotify:track:t1100");
            assert_eq!(calls[0].1[99].as_str(), "spotify:track:t1199");
            assert_eq!(calls[0].2, 0);
            assert_eq!(calls[0].3, 3_000);
        }

        // 2. CommandFailed from Detached claim: non-activate stays ClaimingLocal; activate restores Detached.
        let backend2 = MockBackend::new("local-dev");
        let net2 = MockNet::new(None);
        let (ev_tx2, _ev_rx2) = mpsc::unbounded_channel();
        let mut engine2 = SyncEngine::new(backend2, net2, SyncConfig::default(), None, ev_tx2);

        assert_eq!(engine2.sync_state(), SyncState::Detached);
        engine2.claim_local().await.unwrap();
        assert_eq!(engine2.sync_state(), SyncState::ClaimingLocal);

        engine2
            .on_backend_event(BackendEvent::CommandFailed {
                command: "get_queue".to_owned(),
                message: "transient error".to_owned(),
            })
            .await;
        assert_eq!(engine2.sync_state(), SyncState::ClaimingLocal);

        engine2
            .on_backend_event(BackendEvent::CommandFailed {
                command: "activate".to_owned(),
                message: "activate rejected".to_owned(),
            })
            .await;
        assert_eq!(engine2.sync_state(), SyncState::Detached);
    }

    #[tokio::test]
    async fn local_queue_changed_preserves_manual_layering_and_loop_after_flush() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend, net, SyncConfig::default(), None, ev_tx);

        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_1")),
                item: Some(mk_track("t0")),
                position: Some(PositionAnchor {
                    position_ms: 1_000,
                    timestamp_ms: now_epoch_ms(),
                    speed: 1.0,
                }),
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        engine.queue_mut().sync_from_remote(
            Some(ContextUri::from("spotify:playlist:pl_1")),
            Some(mk_track("t0")),
            Vec::new(),
            vec![mk_track("t1"), mk_track("t2")],
        );
        engine
            .queue_mut()
            .insert_next(vec![mk_track("m1"), mk_track("m2")]);
        engine.queue_mut().set_loop_manual_only(true);
        assert!(engine.queue().is_dirty());

        // Flushing via next() advances onto m1 (Manual layer) and marks clean.
        engine.next().await.unwrap();
        assert!(!engine.queue().is_dirty());
        assert_eq!(
            engine.queue().current_layer(),
            smoothie_protocol::QueueLayer::Manual
        );
        assert!(engine.queue().loop_manual_only());
        assert_eq!(
            engine
                .queue()
                .manual_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:m1", "spotify:track:m2"]
        );
        assert_eq!(engine.queue().manual_cursor(), Some(0));
        assert_eq!(engine.queue().context_queue().len(), 2);
        let _ = drain_events(&mut ev_rx);

        // Flattened backend QueueChanged with unchanged empty external_queue preserves all local
        // layers and does not emit a redundant QueueChanged event.
        engine
            .on_backend_event(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![BackendQueueItem {
                    uid: "u1".to_owned(),
                    source: BackendQueueSource::Context,
                    track: mk_track("flat_0"),
                }],
            }))
            .await;
        assert!(drain_events(&mut ev_rx).is_empty());
        assert_eq!(
            engine.queue().current_layer(),
            smoothie_protocol::QueueLayer::Manual
        );
        assert!(engine.queue().loop_manual_only());
        assert_eq!(
            engine
                .queue()
                .manual_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:m1", "spotify:track:m2"]
        );
        assert_eq!(engine.queue().manual_cursor(), Some(0));
        assert_eq!(
            engine
                .queue()
                .context_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:t1", "spotify:track:t2"]
        );

        // Flattened backend QueueChanged carrying a new external queue track updates external_queue
        // and emits QueueChanged while keeping manual_queue, current_layer, loop_manual_only, and
        // context_queue intact.
        engine
            .on_backend_event(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![
                    BackendQueueItem {
                        uid: "ext1".to_owned(),
                        source: BackendQueueSource::ExternalQueue,
                        track: mk_track("ext_1"),
                    },
                    BackendQueueItem {
                        uid: "flat2".to_owned(),
                        source: BackendQueueSource::Context,
                        track: mk_track("flat_1"),
                    },
                ],
            }))
            .await;
        let events = drain_events(&mut ev_rx);
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::QueueChanged(q) if q.external_len == 1 && q.manual_len == 2 && q.manual_cursor == Some(0) && q.context_len == 2 && q.loop_manual_only))
        );
        assert_eq!(
            engine
                .queue()
                .external_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:ext_1"]
        );
        assert_eq!(
            engine.queue().current_layer(),
            smoothie_protocol::QueueLayer::Manual
        );
        assert!(engine.queue().loop_manual_only());
        assert_eq!(engine.queue().manual_queue().len(), 2);
        assert_eq!(engine.queue().manual_cursor(), Some(0));
        assert_eq!(engine.queue().context_queue().len(), 2);

        // Also preserve loop_manual_only even when manual_queue is empty.
        let backend2 = MockBackend::new("local-dev");
        let net2 = MockNet::new(None);
        let (ev_tx2, _ev_rx2) = mpsc::unbounded_channel();
        let mut engine2 = SyncEngine::new(backend2, net2, SyncConfig::default(), None, ev_tx2);
        engine2
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_2")),
                item: Some(mk_track("t0")),
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        engine2.queue_mut().sync_from_remote(
            Some(ContextUri::from("spotify:playlist:pl_2")),
            Some(mk_track("t0")),
            Vec::new(),
            vec![mk_track("c1"), mk_track("c2")],
        );
        engine2.queue_mut().set_loop_manual_only(true);
        engine2.queue_mut().mark_clean();
        assert!(engine2.queue().manual_queue().is_empty());

        engine2
            .on_backend_event(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![
                    BackendQueueItem {
                        uid: "ext2".to_owned(),
                        source: BackendQueueSource::ExternalQueue,
                        track: mk_track("ext_2"),
                    },
                    BackendQueueItem {
                        uid: "ctx_only".to_owned(),
                        source: BackendQueueSource::Context,
                        track: mk_track("flat_ctx"),
                    },
                ],
            }))
            .await;
        assert!(engine2.queue().loop_manual_only());
        assert_eq!(
            engine2
                .queue()
                .external_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:ext_2"]
        );
        assert_eq!(
            engine2
                .queue()
                .context_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:c1", "spotify:track:c2"]
        );
    }

    #[tokio::test]
    async fn local_queue_changed_does_not_truncate_longer_synthetic_context_queue() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend, net, SyncConfig::default(), None, ev_tx);

        let synthetic_ctx = ContextUri::from("spotify:webapi:synthetic123");
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: Some(synthetic_ctx.clone()),
                item: Some(mk_track("cur")),
                position: Some(PositionAnchor {
                    position_ms: 2_000,
                    timestamp_ms: now_epoch_ms(),
                    speed: 1.0,
                }),
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;

        let full_context: Vec<TrackSummary> = (0..25).map(|i| mk_track(&format!("c{i}"))).collect();
        engine.queue_mut().sync_from_remote(
            Some(synthetic_ctx),
            Some(mk_track("cur")),
            Vec::new(),
            full_context,
        );
        assert!(!engine.queue().is_dirty());
        assert!(!engine.queue().has_local_layering());
        assert_eq!(engine.queue().context_queue().len(), 25);
        let _ = drain_events(&mut ev_rx);

        let mut shorter_upcoming = vec![BackendQueueItem {
            uid: "ext1".to_owned(),
            source: BackendQueueSource::ExternalQueue,
            track: mk_track("ext_1"),
        }];
        for i in 0..10 {
            shorter_upcoming.push(BackendQueueItem {
                uid: format!("u{i}"),
                source: BackendQueueSource::Context,
                track: mk_track(&format!("c{i}")),
            });
        }

        engine
            .on_backend_event(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: shorter_upcoming,
            }))
            .await;

        let events = drain_events(&mut ev_rx);
        assert!(events.iter().any(
            |e| matches!(e, Event::QueueChanged(q) if q.external_len == 1 && q.context_len == 25)
        ));
        assert_eq!(engine.queue().context_queue().len(), 25);
        assert_eq!(
            engine.queue().context_queue()[0].uri.as_str(),
            "spotify:track:c0"
        );
        assert_eq!(
            engine.queue().context_queue()[24].uri.as_str(),
            "spotify:track:c24"
        );
        assert_eq!(
            engine
                .queue()
                .external_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:ext_1"]
        );
    }

    #[tokio::test]
    async fn play_context_without_cached_tracks_clears_prior_dirty_queue_and_loop_mode() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend, net.clone(), SyncConfig::default(), None, ev_tx);

        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        engine
            .play_context(
                ContextUri::from("spotify:playlist:p_old"),
                None,
                0,
                None,
                Some(vec![mk_track("old1"), mk_track("old2")]),
            )
            .await
            .unwrap();
        engine.queue_mut().insert_next(vec![mk_track("m1")]);
        engine.queue_mut().set_loop_manual_only(true);
        assert!(engine.queue().is_dirty());
        assert!(engine.queue().loop_manual_only());

        // Starting an album with no cached context_tracks must clear the prior dirty queue
        // and loop_manual_only so TrackChanged and QueueChanged for the album work normally.
        engine
            .play_context(
                ContextUri::from("spotify:album:alb_new"),
                None,
                0,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(!engine.queue().is_dirty());
        assert!(!engine.queue().loop_manual_only());
        assert!(!engine.queue().has_local_layering());
        assert!(engine.playback_state().item.is_none());
        let _ = drain_events(&mut ev_rx);

        let alb1 = mk_track("alb_t1");
        let alb2 = mk_track("alb_t2");
        engine
            .on_backend_event(BackendEvent::TrackChanged(Some(alb1.clone())))
            .await;
        // Must NOT hijack the new album with a play_uris flush of the old dirty queue.
        assert!(net.state.lock().unwrap().play_uris_calls.is_empty());

        engine
            .on_backend_event(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![BackendQueueItem {
                    uid: "u_alb2".to_owned(),
                    source: BackendQueueSource::Context,
                    track: alb2.clone(),
                }],
            }))
            .await;
        assert_eq!(
            engine
                .queue()
                .context_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:alb_t2"]
        );
    }

    #[tokio::test]
    async fn pending_context_prefs_waits_past_early_device_changed_until_context_and_playing_confirm()
     {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend.clone(), net, SyncConfig::default(), None, ev_tx);
        engine
            .on_backend_event(BackendEvent::AuthState {
                logged_in: true,
                is_active: false,
            })
            .await;

        let ctx = ContextUri::from("spotify:playlist:p_prefs_order");
        let prefs = ContextPlaybackPrefs {
            shuffle: true,
            repeat: RepeatMode::Context,
            last_track_uri: None,
            last_position_ms: 0,
            has_saved_queue: false,
        };
        engine
            .play_context(
                ctx.clone(),
                None,
                0,
                Some(prefs),
                Some(vec![mk_track("t1"), mk_track("t2")]),
            )
            .await
            .unwrap();

        // Early DeviceChanged(true) arrives before Soloist loads the playlist context.
        engine
            .on_backend_event(BackendEvent::DeviceChanged { is_active: true })
            .await;
        assert!(
            backend.state.lock().unwrap().shuffles.is_empty(),
            "pending_context_prefs must not fire on DeviceChanged before Soloist confirms context"
        );

        // Soloist begins loading the context (Buffering + ContextChanged + OptionsChanged reset).
        engine
            .on_backend_event(BackendEvent::PlaybackStatusChanged(
                PlaybackStatus::Buffering,
            ))
            .await;
        engine
            .on_backend_event(BackendEvent::ContextChanged(Some(ctx.clone())))
            .await;
        engine
            .on_backend_event(BackendEvent::OptionsChanged {
                shuffle: false,
                repeat: RepeatMode::Context,
            })
            .await;
        assert!(backend.state.lock().unwrap().shuffles.is_empty());

        // Once Soloist reports Playing, deferred shuffle/repeat prefs apply cleanly.
        engine
            .on_backend_event(BackendEvent::PlaybackStatusChanged(PlaybackStatus::Playing))
            .await;
        assert_eq!(backend.state.lock().unwrap().shuffles, vec![true]);
        assert!(engine.playback_state().shuffle);
        assert_eq!(engine.playback_state().repeat, RepeatMode::Context);
    }

    #[tokio::test]
    async fn detached_resume_does_not_fabricate_playing_and_403_restriction_reconciles() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend, net.clone(), SyncConfig::default(), None, ev_tx);

        // Local Soloist is logged in and registered, but engine is Detached/Idle with no item.
        engine
            .on_backend_event(BackendEvent::AuthState {
                logged_in: true,
                is_active: false,
            })
            .await;
        assert_eq!(engine.sync_state(), SyncState::Detached);
        assert_eq!(engine.playback_state().status, PlaybackStatus::Idle);

        // Toggle/resume while Detached must NOT target inactive local device_id and must NOT
        // optimistically flip status to Playing.
        engine.toggle_play().await.unwrap();
        assert_eq!(net.state.lock().unwrap().resumes, vec![None]);
        assert_eq!(engine.playback_state().status, PlaybackStatus::Idle);
        assert!(net.state.lock().unwrap().pauses.is_empty());

        // Subsequent toggle still sends resume (never wedges sending pause -> 403).
        engine.toggle_play().await.unwrap();
        assert_eq!(net.state.lock().unwrap().resumes.len(), 2);
        assert!(net.state.lock().unwrap().pauses.is_empty());

        // While RemoteActive with a stale Playing status, HTTP 403 Restriction violated on pause
        // triggers reconciliation so status self-heals to Spotify's actual Paused state.
        let phone = DeviceInfo {
            id: DeviceId::from("phone-dev"),
            name: "Phone".to_owned(),
            device_type: "Smartphone".to_owned(),
            is_active: true,
            is_local: false,
            is_restricted: false,
            volume_pct: Some(50),
            supports_volume: Some(true),
        };
        net.state.lock().unwrap().remote_playback = Some(RemotePlayback {
            is_playing: true,
            progress_ms: 5_000,
            timestamp_ms: 1_700_000_000_000,
            shuffle: false,
            repeat: RepeatMode::Off,
            context_uri: None,
            item: Some(mk_track("t1")),
            device: Some(phone.clone()),
        });
        engine.reconcile_now().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        assert_eq!(engine.playback_state().status, PlaybackStatus::Playing);

        // Phone was paused externally; Spotify returns 403 Restriction violated on pause and
        // GET /me/player now reports is_playing: false.
        {
            let mut st = net.state.lock().unwrap();
            st.pause_err_queue.push_back((
                403,
                r#"{"error":{"status":403,"message":"Player command failed: Restriction violated","reason":"UNKNOWN"}}"#.to_owned(),
            ));
            st.remote_playback.as_mut().unwrap().is_playing = false;
        }
        let err = engine.toggle_play().await.unwrap_err();
        assert!(matches!(
            err,
            SyncError::Net(NetError::Api { status: 403, .. })
        ));
        assert_eq!(engine.playback_state().status, PlaybackStatus::Paused);
    }

    #[tokio::test]
    async fn claim_local_requires_logged_in_backend_and_recovers_on_unknown_error_or_timeout() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let cfg = SyncConfig {
            confirm_timeout: Duration::from_millis(30),
            transfer_cooldown: Duration::from_millis(10),
            ..Default::default()
        };
        let mut engine = SyncEngine::new(backend.clone(), net, cfg, None, ev_tx);

        // Before Soloist is logged in or registered, claim_local must fail fast instead of
        // sending `activate` and wedging in ClaimingLocal.
        backend.state.lock().unwrap().registered = false;
        assert!(matches!(
            engine.claim_local().await,
            Err(SyncError::LocalDeviceUnavailable)
        ));
        assert_eq!(engine.sync_state(), SyncState::Detached);
        assert_eq!(backend.state.lock().unwrap().activates, 0);

        // Once logged in, ClaimingLocal recovers immediately on Soloist `{"type":"error"}`
        // (`command == "unknown"`).
        engine
            .on_backend_event(BackendEvent::AuthState {
                logged_in: true,
                is_active: false,
            })
            .await;
        engine.claim_local().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::ClaimingLocal);
        engine
            .on_backend_event(BackendEvent::CommandFailed {
                command: "unknown".to_owned(),
                message: "command requires authentication".to_owned(),
            })
            .await;
        assert_eq!(engine.sync_state(), SyncState::Detached);

        // If ClaimingLocal receives no confirmation within confirm_timeout, subsequent commands
        // expire the stale claim instead of staying wedged forever.
        tokio::time::sleep(Duration::from_millis(20)).await;
        engine.claim_local().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::ClaimingLocal);
        tokio::time::sleep(Duration::from_millis(45)).await;
        engine.toggle_play().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::Detached);
    }

    #[tokio::test]
    async fn cold_start_remote_and_claiming_queue_changed_preserves_matching_manual_layer() {
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(None);
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend.clone(), net, SyncConfig::default(), None, ev_tx);

        // Cold-start restores manual_queue + manual_cursor + context_queue before Connect attaches.
        engine.queue_mut().restore_checkpoint(
            Some(ContextUri::from("spotify:playlist:pl_cold")),
            Some(mk_track("m1")),
            vec![mk_track("m1"), mk_track("m2")],
            vec![mk_track("c1"), mk_track("c2")],
            Some(0),
            false,
        );
        assert!(!engine.queue().is_dirty());

        // Soloist connects in RemoteActive echoing our previously flushed session ([m1, m2, c1]).
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Paused,
                is_active: false,
                context_uri: None,
                item: Some(mk_track("m1")),
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);

        engine
            .on_backend_event(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![
                    BackendQueueItem {
                        uid: "ext1".to_owned(),
                        source: BackendQueueSource::ExternalQueue,
                        track: mk_track("e1"),
                    },
                    BackendQueueItem {
                        uid: "ctx1".to_owned(),
                        source: BackendQueueSource::Context,
                        track: mk_track("m2"),
                    },
                    BackendQueueItem {
                        uid: "ctx2".to_owned(),
                        source: BackendQueueSource::Context,
                        track: mk_track("c1"),
                    },
                ],
            }))
            .await;

        // All 3 layers stay intact: external updated from Connect, manual + cursor + context preserved.
        assert_eq!(
            engine
                .queue()
                .external_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:e1"]
        );
        assert_eq!(
            engine
                .queue()
                .manual_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:m1", "spotify:track:m2"]
        );
        assert_eq!(engine.queue().manual_cursor(), Some(0));
        assert_eq!(
            engine
                .queue()
                .context_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:c1", "spotify:track:c2"]
        );
        let _ = drain_events(&mut ev_rx);

        // During ClaimingLocal, a flattened QueueChanged must also preserve manual_queue.
        engine
            .on_backend_event(BackendEvent::AuthState {
                logged_in: true,
                is_active: false,
            })
            .await;
        engine.claim_local().await.unwrap();
        assert_eq!(engine.sync_state(), SyncState::ClaimingLocal);
        engine
            .on_backend_event(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![BackendQueueItem {
                    uid: "flat_claim".to_owned(),
                    source: BackendQueueSource::Context,
                    track: mk_track("m2"),
                }],
            }))
            .await;
        assert_eq!(engine.queue().manual_queue().len(), 2);
        assert_eq!(engine.queue().manual_cursor(), Some(0));
        assert!(engine.queue().external_queue().is_empty());

        // Switching to an unrelated track on a remote device still replaces stale local layering.
        engine
            .on_backend_event(BackendEvent::CommandFailed {
                command: "activate".to_owned(),
                message: "aborted".to_owned(),
            })
            .await;
        assert_eq!(engine.sync_state(), SyncState::RemoteActive);
        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: false,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_phone")),
                item: Some(mk_track("phone_1")),
                position: None,
                volume_pct: 60,
                shuffle: false,
                repeat: RepeatMode::Off,
            }))
            .await;
        engine
            .on_backend_event(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![BackendQueueItem {
                    uid: "phone_next".to_owned(),
                    source: BackendQueueSource::Context,
                    track: mk_track("phone_2"),
                }],
            }))
            .await;
        assert!(engine.queue().manual_queue().is_empty());
        assert_eq!(engine.queue().manual_cursor(), None);
        assert_eq!(
            engine
                .queue()
                .context_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:phone_2"]
        );
    }

    #[tokio::test]
    async fn play_context_resolves_in_bounds_position_to_uri_and_preserves_out_of_bounds() {
        let backend = MockBackend::new("dev_local");
        let net = MockNet::new(None);
        let (tx, _rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend, net.clone(), SyncConfig::default(), None, tx);

        let ctx = ContextUri::from("spotify:playlist:pl_syn");
        let mut relinked = mk_track("relinked_target");
        relinked.linked_from_uri = Some(TrackUri::from("spotify:track:orig_slot"));
        let tracks = vec![mk_track("first"), relinked, mk_track("third")];

        // In-bounds position resolves to the track's own URI.
        engine
            .play_context(
                ctx.clone(),
                Some(smoothie_protocol::Offset::Position(2)),
                0,
                None,
                Some(tracks.clone()),
            )
            .await
            .unwrap();

        // Relinked track prefers its original playlist `linked_from_uri`.
        engine
            .play_context(
                ctx.clone(),
                Some(smoothie_protocol::Offset::Position(1)),
                0,
                None,
                Some(tracks.clone()),
            )
            .await
            .unwrap();

        // Out-of-bounds position is passed through untouched instead of clamping.
        engine
            .play_context(
                ctx.clone(),
                Some(smoothie_protocol::Offset::Position(99)),
                0,
                None,
                Some(tracks),
            )
            .await
            .unwrap();

        let calls = net.state.lock().unwrap().play_context_calls.clone();
        assert_eq!(calls.len(), 3);
        assert_eq!(
            calls[0].2,
            Some(smoothie_protocol::Offset::Uri(TrackUri::from(
                "spotify:track:third"
            )))
        );
        assert_eq!(
            calls[1].2,
            Some(smoothie_protocol::Offset::Uri(TrackUri::from(
                "spotify:track:orig_slot"
            )))
        );
        assert_eq!(calls[2].2, Some(smoothie_protocol::Offset::Position(99)));
    }

    #[tokio::test]
    async fn loop_manual_locks_shuffle_and_restores_after_manual_drain() {
        let backend = MockBackend::new("dev_local");
        let net = MockNet::new(None);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(
            backend.clone(),
            net.clone(),
            SyncConfig::default(),
            None,
            tx,
        );

        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_loop")),
                item: Some(mk_track("cur")),
                position: None,
                volume_pct: 50,
                shuffle: true,
                repeat: RepeatMode::Off,
            }))
            .await;
        engine.queue_mut().load_context(
            Some(ContextUri::from("spotify:playlist:pl_loop")),
            Some(mk_track("cur")),
            vec![mk_track("c1"), mk_track("c2")],
        );
        engine
            .queue_mut()
            .append(vec![mk_track("m1"), mk_track("m2")]);

        // Enabling loop_manual_only forces shuffle off and locks all SetShuffle calls.
        let sum = engine.set_loop_manual_only(true).await.unwrap();
        assert!(sum.loop_manual_only);
        assert!(!engine.playback_state().shuffle);
        assert_eq!(backend.state.lock().unwrap().shuffles, vec![false]);
        assert!(matches!(
            engine.set_shuffle(true).await,
            Err(SyncError::InvalidArgument(_))
        ));
        assert!(matches!(
            engine.set_shuffle(false).await,
            Err(SyncError::InvalidArgument(_))
        ));

        // Flush into m1 while loop_manual_only is active (shuffle remains false).
        engine.next().await.unwrap();
        assert_eq!(
            engine.queue().current().map(|t| t.uri.as_str()),
            Some("spotify:track:m1")
        );
        assert!(!engine.playback_state().shuffle);

        // Exiting loop_manual_only while m2 is still draining keeps shuffle off until manual ends.
        let sum = engine.set_loop_manual_only(false).await.unwrap();
        assert!(!sum.loop_manual_only);
        assert!(!engine.playback_state().shuffle);

        // Skip m1 -> m2 (still inside manual layer -> shuffle stays false).
        engine.next().await.unwrap();
        assert_eq!(
            engine.queue().current().map(|t| t.uri.as_str()),
            Some("spotify:track:m2")
        );
        assert!(!engine.playback_state().shuffle);

        // Backend transitions naturally from m2 -> c1 (manual queue drained -> restore shuffle).
        engine
            .on_backend_event(BackendEvent::TrackChanged(Some(mk_track("c1"))))
            .await;
        assert!(!engine.queue().has_local_layering());
        assert!(engine.playback_state().shuffle);
        assert_eq!(backend.state.lock().unwrap().shuffles, vec![false, true]);
        while rx.try_recv().is_ok() {}
    }

    #[tokio::test]
    async fn loop_manual_immediate_restore_and_external_shuffle_yields() {
        let backend = MockBackend::new("dev_local");
        let net = MockNet::new(None);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut engine = SyncEngine::new(backend.clone(), net, SyncConfig::default(), None, tx);

        engine
            .on_backend_event(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_yield")),
                item: Some(mk_track("cur")),
                position: None,
                volume_pct: 50,
                shuffle: true,
                repeat: RepeatMode::Off,
            }))
            .await;

        // With no manual tracks to drain, exiting loop_manual_only restores shuffle immediately.
        engine.set_loop_manual_only(true).await.unwrap();
        assert!(!engine.playback_state().shuffle);
        engine.set_loop_manual_only(false).await.unwrap();
        assert!(engine.playback_state().shuffle);

        // Re-enter loop_manual_only -> shuffle turns off again.
        engine.set_loop_manual_only(true).await.unwrap();
        assert!(!engine.playback_state().shuffle);
        assert!(engine.queue().loop_manual_only());
        while rx.try_recv().is_ok() {}
        let shuffles_before = backend.state.lock().unwrap().shuffles.len();

        // External Connect controller enabling shuffle yields loop_manual_only instead of fighting.
        engine
            .on_backend_event(BackendEvent::OptionsChanged {
                shuffle: true,
                repeat: RepeatMode::Off,
            })
            .await;
        assert!(engine.playback_state().shuffle);
        assert!(!engine.queue().loop_manual_only());
        assert_eq!(
            backend.state.lock().unwrap().shuffles.len(),
            shuffles_before,
            "external shuffle override must not push a fighting set_shuffle(false) back"
        );
        let mut saw_queue_cleared = false;
        while let Ok(ev) = rx.try_recv() {
            if matches!(ev, Event::QueueChanged(q) if !q.loop_manual_only) {
                saw_queue_cleared = true;
            }
        }
        assert!(saw_queue_cleared);
    }
}
