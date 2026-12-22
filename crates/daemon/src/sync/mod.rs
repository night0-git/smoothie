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
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use protocol::{
        AlbumId, AlbumRef, ArtistId, ArtistRef, ContextUri, DeviceId, DeviceInfo, Event,
        NoticeCode, PlaybackStatus, PlaylistId, PositionAnchor, RepeatMode, SyncState,
        TrackSummary, TrackUri,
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
        activates: usize,
        pauses: usize,
        skip_nexts: usize,
        volumes: Vec<u8>,
        queue_snapshot: BackendQueueSnapshot,
        skip_tracks: Vec<TrackSummary>,
        playback_snapshot: Option<BackendPlaybackSnapshot>,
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
            true
        }

        fn subscribe(&self) -> broadcast::Receiver<BackendEvent> {
            self.event_tx.subscribe()
        }

        async fn activate(&self) -> Result<(), PlaybackError> {
            self.state.lock().unwrap().activates += 1;
            Ok(())
        }

        async fn deactivate(&self) -> Result<(), PlaybackError> {
            Ok(())
        }

        async fn resume(&self) -> Result<(), PlaybackError> {
            Ok(())
        }

        async fn pause(&self) -> Result<(), PlaybackError> {
            self.state.lock().unwrap().pauses += 1;
            Ok(())
        }

        async fn skip_next(&self) -> Result<(), PlaybackError> {
            let next_track = {
                let mut st = self.state.lock().unwrap();
                st.skip_nexts += 1;
                if st.skip_tracks.is_empty() {
                    None
                } else {
                    Some(st.skip_tracks.remove(0))
                }
            };
            if let Some(tr) = next_track {
                let _ = self.event_tx.send(BackendEvent::TrackChanged(Some(tr)));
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
            self.state.lock().unwrap().volumes.push(pct);
            let _ = self.event_tx.send(BackendEvent::VolumeChanged(pct));
            Ok(())
        }

        async fn set_shuffle(&self, _enabled: bool) -> Result<(), PlaybackError> {
            Ok(())
        }

        async fn set_repeat(&self, _mode: RepeatMode) -> Result<(), PlaybackError> {
            Ok(())
        }

        async fn request_state(&self) -> Result<(), PlaybackError> {
            if let Some(snapshot) = self.state.lock().unwrap().playback_snapshot.clone() {
                let _ = self.event_tx.send(BackendEvent::PlaybackState(snapshot));
            }
            Ok(())
        }

        async fn fetch_queue(&self, _limit: usize) -> Result<BackendQueueSnapshot, PlaybackError> {
            let snapshot = self.state.lock().unwrap().queue_snapshot.clone();
            let _ = self
                .event_tx
                .send(BackendEvent::QueueChanged(snapshot.clone()));
            Ok(snapshot)
        }

        async fn shutdown(&self) {}
    }

    #[derive(Debug, Default)]
    struct MockNetState {
        transfers: Vec<(DeviceId, bool)>,
        play_uris_calls: Vec<(Option<DeviceId>, Vec<TrackUri>, usize, u64)>,
        play_context_calls: Vec<(Option<DeviceId>, ContextUri, Option<protocol::Offset>, u64)>,
        pauses: Vec<Option<DeviceId>>,
        created_playlists: usize,
        write_plans: usize,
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
        ) -> Result<protocol::UserProfile, NetError> {
            Ok(protocol::UserProfile {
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
            Ok(None)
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
            self.state
                .lock()
                .unwrap()
                .transfers
                .push((device_id.clone(), play));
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
            offset: Option<&protocol::Offset>,
            position_ms: u64,
        ) -> Result<(), NetError> {
            self.state.lock().unwrap().play_context_calls.push((
                device_id.cloned(),
                context_uri.clone(),
                offset.cloned(),
                position_ms,
            ));
            Ok(())
        }

        async fn pause(&self, device_id: Option<&DeviceId>) -> Result<(), NetError> {
            self.state.lock().unwrap().pauses.push(device_id.cloned());
            Ok(())
        }

        async fn resume(&self, _device_id: Option<&DeviceId>) -> Result<(), NetError> {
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

        async fn set_volume(
            &self,
            _device_id: Option<&DeviceId>,
            _pct: u8,
        ) -> Result<(), NetError> {
            Ok(())
        }

        async fn set_shuffle(
            &self,
            _device_id: Option<&DeviceId>,
            _enabled: bool,
        ) -> Result<(), NetError> {
            Ok(())
        }

        async fn set_repeat(
            &self,
            _device_id: Option<&DeviceId>,
            _mode: RepeatMode,
        ) -> Result<(), NetError> {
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
        ) -> Result<Vec<protocol::ArtistSummary>, NetError> {
            Ok(Vec::new())
        }

        async fn get_saved_albums(
            &self,
            _limit: usize,
            _offset: usize,
            _lane: PriorityLane,
        ) -> Result<Vec<protocol::AlbumSummary>, NetError> {
            Ok(Vec::new())
        }

        async fn get_followed_artists(
            &self,
            _limit: usize,
            _after: Option<&str>,
            _lane: PriorityLane,
        ) -> Result<protocol::FollowedArtistsPage, NetError> {
            Ok(protocol::FollowedArtistsPage {
                artists: Vec::new(),
                next_cursor: None,
            })
        }

        async fn get_album_detail(
            &self,
            _album_id: &AlbumId,
            _lane: PriorityLane,
        ) -> Result<protocol::AlbumDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }

        async fn get_artist_detail(
            &self,
            _artist_id: &protocol::ArtistId,
            _lane: PriorityLane,
        ) -> Result<protocol::ArtistDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }

        async fn get_playlist_detail(
            &self,
            _playlist_id: &PlaylistId,
            _lane: PriorityLane,
        ) -> Result<protocol::PlaylistDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }

        async fn search_catalog(
            &self,
            query: &str,
            _limit: usize,
            _lane: PriorityLane,
        ) -> Result<protocol::CatalogSearchResults, NetError> {
            Ok(protocol::CatalogSearchResults {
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

    impl crate::ipc::NetRuntime for MockNet {
        async fn is_authenticated(&self) -> bool {
            false
        }
        fn telemetry_snapshot(&self) -> crate::net::NetTelemetrySnapshot {
            Default::default()
        }
        async fn start_oauth_login(
            &self,
            _: String,
            _: String,
        ) -> Result<(String, tokio::task::JoinHandle<Result<(), NetError>>), NetError> {
            unreachable!("queue tests use an already active synthetic backend")
        }
    }

    #[tokio::test]
    async fn clear_external_queue_consumes_transients_on_the_daemon_event_stream() {
        for confirm_restore in [true, false] {
            tokio::time::timeout(
                Duration::from_secs(10),
                exercise_external_drain(confirm_restore),
            )
            .await
            .unwrap();
        }
    }

    async fn exercise_external_drain(confirm_restore: bool) {
        use crate::ipc::{DaemonConfig, run_daemon_server};
        use protocol::{
            Command, ConnectOptions, DaemonClient, Endpoint, IpcListener, ResponseData,
        };
        let name = format!("smoothie-drain-{}-{confirm_restore}", std::process::id());
        #[cfg(unix)]
        let endpoint = Endpoint::UnixSocket(std::env::temp_dir().join(name).join("ipc.sock"));
        #[cfg(windows)]
        let endpoint = Endpoint::NamedPipe(format!(r"\\.\pipe\{name}"));
        let listener = IpcListener::bind(&endpoint).unwrap();
        let backend = MockBackend::new("local-dev");
        let net = MockNet::new(confirm_restore.then(|| backend.event_tx.clone()));
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let cfg = DaemonConfig {
            sync: SyncConfig {
                confirm_timeout: Duration::from_millis(100),
                ..Default::default()
            },
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            crate::store::Store::open_in_memory().unwrap(),
            backend.clone(),
            net.clone(),
            cfg,
            shutdown,
        ));
        let client = DaemonClient::connect_or_spawn(&ConnectOptions::new(
            endpoint.clone(),
            true,
            false,
            "drain-test",
        ))
        .await
        .unwrap();
        let (handle, mut events) = client.split();
        let current = mk_track("current");
        let external = mk_track("external");
        let manual = mk_track("manual");
        let snapshot = BackendPlaybackSnapshot {
            status: PlaybackStatus::Paused,
            is_active: true,
            context_uri: None,
            item: Some(current.clone()),
            position: Some(PositionAnchor {
                position_ms: 20_000,
                timestamp_ms: 0,
                speed: 0.0,
            }),
            volume_pct: 65,
            shuffle: false,
            repeat: RepeatMode::Off,
        };
        backend.state.lock().unwrap().playback_snapshot = Some(snapshot.clone());
        backend
            .event_tx
            .send(BackendEvent::PlaybackState(snapshot))
            .unwrap();
        let queue = BackendQueueSnapshot {
            previous: vec![],
            upcoming: vec![BackendQueueItem {
                uid: "external_1".into(),
                source: BackendQueueSource::ExternalQueue,
                track: external.clone(),
            }],
        };
        backend.set_queue_snapshot(queue.clone());
        backend.set_skip_tracks(vec![external.clone()]);
        backend
            .event_tx
            .send(BackendEvent::QueueChanged(queue))
            .unwrap();
        while !matches!(events.next().await.unwrap().1, Event::QueueChanged(q) if q.external_len == 1)
        {
        }
        handle
            .request(Command::QueueAppend {
                uris: vec![manual.uri.clone()],
            })
            .await
            .unwrap();

        let result = handle.request(Command::QueueClearExternal).await;
        if confirm_restore {
            assert!(
                matches!(result.unwrap().1, ResponseData::QueueSummary(q) if q.external_len == 0 && !q.dirty)
            );
        } else {
            assert!(
                matches!(result, Err(protocol::ClientError::Daemon(protocol::IpcError::BackendUnavailable { detail })) if detail.contains("timed out"))
            );
        }

        // A later volume push is a FIFO marker for every pending backend event.
        backend
            .event_tx
            .send(BackendEvent::VolumeChanged(71))
            .unwrap();
        loop {
            if let Event::PlaybackChanged(pb) = events.next().await.unwrap().1 {
                assert_eq!(pb.item.as_ref().unwrap().uri, current.uri);
                assert_ne!(pb.volume_pct, 0);
                if pb.volume_pct == 71 {
                    break;
                }
            }
        }
        let (_, ResponseData::Snapshot(state)) =
            handle.request(Command::GetSnapshot).await.unwrap()
        else {
            panic!("expected snapshot")
        };
        assert_eq!(state.queue.current.unwrap().uri, current.uri);
        assert_eq!(state.queue.manual_len, 1);
        assert_eq!(state.queue.external_len, 0);
        assert_eq!(state.queue.dirty, !confirm_restore);
        assert_eq!(backend.state.lock().unwrap().volumes, [0, 65]);
        assert_eq!(backend.state.lock().unwrap().pauses, 1);
        {
            let net = net.state.lock().unwrap();
            assert_eq!(net.play_uris_calls.len(), 1);
            assert_eq!(net.play_uris_calls[0].1, [current.uri, manual.uri.clone()]);
            assert_eq!(net.play_uris_calls[0].3, 20_000);
        }

        backend
            .event_tx
            .send(BackendEvent::TrackChanged(Some(manual.clone())))
            .unwrap();
        while !matches!(events.next().await.unwrap().1, Event::QueueChanged(q) if q.current.as_ref().is_some_and(|t| t.uri == manual.uri))
        {
        }
        assert_eq!(
            net.state.lock().unwrap().play_uris_calls.len(),
            if confirm_restore { 1 } else { 2 }
        );
        handle.request(Command::ShutdownDaemon).await.unwrap();
        server.await.unwrap();
        #[cfg(unix)]
        if let Endpoint::UnixSocket(path) = endpoint {
            let _ = std::fs::remove_dir(path.parent().unwrap());
        }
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
}
