//! Local IPC server, command router, and background delta library sync coordination.

mod handler;
mod server;
mod sync_library;

use std::future::Future;

use smoothie_protocol::{IpcError, PlaylistId};

use crate::builder::BuilderError;
use crate::net::{NetClient, NetError, NetTelemetrySnapshot, SpotifyNetClient};
use crate::playback::PlaybackError;
use crate::store::StoreError;
use crate::sync::{SyncConfig, SyncError};

pub use server::run_daemon_server;

/// Default bounded capacity for the daemon's broadcast event fan-out channel.
pub const EVENT_BROADCAST_CAPACITY: usize = 256;

/// Default local loopback redirect URI for interactive Spotify OAuth PKCE login.
pub const DEFAULT_OAUTH_REDIRECT_URI: &str = "http://127.0.0.1:8888/callback";

/// Runtime configuration passed into `run_daemon_server`.
#[derive(Debug, Clone)]
pub struct DaemonConfig {
    pub sync: SyncConfig,
    pub oauth_client_id: Option<String>,
    pub oauth_redirect_uri: String,
    pub auto_sync_on_start: bool,
    pub broadcast_capacity: usize,
    pub extras: crate::extras::ExtrasConfig,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            sync: SyncConfig::default(),
            oauth_client_id: std::env::var("SPOTIFY_CLIENT_ID").ok(),
            oauth_redirect_uri: std::env::var("SPOTIFY_REDIRECT_URI")
                .unwrap_or_else(|_| DEFAULT_OAUTH_REDIRECT_URI.to_owned()),
            auto_sync_on_start: true,
            broadcast_capacity: EVENT_BROADCAST_CAPACITY,
            extras: crate::extras::ExtrasConfig::default(),
        }
    }
}

/// Runtime telemetry and interactive OAuth hooks paired with `NetClient`.
pub trait NetRuntime: NetClient + Clone + Send + Sync + 'static {
    /// Returns true when a valid OAuth token set is currently loaded.
    fn is_authenticated(&self) -> impl Future<Output = bool> + Send;

    /// Returns a point-in-time snapshot of HTTP egress telemetry counters.
    fn telemetry_snapshot(&self) -> NetTelemetrySnapshot;

    /// Starts an interactive loopback PKCE login flow and returns the authorization URL plus a
    /// handle completing once Spotify's redirect callback finishes.
    fn start_oauth_login(
        &self,
        client_id: String,
        redirect_uri: String,
    ) -> impl Future<
        Output = Result<(String, tokio::task::JoinHandle<Result<(), NetError>>), NetError>,
    > + Send;
}

impl NetRuntime for SpotifyNetClient {
    async fn is_authenticated(&self) -> bool {
        self.auth().is_authenticated().await
    }

    fn telemetry_snapshot(&self) -> NetTelemetrySnapshot {
        SpotifyNetClient::telemetry_snapshot(self)
    }

    async fn start_oauth_login(
        &self,
        client_id: String,
        redirect_uri: String,
    ) -> Result<(String, tokio::task::JoinHandle<Result<(), NetError>>), NetError> {
        self.begin_pkce_login(client_id, redirect_uri).await
    }
}

pub(crate) fn map_store_err(err: StoreError) -> IpcError {
    match err {
        StoreError::PlaylistLocked { playlist_id } => IpcError::PlaylistLocked {
            playlist_id: PlaylistId::from(playlist_id),
        },
        StoreError::NotFound(detail) => IpcError::NotFound { detail },
        other => IpcError::Internal {
            detail: other.to_string(),
        },
    }
}

pub(crate) fn map_builder_err(err: BuilderError) -> IpcError {
    match err {
        BuilderError::PlaylistLocked { playlist_id } => IpcError::PlaylistLocked {
            playlist_id: PlaylistId::from(playlist_id),
        },
        BuilderError::ExternalQueueImmutable => IpcError::ExternalQueueImmutable,
        BuilderError::StageNotFound { stage_id } => IpcError::NotFound {
            detail: format!("playlist stage {stage_id}"),
        },
        other => IpcError::InvalidArgument {
            detail: other.to_string(),
        },
    }
}

pub(crate) fn map_net_err(err: NetError) -> IpcError {
    match err {
        NetError::NotAuthenticated => IpcError::NotAuthenticated,
        NetError::RateLimited { retry_after_secs } => IpcError::RateLimited { retry_after_secs },
        NetError::InvalidConfig(detail) => IpcError::InvalidArgument { detail },
        NetError::Api {
            status: 404,
            message,
        } => IpcError::NotFound { detail: message },
        NetError::PartialWritePlan { cause, .. } => map_net_err(*cause),
        other => IpcError::BackendUnavailable {
            detail: other.to_string(),
        },
    }
}

pub(crate) fn map_playback_err(err: PlaybackError) -> IpcError {
    match err {
        PlaybackError::Expired => IpcError::SoloistExpired,
        other => IpcError::BackendUnavailable {
            detail: other.to_string(),
        },
    }
}

pub(crate) fn map_sync_err(err: SyncError) -> IpcError {
    match err {
        SyncError::TransferInFlight => IpcError::TransferInFlight,
        SyncError::InvalidArgument(detail) => IpcError::InvalidArgument { detail },
        SyncError::LocalDeviceUnavailable => IpcError::BackendUnavailable {
            detail: "local playback backend is not ready yet".to_owned(),
        },
        SyncError::NotLocalActive => IpcError::InvalidArgument {
            detail: "operation requires local playback backend to be active".to_owned(),
        },
        SyncError::Playback(e) => map_playback_err(e),
        SyncError::Net(e) => map_net_err(e),
        SyncError::Builder(e) => map_builder_err(e),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use smoothie_protocol::{
        AlbumId, AlbumRef, ArtistId, ArtistRef, BuilderOp, ClientFrame, Command,
        ContextPlaybackPrefs, ContextUri, DeviceId, DeviceInfo, Endpoint, Event, IpcError,
        IpcListener, IpcStream, LibrarySyncPhase, MediaType, PROTOCOL_VERSION, PlaybackStatus,
        PlaylistId, PositionAnchor, QueueLayer, RepeatMode, ResponseData, ServerFrame,
        TrackSummary, TrackUri, read_frame, write_frame,
    };
    use tokio::sync::{broadcast, watch};

    use super::*;
    use crate::builder::WritePlan;
    use crate::net::{PriorityLane, RemotePlayback, RemotePlaylistMeta, RemoteQueue};
    use crate::playback::{
        BackendEvent, BackendPlaybackSnapshot, BackendQueueItem, BackendQueueSnapshot,
        BackendQueueSource, PlaybackBackend, RecoverySignal, Supervisor,
    };
    use crate::store::{NewSessionSnapshot, PlaylistWriteMeta, Store, StoredPlaylistTrack};

    static TEST_SOCK_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_endpoint(tag: &str) -> Endpoint {
        let n = TEST_SOCK_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "smoothied-ipc-test-{}-{n}-{tag}",
            std::process::id()
        ));
        Endpoint::UnixSocket(dir.join("smoothied.sock"))
    }

    fn mk_track(id: &str, name: &str, artist_id: &str, artist_name: &str) -> TrackSummary {
        TrackSummary {
            uri: TrackUri::from(format!("spotify:track:{id}")),
            media_type: MediaType::Track,
            linked_from_uri: None,
            isrc: None,
            name: name.to_owned(),
            artists: vec![ArtistRef {
                id: Some(ArtistId::from(artist_id)),
                name: artist_name.to_owned(),
            }],
            album: AlbumRef {
                id: Some(AlbumId::from("alb_1")),
                name: "Album One".to_owned(),
            },
            duration_ms: 180_000,
            explicit: false,
            release_year: Some(2025),
            cover_url: None,
        }
    }

    #[derive(Default)]
    struct MockBackendState {
        emit_volume_events: bool,
        on_restore_volume_event: Option<BackendEvent>,
        request_state_calls: usize,
        unregistered: bool,
        recovery_signals: Vec<RecoverySignal>,
        queue_snapshot: BackendQueueSnapshot,
        skip_tracks: Vec<TrackSummary>,
        shuffles: Vec<bool>,
        repeats: Vec<RepeatMode>,
    }

    #[derive(Clone)]
    struct MockBackend {
        device_id: Option<DeviceId>,
        event_tx: broadcast::Sender<BackendEvent>,
        state: Arc<Mutex<MockBackendState>>,
    }

    impl MockBackend {
        fn new(device_id: &str) -> Self {
            let (event_tx, _) = broadcast::channel(64);
            Self::with_sender(device_id, event_tx)
        }

        fn with_sender(device_id: &str, event_tx: broadcast::Sender<BackendEvent>) -> Self {
            Self {
                device_id: Some(DeviceId::from(device_id)),
                event_tx,
                state: Arc::new(Mutex::new(MockBackendState::default())),
            }
        }
    }

    impl PlaybackBackend for MockBackend {
        fn device_id(&self) -> Option<DeviceId> {
            self.device_id.clone()
        }

        fn expires_in_days(&self) -> Option<i32> {
            Some(60)
        }

        fn is_connected(&self) -> bool {
            true
        }

        fn is_registered(&self) -> bool {
            !self.state.lock().unwrap().unregistered
        }

        fn report_recovery_signal(&self, signal: RecoverySignal) {
            self.state.lock().unwrap().recovery_signals.push(signal);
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
            if self.state.lock().unwrap().emit_volume_events {
                let _ = self
                    .event_tx
                    .send(BackendEvent::PlaybackStatusChanged(PlaybackStatus::Paused));
            }
            Ok(())
        }

        async fn skip_next(&self) -> Result<(), PlaybackError> {
            let next_track = {
                let mut st = self.state.lock().unwrap();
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
            let (emit, extra_ev) = {
                let mut st = self.state.lock().unwrap();
                let extra = if pct > 0 {
                    st.on_restore_volume_event.take()
                } else {
                    None
                };
                (st.emit_volume_events, extra)
            };
            if emit {
                let _ = self.event_tx.send(BackendEvent::VolumeChanged(pct));
            }
            if let Some(ev) = extra_ev {
                let _ = self.event_tx.send(ev);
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
            self.state.lock().unwrap().request_state_calls += 1;
            Ok(())
        }

        async fn fetch_queue(&self, _limit: usize) -> Result<BackendQueueSnapshot, PlaybackError> {
            Ok(self.state.lock().unwrap().queue_snapshot.clone())
        }

        async fn shutdown(&self) {}
    }

    type PlaylistDetailsCall = (PlaylistId, Option<String>, Option<String>, Option<bool>);

    #[derive(Default)]
    struct MockNetState {
        playlists: Vec<RemotePlaylistMeta>,
        playlist_tracks: std::collections::HashMap<PlaylistId, Vec<StoredPlaylistTrack>>,
        liked: Vec<StoredPlaylistTrack>,
        fetch_items_calls: usize,
        fetch_liked_calls: usize,
        fail_next_fetch_liked: bool,
        fetch_liked_gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
        write_plan_calls: usize,
        write_plans: Vec<WritePlan>,
        fail_next_write_plan_after: Option<usize>,
        update_playlist_details_calls: Vec<PlaylistDetailsCall>,
        play_uris_attempts: usize,
        play_uris_calls: Vec<Vec<TrackUri>>,
        fail_next_play_uris: bool,
        play_context_calls: Vec<(ContextUri, Option<smoothie_protocol::Offset>, u64)>,
        shuffles: Vec<(Option<DeviceId>, bool)>,
        repeats: Vec<(Option<DeviceId>, RepeatMode)>,
        remote_playback: Option<RemotePlayback>,
        devices_override: Option<Vec<DeviceInfo>>,
        volume_disallowed: bool,
    }

    #[derive(Clone, Default)]
    struct MockNet {
        state: Arc<Mutex<MockNetState>>,
        req_count: Arc<AtomicU64>,
        write_seq: Arc<AtomicUsize>,
        backend_tx: Option<broadcast::Sender<BackendEvent>>,
    }

    impl MockNet {
        fn with_backend_tx(backend_tx: broadcast::Sender<BackendEvent>) -> Self {
            Self {
                backend_tx: Some(backend_tx),
                ..Default::default()
            }
        }
    }

    impl NetClient for MockNet {
        async fn list_devices(&self) -> Result<Vec<DeviceInfo>, NetError> {
            self.req_count.fetch_add(1, Ordering::Relaxed);
            if let Some(devices) = self.state.lock().unwrap().devices_override.clone() {
                return Ok(devices);
            }
            Ok(vec![
                DeviceInfo {
                    id: DeviceId::from("local-dev"),
                    name: "Smoothie".to_owned(),
                    device_type: "Computer".to_owned(),
                    is_active: true,
                    is_local: false,
                    is_restricted: false,
                    volume_pct: Some(50),
                    supports_volume: Some(true),
                },
                DeviceInfo {
                    id: DeviceId::from("phone-dev"),
                    name: "Phone".to_owned(),
                    device_type: "Smartphone".to_owned(),
                    is_active: false,
                    is_local: false,
                    is_restricted: false,
                    volume_pct: Some(70),
                    supports_volume: Some(false),
                },
            ])
        }

        async fn get_current_user_profile(
            &self,
            _lane: PriorityLane,
        ) -> Result<smoothie_protocol::UserProfile, NetError> {
            self.req_count.fetch_add(1, Ordering::Relaxed);
            Ok(smoothie_protocol::UserProfile {
                id: "synthetic_user_1".to_owned(),
                display_name: Some("Synthetic Listener".to_owned()),
                avatar_url: Some("https://example.invalid/avatar.jpg".to_owned()),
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
            _device_id: &DeviceId,
            _play: bool,
        ) -> Result<(), NetError> {
            Ok(())
        }

        async fn play_uris(
            &self,
            _device_id: Option<&DeviceId>,
            uris: &[TrackUri],
            offset: usize,
            _position_ms: u64,
        ) -> Result<(), NetError> {
            {
                let mut st = self.state.lock().unwrap();
                st.play_uris_attempts += 1;
                st.play_uris_calls.push(uris.to_vec());
                if st.fail_next_play_uris {
                    st.fail_next_play_uris = false;
                    return Err(NetError::Api {
                        status: 502,
                        message: "simulated play_uris error".to_owned(),
                    });
                }
            }
            if let Some(tx) = &self.backend_tx
                && let Some(first) = uris.get(offset)
            {
                let mut tr = mk_track("restored", "Restored", "art_1", "Artist One");
                tr.uri = first.clone();
                let _ = tx.send(BackendEvent::TrackChanged(Some(tr)));
            }
            Ok(())
        }

        async fn play_context(
            &self,
            _device_id: Option<&DeviceId>,
            context_uri: &ContextUri,
            offset: Option<&smoothie_protocol::Offset>,
            position_ms: u64,
        ) -> Result<(), NetError> {
            self.state.lock().unwrap().play_context_calls.push((
                context_uri.clone(),
                offset.cloned(),
                position_ms,
            ));
            Ok(())
        }

        async fn pause(&self, _device_id: Option<&DeviceId>) -> Result<(), NetError> {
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
            if self.state.lock().unwrap().volume_disallowed {
                return Err(NetError::Api {
                    status: 403,
                    message: "VOLUME_CONTROL_DISALLOW".to_owned(),
                });
            }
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
            Ok(mk_track(
                track_id,
                &format!("Remote {track_id}"),
                "art_r",
                "Remote Artist",
            ))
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
            self.req_count.fetch_add(1, Ordering::Relaxed);
            Ok(self.state.lock().unwrap().playlists.clone())
        }

        async fn fetch_playlist_items(
            &self,
            playlist_id: &PlaylistId,
            _lane: PriorityLane,
        ) -> Result<Vec<StoredPlaylistTrack>, NetError> {
            self.req_count.fetch_add(1, Ordering::Relaxed);
            let mut st = self.state.lock().unwrap();
            st.fetch_items_calls += 1;
            Ok(st
                .playlist_tracks
                .get(playlist_id)
                .cloned()
                .unwrap_or_default())
        }

        async fn fetch_liked_tracks(
            &self,
            _lane: PriorityLane,
        ) -> Result<Vec<StoredPlaylistTrack>, NetError> {
            self.req_count.fetch_add(1, Ordering::Relaxed);
            let (gate, snapshot, should_fail) = {
                let mut st = self.state.lock().unwrap();
                st.fetch_liked_calls += 1;
                let fail = st.fail_next_fetch_liked;
                st.fail_next_fetch_liked = false;
                (st.fetch_liked_gate.take(), st.liked.clone(), fail)
            };
            if let Some((entered, release)) = gate {
                entered.notify_one();
                release.notified().await;
            }
            if should_fail {
                return Err(NetError::Api {
                    status: 503,
                    message: "simulated liked tracks error".to_owned(),
                });
            }
            Ok(snapshot)
        }

        async fn create_playlist(
            &self,
            name: &str,
            _description: &str,
            public: bool,
        ) -> Result<PlaylistWriteMeta, NetError> {
            Ok(PlaylistWriteMeta {
                id: PlaylistId::from("pl_created"),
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
            plan: &WritePlan,
        ) -> Result<String, NetError> {
            let partial_fail = {
                let mut st = self.state.lock().unwrap();
                st.write_plan_calls += 1;
                st.write_plans.push(plan.clone());
                st.fail_next_write_plan_after.take()
            };
            if let Some(completed_ops) = partial_fail {
                return Err(NetError::PartialWritePlan {
                    completed_ops,
                    last_snapshot_id: Some("snap-partial".to_owned()),
                    cause: Box::new(NetError::RateLimited {
                        retry_after_secs: 5,
                    }),
                });
            }
            let n = self.write_seq.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(format!("snap-commit-{n}"))
        }

        async fn update_playlist_details(
            &self,
            playlist_id: &PlaylistId,
            name: Option<&str>,
            description: Option<&str>,
            public: Option<bool>,
        ) -> Result<(), NetError> {
            self.state
                .lock()
                .unwrap()
                .update_playlist_details_calls
                .push((
                    playlist_id.clone(),
                    name.map(str::to_owned),
                    description.map(str::to_owned),
                    public,
                ));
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

        async fn search_tracks(
            &self,
            _query: &str,
            _limit: usize,
        ) -> Result<Vec<TrackSummary>, NetError> {
            Ok(Vec::new())
        }
    }

    impl NetRuntime for MockNet {
        async fn is_authenticated(&self) -> bool {
            true
        }

        fn telemetry_snapshot(&self) -> NetTelemetrySnapshot {
            NetTelemetrySnapshot {
                http_requests_total: self.req_count.load(Ordering::Relaxed),
                http_bytes_rx: 0,
                http_429_count: 0,
                background_in_flight: 0,
            }
        }

        async fn start_oauth_login(
            &self,
            _client_id: String,
            _redirect_uri: String,
        ) -> Result<(String, tokio::task::JoinHandle<Result<(), NetError>>), NetError> {
            let handle = tokio::spawn(async { Ok(()) });
            Ok((
                "https://accounts.example.invalid/authorize".to_owned(),
                handle,
            ))
        }
    }

    async fn connect_and_hello(endpoint: &Endpoint, name: &str) -> (IpcStream, u64) {
        let mut stream = IpcStream::connect(endpoint).await.unwrap();
        write_frame(
            &mut stream,
            &ClientFrame::Hello {
                protocol_version: PROTOCOL_VERSION,
                client_name: name.to_owned(),
            },
        )
        .await
        .unwrap();
        let reply: ServerFrame = read_frame(&mut stream).await.unwrap().unwrap();
        match reply {
            ServerFrame::Welcome {
                protocol_version,
                seq,
                ..
            } => {
                assert_eq!(protocol_version, PROTOCOL_VERSION);
                (stream, seq)
            }
            other => panic!("expected Welcome, got {other:?}"),
        }
    }

    async fn send_cmd(
        stream: &mut IpcStream,
        id: u64,
        cmd: Command,
    ) -> (u64, Result<ResponseData, IpcError>) {
        write_frame(stream, &ClientFrame::Request { id, cmd })
            .await
            .unwrap();
        loop {
            let frame: ServerFrame = read_frame(stream).await.unwrap().unwrap();
            if let ServerFrame::Response {
                id: resp_id,
                seq,
                result,
            } = frame
            {
                assert_eq!(resp_id, id);
                return (seq, result);
            }
        }
    }

    fn cleanup_endpoint(endpoint: &Endpoint) {
        if let Endpoint::UnixSocket(path) = endpoint
            && let Some(dir) = path.parent()
        {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    #[tokio::test]
    async fn multi_client_handshake_probes_queue_broadcasts_and_shutdown() {
        let endpoint = temp_endpoint("multi");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let (shutdown_tx, _) = watch::channel(false);

        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net,
            cfg,
            shutdown_tx,
        ));

        // 1. Immediate zero-byte probe disconnect is benign.
        {
            let _probe = IpcStream::connect(&endpoint).await.unwrap();
        }

        // 2. Protocol version mismatch returns structured IpcError.
        {
            let mut bad = IpcStream::connect(&endpoint).await.unwrap();
            write_frame(
                &mut bad,
                &ClientFrame::Hello {
                    protocol_version: PROTOCOL_VERSION + 99,
                    client_name: "bad-client".to_owned(),
                },
            )
            .await
            .unwrap();
            let reply: ServerFrame = read_frame(&mut bad).await.unwrap().unwrap();
            assert!(matches!(
                reply,
                ServerFrame::Response {
                    result: Err(IpcError::ProtocolVersionMismatch { .. }),
                    ..
                }
            ));
        }

        // 3. Two concurrent clients attach; client A mutates queue, client B observes event.
        let (mut client_a, seq_a) = connect_and_hello(&endpoint, "client-a").await;
        let (mut client_b, seq_b) = connect_and_hello(&endpoint, "client-b").await;
        assert_eq!(seq_a, 0);
        assert_eq!(seq_b, 0);

        let (reply_seq, res) = send_cmd(
            &mut client_a,
            1,
            Command::QueueInsertNext {
                uris: vec![TrackUri::from("spotify:track:m1")],
            },
        )
        .await;
        assert!(matches!(res, Ok(ResponseData::QueueSummary(q)) if q.manual_len == 1));
        assert!(reply_seq >= 1);

        let ev_frame = tokio::time::timeout(Duration::from_secs(2), async {
            read_frame::<_, ServerFrame>(&mut client_b)
                .await
                .unwrap()
                .unwrap()
        })
        .await
        .unwrap();
        match ev_frame {
            ServerFrame::Event {
                seq,
                event: Event::QueueChanged(q),
            } => {
                assert_eq!(seq, reply_seq);
                assert_eq!(q.manual_len, 1);
            }
            other => panic!("expected QueueChanged event, got {other:?}"),
        }

        // 4. ListDevices marks the local backend device with `is_local = true`.
        let (_, dev_res) = send_cmd(&mut client_a, 2, Command::ListDevices).await;
        match dev_res.unwrap() {
            ResponseData::Devices(devs) => {
                assert!(
                    devs.iter()
                        .any(|d| d.id.as_str() == "local-dev" && d.is_local)
                );
                assert!(
                    devs.iter()
                        .any(|d| d.id.as_str() == "phone-dev" && !d.is_local)
                );
            }
            other => panic!("expected Devices, got {other:?}"),
        }

        // 5. ShutdownDaemon replies Ack cleanly and shuts down the daemon.
        let (_, shut_res) = send_cmd(&mut client_a, 3, Command::ShutdownDaemon).await;
        assert_eq!(shut_res, Ok(ResponseData::Ack));

        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn delta_library_sync_playlist_lock_staging_and_context_resume() {
        let endpoint = temp_endpoint("library");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let pid = PlaylistId::from("pl_focus");

        {
            let mut st = net.state.lock().unwrap();
            st.playlists.push(RemotePlaylistMeta {
                meta: PlaylistWriteMeta {
                    id: pid.clone(),
                    name: "Focus List".to_owned(),
                    owner_name: "owner-1".to_owned(),
                    snapshot_id: "snap-1".to_owned(),
                    public: Some(false),
                    collaborative: false,
                    cover_url: None,
                },
                track_count: 2,
            });
            st.playlist_tracks.insert(
                pid.clone(),
                vec![
                    StoredPlaylistTrack {
                        track: mk_track("t1", "Morning Mist", "art_a", "Artist Alpha"),
                        added_at: None,
                    },
                    StoredPlaylistTrack {
                        track: mk_track("t2", "Evening Glow", "art_b", "Artist Beta"),
                        added_at: None,
                    },
                ],
            );
        }

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let (shutdown_tx, _) = watch::channel(false);
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net.clone(),
            cfg,
            shutdown_tx.clone(),
        ));

        let (mut client, _) = connect_and_hello(&endpoint, "lib-client").await;

        // First sync fetches the changed playlist once.
        let (_, ack) = send_cmd(
            &mut client,
            1,
            Command::TriggerLibrarySync {
                force_full: false,
                force_liked: false,
            },
        )
        .await;
        assert_eq!(ack, Ok(ResponseData::Ack));

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let frame: ServerFrame = read_frame(&mut client).await.unwrap().unwrap();
                if let ServerFrame::Event {
                    event: Event::LibrarySyncProgress(st),
                    ..
                } = frame
                    && st.phase == LibrarySyncPhase::Idle
                    && st.last_completed_ms.is_some()
                {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(net.state.lock().unwrap().fetch_items_calls, 1);

        // Local FTS5 search succeeds immediately with zero extra network calls.
        let (_, hits) = send_cmd(
            &mut client,
            2,
            Command::SearchLibrary {
                query: "morning".to_owned(),
                limit: 10,
            },
        )
        .await;
        match hits.unwrap() {
            ResponseData::Tracks(tracks) => {
                assert_eq!(tracks.len(), 1);
                assert_eq!(tracks[0].uri.as_str(), "spotify:track:t1");
            }
            other => panic!("expected Tracks, got {other:?}"),
        }

        // Second delta sync skips unchanged snapshot_id (0 additional fetch_playlist_items calls).
        send_cmd(
            &mut client,
            3,
            Command::TriggerLibrarySync {
                force_full: false,
                force_liked: false,
            },
        )
        .await
        .1
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let frame: ServerFrame = read_frame(&mut client).await.unwrap().unwrap();
                if let ServerFrame::Event {
                    event: Event::LibrarySyncProgress(st),
                    ..
                } = frame
                    && st.phase == LibrarySyncPhase::Idle
                {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(net.state.lock().unwrap().fetch_items_calls, 1);

        // Lock playlist, open stage, transform, and verify commit is blocked until unlocked.
        send_cmd(
            &mut client,
            4,
            Command::SetPlaylistLocked {
                playlist_id: pid.clone(),
                locked: true,
            },
        )
        .await
        .1
        .unwrap();

        let stage_id = match send_cmd(
            &mut client,
            5,
            Command::StageOpen {
                playlist_id: pid.clone(),
            },
        )
        .await
        .1
        .unwrap()
        {
            ResponseData::Stage(s) => {
                assert!(s.locked);
                s.stage_id
            }
            other => panic!("expected Stage, got {other:?}"),
        };

        send_cmd(
            &mut client,
            6,
            Command::StageTransform {
                stage_id,
                ops: vec![BuilderOp::DropArtist {
                    artist: ArtistRef {
                        id: Some(ArtistId::from("art_b")),
                        name: "Artist Beta".to_owned(),
                    },
                }],
            },
        )
        .await
        .1
        .unwrap();

        let locked_err = send_cmd(&mut client, 7, Command::StageCommit { stage_id })
            .await
            .1
            .unwrap_err();
        assert_eq!(
            locked_err,
            IpcError::PlaylistLocked {
                playlist_id: pid.clone()
            }
        );
        assert_eq!(net.state.lock().unwrap().write_plan_calls, 0);

        // Unlock and commit -> authoritative local store reflects the 1 remaining track.
        send_cmd(
            &mut client,
            8,
            Command::SetPlaylistLocked {
                playlist_id: pid.clone(),
                locked: false,
            },
        )
        .await
        .1
        .unwrap();
        send_cmd(&mut client, 9, Command::StageCommit { stage_id })
            .await
            .1
            .unwrap();
        assert_eq!(net.state.lock().unwrap().write_plan_calls, 1);

        let after_tracks = match send_cmd(
            &mut client,
            10,
            Command::GetPlaylistTracks {
                playlist_id: pid.clone(),
            },
        )
        .await
        .1
        .unwrap()
        {
            ResponseData::Tracks(t) => t,
            other => panic!("expected Tracks, got {other:?}"),
        };
        assert_eq!(after_tracks.len(), 1);
        assert_eq!(after_tracks[0].uri.as_str(), "spotify:track:t1");

        // Save per-context resume prefs and verify PlayContext { resume_saved: true } uses them.
        let ctx_uri = ContextUri::from("spotify:playlist:pl_focus");
        send_cmd(
            &mut client,
            11,
            Command::SetContextPrefs {
                context_uri: ctx_uri.clone(),
                prefs: ContextPlaybackPrefs {
                    shuffle: true,
                    repeat: RepeatMode::Context,
                    last_track_uri: Some(TrackUri::from("spotify:track:t1")),
                    last_position_ms: 34_000,
                    has_saved_queue: false,
                },
            },
        )
        .await
        .1
        .unwrap();

        send_cmd(
            &mut client,
            12,
            Command::PlayContext {
                context_uri: ctx_uri.clone(),
                offset: None,
                position_ms: 0,
                resume_saved: true,
                apply_saved_prefs: true,
            },
        )
        .await
        .1
        .unwrap();

        let calls = net.state.lock().unwrap().play_context_calls.clone();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0],
            (
                ctx_uri,
                Some(smoothie_protocol::Offset::Uri(TrackUri::from(
                    "spotify:track:t1"
                ))),
                34_000
            )
        );

        let _ = shutdown_tx.send(true);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn deferred_backend_attaches_live_and_streams_events_after_cold_start() {
        let endpoint = temp_endpoint("deferred");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let store = Store::open_in_memory().unwrap();
        let supervisor = Supervisor::<MockBackend>::new();
        let net = MockNet::default();
        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let (shutdown_tx, _) = watch::channel(false);

        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            supervisor.clone(),
            net,
            cfg,
            shutdown_tx.clone(),
        ));

        // 1. Before backend attaches, IPC is immediately live and reports soloist_connected = false.
        let (mut client, _) = connect_and_hello(&endpoint, "cold-start").await;

        match send_cmd(&mut client, 1, Command::GetHealthAndTelemetry)
            .await
            .1
            .unwrap()
        {
            ResponseData::Health(h) => {
                assert!(!h.soloist_connected);
                assert!(!h.soloist_registered);
            }
            other => panic!("expected Health, got {other:?}"),
        }

        // 2. Attach real backend dynamically using the shared event sender and emit a playback snapshot.
        let real = MockBackend::with_sender("late-dev", supervisor.event_sender());
        supervisor.attach(real.clone()).await;
        let _ = real
            .event_tx
            .send(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: None,
                item: Some(mk_track("live1", "Live Song", "art_1", "Artist One")),
                position: Some(PositionAnchor {
                    position_ms: 1_500,
                    timestamp_ms: 0,
                    speed: 0.0,
                }),
                volume_pct: 55,
                shuffle: false,
                repeat: RepeatMode::Off,
            }));

        let saw_live = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let frame: ServerFrame = read_frame(&mut client).await.unwrap().unwrap();
                if let ServerFrame::Event {
                    event: Event::PlaybackChanged(pb),
                    ..
                } = frame
                    && pb.is_local_active
                    && pb.item.as_ref().map(|t| t.uri.as_str()) == Some("spotify:track:live1")
                {
                    return true;
                }
            }
        })
        .await
        .unwrap();
        assert!(saw_live);

        // 3. Health now reports the late-attached backend as connected.
        match send_cmd(&mut client, 2, Command::GetHealthAndTelemetry)
            .await
            .1
            .unwrap()
        {
            ResponseData::Health(h) => {
                assert!(h.soloist_connected);
                assert_eq!(
                    h.soloist_device_id.as_ref().map(DeviceId::as_str),
                    Some("late-dev")
                );
            }
            other => panic!("expected Health, got {other:?}"),
        }

        // 4. Queue append + slice works seamlessly alongside live playback.
        for i in 0..3u64 {
            send_cmd(
                &mut client,
                10 + i,
                Command::QueueAppend {
                    uris: vec![TrackUri::from(format!("spotify:track:q{i}"))],
                },
            )
            .await
            .1
            .unwrap();
        }
        match send_cmd(
            &mut client,
            101,
            Command::GetQueueSlice {
                offset: 0,
                limit: 20,
            },
        )
        .await
        .1
        .unwrap()
        {
            ResponseData::QueueSlice(slice) => {
                assert_eq!(slice.total_len, 3);
                assert_eq!(slice.entries[0].layer, QueueLayer::Manual);
            }
            other => panic!("expected QueueSlice, got {other:?}"),
        }

        let _ = shutdown_tx.send(true);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn full_protocol_command_matrix_and_error_paths() {
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();

        // Seed two synthetic playlists and an active remote playback session on phone-dev.
        {
            let mut st = net.state.lock().unwrap();
            st.playlists = vec![
                RemotePlaylistMeta {
                    meta: PlaylistWriteMeta {
                        id: PlaylistId::from("pl_alpha"),
                        name: "Alpha Mix".to_owned(),
                        owner_name: "synthetic_user".to_owned(),
                        snapshot_id: "snap_a1".to_owned(),
                        public: Some(false),
                        collaborative: false,
                        cover_url: None,
                    },
                    track_count: 2,
                },
                RemotePlaylistMeta {
                    meta: PlaylistWriteMeta {
                        id: PlaylistId::from("pl_beta"),
                        name: "Beta Mix".to_owned(),
                        owner_name: "synthetic_user".to_owned(),
                        snapshot_id: "snap_b1".to_owned(),
                        public: Some(false),
                        collaborative: false,
                        cover_url: None,
                    },
                    track_count: 1,
                },
            ];
            st.playlist_tracks.insert(
                PlaylistId::from("pl_alpha"),
                vec![
                    StoredPlaylistTrack {
                        track: mk_track("m1", "First Synthetic", "art_1", "Artist One"),
                        added_at: Some("2026-01-01T00:00:00Z".to_owned()),
                    },
                    StoredPlaylistTrack {
                        track: mk_track("m2", "Second Synthetic", "art_2", "Artist Two"),
                        added_at: Some("2026-01-02T00:00:00Z".to_owned()),
                    },
                ],
            );
            st.playlist_tracks.insert(
                PlaylistId::from("pl_beta"),
                vec![StoredPlaylistTrack {
                    track: mk_track("m3", "Third Synthetic", "art_3", "Artist Three"),
                    added_at: Some("2026-01-03T00:00:00Z".to_owned()),
                }],
            );
            st.remote_playback = Some(RemotePlayback {
                device: Some(DeviceInfo {
                    id: DeviceId::from("phone-dev"),
                    name: "Phone".to_owned(),
                    device_type: "Smartphone".to_owned(),
                    is_active: true,
                    is_local: false,
                    is_restricted: false,
                    volume_pct: Some(65),
                    supports_volume: Some(false),
                }),
                is_playing: true,
                progress_ms: 12_000,
                timestamp_ms: 1_700_000_000_000,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_alpha")),
                item: Some(mk_track("m1", "First Synthetic", "art_1", "Artist One")),
                shuffle: false,
                repeat: RepeatMode::Off,
            });
        }

        let endpoint = temp_endpoint("matrix");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let mut cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        cfg.sync.transfer_cooldown = Duration::from_secs(60);

        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend.clone(),
            net.clone(),
            cfg,
            shutdown_tx.clone(),
        ));

        let (mut client, welcome_seq) = connect_and_hello(&endpoint, "matrix-client").await;
        let mut last_seq = welcome_seq;
        let mut req_id = 1u64;

        macro_rules! call_ok {
            ($cmd:expr) => {{
                let id = req_id;
                req_id += 1;
                let (seq, res) = send_cmd(&mut client, id, $cmd).await;
                assert!(
                    seq >= last_seq,
                    "response seq must be monotonic: {seq} < {last_seq}"
                );
                last_seq = seq;
                res.expect("command should succeed")
            }};
        }

        macro_rules! call_err {
            ($cmd:expr) => {{
                let id = req_id;
                req_id += 1;
                let (seq, res) = send_cmd(&mut client, id, $cmd).await;
                assert!(
                    seq >= last_seq,
                    "error response seq must be monotonic: {seq} < {last_seq}"
                );
                last_seq = seq;
                res.expect_err("command should fail")
            }};
        }

        // 1. Cold-start async remote hydration should transition Detached -> RemoteActive.
        let hydrated = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match send_cmd(&mut client, req_id, Command::GetSnapshot).await.1 {
                    Ok(ResponseData::Snapshot(s))
                        if s.sync_state == smoothie_protocol::SyncState::RemoteActive =>
                    {
                        req_id += 1;
                        return s;
                    }
                    _ => {
                        req_id += 1;
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                }
            }
        })
        .await
        .expect("startup hydration should reach RemoteActive");
        assert_eq!(
            hydrated.playback.active_device_id().map(DeviceId::as_str),
            Some("phone-dev")
        );

        // 2. System, Health, PlaybackSettings, Auth error path, and ListDevices is_local tagging.
        assert!(matches!(
            call_ok!(Command::GetHealthAndTelemetry),
            ResponseData::Health(h) if h.oauth_authenticated && h.soloist_connected
        ));
        assert_eq!(
            call_ok!(Command::GetPlaybackSettings),
            ResponseData::PlaybackSettings(smoothie_protocol::PlaybackSettings::default())
        );
        let custom_settings = smoothie_protocol::PlaybackSettings {
            quality: smoothie_protocol::AudioQuality::VeryHigh,
            normalize: false,
            audio_device: Some("alsa_output.default".to_owned()),
            initial_volume: 65,
            cache_size_mb: 1024,
        };
        assert_eq!(
            call_ok!(Command::SetPlaybackSettings {
                settings: custom_settings.clone()
            }),
            ResponseData::PlaybackSettings(custom_settings.clone())
        );
        assert_eq!(
            call_ok!(Command::GetPlaybackSettings),
            ResponseData::PlaybackSettings(custom_settings)
        );
        #[cfg(feature = "extras-profile")]
        {
            let before_reqs = net.req_count.load(Ordering::Relaxed);
            let fetched = call_ok!(Command::GetUserProfile {
                force_refresh: false,
            });
            assert!(matches!(
                fetched,
                ResponseData::UserProfile(Some(ref p)) if p.id == "synthetic_user_1"
            ));
            let after_first = net.req_count.load(Ordering::Relaxed);
            assert_eq!(after_first, before_reqs + 1);

            // Second call with force_refresh=false must hit cache with 0 extra HTTP requests.
            let cached = call_ok!(Command::GetUserProfile {
                force_refresh: false,
            });
            assert_eq!(cached, fetched);
            assert_eq!(net.req_count.load(Ordering::Relaxed), after_first);

            // force_refresh=true must trigger a live GET /me.
            let refreshed = call_ok!(Command::GetUserProfile {
                force_refresh: true,
            });
            assert_eq!(refreshed, fetched);
            assert_eq!(net.req_count.load(Ordering::Relaxed), after_first + 1);
        }
        assert!(matches!(
            call_err!(Command::StartOAuthLogin {
                client_id: None,
                redirect_uri: None,
            }),
            IpcError::InvalidArgument { .. }
        ));
        assert!(matches!(
            call_ok!(Command::StartOAuthLogin {
                client_id: Some("synthetic-client-id".to_owned()),
                redirect_uri: None,
            }),
            ResponseData::OAuthUrl { .. }
        ));
        match call_ok!(Command::ListDevices) {
            ResponseData::Devices(devs) => {
                assert_eq!(devs.len(), 2);
                assert!(
                    devs.iter()
                        .any(|d| d.id.as_str() == "local-dev" && d.is_local)
                );
                assert!(
                    devs.iter()
                        .any(|d| d.id.as_str() == "phone-dev" && !d.is_local)
                );
            }
            other => panic!("expected Devices, got {other:?}"),
        }

        // 3. ReconcileNow returns Ack, and remote volume 403 surfaces cleanly.
        assert_eq!(call_ok!(Command::ReconcileNow), ResponseData::Ack);
        net.state.lock().unwrap().volume_disallowed = true;
        assert!(matches!(
            call_err!(Command::SetVolume { pct: 40 }),
            IpcError::BackendUnavailable { .. }
        ));
        net.state.lock().unwrap().volume_disallowed = false;

        // 4. Remote transport commands.
        assert_eq!(
            call_ok!(Command::PlayTracks {
                uris: vec![
                    TrackUri::from("spotify:track:m1"),
                    TrackUri::from("spotify:track:m2"),
                ],
                offset: 0,
                position_ms: 0,
            }),
            ResponseData::Ack
        );
        assert_eq!(call_ok!(Command::Pause), ResponseData::Ack);
        assert_eq!(call_ok!(Command::Resume), ResponseData::Ack);
        assert_eq!(call_ok!(Command::TogglePlay), ResponseData::Ack);
        assert_eq!(call_ok!(Command::Next), ResponseData::Ack);
        assert_eq!(call_ok!(Command::Prev), ResponseData::Ack);
        assert_eq!(
            call_ok!(Command::Seek { position_ms: 5_000 }),
            ResponseData::Ack
        );
        assert_eq!(call_ok!(Command::SetVolume { pct: 55 }), ResponseData::Ack);
        assert_eq!(
            call_ok!(Command::SetShuffle { enabled: true }),
            ResponseData::Ack
        );
        assert_eq!(
            call_ok!(Command::SetRepeat {
                mode: RepeatMode::Context
            }),
            ResponseData::Ack
        );

        // 5. ClaimLocal -> LocalActive (gated on backend DeviceChanged), then Queue full command set.
        assert_eq!(call_ok!(Command::ClaimLocal), ResponseData::Ack);
        let _ = backend
            .event_tx
            .send(BackendEvent::DeviceChanged { is_active: true });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let id = req_id;
                req_id += 1;
                if let Ok(ResponseData::Snapshot(s)) =
                    send_cmd(&mut client, id, Command::GetSnapshot).await.1
                    && s.sync_state == smoothie_protocol::SyncState::LocalActive
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("ClaimLocal should settle to LocalActive");
        assert!(matches!(
            call_ok!(Command::QueueAppend {
                uris: vec![TrackUri::from("spotify:track:m2")]
            }),
            ResponseData::QueueSummary(s) if s.manual_len == 1
        ));
        assert!(matches!(
            call_ok!(Command::QueueInsertNext {
                uris: vec![TrackUri::from("spotify:track:m3")]
            }),
            ResponseData::QueueSummary(s) if s.manual_len == 2
        ));
        assert!(matches!(
            call_ok!(Command::QueueMove { from: 0, to: 1 }),
            ResponseData::QueueSummary(_)
        ));
        assert!(matches!(
            call_ok!(Command::QueueTransform {
                ops: vec![BuilderOp::Reverse]
            }),
            ResponseData::QueueSummary(_)
        ));
        assert!(matches!(
            call_ok!(Command::QueueSetLoopManual { enabled: true }),
            ResponseData::QueueSummary(s) if s.loop_manual_only
        ));
        assert!(matches!(
            call_ok!(Command::QueueUndo),
            ResponseData::QueueSummary(_)
        ));
        assert!(matches!(
            call_ok!(Command::QueueRedo),
            ResponseData::QueueSummary(_)
        ));
        assert!(matches!(
            call_ok!(Command::QueueRemove { indices: vec![0] }),
            ResponseData::QueueSummary(_)
        ));
        assert!(matches!(
            call_ok!(Command::GetQueueSlice {
                offset: 0,
                limit: 10
            }),
            ResponseData::QueueSlice(_)
        ));
        assert!(matches!(
            call_ok!(Command::QueueClearExternal),
            ResponseData::QueueSummary(_)
        ));
        assert!(matches!(
            call_ok!(Command::QueueSaveAsPlaylist {
                name: "Saved Synthetic".to_owned(),
                public: false,
            }),
            ResponseData::PlaylistCreated(_)
        ));

        // 6. Transfer cooldown guard: immediate TransferTo after ClaimLocal returns TransferInFlight.
        assert!(matches!(
            call_err!(Command::TransferTo {
                device_id: DeviceId::from("phone-dev"),
                handoff_queue: true,
            }),
            IpcError::TransferInFlight
        ));

        // 7. Session snapshots list & NotFound resume path.
        assert!(matches!(
            call_ok!(Command::ListSessionSnapshots),
            ResponseData::SessionSnapshots(_)
        ));
        assert!(matches!(
            call_err!(Command::ResumeSessionSnapshot {
                id: smoothie_protocol::SnapshotId(999_999)
            }),
            IpcError::NotFound { .. }
        ));

        // 8. Library sync, playlists, tracks, search, context prefs, and full staging lifecycle.
        assert_eq!(
            call_ok!(Command::TriggerLibrarySync {
                force_full: false,
                force_liked: false,
            }),
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let id = req_id;
                req_id += 1;
                if let Ok(ResponseData::Playlists(pls)) =
                    send_cmd(&mut client, id, Command::ListPlaylists).await.1
                    && pls.len() >= 2
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("library sync should populate playlists");

        assert!(matches!(
            call_ok!(Command::GetPlaylistTracks {
                playlist_id: PlaylistId::from("pl_alpha")
            }),
            ResponseData::Tracks(ts) if ts.len() == 2
        ));
        assert!(matches!(
            call_ok!(Command::SearchLibrary {
                query: "Synthetic".to_owned(),
                limit: 10
            }),
            ResponseData::Tracks(ts) if !ts.is_empty()
        ));

        let ctx_uri = ContextUri::from("spotify:playlist:pl_alpha");
        let prefs = ContextPlaybackPrefs {
            shuffle: true,
            repeat: RepeatMode::Track,
            last_track_uri: None,
            last_position_ms: 0,
            has_saved_queue: false,
        };
        assert_eq!(
            call_ok!(Command::SetContextPrefs {
                context_uri: ctx_uri.clone(),
                prefs: prefs.clone(),
            }),
            ResponseData::Ack
        );
        assert!(matches!(
            call_ok!(Command::GetContextPrefs {
                context_uri: ctx_uri.clone()
            }),
            ResponseData::ContextPrefs(Some(p)) if p.shuffle && p.repeat == RepeatMode::Track
        ));
        assert_eq!(
            call_ok!(Command::PlayContext {
                context_uri: ctx_uri,
                offset: Some(smoothie_protocol::Offset::Position(0)),
                position_ms: 0,
                resume_saved: false,
                apply_saved_prefs: true,
            }),
            ResponseData::Ack
        );

        // Staging: lock enforcement, transform, set op, undo/redo, preview, commit, discard.
        assert_eq!(
            call_ok!(Command::SetPlaylistLocked {
                playlist_id: PlaylistId::from("pl_alpha"),
                locked: true,
            }),
            ResponseData::Ack
        );
        let stage_id = match call_ok!(Command::StageOpen {
            playlist_id: PlaylistId::from("pl_alpha")
        }) {
            ResponseData::Stage(s) => s.stage_id,
            other => panic!("expected Stage, got {other:?}"),
        };
        assert!(matches!(
            call_ok!(Command::StageGetTracks {
                stage_id,
                offset: 0,
                limit: 10
            }),
            ResponseData::Tracks(ts) if ts.len() == 2
        ));
        assert!(matches!(
            call_ok!(Command::StageTransform {
                stage_id,
                ops: vec![BuilderOp::Reverse]
            }),
            ResponseData::Stage(_)
        ));
        assert!(matches!(
            call_ok!(Command::StageSetOp {
                stage_id,
                op: smoothie_protocol::PlaylistSetOp::Merge,
                other_playlist_id: PlaylistId::from("pl_beta"),
            }),
            ResponseData::Stage(s) if s.track_count == 3
        ));
        assert!(matches!(
            call_ok!(Command::StageUndo { stage_id }),
            ResponseData::Stage(s) if s.track_count == 2
        ));
        assert!(matches!(
            call_ok!(Command::StageRedo { stage_id }),
            ResponseData::Stage(s) if s.track_count == 3
        ));
        assert!(matches!(
            call_ok!(Command::StagePreviewDiff { stage_id }),
            ResponseData::StageDiff(_)
        ));
        assert!(matches!(
            call_err!(Command::StageCommit { stage_id }),
            IpcError::PlaylistLocked { .. }
        ));
        assert_eq!(
            call_ok!(Command::SetPlaylistLocked {
                playlist_id: PlaylistId::from("pl_alpha"),
                locked: false,
            }),
            ResponseData::Ack
        );
        assert_eq!(
            call_ok!(Command::StageCommit { stage_id }),
            ResponseData::Ack
        );

        let discard_id = match call_ok!(Command::StageOpen {
            playlist_id: PlaylistId::from("pl_beta")
        }) {
            ResponseData::Stage(s) => s.stage_id,
            other => panic!("expected Stage, got {other:?}"),
        };
        assert_eq!(
            call_ok!(Command::StageDiscard {
                stage_id: discard_id
            }),
            ResponseData::Ack
        );

        // 9. Graceful shutdown via IPC.
        assert_eq!(call_ok!(Command::ShutdownDaemon), ResponseData::Ack);
        assert!(last_seq > 0 && req_id > 1);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn real_daemon_client_split_handles_concurrent_rpcs_events_and_shutdown() {
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let endpoint = temp_endpoint("split-e2e");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net,
            cfg,
            shutdown_tx,
        ));

        let opts = smoothie_protocol::ConnectOptions::new(endpoint.clone(), true, false, "split-a");
        let (handle_a, mut events_a) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
            .await
            .unwrap()
            .split();

        let opts_b =
            smoothie_protocol::ConnectOptions::new(endpoint.clone(), true, false, "split-b");
        let (handle_b, mut events_b) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts_b)
            .await
            .unwrap()
            .split();

        // Fire concurrent RPCs from cloned handles on client A while client B listens for events.
        let h1 = handle_a.clone();
        let h2 = handle_a.clone();
        let h3 = handle_a.clone();
        let (r1, r2, r3) = tokio::join!(
            h1.request(Command::ListDevices),
            h2.request(Command::QueueAppend {
                uris: vec![
                    TrackUri::from("spotify:track:s1"),
                    TrackUri::from("spotify:track:s2"),
                ],
            }),
            h3.request(Command::GetHealthAndTelemetry),
        );
        assert!(matches!(r1.unwrap().1, ResponseData::Devices(_)));
        assert!(matches!(r2.unwrap().1, ResponseData::QueueSummary(s) if s.manual_len == 2));
        assert!(matches!(r3.unwrap().1, ResponseData::Health(_)));

        // Both clients' EventStreams must observe the QueueChanged broadcast.
        let saw_a = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = events_a.next().await {
                if matches!(ev, Event::QueueChanged(s) if s.manual_len == 2) {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap();
        let saw_b = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = events_b.next().await {
                if matches!(ev, Event::QueueChanged(s) if s.manual_len == 2) {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap();
        assert!(saw_a && saw_b);

        // ShutdownDaemon closes both EventStreams cleanly and subsequent RPCs return Err.
        let (_, ack) = handle_a.request(Command::ShutdownDaemon).await.unwrap();
        assert_eq!(ack, ResponseData::Ack);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();

        let eof_b = tokio::time::timeout(Duration::from_secs(2), async {
            while events_b.next().await.is_some() {}
        })
        .await;
        assert!(
            eof_b.is_ok(),
            "EventStream should reach clean EOF on shutdown"
        );
        assert!(handle_b.request(Command::GetSnapshot).await.is_err());

        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn protocol_misuse_and_mid_flight_disconnects_do_not_disrupt_siblings() {
        use tokio::io::AsyncWriteExt;

        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let endpoint = temp_endpoint("misuse");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net,
            cfg,
            shutdown_tx,
        ));

        // Healthy sibling client stays attached throughout all misuse cases.
        let opts = smoothie_protocol::ConnectOptions::new(
            endpoint.clone(),
            true,
            false,
            "healthy-sibling",
        );
        let (healthy, mut healthy_events) =
            smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
                .await
                .unwrap()
                .split();

        // 1. Sending Request before Hello returns structured InvalidArgument and closes cleanly.
        {
            let mut bad = IpcStream::connect(&endpoint).await.unwrap();
            write_frame(
                &mut bad,
                &ClientFrame::Request {
                    id: 7,
                    cmd: Command::GetSnapshot,
                },
            )
            .await
            .unwrap();
            let reply: ServerFrame = read_frame(&mut bad).await.unwrap().unwrap();
            assert!(matches!(
                reply,
                ServerFrame::Response {
                    id: 7,
                    result: Err(IpcError::InvalidArgument { .. }),
                    ..
                }
            ));
        }

        // 2. Duplicate Hello after handshake returns InvalidArgument, and session remains usable.
        {
            let (mut dup, _) = connect_and_hello(&endpoint, "dup-hello").await;
            write_frame(
                &mut dup,
                &ClientFrame::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    client_name: "dup-hello".to_owned(),
                },
            )
            .await
            .unwrap();
            let reply: ServerFrame = read_frame(&mut dup).await.unwrap().unwrap();
            assert!(matches!(
                reply,
                ServerFrame::Response {
                    id: 0,
                    result: Err(IpcError::InvalidArgument { .. }),
                    ..
                }
            ));
            let (_, ok) = send_cmd(&mut dup, 1, Command::GetSnapshot).await;
            assert!(matches!(ok, Ok(ResponseData::Snapshot(_))));
        }

        // 3. Truncated mid-frame write followed by abrupt disconnect must not disrupt daemon.
        {
            let mut broken = IpcStream::connect(&endpoint).await.unwrap();
            broken.write_all(&100u32.to_be_bytes()).await.unwrap();
            broken.write_all(&[1, 2, 3]).await.unwrap();
            drop(broken);
        }

        // Healthy sibling can still issue mutations and receive broadcasts cleanly.
        let (_, res) = healthy
            .request(Command::QueueAppend {
                uris: vec![TrackUri::from("spotify:track:survive1")],
            })
            .await
            .unwrap();
        assert!(matches!(res, ResponseData::QueueSummary(s) if s.manual_len == 1));

        let saw_event = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = healthy_events.next().await {
                if matches!(ev, Event::QueueChanged(s) if s.manual_len == 1) {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap();
        assert!(saw_event);

        assert_eq!(
            healthy.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn multi_client_concurrent_mutations_converge_to_identical_snapshot() {
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let endpoint = temp_endpoint("converge");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net,
            cfg,
            shutdown_tx,
        ));

        let opts_a =
            smoothie_protocol::ConnectOptions::new(endpoint.clone(), true, false, "conv-a");
        let (client_a, mut events_a) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts_a)
            .await
            .unwrap()
            .split();

        let opts_b =
            smoothie_protocol::ConnectOptions::new(endpoint.clone(), true, false, "conv-b");
        let (client_b, mut events_b) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts_b)
            .await
            .unwrap()
            .split();

        // Concurrently mutate queue and playback options from both clients.
        let (ra1, rb1, ra2, rb2, ra3, rb3) = tokio::join!(
            client_a.request(Command::QueueAppend {
                uris: vec![
                    TrackUri::from("spotify:track:c1"),
                    TrackUri::from("spotify:track:c2"),
                ],
            }),
            client_b.request(Command::QueueInsertNext {
                uris: vec![TrackUri::from("spotify:track:c3")],
            }),
            client_a.request(Command::SetVolume { pct: 70 }),
            client_b.request(Command::SetRepeat {
                mode: RepeatMode::Context,
            }),
            client_a.request(Command::QueueSetLoopManual { enabled: true }),
            client_b.request(Command::QueueAppend {
                uris: vec![TrackUri::from("spotify:track:c4")],
            }),
        );
        for res in [ra1, rb1, ra2, rb2, ra3, rb3] {
            assert!(res.is_ok(), "concurrent mutation failed: {res:?}");
        }

        // Both clients must observe the exact same converged snapshot and queue slice.
        let (seq_a, snap_a) = client_a.request(Command::GetSnapshot).await.unwrap();
        let (seq_b, snap_b) = client_b.request(Command::GetSnapshot).await.unwrap();
        assert_eq!(seq_a, seq_b);
        assert_eq!(snap_a, snap_b);
        match &snap_a {
            ResponseData::Snapshot(s) => {
                assert_eq!(s.queue.manual_len, 4);
                assert!(s.queue.loop_manual_only);
                assert_eq!(s.playback.volume_pct, 70);
                assert_eq!(s.playback.repeat, RepeatMode::Context);
            }
            other => panic!("expected Snapshot, got {other:?}"),
        }

        let (_, slice_a) = client_a
            .request(Command::GetQueueSlice {
                offset: 0,
                limit: 10,
            })
            .await
            .unwrap();
        let (_, slice_b) = client_b
            .request(Command::GetQueueSlice {
                offset: 0,
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(slice_a, slice_b);

        // Both EventStreams must eventually observe the final manual_len == 4 QueueChanged event.
        for stream in [&mut events_a, &mut events_b] {
            let saw_final = tokio::time::timeout(Duration::from_secs(2), async {
                while let Some((_seq, ev)) = stream.next().await {
                    if matches!(ev, Event::QueueChanged(s) if s.manual_len == 4 && s.loop_manual_only)
                    {
                        return true;
                    }
                }
                false
            })
            .await
            .unwrap();
            assert!(saw_final);
        }

        assert_eq!(
            client_a.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn queue_save_with_loop_manual_saves_each_track_once() {
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let endpoint = temp_endpoint("save-loop");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net,
            cfg,
            shutdown_tx,
        ));

        let (mut client, _) = connect_and_hello(&endpoint, "loop-save-client").await;

        send_cmd(
            &mut client,
            1,
            Command::QueueAppend {
                uris: vec![
                    TrackUri::from("spotify:track:s1"),
                    TrackUri::from("spotify:track:s2"),
                    TrackUri::from("spotify:track:s3"),
                ],
            },
        )
        .await
        .1
        .unwrap();
        send_cmd(
            &mut client,
            2,
            Command::QueueSetLoopManual { enabled: true },
        )
        .await
        .1
        .unwrap();

        let created = match send_cmd(
            &mut client,
            3,
            Command::QueueSaveAsPlaylist {
                name: "Loop Snapshot".to_owned(),
                public: false,
            },
        )
        .await
        .1
        .unwrap()
        {
            ResponseData::PlaylistCreated(summary) => summary,
            other => panic!("expected PlaylistCreated, got {other:?}"),
        };

        let (_, shut_res) = send_cmd(&mut client, 4, Command::ShutdownDaemon).await;
        assert_eq!(shut_res, Ok(ResponseData::Ack));
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);

        assert_eq!(
            created.track_count, 3,
            "saving a manual-looped 3-track queue must save each track once, not repeat up to 80"
        );
    }

    #[tokio::test]
    async fn queue_clear_external_suppresses_transients_and_avoids_dirty_flush_on_failure() {
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        backend.state.lock().unwrap().emit_volume_events = true;
        let net = MockNet::with_backend_tx(backend.event_tx.clone());
        let endpoint = temp_endpoint("clear-ext");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let mut cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        cfg.sync.confirm_timeout = Duration::from_secs(2);

        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend.clone(),
            net.clone(),
            cfg,
            shutdown_tx,
        ));

        let opts =
            smoothie_protocol::ConnectOptions::new(endpoint.clone(), true, false, "clear-ext");
        let (client, mut events) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
            .await
            .unwrap()
            .split();

        let cur = mk_track("cur", "Current Track", "art_1", "Artist One");
        let ext1 = mk_track("ext1", "External One", "art_2", "Artist Two");
        let ext2 = mk_track("ext2", "External Two", "art_3", "Artist Three");
        let ctx1 = mk_track("ctx1", "Context One", "art_4", "Artist Four");

        // Synchronize initial LocalActive playback and external queue before testing.
        let _ = backend
            .event_tx
            .send(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: None,
                item: Some(cur.clone()),
                position: Some(PositionAnchor {
                    position_ms: 15_000,
                    timestamp_ms: 0,
                    speed: 0.0,
                }),
                volume_pct: 65,
                shuffle: false,
                repeat: RepeatMode::Off,
            }));
        let _ = backend
            .event_tx
            .send(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![
                    BackendQueueItem {
                        uid: "u1".to_owned(),
                        source: BackendQueueSource::ExternalQueue,
                        track: ext1.clone(),
                    },
                    BackendQueueItem {
                        uid: "u2".to_owned(),
                        source: BackendQueueSource::Context,
                        track: ctx1.clone(),
                    },
                ],
            }));
        let _ = backend
            .event_tx
            .send(BackendEvent::PositionSync(PositionAnchor {
                position_ms: 1_000,
                timestamp_ms: 1,
                speed: 0.0,
            }));
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = events.next().await {
                if matches!(ev, Event::PositionCorrected(a) if a.position_ms == 1_000) {
                    break;
                }
            }
        })
        .await
        .expect("initial setup sentinel should arrive");

        // (a) Success path: emitted VolumeChanged(0), TrackChanged(ext1), and VolumeChanged(65)
        //     must not surface as transient PlaybackChanged frames on the client EventStream.
        {
            let mut st = backend.state.lock().unwrap();
            st.queue_snapshot = BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![BackendQueueItem {
                    uid: "u1".to_owned(),
                    source: BackendQueueSource::ExternalQueue,
                    track: ext1.clone(),
                }],
            };
            st.skip_tracks = vec![ext1.clone()];
        }

        let (_, clear_res) = client
            .request(Command::QueueClearExternal)
            .await
            .expect("QueueClearExternal should succeed");
        assert!(matches!(clear_res, ResponseData::QueueSummary(s) if s.external_len == 0));

        // FIFO sentinel guarantees all backend events emitted during QueueClearExternal have been
        // processed by the server loop before we inspect collected client events.
        let _ = backend
            .event_tx
            .send(BackendEvent::PositionSync(PositionAnchor {
                position_ms: 42_000,
                timestamp_ms: 2,
                speed: 0.0,
            }));
        let mut transient_zero_vol = 0usize;
        let mut transient_ext_track = 0usize;
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = events.next().await {
                match ev {
                    Event::PositionCorrected(a) if a.position_ms == 42_000 => break,
                    Event::PlaybackChanged(pb) => {
                        if pb.volume_pct == 0 {
                            transient_zero_vol += 1;
                        }
                        if pb.item.as_ref().map(|t| t.uri.as_str()) == Some("spotify:track:ext1") {
                            transient_ext_track += 1;
                        }
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("post-clear sentinel should arrive");

        // (b) Failure path: when play_uris fails while queue.is_dirty() == true, subsequent
        //     backend event processing must not trigger an unintended extra dirty-queue flush.
        let _ = backend
            .event_tx
            .send(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![
                    BackendQueueItem {
                        uid: "u3".to_owned(),
                        source: BackendQueueSource::ExternalQueue,
                        track: ext2.clone(),
                    },
                    BackendQueueItem {
                        uid: "u4".to_owned(),
                        source: BackendQueueSource::Context,
                        track: ctx1,
                    },
                ],
            }));
        let _ = backend
            .event_tx
            .send(BackendEvent::PositionSync(PositionAnchor {
                position_ms: 2_000,
                timestamp_ms: 3,
                speed: 0.0,
            }));
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = events.next().await {
                if matches!(ev, Event::PositionCorrected(a) if a.position_ms == 2_000) {
                    break;
                }
            }
        })
        .await
        .expect("second setup sentinel should arrive");

        let (_, append_res) = client
            .request(Command::QueueAppend {
                uris: vec![TrackUri::from("spotify:track:man1")],
            })
            .await
            .unwrap();
        assert!(
            matches!(append_res, ResponseData::QueueSummary(s) if s.dirty && s.external_len == 1)
        );

        {
            let mut st = backend.state.lock().unwrap();
            st.queue_snapshot = BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![BackendQueueItem {
                    uid: "u3".to_owned(),
                    source: BackendQueueSource::ExternalQueue,
                    track: ext2.clone(),
                }],
            };
            st.skip_tracks = vec![ext2];
        }
        net.state.lock().unwrap().fail_next_play_uris = true;

        let attempts_before = net.state.lock().unwrap().play_uris_attempts;
        let failed = client.request(Command::QueueClearExternal).await;
        assert!(failed.is_err(), "expected QueueClearExternal to fail");

        let _ = backend
            .event_tx
            .send(BackendEvent::PositionSync(PositionAnchor {
                position_ms: 43_000,
                timestamp_ms: 4,
                speed: 0.0,
            }));
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = events.next().await {
                if matches!(ev, Event::PositionCorrected(a) if a.position_ms == 43_000) {
                    break;
                }
            }
        })
        .await
        .expect("post-failure sentinel should arrive");
        let attempts_after_events = net.state.lock().unwrap().play_uris_attempts;
        // One play_uris call is the failed restore inside QueueClearExternal itself; any
        // additional call is an unintended dirty-queue flush triggered by stale TrackChanged.
        let expected_attempts = attempts_before + 1;
        assert!(attempts_after_events >= expected_attempts);
        let extra_flushes = attempts_after_events - expected_attempts;

        assert_eq!(
            client.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);

        assert!(
            transient_zero_vol == 0 && transient_ext_track == 0 && extra_flushes == 0,
            "QueueClearExternal leaked transients or flushed dirty queue on failure: transient_zero_vol={transient_zero_vol}, transient_ext_track={transient_ext_track}, extra_flushes={extra_flushes}"
        );
    }

    #[tokio::test]
    async fn noop_shuffle_repeat_and_matching_prefs_skip_redundant_commands() {
        let mut store = Store::open_in_memory().unwrap();
        let snap_id = store
            .save_session_snapshot(&NewSessionSnapshot {
                label: "Saved Session".to_owned(),
                device_name: Some("Smoothie".to_owned()),
                context_uri: Some(ContextUri::from("spotify:playlist:pl_snap")),
                track: mk_track("snap1", "Snap Track", "art_1", "Artist One"),
                position_ms: 15_000,
                queue: Vec::new(),
                shuffle: true,
                repeat: RepeatMode::Context,
                loop_manual_only: false,
                saved_at_ms: 1_700_000_000_000,
            })
            .unwrap();

        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let endpoint = temp_endpoint("noop-prefs");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend.clone(),
            net.clone(),
            cfg,
            shutdown_tx,
        ));

        let (mut client, _) = connect_and_hello(&endpoint, "noop-prefs-client").await;

        let _ = backend
            .event_tx
            .send(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: Some(ContextUri::from("spotify:playlist:pl_snap")),
                item: Some(mk_track("snap1", "Snap Track", "art_1", "Artist One")),
                position: None,
                volume_pct: 50,
                shuffle: true,
                repeat: RepeatMode::Context,
            }));
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut req_id = 1u64;
            loop {
                if let Ok(ResponseData::Snapshot(s)) =
                    send_cmd(&mut client, req_id, Command::GetSnapshot).await.1
                    && s.sync_state == smoothie_protocol::SyncState::LocalActive
                    && s.playback.shuffle
                    && s.playback.repeat == RepeatMode::Context
                {
                    break;
                }
                req_id += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("daemon should settle into LocalActive with shuffle=true and repeat=Context");

        send_cmd(
            &mut client,
            100,
            Command::ResumeSessionSnapshot { id: snap_id },
        )
        .await
        .1
        .unwrap();
        send_cmd(&mut client, 101, Command::SetShuffle { enabled: true })
            .await
            .1
            .unwrap();
        send_cmd(
            &mut client,
            102,
            Command::SetRepeat {
                mode: RepeatMode::Context,
            },
        )
        .await
        .1
        .unwrap();

        let (backend_shuffles, backend_repeats) = {
            let st = backend.state.lock().unwrap();
            (st.shuffles.len(), st.repeats.len())
        };
        let (net_shuffles, net_repeats) = {
            let st = net.state.lock().unwrap();
            (st.shuffles.len(), st.repeats.len())
        };

        let (_, shut_res) = send_cmd(&mut client, 103, Command::ShutdownDaemon).await;
        assert_eq!(shut_res, Ok(ResponseData::Ack));
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);

        assert!(
            backend_shuffles == 0 && backend_repeats == 0 && net_shuffles == 0 && net_repeats == 0,
            "ResumeSessionSnapshot and no-op option commands forwarded redundant calls: backend=({backend_shuffles}, {backend_repeats}), net=({net_shuffles}, {net_repeats})"
        );
    }

    #[tokio::test]
    async fn delta_library_sync_skips_fresh_liked_tracks_and_refetches_on_force_or_mutation() {
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        net.state.lock().unwrap().liked = vec![StoredPlaylistTrack {
            track: mk_track("liked1", "Liked One", "art_l1", "Artist L1"),
            added_at: Some("2026-01-01T00:00:00Z".to_owned()),
        }];

        let endpoint = temp_endpoint("liked-ttl");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net.clone(),
            cfg,
            shutdown_tx,
        ));

        let opts =
            smoothie_protocol::ConnectOptions::new(endpoint.clone(), true, false, "liked-ttl");
        let (client, mut events) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
            .await
            .unwrap()
            .split();

        async fn wait_for_sync_idle(events: &mut smoothie_protocol::EventStream) {
            tokio::time::timeout(Duration::from_secs(2), async {
                let mut saw_running = false;
                while let Some((_seq, ev)) = events.next().await {
                    if let Event::LibrarySyncProgress(st) = ev {
                        if st.phase == LibrarySyncPhase::Running {
                            saw_running = true;
                        } else if saw_running && st.phase == LibrarySyncPhase::Idle {
                            return;
                        }
                    }
                }
                panic!("event stream closed before library sync reached Idle");
            })
            .await
            .expect("library sync should reach Idle");
        }

        // 1. First sync fetches Liked Songs once.
        assert_eq!(
            client
                .request(Command::TriggerLibrarySync {
                    force_full: false,
                    force_liked: false,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );
        wait_for_sync_idle(&mut events).await;
        assert_eq!(net.state.lock().unwrap().fetch_liked_calls, 1);

        // 2. Immediate non-forced delta sync makes 0 Liked Songs fetches within the TTL window.
        assert_eq!(
            client
                .request(Command::TriggerLibrarySync {
                    force_full: false,
                    force_liked: false,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );
        wait_for_sync_idle(&mut events).await;
        assert_eq!(net.state.lock().unwrap().fetch_liked_calls, 1);

        // 3. force_liked: true bypasses the TTL and refetches Liked Songs without refetching
        // unchanged playlists.
        let items_before_force_liked = net.state.lock().unwrap().fetch_items_calls;
        assert_eq!(
            client
                .request(Command::TriggerLibrarySync {
                    force_full: false,
                    force_liked: true,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );
        wait_for_sync_idle(&mut events).await;
        assert_eq!(net.state.lock().unwrap().fetch_liked_calls, 2);
        assert_eq!(
            net.state.lock().unwrap().fetch_items_calls,
            items_before_force_liked
        );

        // 4. force_full: true bypasses the TTL and refetches Liked Songs.
        assert_eq!(
            client
                .request(Command::TriggerLibrarySync {
                    force_full: true,
                    force_liked: false,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );
        wait_for_sync_idle(&mut events).await;
        assert_eq!(net.state.lock().unwrap().fetch_liked_calls, 3);

        // 5. SaveToLibrary and RemoveFromLibrary invalidate the TTL for the next delta sync.
        #[cfg(feature = "extras-history")]
        {
            assert_eq!(
                client
                    .request(Command::SaveToLibrary {
                        uris: vec!["spotify:track:liked2".to_owned()],
                    })
                    .await
                    .unwrap()
                    .1,
                ResponseData::Ack
            );
            assert_eq!(
                client
                    .request(Command::TriggerLibrarySync {
                        force_full: false,
                        force_liked: false,
                    })
                    .await
                    .unwrap()
                    .1,
                ResponseData::Ack
            );
            wait_for_sync_idle(&mut events).await;
            assert_eq!(net.state.lock().unwrap().fetch_liked_calls, 4);

            assert_eq!(
                client
                    .request(Command::RemoveFromLibrary {
                        uris: vec!["spotify:track:liked2".to_owned()],
                    })
                    .await
                    .unwrap()
                    .1,
                ResponseData::Ack
            );
            assert_eq!(
                client
                    .request(Command::TriggerLibrarySync {
                        force_full: false,
                        force_liked: false,
                    })
                    .await
                    .unwrap()
                    .1,
                ResponseData::Ack
            );
            wait_for_sync_idle(&mut events).await;
            assert_eq!(net.state.lock().unwrap().fetch_liked_calls, 5);
        }

        assert_eq!(
            client.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn queue_clear_external_forwards_device_change_and_resyncs_on_failure() {
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        backend.state.lock().unwrap().emit_volume_events = true;
        let net = MockNet::with_backend_tx(backend.event_tx.clone());
        let endpoint = temp_endpoint("clear-ext-lifecycle");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let mut cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        cfg.sync.confirm_timeout = Duration::from_secs(2);

        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend.clone(),
            net.clone(),
            cfg,
            shutdown_tx,
        ));

        let opts = smoothie_protocol::ConnectOptions::new(
            endpoint.clone(),
            true,
            false,
            "clear-ext-lifecycle",
        );
        let (client, mut events) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
            .await
            .unwrap()
            .split();

        let cur = mk_track("cur", "Current Track", "art_1", "Artist One");
        let ext1 = mk_track("ext1", "External One", "art_2", "Artist Two");
        let ext2 = mk_track("ext2", "External Two", "art_3", "Artist Three");

        // Enter LocalActive with 1 external queue item.
        let _ = backend
            .event_tx
            .send(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: None,
                item: Some(cur.clone()),
                position: Some(PositionAnchor {
                    position_ms: 10_000,
                    timestamp_ms: 0,
                    speed: 0.0,
                }),
                volume_pct: 60,
                shuffle: false,
                repeat: RepeatMode::Off,
            }));
        let _ = backend
            .event_tx
            .send(BackendEvent::PositionSync(PositionAnchor {
                position_ms: 10_000,
                timestamp_ms: 1,
                speed: 0.0,
            }));
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = events.next().await {
                if matches!(ev, Event::PositionCorrected(a) if a.position_ms == 10_000) {
                    break;
                }
            }
        })
        .await
        .expect("initial sentinel should arrive");

        // (a) Failed QueueClearExternal triggers request_state() to resync playback state.
        {
            let mut st = backend.state.lock().unwrap();
            st.queue_snapshot = BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![BackendQueueItem {
                    uid: "u1".to_owned(),
                    source: BackendQueueSource::ExternalQueue,
                    track: ext1.clone(),
                }],
            };
            st.skip_tracks = vec![ext1];
        }
        net.state.lock().unwrap().fail_next_play_uris = true;
        let resyncs_before = backend.state.lock().unwrap().request_state_calls;

        let failed = client.request(Command::QueueClearExternal).await;
        assert!(failed.is_err(), "expected QueueClearExternal to fail");
        assert_eq!(
            backend.state.lock().unwrap().request_state_calls,
            resyncs_before + 1,
            "failed QueueClearExternal must call backend.request_state()"
        );

        // (b) DeviceChanged { is_active: false } buffered during QueueClearExternal is forwarded
        //     instead of discarded, transitioning DaemonCore out of LocalActive.
        {
            let mut st = backend.state.lock().unwrap();
            st.queue_snapshot = BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![BackendQueueItem {
                    uid: "u2".to_owned(),
                    source: BackendQueueSource::ExternalQueue,
                    track: ext2.clone(),
                }],
            };
            st.skip_tracks = vec![ext2];
            st.on_restore_volume_event = Some(BackendEvent::DeviceChanged { is_active: false });
        }

        let (_, clear_res) = client
            .request(Command::QueueClearExternal)
            .await
            .expect("QueueClearExternal should succeed before mid-restore takeover");
        assert!(matches!(clear_res, ResponseData::QueueSummary(s) if s.external_len == 0));

        match client.request(Command::GetSnapshot).await.unwrap().1 {
            ResponseData::Snapshot(snap) => {
                assert_ne!(
                    snap.sync_state,
                    smoothie_protocol::SyncState::LocalActive,
                    "buffered DeviceChanged {{ is_active: false }} must move daemon out of LocalActive"
                );
            }
            other => panic!("expected Snapshot, got {other:?}"),
        }

        assert_eq!(
            client.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn play_context_resume_saved_marks_restored_custom_queue_dirty() {
        let mut store = Store::open_in_memory().unwrap();
        let pid = PlaylistId::from("pl_resume");
        let ctx_uri = ContextUri::from("spotify:playlist:pl_resume");
        let t1 = mk_track("t1", "Track One", "art_1", "Artist One");
        let t2 = mk_track("t2", "Track Two", "art_2", "Artist Two");
        let t3 = mk_track("t3", "Track Three", "art_3", "Artist Three");
        let m1 = mk_track("m1", "Manual Saved", "art_4", "Artist Four");

        store
            .upsert_playlist_with_items(
                &PlaylistWriteMeta {
                    id: pid,
                    name: "Resume List".to_owned(),
                    owner_name: "synthetic_user".to_owned(),
                    snapshot_id: "snap-1".to_owned(),
                    public: Some(false),
                    collaborative: false,
                    cover_url: None,
                },
                &[
                    StoredPlaylistTrack {
                        track: t1.clone(),
                        added_at: None,
                    },
                    StoredPlaylistTrack {
                        track: t2.clone(),
                        added_at: None,
                    },
                    StoredPlaylistTrack {
                        track: t3.clone(),
                        added_at: None,
                    },
                ],
                1_000,
            )
            .unwrap();
        store.upsert_tracks(std::slice::from_ref(&m1)).unwrap();
        store
            .save_context_resume_state(
                &ctx_uri,
                &crate::store::ContextResumeWrite {
                    shuffle: false,
                    repeat: RepeatMode::Off,
                    last_track_uri: Some(t1.uri.clone()),
                    last_position_ms: 12_000,
                    queue: vec![
                        crate::store::PersistedQueueItem {
                            layer: QueueLayer::Manual,
                            uri: m1.uri.clone(),
                        },
                        crate::store::PersistedQueueItem {
                            layer: QueueLayer::Context,
                            uri: t3.uri.clone(),
                        },
                        crate::store::PersistedQueueItem {
                            layer: QueueLayer::Context,
                            uri: t2.uri.clone(),
                        },
                    ],
                    loop_manual_only: false,
                },
                2_000,
            )
            .unwrap();

        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let endpoint = temp_endpoint("resume-dirty");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend.clone(),
            net,
            cfg,
            shutdown_tx,
        ));

        let opts =
            smoothie_protocol::ConnectOptions::new(endpoint.clone(), true, false, "resume-dirty");
        let (client, mut events) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
            .await
            .unwrap()
            .split();

        // Settle into LocalActive before issuing PlayContext { resume_saved: true }.
        let _ = backend
            .event_tx
            .send(BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                status: PlaybackStatus::Playing,
                is_active: true,
                context_uri: None,
                item: Some(t1.clone()),
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            }));
        let _ = backend
            .event_tx
            .send(BackendEvent::PositionSync(PositionAnchor {
                position_ms: 500,
                timestamp_ms: 1,
                speed: 0.0,
            }));
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = events.next().await {
                if matches!(ev, Event::PositionCorrected(a) if a.position_ms == 500) {
                    break;
                }
            }
        })
        .await
        .expect("setup sentinel should arrive");

        assert_eq!(
            client
                .request(Command::PlayContext {
                    context_uri: ctx_uri,
                    offset: None,
                    position_ms: 0,
                    resume_saved: true,
                    apply_saved_prefs: false,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );

        // Simulate Soloist immediately pushing the unedited context queue.
        let _ = backend
            .event_tx
            .send(BackendEvent::QueueChanged(BackendQueueSnapshot {
                previous: Vec::new(),
                upcoming: vec![
                    BackendQueueItem {
                        uid: "u1".to_owned(),
                        source: BackendQueueSource::Context,
                        track: t2.clone(),
                    },
                    BackendQueueItem {
                        uid: "u2".to_owned(),
                        source: BackendQueueSource::Context,
                        track: t3.clone(),
                    },
                ],
            }));
        let _ = backend
            .event_tx
            .send(BackendEvent::PositionSync(PositionAnchor {
                position_ms: 999,
                timestamp_ms: 2,
                speed: 0.0,
            }));
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = events.next().await {
                if matches!(ev, Event::PositionCorrected(a) if a.position_ms == 999) {
                    break;
                }
            }
        })
        .await
        .expect("post-QueueChanged sentinel should arrive");

        match client.request(Command::GetSnapshot).await.unwrap().1 {
            ResponseData::Snapshot(snap) => {
                assert!(
                    snap.queue.dirty,
                    "restored custom queue must stay dirty so Soloist QueueChanged cannot wipe it"
                );
                assert_eq!(snap.queue.manual_len, 1);
                assert_eq!(snap.queue.context_len, 2);
            }
            other => panic!("expected Snapshot, got {other:?}"),
        }
        match client
            .request(Command::GetQueueSlice {
                offset: 0,
                limit: 10,
            })
            .await
            .unwrap()
            .1
        {
            ResponseData::QueueSlice(slice) => {
                let uris: Vec<&str> = slice.entries.iter().map(|e| e.track.uri.as_str()).collect();
                assert_eq!(
                    uris,
                    vec!["spotify:track:m1", "spotify:track:t3", "spotify:track:t2"]
                );
            }
            other => panic!("expected QueueSlice, got {other:?}"),
        }

        assert_eq!(
            client.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn resume_session_snapshot_loop_manual_unrolls_without_context_leakage() {
        let mut store = Store::open_in_memory().unwrap();
        let cur = mk_track("cur", "Current Snap", "art_1", "Artist One");
        let m1 = mk_track("m1", "Manual One", "art_2", "Artist Two");
        let m2 = mk_track("m2", "Manual Two", "art_3", "Artist Three");
        let c1 = mk_track("c1", "Context One", "art_4", "Artist Four");
        let c2 = mk_track("c2", "Context Two", "art_5", "Artist Five");
        store
            .upsert_tracks(&[cur.clone(), m1.clone(), m2.clone(), c1.clone(), c2.clone()])
            .unwrap();

        let snap_id = store
            .save_session_snapshot(&NewSessionSnapshot {
                label: "Manual Loop Session".to_owned(),
                device_name: Some("Smoothie".to_owned()),
                context_uri: Some(ContextUri::from("spotify:playlist:pl_loop")),
                track: cur.clone(),
                position_ms: 8_000,
                queue: vec![
                    crate::store::PersistedQueueItem {
                        layer: QueueLayer::Manual,
                        uri: m1.uri.clone(),
                    },
                    crate::store::PersistedQueueItem {
                        layer: QueueLayer::Manual,
                        uri: m2.uri.clone(),
                    },
                    crate::store::PersistedQueueItem {
                        layer: QueueLayer::Context,
                        uri: c1.uri.clone(),
                    },
                    crate::store::PersistedQueueItem {
                        layer: QueueLayer::Context,
                        uri: c2.uri.clone(),
                    },
                ],
                shuffle: false,
                repeat: RepeatMode::Off,
                loop_manual_only: true,
                saved_at_ms: 1_700_000_000_000,
            })
            .unwrap();

        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let endpoint = temp_endpoint("resume-loop-manual");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net.clone(),
            cfg,
            shutdown_tx,
        ));

        let (mut client, _) = connect_and_hello(&endpoint, "resume-loop-client").await;

        assert_eq!(
            send_cmd(
                &mut client,
                1,
                Command::ResumeSessionSnapshot { id: snap_id },
            )
            .await
            .1,
            Ok(ResponseData::Ack)
        );

        let play_calls = net.state.lock().unwrap().play_uris_calls.clone();
        assert_eq!(play_calls.len(), 1);
        let sent = &play_calls[0];
        assert!(
            sent.len() > 3,
            "loop_manual_only should unroll repeated manual tracks into play_uris, got len={}",
            sent.len()
        );
        assert_eq!(sent[0], cur.uri);
        assert_eq!(sent[1], m1.uri);
        assert_eq!(sent[2], m2.uri);
        assert_eq!(sent[3], m1.uri);
        assert!(
            !sent.contains(&c1.uri) && !sent.contains(&c2.uri),
            "context tracks must not leak into loop_manual_only play_uris"
        );

        match send_cmd(&mut client, 2, Command::GetSnapshot)
            .await
            .1
            .unwrap()
        {
            ResponseData::Snapshot(snap) => {
                assert!(snap.queue.loop_manual_only);
                assert_eq!(snap.queue.manual_len, 2);
                assert_eq!(snap.queue.context_len, 2);
            }
            other => panic!("expected Snapshot, got {other:?}"),
        }
        match send_cmd(
            &mut client,
            3,
            Command::GetQueueSlice {
                offset: 0,
                limit: 10,
            },
        )
        .await
        .1
        .unwrap()
        {
            ResponseData::QueueSlice(slice) => {
                assert_eq!(slice.entries.len(), 4);
                assert_eq!(slice.entries[0].layer, QueueLayer::Manual);
                assert_eq!(slice.entries[0].track.uri, m1.uri);
                assert_eq!(slice.entries[1].layer, QueueLayer::Manual);
                assert_eq!(slice.entries[1].track.uri, m2.uri);
                assert_eq!(slice.entries[2].layer, QueueLayer::Context);
                assert_eq!(slice.entries[2].track.uri, c1.uri);
                assert_eq!(slice.entries[3].layer, QueueLayer::Context);
                assert_eq!(slice.entries[3].track.uri, c2.uri);
            }
            other => panic!("expected QueueSlice, got {other:?}"),
        }

        assert_eq!(
            send_cmd(&mut client, 4, Command::ShutdownDaemon).await.1,
            Ok(ResponseData::Ack)
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[cfg(feature = "extras-history")]
    #[tokio::test]
    async fn update_playlist_details_enforces_lock_and_updates_store_with_event() {
        let mut store = Store::open_in_memory().unwrap();
        let pid = PlaylistId::from("pl_meta");
        store
            .upsert_playlist_with_items(
                &PlaylistWriteMeta {
                    id: pid.clone(),
                    name: "Original Mix".to_owned(),
                    owner_name: "synthetic_user".to_owned(),
                    snapshot_id: "snap-1".to_owned(),
                    public: Some(false),
                    collaborative: false,
                    cover_url: None,
                },
                &[StoredPlaylistTrack {
                    track: mk_track("t1", "Track One", "art_1", "Artist One"),
                    added_at: None,
                }],
                1_000,
            )
            .unwrap();
        store.set_playlist_locked(&pid, true).unwrap();

        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let endpoint = temp_endpoint("playlist-details");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net.clone(),
            cfg,
            shutdown_tx,
        ));

        let opts = smoothie_protocol::ConnectOptions::new(
            endpoint.clone(),
            true,
            false,
            "playlist-details",
        );
        let (client, mut events) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
            .await
            .unwrap()
            .split();

        // (a) Locked playlist is rejected with IpcError::PlaylistLocked without touching Spotify.
        let locked_err = client
            .request(Command::UpdatePlaylistDetails {
                playlist_id: pid.clone(),
                name: Some("Blocked Rename".to_owned()),
                description: None,
                public: Some(true),
            })
            .await
            .unwrap_err();
        assert!(matches!(
            locked_err,
            smoothie_protocol::ClientError::Daemon(IpcError::PlaylistLocked { ref playlist_id })
                if playlist_id == &pid
        ));
        assert!(
            net.state
                .lock()
                .unwrap()
                .update_playlist_details_calls
                .is_empty()
        );

        // (b) Unlock and update details -> Spotify is called, SQLite updates, PlaylistsUpdated emitted.
        assert_eq!(
            client
                .request(Command::SetPlaylistLocked {
                    playlist_id: pid.clone(),
                    locked: false,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );
        // Drain the lock-change PlaylistsUpdated event before issuing UpdatePlaylistDetails.
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = events.next().await {
                if matches!(ev, Event::PlaylistsUpdated { ref changed_ids } if changed_ids.as_slice() == std::slice::from_ref(&pid))
                {
                    break;
                }
            }
        })
        .await
        .expect("lock-change PlaylistsUpdated should arrive");

        assert_eq!(
            client
                .request(Command::UpdatePlaylistDetails {
                    playlist_id: pid.clone(),
                    name: Some("Renamed Mix".to_owned()),
                    description: Some("Fresh description".to_owned()),
                    public: Some(true),
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );

        assert_eq!(
            net.state.lock().unwrap().update_playlist_details_calls,
            vec![(
                pid.clone(),
                Some("Renamed Mix".to_owned()),
                Some("Fresh description".to_owned()),
                Some(true),
            )]
        );

        let saw_updated = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some((_seq, ev)) = events.next().await {
                if matches!(ev, Event::PlaylistsUpdated { ref changed_ids } if changed_ids.as_slice() == std::slice::from_ref(&pid))
                {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap();
        assert!(saw_updated);

        match client.request(Command::ListPlaylists).await.unwrap().1 {
            ResponseData::Playlists(pls) => {
                assert_eq!(pls.len(), 1);
                assert_eq!(pls[0].name, "Renamed Mix");
                assert_eq!(pls[0].public, Some(true));
            }
            other => panic!("expected Playlists, got {other:?}"),
        }

        assert_eq!(
            client.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn stage_commit_partial_write_plan_advances_stage_clears_snapshot_and_retries_only_remaining_ops()
     {
        let mut store = Store::open_in_memory().unwrap();
        let pid_a = PlaylistId::from("pl_partial_a");
        let pid_b = PlaylistId::from("pl_partial_b");
        let t1 = mk_track("t1", "Alpha One", "art_a", "Artist Alpha");
        let t2 = mk_track("t2", "Beta Two", "art_b", "Artist Beta");
        let t3 = mk_track("t3", "Gamma Three", "art_c", "Artist Gamma");

        store
            .upsert_playlist_with_items(
                &PlaylistWriteMeta {
                    id: pid_a.clone(),
                    name: "Partial A".to_owned(),
                    owner_name: "synthetic_user".to_owned(),
                    snapshot_id: "snap-orig".to_owned(),
                    public: Some(false),
                    collaborative: false,
                    cover_url: None,
                },
                &[
                    StoredPlaylistTrack {
                        track: t1.clone(),
                        added_at: None,
                    },
                    StoredPlaylistTrack {
                        track: t2.clone(),
                        added_at: None,
                    },
                ],
                1_000,
            )
            .unwrap();
        store
            .upsert_playlist_with_items(
                &PlaylistWriteMeta {
                    id: pid_b.clone(),
                    name: "Partial B".to_owned(),
                    owner_name: "synthetic_user".to_owned(),
                    snapshot_id: "snap-b".to_owned(),
                    public: Some(false),
                    collaborative: false,
                    cover_url: None,
                },
                &[StoredPlaylistTrack {
                    track: t3.clone(),
                    added_at: None,
                }],
                1_000,
            )
            .unwrap();

        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let endpoint = temp_endpoint("partial-stage-commit");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net.clone(),
            cfg,
            shutdown_tx,
        ));

        let (mut client, _) = connect_and_hello(&endpoint, "partial-commit-client").await;

        let stage_id = match send_cmd(
            &mut client,
            1,
            Command::StageOpen {
                playlist_id: pid_a.clone(),
            },
        )
        .await
        .1
        .unwrap()
        {
            ResponseData::Stage(s) => s.stage_id,
            other => panic!("expected Stage, got {other:?}"),
        };

        // Remove t2 and append t3 -> 2-op MinimalDiff (Remove t2, then Add t3 at position 1).
        send_cmd(
            &mut client,
            2,
            Command::StageTransform {
                stage_id,
                ops: vec![BuilderOp::DropArtist {
                    artist: ArtistRef {
                        id: Some(ArtistId::from("art_b")),
                        name: "Artist Beta".to_owned(),
                    },
                }],
            },
        )
        .await
        .1
        .unwrap();
        send_cmd(
            &mut client,
            3,
            Command::StageSetOp {
                stage_id,
                op: smoothie_protocol::PlaylistSetOp::Merge,
                other_playlist_id: pid_b,
            },
        )
        .await
        .1
        .unwrap();

        // Fail first commit after op 0 completes.
        net.state.lock().unwrap().fail_next_write_plan_after = Some(1);
        let first_err = send_cmd(&mut client, 4, Command::StageCommit { stage_id })
            .await
            .1
            .unwrap_err();
        assert_eq!(
            first_err,
            IpcError::RateLimited {
                retry_after_secs: 5
            }
        );

        // Stored snapshot_id for pl_partial_a must be cleared so a delta sync would refetch it.
        match send_cmd(&mut client, 5, Command::ListPlaylists)
            .await
            .1
            .unwrap()
        {
            ResponseData::Playlists(pls) => {
                let pl = pls.iter().find(|p| p.id == pid_a).unwrap();
                assert_eq!(pl.snapshot_id, "");
            }
            other => panic!("expected Playlists, got {other:?}"),
        }

        // Retry StageCommit -> must execute ONLY op 1 (Add t3), never replaying op 0 (Remove t2).
        assert_eq!(
            send_cmd(&mut client, 6, Command::StageCommit { stage_id })
                .await
                .1,
            Ok(ResponseData::Ack)
        );

        let plans = net.state.lock().unwrap().write_plans.clone();
        assert_eq!(plans.len(), 2);
        assert_eq!(plans[0].ops.len(), 2);
        assert!(matches!(
            &plans[0].ops[0],
            crate::builder::PlaylistWriteOp::Remove { uris } if uris.as_slice() == std::slice::from_ref(&t2.uri)
        ));
        assert!(matches!(
            &plans[0].ops[1],
            crate::builder::PlaylistWriteOp::Add { uris, position: 1 } if uris.as_slice() == std::slice::from_ref(&t3.uri)
        ));
        assert_eq!(plans[1].ops.len(), 1);
        assert!(matches!(
            &plans[1].ops[0],
            crate::builder::PlaylistWriteOp::Add { uris, position: 1 } if uris.as_slice() == std::slice::from_ref(&t3.uri)
        ));

        match send_cmd(
            &mut client,
            7,
            Command::GetPlaylistTracks { playlist_id: pid_a },
        )
        .await
        .1
        .unwrap()
        {
            ResponseData::Tracks(tracks) => {
                let uris: Vec<&str> = tracks.iter().map(|t| t.uri.as_str()).collect();
                assert_eq!(uris, vec!["spotify:track:t1", "spotify:track:t3"]);
            }
            other => panic!("expected Tracks, got {other:?}"),
        }

        assert_eq!(
            send_cmd(&mut client, 8, Command::ShutdownDaemon).await.1,
            Ok(ResponseData::Ack)
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn library_sync_partial_failure_rebuilds_fts_and_emits_playlists_updated() {
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let pid = PlaylistId::from("pl_partial_sync");
        {
            let mut st = net.state.lock().unwrap();
            st.playlists.push(RemotePlaylistMeta {
                meta: PlaylistWriteMeta {
                    id: pid.clone(),
                    name: "Partial Sync List".to_owned(),
                    owner_name: "synthetic_user".to_owned(),
                    snapshot_id: "snap-p1".to_owned(),
                    public: Some(false),
                    collaborative: false,
                    cover_url: None,
                },
                track_count: 1,
            });
            st.playlist_tracks.insert(
                pid.clone(),
                vec![StoredPlaylistTrack {
                    track: mk_track("p1", "Nebula Drift", "art_p", "Artist Partial"),
                    added_at: None,
                }],
            );
            st.fail_next_fetch_liked = true;
        }

        let endpoint = temp_endpoint("sync-partial-fail");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);
        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net,
            cfg,
            shutdown_tx,
        ));

        let opts = smoothie_protocol::ConnectOptions::new(
            endpoint.clone(),
            true,
            false,
            "sync-partial-fail",
        );
        let (client, mut events) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
            .await
            .unwrap()
            .split();

        assert_eq!(
            client
                .request(Command::TriggerLibrarySync {
                    force_full: false,
                    force_liked: false,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );

        let mut saw_failed = false;
        let mut saw_playlists_updated = false;
        tokio::time::timeout(Duration::from_secs(2), async {
            while !(saw_failed && saw_playlists_updated) {
                let Some((_seq, ev)) = events.next().await else {
                    panic!("event stream closed prematurely");
                };
                match ev {
                    Event::LibrarySyncProgress(st) if st.phase == LibrarySyncPhase::Failed => {
                        saw_failed = true;
                    }
                    Event::PlaylistsUpdated { changed_ids } if changed_ids == vec![pid.clone()] => {
                        saw_playlists_updated = true;
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("partial sync failure should emit Failed and PlaylistsUpdated");

        // FTS5 index must be rebuilt so tracks from succeeded playlists are searchable immediately.
        match client
            .request(Command::SearchLibrary {
                query: "Nebula".to_owned(),
                limit: 10,
            })
            .await
            .unwrap()
            .1
        {
            ResponseData::Tracks(tracks) => {
                assert_eq!(tracks.len(), 1);
                assert_eq!(tracks[0].uri.as_str(), "spotify:track:p1");
            }
            other => panic!("expected Tracks, got {other:?}"),
        }

        assert_eq!(
            client.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn library_sync_queues_force_full_while_running() {
        let mut store = Store::open_in_memory().unwrap();
        let pid = PlaylistId::from("pl_queued");
        let meta = PlaylistWriteMeta {
            id: pid.clone(),
            name: "Queued List".to_owned(),
            owner_name: "synthetic_user".to_owned(),
            snapshot_id: "snap-same".to_owned(),
            public: Some(false),
            collaborative: false,
            cover_url: None,
        };
        let track = mk_track("q1", "Queued Song", "art_q", "Artist Q");
        store
            .upsert_playlist_with_items(
                &meta,
                &[StoredPlaylistTrack {
                    track: track.clone(),
                    added_at: None,
                }],
                1_000,
            )
            .unwrap();

        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        {
            let mut st = net.state.lock().unwrap();
            st.playlists.push(RemotePlaylistMeta {
                meta,
                track_count: 1,
            });
            st.playlist_tracks.insert(
                pid,
                vec![StoredPlaylistTrack {
                    track,
                    added_at: None,
                }],
            );
            st.fetch_liked_gate = Some((Arc::clone(&entered), Arc::clone(&release)));
        }

        let endpoint = temp_endpoint("sync-queue-force");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);
        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net.clone(),
            cfg,
            shutdown_tx,
        ));

        let opts = smoothie_protocol::ConnectOptions::new(
            endpoint.clone(),
            true,
            false,
            "sync-queue-force",
        );
        let (client, mut events) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
            .await
            .unwrap()
            .split();

        // Start a non-forced delta sync (skips fetch_playlist_items because snapshot matches) and
        // pause it inside fetch_liked_tracks.
        assert_eq!(
            client
                .request(Command::TriggerLibrarySync {
                    force_full: false,
                    force_liked: false,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("first sync should enter fetch_liked_tracks");
        assert_eq!(net.state.lock().unwrap().fetch_items_calls, 0);

        // Request force_full while the first sync is still active.
        assert_eq!(
            client
                .request(Command::TriggerLibrarySync {
                    force_full: true,
                    force_liked: false,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );

        // Release sync 1 and wait for both sync 1 and the queued follow-up full sync to complete.
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut idle_count = 0usize;
            let mut in_run = false;
            while idle_count < 2 {
                let Some((_seq, ev)) = events.next().await else {
                    panic!("event stream closed before follow-up force_full sync finished");
                };
                if let Event::LibrarySyncProgress(st) = ev {
                    if st.phase == LibrarySyncPhase::Running {
                        in_run = true;
                    } else if in_run && st.phase == LibrarySyncPhase::Idle {
                        in_run = false;
                        idle_count += 1;
                    }
                }
            }
        })
        .await
        .expect("follow-up force_full sync should execute after initial sync finishes");

        assert_eq!(
            net.state.lock().unwrap().fetch_items_calls,
            1,
            "queued force_full sync must refetch unchanged playlists"
        );

        assert_eq!(
            client.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn library_sync_queues_force_liked_when_already_running() {
        let mut store = Store::open_in_memory().unwrap();
        let meta = PlaylistWriteMeta {
            id: PlaylistId::from("p_liked_queue"),
            name: "Cached Playlist".to_owned(),
            owner_name: "synthetic_user".to_owned(),
            snapshot_id: "snap_keep".to_owned(),
            public: Some(false),
            collaborative: false,
            cover_url: None,
        };
        let track = mk_track("t_keep", "Cached Track", "art_k", "Artist Keep");
        store
            .upsert_playlist_with_items(
                &meta,
                &[StoredPlaylistTrack {
                    track,
                    added_at: None,
                }],
                1_000,
            )
            .unwrap();

        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        {
            let mut st = net.state.lock().unwrap();
            st.playlists = vec![RemotePlaylistMeta {
                meta,
                track_count: 1,
            }];
            st.fetch_liked_gate = Some((Arc::clone(&entered), Arc::clone(&release)));
        }

        let endpoint = temp_endpoint("sync-queue-liked");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);
        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net.clone(),
            cfg,
            shutdown_tx,
        ));

        let opts = smoothie_protocol::ConnectOptions::new(
            endpoint.clone(),
            true,
            false,
            "sync-queue-liked",
        );
        let (client, mut events) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
            .await
            .unwrap()
            .split();

        assert_eq!(
            client
                .request(Command::TriggerLibrarySync {
                    force_full: false,
                    force_liked: false,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("first sync should enter fetch_liked_tracks");

        // Request force_liked while the first sync is still active.
        assert_eq!(
            client
                .request(Command::TriggerLibrarySync {
                    force_full: false,
                    force_liked: true,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );

        // Release sync 1 and wait for both sync 1 and the queued follow-up force_liked sync.
        release.notify_one();

        tokio::time::timeout(Duration::from_secs(2), async {
            let mut idle_count = 0usize;
            let mut in_run = false;
            while idle_count < 2 {
                let Some((_seq, ev)) = events.next().await else {
                    panic!("event stream closed before follow-up force_liked sync finished");
                };
                if let Event::LibrarySyncProgress(st) = ev {
                    if st.phase == LibrarySyncPhase::Running {
                        in_run = true;
                    } else if in_run && st.phase == LibrarySyncPhase::Idle {
                        in_run = false;
                        idle_count += 1;
                    }
                }
            }
        })
        .await
        .expect("follow-up force_liked sync should execute after initial sync finishes");

        {
            let st = net.state.lock().unwrap();
            assert_eq!(
                st.fetch_liked_calls, 2,
                "queued force_liked sync must refetch Liked Songs"
            );
            assert_eq!(
                st.fetch_items_calls, 0,
                "queued force_liked sync must still skip unchanged playlists"
            );
        }

        assert_eq!(
            client.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[cfg(feature = "extras-history")]
    #[tokio::test]
    async fn library_sync_mid_flight_mutation_ignores_stale_liked_and_keeps_ttl_clear() {
        let mut store = Store::open_in_memory().unwrap();
        let kept = mk_track("liked_keep", "Kept Liked", "art_k", "Artist Keep");
        let stale = mk_track("liked_stale", "Stale Liked", "art_s", "Artist Stale");
        let fresh = mk_track("liked_fresh", "Fresh Liked", "art_f", "Artist Fresh");
        store
            .replace_liked_tracks(&[StoredPlaylistTrack {
                track: kept.clone(),
                added_at: None,
            }])
            .unwrap();

        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        {
            let mut st = net.state.lock().unwrap();
            st.liked = vec![StoredPlaylistTrack {
                track: stale,
                added_at: None,
            }];
            st.fetch_liked_gate = Some((Arc::clone(&entered), Arc::clone(&release)));
        }

        let endpoint = temp_endpoint("sync-liked-gen");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);
        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net.clone(),
            cfg,
            shutdown_tx,
        ));

        let opts =
            smoothie_protocol::ConnectOptions::new(endpoint.clone(), true, false, "sync-liked-gen");
        let (client, mut events) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
            .await
            .unwrap()
            .split();

        async fn wait_for_sync_idle(events: &mut smoothie_protocol::EventStream) {
            tokio::time::timeout(Duration::from_secs(2), async {
                let mut saw_running = false;
                while let Some((_seq, ev)) = events.next().await {
                    if let Event::LibrarySyncProgress(st) = ev {
                        if st.phase == LibrarySyncPhase::Running {
                            saw_running = true;
                        } else if saw_running && st.phase == LibrarySyncPhase::Idle {
                            return;
                        }
                    }
                }
                panic!("event stream closed before library sync reached Idle");
            })
            .await
            .expect("library sync should reach Idle");
        }

        // Start sync 1 and pause it after fetch_liked_tracks has captured the stale snapshot.
        assert_eq!(
            client
                .request(Command::TriggerLibrarySync {
                    force_full: false,
                    force_liked: false,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("sync 1 should enter fetch_liked_tracks");

        // Complete a SaveToLibrary mutation mid-sync and update remote liked tracks for sync 2.
        assert_eq!(
            client
                .request(Command::SaveToLibrary {
                    uris: vec![fresh.uri.as_str().to_owned()],
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );
        net.state.lock().unwrap().liked = vec![StoredPlaylistTrack {
            track: fresh.clone(),
            added_at: None,
        }];

        // Release sync 1 -> stale LikedTracksFetched must NOT overwrite SQLite or re-arm TTL.
        release.notify_one();
        wait_for_sync_idle(&mut events).await;

        match client.request(Command::GetLikedTracks).await.unwrap().1 {
            ResponseData::Tracks(tracks) => {
                assert_eq!(tracks.len(), 1);
                assert_eq!(tracks[0].uri, kept.uri);
            }
            other => panic!("expected Tracks, got {other:?}"),
        }

        // Next non-forced delta sync must refetch liked tracks (TTL stayed clear) and store fresh.
        assert_eq!(
            client
                .request(Command::TriggerLibrarySync {
                    force_full: false,
                    force_liked: false,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );
        wait_for_sync_idle(&mut events).await;
        assert_eq!(net.state.lock().unwrap().fetch_liked_calls, 2);

        match client.request(Command::GetLikedTracks).await.unwrap().1 {
            ResponseData::Tracks(tracks) => {
                assert_eq!(tracks.len(), 1);
                assert_eq!(tracks[0].uri, fresh.uri);
            }
            other => panic!("expected Tracks, got {other:?}"),
        }

        assert_eq!(
            client.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn play_context_resume_saved_keeps_unmodified_playlist_clean_and_dirties_reordered() {
        let mut store = Store::open_in_memory().unwrap();
        let playlist_id = PlaylistId::from("pl_resume_clean");
        let ctx_uri = ContextUri::from("spotify:playlist:pl_resume_clean");
        let reordered_id = PlaylistId::from("pl_resume_reordered");
        let reordered_ctx = ContextUri::from("spotify:playlist:pl_resume_reordered");
        let t1 = mk_track("t1", "Track One", "art_1", "Artist One");
        let t2 = mk_track("t2", "Track Two", "art_1", "Artist One");
        let t3 = mk_track("t3", "Track Three", "art_1", "Artist One");

        for (pid, name) in [
            (&playlist_id, "Resume Clean"),
            (&reordered_id, "Resume Reordered"),
        ] {
            store
                .upsert_playlist_with_items(
                    &PlaylistWriteMeta {
                        id: pid.clone(),
                        name: name.to_owned(),
                        owner_name: "owner-1".to_owned(),
                        snapshot_id: "snap-1".to_owned(),
                        public: Some(false),
                        collaborative: false,
                        cover_url: None,
                    },
                    &[
                        StoredPlaylistTrack {
                            track: t1.clone(),
                            added_at: None,
                        },
                        StoredPlaylistTrack {
                            track: t2.clone(),
                            added_at: None,
                        },
                        StoredPlaylistTrack {
                            track: t3.clone(),
                            added_at: None,
                        },
                    ],
                    1_700_000_000_000,
                )
                .unwrap();
        }

        // Unmodified saved resume state: saved context queue matches playlist order [t2, t3].
        store
            .save_context_resume_state(
                &ctx_uri,
                &crate::store::ContextResumeWrite {
                    shuffle: true,
                    repeat: RepeatMode::Context,
                    last_track_uri: Some(t1.uri.clone()),
                    last_position_ms: 12_000,
                    queue: vec![
                        crate::store::PersistedQueueItem {
                            layer: QueueLayer::Context,
                            uri: t2.uri.clone(),
                        },
                        crate::store::PersistedQueueItem {
                            layer: QueueLayer::Context,
                            uri: t3.uri.clone(),
                        },
                    ],
                    loop_manual_only: false,
                },
                1_700_000_000_100,
            )
            .unwrap();

        // Reordered saved resume state: saved context queue reverses [t3, t2].
        store
            .save_context_resume_state(
                &reordered_ctx,
                &crate::store::ContextResumeWrite {
                    shuffle: false,
                    repeat: RepeatMode::Off,
                    last_track_uri: Some(t1.uri.clone()),
                    last_position_ms: 12_000,
                    queue: vec![
                        crate::store::PersistedQueueItem {
                            layer: QueueLayer::Context,
                            uri: t3.uri.clone(),
                        },
                        crate::store::PersistedQueueItem {
                            layer: QueueLayer::Context,
                            uri: t2.uri.clone(),
                        },
                    ],
                    loop_manual_only: false,
                },
                1_700_000_000_200,
            )
            .unwrap();

        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let endpoint = temp_endpoint("resume-clean");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);
        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend,
            net,
            cfg,
            shutdown_tx,
        ));

        let opts =
            smoothie_protocol::ConnectOptions::new(endpoint.clone(), true, false, "resume-clean");
        let (client, _events) = smoothie_protocol::DaemonClient::connect_or_spawn(&opts)
            .await
            .unwrap()
            .split();

        assert_eq!(
            client
                .request(Command::PlayContext {
                    context_uri: ctx_uri.clone(),
                    offset: None,
                    position_ms: 0,
                    resume_saved: true,
                    apply_saved_prefs: true,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );

        let snap = match client.request(Command::GetSnapshot).await.unwrap().1 {
            ResponseData::Snapshot(s) => s,
            other => panic!("expected Snapshot, got {other:?}"),
        };
        assert!(
            !snap.queue.dirty,
            "resuming an unmodified playlist must keep queue clean"
        );
        assert_eq!(snap.queue.context_len, 2);

        // Resuming a playlist whose saved context order differs must mark the queue dirty.
        assert_eq!(
            client
                .request(Command::PlayContext {
                    context_uri: reordered_ctx.clone(),
                    offset: None,
                    position_ms: 0,
                    resume_saved: true,
                    apply_saved_prefs: true,
                })
                .await
                .unwrap()
                .1,
            ResponseData::Ack
        );

        let snap2 = match client.request(Command::GetSnapshot).await.unwrap().1 {
            ResponseData::Snapshot(s) => s,
            other => panic!("expected Snapshot, got {other:?}"),
        };
        assert!(
            snap2.queue.dirty,
            "resuming a reordered playlist queue must mark queue dirty"
        );
        assert_eq!(snap2.queue.context_len, 2);

        assert_eq!(
            client.request(Command::ShutdownDaemon).await.unwrap().1,
            ResponseData::Ack
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn registration_change_broadcasts_health_and_list_devices_reports_missing_local_device() {
        let endpoint = temp_endpoint("reg-health-list-devices");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev-1");
        let net = MockNet::default();
        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let (shutdown_tx, _) = watch::channel(false);

        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend.clone(),
            net.clone(),
            cfg,
            shutdown_tx.clone(),
        ));

        let (mut client, _) = connect_and_hello(&endpoint, "reg-health").await;

        // 1. RegistrationChanged flips soloist_registered in broadcast Event::HealthChanged.
        backend.state.lock().unwrap().unregistered = true;
        let _ = backend
            .event_tx
            .send(BackendEvent::RegistrationChanged { registered: false });

        let saw_unregistered = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let frame: ServerFrame = read_frame(&mut client).await.unwrap().unwrap();
                if let ServerFrame::Event {
                    event: Event::HealthChanged(h),
                    ..
                } = frame
                {
                    return !h.soloist_registered && h.soloist_connected;
                }
            }
        })
        .await
        .unwrap();
        assert!(saw_unregistered);

        // 2. ListDevices omitting local-dev-1 reports WebApiMissingFromDeviceList.
        net.state.lock().unwrap().devices_override = Some(vec![DeviceInfo {
            id: DeviceId::from("remote-phone"),
            name: "Phone".to_owned(),
            device_type: "Smartphone".to_owned(),
            is_active: false,
            is_local: false,
            is_restricted: false,
            volume_pct: Some(50),
            supports_volume: Some(true),
        }]);
        let _ = send_cmd(&mut client, 10, Command::ListDevices)
            .await
            .1
            .unwrap();
        assert_eq!(
            backend.state.lock().unwrap().recovery_signals,
            vec![RecoverySignal::WebApiMissingFromDevices]
        );

        // 3. ListDevices including local-dev-1 does not emit another drift signal.
        backend.state.lock().unwrap().recovery_signals.clear();
        net.state
            .lock()
            .unwrap()
            .devices_override
            .as_mut()
            .unwrap()
            .push(DeviceInfo {
                id: DeviceId::from("local-dev-1"),
                name: "Smoothie".to_owned(),
                device_type: "Computer".to_owned(),
                is_active: false,
                is_local: false,
                is_restricted: false,
                volume_pct: Some(50),
                supports_volume: Some(true),
            });
        let _ = send_cmd(&mut client, 11, Command::ListDevices)
            .await
            .1
            .unwrap();
        assert!(backend.state.lock().unwrap().recovery_signals.is_empty());

        let _ = send_cmd(&mut client, 99, Command::ShutdownDaemon).await;
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }

    #[tokio::test]
    async fn loop_manual_locks_shuffle_over_ipc_and_undo_restores() {
        let store = Store::open_in_memory().unwrap();
        let backend = MockBackend::new("local-dev");
        let net = MockNet::default();
        let endpoint = temp_endpoint("loop-manual-shuffle-lock");
        let listener = IpcListener::bind(&endpoint).unwrap();
        let (shutdown_tx, _) = watch::channel(false);

        let cfg = DaemonConfig {
            auto_sync_on_start: false,
            ..Default::default()
        };
        let server = tokio::spawn(run_daemon_server(
            listener,
            store,
            backend.clone(),
            net,
            cfg,
            shutdown_tx,
        ));

        let (mut client, _) = connect_and_hello(&endpoint, "shuffle-lock-client").await;
        let _ = backend
            .event_tx
            .send(BackendEvent::DeviceChanged { is_active: true });
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut id = 1;
            loop {
                if let Ok(ResponseData::Snapshot(s)) =
                    send_cmd(&mut client, id, Command::GetSnapshot).await.1
                    && s.sync_state == smoothie_protocol::SyncState::LocalActive
                {
                    break;
                }
                id += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("should reach LocalActive");

        assert_eq!(
            send_cmd(&mut client, 100, Command::SetShuffle { enabled: true })
                .await
                .1,
            Ok(ResponseData::Ack)
        );
        assert!(matches!(
            send_cmd(
                &mut client,
                101,
                Command::QueueSetLoopManual { enabled: true },
            )
            .await
            .1,
            Ok(ResponseData::QueueSummary(s)) if s.loop_manual_only
        ));
        assert!(matches!(
            send_cmd(&mut client, 102, Command::SetShuffle { enabled: true })
                .await
                .1,
            Err(IpcError::InvalidArgument { .. })
        ));
        match send_cmd(&mut client, 103, Command::GetSnapshot)
            .await
            .1
            .unwrap()
        {
            ResponseData::Snapshot(snap) => {
                assert!(snap.queue.loop_manual_only);
                assert!(!snap.playback.shuffle);
            }
            other => panic!("expected Snapshot, got {other:?}"),
        }

        // QueueUndo disables loop_manual_only and restores shuffle immediately when no manual
        // tracks remain to drain.
        assert!(matches!(
            send_cmd(&mut client, 104, Command::QueueUndo).await.1,
            Ok(ResponseData::QueueSummary(s)) if !s.loop_manual_only
        ));
        match send_cmd(&mut client, 105, Command::GetSnapshot)
            .await
            .1
            .unwrap()
        {
            ResponseData::Snapshot(snap) => {
                assert!(!snap.queue.loop_manual_only);
                assert!(snap.playback.shuffle);
            }
            other => panic!("expected Snapshot, got {other:?}"),
        }

        let _ = send_cmd(&mut client, 199, Command::ShutdownDaemon).await;
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        cleanup_endpoint(&endpoint);
    }
}
