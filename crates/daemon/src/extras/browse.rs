//! Home / Browse shelf aggregation service.
//!
//! Composes Home shelves strictly from working 2026 Spotify Personal Web API endpoints
//! (`GET /me/player/recently-played`, `GET /me/top/tracks`, `GET /me/top/artists`,
//! `GET /me/albums`, and `GET /me/playlists`), intentionally avoiding endpoints removed on the
//! Personal tier (`recommendations`, `featured-playlists`, `browse/new-releases`, `audio-features`).
//!
//! Results are cached in RAM with a short TTL and coalesced via `InflightCoalescer` so reopening
//! Home never triggers redundant HTTP bursts.

use std::collections::HashSet;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use smoothie_protocol::{
    BrowseHome, BrowseItem, BrowseShelf, Command, IpcError, PlaylistSummary, ResponseData,
};

use crate::extras::{ExtrasContext, ExtrasReply, ExtrasService};
use crate::net::scheduler::InflightCoalescer;
use crate::net::{NetClient, NetError, PriorityLane};

/// Default TTL for the cached Home / Browse payload (5 minutes).
const DEFAULT_BROWSE_HOME_TTL: Duration = Duration::from_secs(300);

/// Maximum number of items included per Home shelf.
const HOME_SHELF_LIMIT: usize = 12;

/// Fetch ceiling for recently played before URI deduplication.
const RECENTLY_PLAYED_FETCH_LIMIT: usize = 25;

const TOP_ITEMS_TIME_RANGE: &str = "short_term";
const HOME_COALESCE_KEY: &str = "browse:home";

#[derive(Clone)]
struct CachedHome {
    home: BrowseHome,
    cached_at: Instant,
}

/// Short-TTL cached, coalescing Home / Browse shelf service owned by `ExtrasHub`.
#[derive(Clone)]
pub struct BrowseService {
    ttl: Duration,
    cache: Arc<RwLock<Option<CachedHome>>>,
    coalescer: InflightCoalescer<BrowseHome, IpcError>,
}

impl Default for BrowseService {
    fn default() -> Self {
        Self::new()
    }
}

impl BrowseService {
    /// Creates an idle `BrowseService` with no cold-start network I/O.
    pub fn new() -> Self {
        Self::with_ttl(DEFAULT_BROWSE_HOME_TTL)
    }

    /// Creates a `BrowseService` with a custom cache TTL (used in unit tests).
    pub fn with_ttl(ttl: Duration) -> Self {
        Self {
            ttl,
            cache: Arc::new(RwLock::new(None)),
            coalescer: InflightCoalescer::default(),
        }
    }

    /// Resolves `BrowseHome` asynchronously off the `DaemonCore` actor loop and replies with
    /// `ResponseData::BrowseHome`.
    pub fn dispatch_get<N: NetClient + Clone + Send + Sync + 'static>(
        &self,
        net: N,
        force_refresh: bool,
        seq: u64,
        reply: ExtrasReply,
    ) {
        let svc = self.clone();
        tokio::spawn(async move {
            let result = svc
                .get_home(&net, force_refresh)
                .await
                .map(ResponseData::BrowseHome);
            let _ = reply.send((seq, result));
        });
    }

    /// Returns the cached `BrowseHome` if fresh, otherwise fetches and aggregates shelves.
    pub async fn get_home<N: NetClient>(
        &self,
        net: &N,
        force_refresh: bool,
    ) -> Result<BrowseHome, IpcError> {
        if !force_refresh && let Some(hit) = self.fresh_cached() {
            return Ok(hit);
        }

        self.coalescer
            .run_or_join_result(
                HOME_COALESCE_KEY.to_owned(),
                || self.fetch_and_cache(net, force_refresh),
                || IpcError::BackendUnavailable {
                    detail: "browse home fetch cancelled".to_owned(),
                },
            )
            .await
    }

    fn fresh_cached(&self) -> Option<BrowseHome> {
        let guard = self.cache.read().ok()?;
        let entry = guard.as_ref()?;
        if entry.cached_at.elapsed() < self.ttl {
            Some(entry.home.clone())
        } else {
            None
        }
    }

    async fn fetch_and_cache<N: NetClient>(
        &self,
        net: &N,
        force_refresh: bool,
    ) -> Result<BrowseHome, IpcError> {
        if !force_refresh && let Some(hit) = self.fresh_cached() {
            return Ok(hit);
        }

        let (recent_res, top_tracks_res, top_artists_res, albums_res, playlists_res) = tokio::join!(
            net.get_recently_played(RECENTLY_PLAYED_FETCH_LIMIT),
            net.get_top_tracks(
                TOP_ITEMS_TIME_RANGE,
                HOME_SHELF_LIMIT,
                PriorityLane::Background
            ),
            net.get_top_artists(
                TOP_ITEMS_TIME_RANGE,
                HOME_SHELF_LIMIT,
                PriorityLane::Background
            ),
            net.get_saved_albums(HOME_SHELF_LIMIT, 0, PriorityLane::Background),
            net.list_user_playlists(PriorityLane::Background),
        );

        // Fatal auth or rate-limit errors always surface immediately so we never cache a partial
        // empty Home view during an expired session or active backoff window.
        for err in [
            recent_res.as_ref().err(),
            top_tracks_res.as_ref().err(),
            top_artists_res.as_ref().err(),
            albums_res.as_ref().err(),
            playlists_res.as_ref().err(),
        ]
        .into_iter()
        .flatten()
        {
            if matches!(
                err,
                NetError::NotAuthenticated | NetError::RateLimited { .. }
            ) {
                return Err(map_net_err(err));
            }
        }

        let mut shelves = Vec::new();
        let mut first_soft_err: Option<IpcError> = None;
        let mut succeeded_sources = 0usize;

        match recent_res {
            Ok(tracks) => {
                succeeded_sources += 1;
                let mut seen = HashSet::new();
                let items: Vec<BrowseItem> = tracks
                    .into_iter()
                    .filter(|t| seen.insert(t.uri.clone()))
                    .take(HOME_SHELF_LIMIT)
                    .map(BrowseItem::Track)
                    .collect();
                if !items.is_empty() {
                    shelves.push(BrowseShelf {
                        id: "recently_played".to_owned(),
                        title: "Recently Played".to_owned(),
                        items,
                    });
                }
            }
            Err(err) => {
                tracing::debug!(
                    target: "daemon::extras",
                    shelf = "recently_played",
                    error = %err,
                    "browse home shelf degraded"
                );
                if first_soft_err.is_none() {
                    first_soft_err = Some(map_net_err(&err));
                }
            }
        }

        match top_tracks_res {
            Ok(tracks) => {
                succeeded_sources += 1;
                let items: Vec<BrowseItem> = tracks
                    .into_iter()
                    .take(HOME_SHELF_LIMIT)
                    .map(BrowseItem::Track)
                    .collect();
                if !items.is_empty() {
                    shelves.push(BrowseShelf {
                        id: "top_tracks".to_owned(),
                        title: "Top Tracks".to_owned(),
                        items,
                    });
                }
            }
            Err(err) => {
                tracing::debug!(
                    target: "daemon::extras",
                    shelf = "top_tracks",
                    error = %err,
                    "browse home shelf degraded"
                );
                if first_soft_err.is_none() {
                    first_soft_err = Some(map_net_err(&err));
                }
            }
        }

        match top_artists_res {
            Ok(artists) => {
                succeeded_sources += 1;
                let items: Vec<BrowseItem> = artists
                    .into_iter()
                    .take(HOME_SHELF_LIMIT)
                    .map(BrowseItem::Artist)
                    .collect();
                if !items.is_empty() {
                    shelves.push(BrowseShelf {
                        id: "top_artists".to_owned(),
                        title: "Top Artists".to_owned(),
                        items,
                    });
                }
            }
            Err(err) => {
                tracing::debug!(
                    target: "daemon::extras",
                    shelf = "top_artists",
                    error = %err,
                    "browse home shelf degraded"
                );
                if first_soft_err.is_none() {
                    first_soft_err = Some(map_net_err(&err));
                }
            }
        }

        match albums_res {
            Ok(albums) => {
                succeeded_sources += 1;
                let items: Vec<BrowseItem> = albums
                    .into_iter()
                    .take(HOME_SHELF_LIMIT)
                    .map(BrowseItem::Album)
                    .collect();
                if !items.is_empty() {
                    shelves.push(BrowseShelf {
                        id: "saved_albums".to_owned(),
                        title: "Saved Albums".to_owned(),
                        items,
                    });
                }
            }
            Err(err) => {
                tracing::debug!(
                    target: "daemon::extras",
                    shelf = "saved_albums",
                    error = %err,
                    "browse home shelf degraded"
                );
                if first_soft_err.is_none() {
                    first_soft_err = Some(map_net_err(&err));
                }
            }
        }

        match playlists_res {
            Ok(playlists) => {
                succeeded_sources += 1;
                let items: Vec<BrowseItem> = playlists
                    .into_iter()
                    .take(HOME_SHELF_LIMIT)
                    .map(|p| {
                        BrowseItem::Playlist(PlaylistSummary {
                            id: p.meta.id,
                            name: p.meta.name,
                            owner_name: p.meta.owner_name,
                            snapshot_id: p.meta.snapshot_id,
                            track_count: p.track_count,
                            public: p.meta.public,
                            collaborative: p.meta.collaborative,
                            locked: false,
                            playback_prefs: None,
                            cover_url: p.meta.cover_url,
                        })
                    })
                    .collect();
                if !items.is_empty() {
                    shelves.push(BrowseShelf {
                        id: "your_playlists".to_owned(),
                        title: "Your Playlists".to_owned(),
                        items,
                    });
                }
            }
            Err(err) => {
                tracing::debug!(
                    target: "daemon::extras",
                    shelf = "your_playlists",
                    error = %err,
                    "browse home shelf degraded"
                );
                if first_soft_err.is_none() {
                    first_soft_err = Some(map_net_err(&err));
                }
            }
        }

        if succeeded_sources == 0
            && let Some(err) = first_soft_err
        {
            return Err(err);
        }

        let home = BrowseHome {
            shelves,
            fetched_at_ms: now_epoch_ms(),
        };

        if let Ok(mut guard) = self.cache.write() {
            *guard = Some(CachedHome {
                home: home.clone(),
                cached_at: Instant::now(),
            });
        }

        Ok(home)
    }
}

impl<N: NetClient + Clone + Send + Sync + 'static> ExtrasService<N> for BrowseService {
    fn try_dispatch(
        &self,
        ctx: &ExtrasContext<N>,
        cmd: Command,
        seq: u64,
        reply: ExtrasReply,
    ) -> Option<(Command, ExtrasReply)> {
        match cmd {
            Command::GetBrowseHome { force_refresh } => {
                self.dispatch_get(ctx.net.clone(), force_refresh, seq, reply);
                None
            }
            other => Some((other, reply)),
        }
    }
}

fn map_net_err(err: &NetError) -> IpcError {
    match err {
        NetError::NotAuthenticated => IpcError::NotAuthenticated,
        NetError::RateLimited { retry_after_secs } => IpcError::RateLimited {
            retry_after_secs: *retry_after_secs,
        },
        other => IpcError::BackendUnavailable {
            detail: other.to_string(),
        },
    }
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use smoothie_protocol::{
        AlbumId, AlbumRef, AlbumSummary, ArtistId, ArtistRef, ArtistSummary, ContextUri, DeviceId,
        DeviceInfo, MediaType, Offset, PlaylistId, RepeatMode, TrackSummary, TrackUri, UserProfile,
    };

    use crate::builder::WritePlan;
    use crate::net::{RemotePlayback, RemotePlaylistMeta, RemoteQueue};
    use crate::store::{PlaylistWriteMeta, StoredPlaylistTrack};

    use super::*;

    #[derive(Clone, Default)]
    struct MockBrowseNet {
        calls: Arc<AtomicUsize>,
        fail_top_with_403: Arc<AtomicBool>,
        unauthenticated: Arc<AtomicBool>,
    }

    fn synthetic_track(id: &str) -> TrackSummary {
        TrackSummary {
            uri: TrackUri::from(format!("spotify:track:{id}")),
            media_type: MediaType::Track,
            linked_from_uri: None,
            isrc: None,
            name: format!("Synthetic Track {id}"),
            artists: vec![ArtistRef {
                id: Some(ArtistId::from("art_1")),
                name: "Synthetic Artist".to_owned(),
            }],
            album: AlbumRef {
                id: Some(AlbumId::from("alb_1")),
                name: "Synthetic Album".to_owned(),
            },
            duration_ms: 180_000,
            explicit: false,
            release_year: Some(2024),
            cover_url: None,
        }
    }

    impl NetClient for MockBrowseNet {
        async fn list_devices(&self) -> Result<Vec<DeviceInfo>, NetError> {
            Ok(Vec::new())
        }
        async fn get_current_user_profile(&self, _: PriorityLane) -> Result<UserProfile, NetError> {
            Err(NetError::NotAuthenticated)
        }
        async fn get_playback_state(
            &self,
            _: PriorityLane,
        ) -> Result<Option<RemotePlayback>, NetError> {
            Ok(None)
        }
        async fn get_player_queue(&self, _: PriorityLane) -> Result<RemoteQueue, NetError> {
            Ok(RemoteQueue {
                currently_playing: None,
                queue: Vec::new(),
            })
        }
        async fn transfer_playback(&self, _: &DeviceId, _: bool) -> Result<(), NetError> {
            Ok(())
        }
        async fn play_uris(
            &self,
            _: Option<&DeviceId>,
            _: &[TrackUri],
            _: usize,
            _: u64,
        ) -> Result<(), NetError> {
            Ok(())
        }
        async fn play_context(
            &self,
            _: Option<&DeviceId>,
            _: &ContextUri,
            _: Option<&Offset>,
            _: u64,
        ) -> Result<(), NetError> {
            Ok(())
        }
        async fn pause(&self, _: Option<&DeviceId>) -> Result<(), NetError> {
            Ok(())
        }
        async fn resume(&self, _: Option<&DeviceId>) -> Result<(), NetError> {
            Ok(())
        }
        async fn next_track(&self, _: Option<&DeviceId>) -> Result<(), NetError> {
            Ok(())
        }
        async fn prev_track(&self, _: Option<&DeviceId>) -> Result<(), NetError> {
            Ok(())
        }
        async fn seek(&self, _: Option<&DeviceId>, _: u64) -> Result<(), NetError> {
            Ok(())
        }
        async fn set_volume(&self, _: Option<&DeviceId>, _: u8) -> Result<(), NetError> {
            Ok(())
        }
        async fn set_shuffle(&self, _: Option<&DeviceId>, _: bool) -> Result<(), NetError> {
            Ok(())
        }
        async fn set_repeat(&self, _: Option<&DeviceId>, _: RepeatMode) -> Result<(), NetError> {
            Ok(())
        }
        async fn get_recently_played(&self, _: usize) -> Result<Vec<TrackSummary>, NetError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20)).await;
            if self.unauthenticated.load(Ordering::SeqCst) {
                return Err(NetError::NotAuthenticated);
            }
            // Includes a duplicate track to verify URI deduplication.
            Ok(vec![
                synthetic_track("t1"),
                synthetic_track("t1"),
                synthetic_track("t2"),
            ])
        }
        async fn get_top_tracks(
            &self,
            _: &str,
            _: usize,
            _: PriorityLane,
        ) -> Result<Vec<TrackSummary>, NetError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_top_with_403.load(Ordering::SeqCst) {
                return Err(NetError::Api {
                    status: 403,
                    message: "missing user-top-read scope".to_owned(),
                });
            }
            Ok(vec![synthetic_track("top1")])
        }
        async fn get_top_artists(
            &self,
            _: &str,
            _: usize,
            _: PriorityLane,
        ) -> Result<Vec<ArtistSummary>, NetError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_top_with_403.load(Ordering::SeqCst) {
                return Err(NetError::Api {
                    status: 403,
                    message: "missing user-top-read scope".to_owned(),
                });
            }
            Ok(vec![ArtistSummary {
                id: ArtistId::from("art_top_1"),
                name: "Top Artist".to_owned(),
                image_url: None,
            }])
        }
        async fn get_saved_albums(
            &self,
            _: usize,
            _: usize,
            _: PriorityLane,
        ) -> Result<Vec<AlbumSummary>, NetError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(vec![AlbumSummary {
                id: AlbumId::from("alb_saved_1"),
                name: "Saved Album".to_owned(),
                artists: vec![],
                release_year: Some(2025),
                total_tracks: 8,
                cover_url: None,
            }])
        }
        async fn get_followed_artists(
            &self,
            _: usize,
            _: Option<&str>,
            _: PriorityLane,
        ) -> Result<smoothie_protocol::FollowedArtistsPage, NetError> {
            Ok(smoothie_protocol::FollowedArtistsPage {
                artists: Vec::new(),
                next_cursor: None,
            })
        }
        async fn get_track(&self, _: &str, _: PriorityLane) -> Result<TrackSummary, NetError> {
            Ok(synthetic_track("t1"))
        }
        async fn fetch_album_tracks(
            &self,
            _: &AlbumId,
            _: PriorityLane,
        ) -> Result<Vec<TrackSummary>, NetError> {
            Ok(Vec::new())
        }
        async fn get_album_detail(
            &self,
            _: &AlbumId,
            _: PriorityLane,
        ) -> Result<smoothie_protocol::AlbumDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }
        async fn get_artist_detail(
            &self,
            _: &ArtistId,
            _: PriorityLane,
        ) -> Result<smoothie_protocol::ArtistDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }
        async fn get_playlist_detail(
            &self,
            _: &PlaylistId,
            _: PriorityLane,
        ) -> Result<smoothie_protocol::PlaylistDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }
        async fn search_catalog(
            &self,
            query: &str,
            _: usize,
            _: PriorityLane,
        ) -> Result<smoothie_protocol::CatalogSearchResults, NetError> {
            Ok(smoothie_protocol::CatalogSearchResults {
                query: query.to_owned(),
                tracks: Vec::new(),
                albums: Vec::new(),
                artists: Vec::new(),
                playlists: Vec::new(),
            })
        }
        async fn list_user_playlists(
            &self,
            _: PriorityLane,
        ) -> Result<Vec<RemotePlaylistMeta>, NetError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(vec![RemotePlaylistMeta {
                meta: PlaylistWriteMeta {
                    id: PlaylistId::from("pl_1"),
                    name: "Synthetic Playlist".to_owned(),
                    owner_name: "synthetic_user".to_owned(),
                    snapshot_id: "snap_1".to_owned(),
                    public: Some(false),
                    collaborative: false,
                    cover_url: None,
                },
                track_count: 15,
            }])
        }
        async fn fetch_playlist_items(
            &self,
            _: &PlaylistId,
            _: PriorityLane,
        ) -> Result<Vec<StoredPlaylistTrack>, NetError> {
            Ok(Vec::new())
        }
        async fn fetch_liked_tracks(
            &self,
            _: PriorityLane,
        ) -> Result<Vec<StoredPlaylistTrack>, NetError> {
            Ok(Vec::new())
        }
        async fn create_playlist(
            &self,
            _: &str,
            _: &str,
            _: bool,
        ) -> Result<PlaylistWriteMeta, NetError> {
            Err(NetError::NotAuthenticated)
        }
        async fn apply_playlist_write_plan(
            &self,
            _: &PlaylistId,
            _: Option<&str>,
            _: &WritePlan,
        ) -> Result<String, NetError> {
            Err(NetError::NotAuthenticated)
        }
        async fn update_playlist_details(
            &self,
            _: &PlaylistId,
            _: Option<&str>,
            _: Option<&str>,
            _: Option<bool>,
        ) -> Result<(), NetError> {
            Ok(())
        }
        async fn save_to_library(&self, _: &[String]) -> Result<(), NetError> {
            Ok(())
        }
        async fn remove_from_library(&self, _: &[String]) -> Result<(), NetError> {
            Ok(())
        }
        async fn check_library_contains(&self, uris: &[String]) -> Result<Vec<bool>, NetError> {
            Ok(vec![false; uris.len()])
        }
        async fn search_tracks(&self, _: &str, _: usize) -> Result<Vec<TrackSummary>, NetError> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn browse_home_composes_shelves_caches_coalesces_and_tolerates_partial_403() {
        let net = MockBrowseNet::default();
        let svc = BrowseService::with_ttl(Duration::from_secs(60));

        // 1. Concurrent callers coalesce into one 5-endpoint burst.
        let (h1, h2) = tokio::join!(svc.get_home(&net, false), svc.get_home(&net, false));
        let h1 = h1.unwrap();
        let h2 = h2.unwrap();
        assert_eq!(h1, h2);
        assert_eq!(net.calls.load(Ordering::SeqCst), 5);
        assert_eq!(h1.shelves.len(), 5);
        assert_eq!(h1.shelves[0].id, "recently_played");
        assert_eq!(h1.shelves[0].items.len(), 2); // duplicate `t1` removed

        // 2. Subsequent call within TTL makes 0 HTTP calls.
        let h3 = svc.get_home(&net, false).await.unwrap();
        assert_eq!(h3, h1);
        assert_eq!(net.calls.load(Ordering::SeqCst), 5);

        // 3. `force_refresh: true` with 403 on `/me/top/*` degrades gracefully to 3 shelves.
        net.fail_top_with_403.store(true, Ordering::SeqCst);
        let h4 = svc.get_home(&net, true).await.unwrap();
        assert_eq!(net.calls.load(Ordering::SeqCst), 10);
        let ids: Vec<&str> = h4.shelves.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(
            ids,
            vec!["recently_played", "saved_albums", "your_playlists"]
        );

        // 4. `NotAuthenticated` surfaces immediately.
        net.unauthenticated.store(true, Ordering::SeqCst);
        assert!(matches!(
            svc.get_home(&net, true).await,
            Err(IpcError::NotAuthenticated)
        ));
    }
}
