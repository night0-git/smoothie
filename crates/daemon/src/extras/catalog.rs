//! Spotify catalog & context view service.
//!
//! Serves on-demand detail pages for albums (`GET /albums/{id}`), artists (`GET /artists/{id}`
//! and `GET /artists/{id}/albums`), external playlists (`GET /playlists/{id}` and items), single
//! tracks (`GET /tracks/{id}`), and online catalog search (`GET /search`, 10-result 2026 Personal
//! tier cap) through `daemon::net` on `PriorityLane::Interactive` off the `DaemonCore` loop.

use smoothie_protocol::{
    AlbumDetail, AlbumId, ArtistDetail, ArtistId, CatalogSearchResults, Command, IpcError,
    PlaylistDetail, PlaylistId, ResponseData, TrackSummary,
};

use crate::extras::{ExtrasContext, ExtrasReply, ExtrasService};
use crate::net::client::SEARCH_MAX_LIMIT;
use crate::net::{NetClient, NetError, PriorityLane};

/// On-demand Spotify catalog view and online search service owned by `ExtrasHub`.
#[derive(Debug, Clone, Default)]
pub struct CatalogService;

impl CatalogService {
    /// Creates an idle `CatalogService` with no cold-start network I/O.
    pub fn new() -> Self {
        Self
    }

    /// Fetches an album detail page (`GET /albums/{id}` and track list).
    pub async fn get_album<N: NetClient>(
        &self,
        net: &N,
        album_id: &AlbumId,
    ) -> Result<AlbumDetail, IpcError> {
        if album_id.as_str().trim().is_empty() {
            return Err(IpcError::InvalidArgument {
                detail: "album_id must not be empty".to_owned(),
            });
        }
        net.get_album_detail(album_id, PriorityLane::Interactive)
            .await
            .map_err(map_net_err)
    }

    /// Fetches an artist detail page (`GET /artists/{id}` and discography).
    pub async fn get_artist<N: NetClient>(
        &self,
        net: &N,
        artist_id: &ArtistId,
    ) -> Result<ArtistDetail, IpcError> {
        if artist_id.as_str().trim().is_empty() {
            return Err(IpcError::InvalidArgument {
                detail: "artist_id must not be empty".to_owned(),
            });
        }
        net.get_artist_detail(artist_id, PriorityLane::Interactive)
            .await
            .map_err(map_net_err)
    }

    /// Fetches an external playlist detail page (`GET /playlists/{id}` and items).
    pub async fn get_external_playlist<N: NetClient>(
        &self,
        net: &N,
        playlist_id: &PlaylistId,
    ) -> Result<PlaylistDetail, IpcError> {
        if playlist_id.as_str().trim().is_empty() {
            return Err(IpcError::InvalidArgument {
                detail: "playlist_id must not be empty".to_owned(),
            });
        }
        net.get_playlist_detail(playlist_id, PriorityLane::Interactive)
            .await
            .map_err(map_net_err)
    }

    /// Fetches a single track by Spotify track ID (`GET /tracks/{id}`).
    pub async fn get_track<N: NetClient>(
        &self,
        net: &N,
        track_id: &str,
    ) -> Result<TrackSummary, IpcError> {
        let trimmed = track_id.trim();
        if trimmed.is_empty() {
            return Err(IpcError::InvalidArgument {
                detail: "track_id must not be empty".to_owned(),
            });
        }
        net.get_track(trimmed, PriorityLane::Interactive)
            .await
            .map_err(map_net_err)
    }

    /// Searches Spotify's online catalog (`GET /search`, capped at 10 results per type).
    pub async fn search_catalog<N: NetClient>(
        &self,
        net: &N,
        query: &str,
        limit: usize,
    ) -> Result<CatalogSearchResults, IpcError> {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return Err(IpcError::InvalidArgument {
                detail: "search query must not be empty".to_owned(),
            });
        }
        let capped = limit.clamp(1, SEARCH_MAX_LIMIT);
        net.search_catalog(trimmed, capped, PriorityLane::Interactive)
            .await
            .map_err(map_net_err)
    }
}

impl<N: NetClient + Clone + Send + Sync + 'static> ExtrasService<N> for CatalogService {
    fn try_dispatch(
        &self,
        ctx: &ExtrasContext<N>,
        cmd: Command,
        seq: u64,
        reply: ExtrasReply,
    ) -> Option<(Command, ExtrasReply)> {
        let net = ctx.net.clone();
        let svc = self.clone();
        match cmd {
            Command::GetAlbum { album_id } => {
                tokio::spawn(async move {
                    let res = svc
                        .get_album(&net, &album_id)
                        .await
                        .map(ResponseData::AlbumDetail);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::GetArtist { artist_id } => {
                tokio::spawn(async move {
                    let res = svc
                        .get_artist(&net, &artist_id)
                        .await
                        .map(ResponseData::ArtistDetail);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::GetExternalPlaylist { playlist_id } => {
                tokio::spawn(async move {
                    let res = svc
                        .get_external_playlist(&net, &playlist_id)
                        .await
                        .map(ResponseData::PlaylistDetail);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::GetTrack { track_id } => {
                tokio::spawn(async move {
                    let res = svc
                        .get_track(&net, &track_id)
                        .await
                        .map(ResponseData::Track);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::SearchCatalog { query, limit } => {
                tokio::spawn(async move {
                    let res = svc
                        .search_catalog(&net, &query, limit)
                        .await
                        .map(ResponseData::CatalogSearch);
                    let _ = reply.send((seq, res));
                });
                None
            }
            other => Some((other, reply)),
        }
    }
}

fn map_net_err(err: NetError) -> IpcError {
    match err {
        NetError::NotAuthenticated => IpcError::NotAuthenticated,
        NetError::RateLimited { retry_after_secs } => IpcError::RateLimited { retry_after_secs },
        NetError::Api {
            status: 404,
            message,
        } => IpcError::NotFound { detail: message },
        other => IpcError::BackendUnavailable {
            detail: other.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use smoothie_protocol::{
        AlbumRef, AlbumSummary, ArtistRef, ArtistSummary, ContextUri, DeviceId, DeviceInfo, Offset,
        PlaylistSummary, RepeatMode, TrackUri, UserProfile,
    };

    use crate::builder::WritePlan;
    use crate::net::{RemotePlayback, RemotePlaylistMeta, RemoteQueue};
    use crate::store::{PlaylistWriteMeta, StoredPlaylistTrack};

    use super::*;

    #[derive(Clone, Default)]
    struct MockCatalogNet;

    fn sample_track() -> TrackSummary {
        TrackSummary {
            uri: TrackUri::from("spotify:track:synthetic_1"),
            linked_from_uri: None,
            isrc: None,
            name: "Synthetic Track".to_owned(),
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

    impl NetClient for MockCatalogNet {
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
            Ok(Vec::new())
        }
        async fn get_top_tracks(
            &self,
            _: &str,
            _: usize,
            _: PriorityLane,
        ) -> Result<Vec<TrackSummary>, NetError> {
            Ok(Vec::new())
        }
        async fn get_top_artists(
            &self,
            _: &str,
            _: usize,
            _: PriorityLane,
        ) -> Result<Vec<ArtistSummary>, NetError> {
            Ok(Vec::new())
        }
        async fn get_saved_albums(
            &self,
            _: usize,
            _: usize,
            _: PriorityLane,
        ) -> Result<Vec<AlbumSummary>, NetError> {
            Ok(Vec::new())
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
        async fn get_track(&self, id: &str, _: PriorityLane) -> Result<TrackSummary, NetError> {
            if id == "missing" {
                return Err(NetError::Api {
                    status: 404,
                    message: "not found".to_owned(),
                });
            }
            Ok(sample_track())
        }
        async fn fetch_album_tracks(
            &self,
            _: &AlbumId,
            _: PriorityLane,
        ) -> Result<Vec<TrackSummary>, NetError> {
            Ok(vec![sample_track()])
        }
        async fn get_album_detail(
            &self,
            id: &AlbumId,
            _: PriorityLane,
        ) -> Result<AlbumDetail, NetError> {
            Ok(AlbumDetail {
                album: AlbumSummary {
                    id: id.clone(),
                    name: "Synthetic Album".to_owned(),
                    artists: vec![],
                    release_year: Some(2024),
                    total_tracks: 1,
                    cover_url: None,
                },
                album_type: Some("album".to_owned()),
                label: Some("Synthetic Records".to_owned()),
                tracks: vec![sample_track()],
            })
        }
        async fn get_artist_detail(
            &self,
            id: &ArtistId,
            _: PriorityLane,
        ) -> Result<ArtistDetail, NetError> {
            Ok(ArtistDetail {
                artist: ArtistSummary {
                    id: id.clone(),
                    name: "Synthetic Artist".to_owned(),
                    image_url: None,
                },
                albums: vec![AlbumSummary {
                    id: AlbumId::from("alb_1"),
                    name: "Synthetic Album".to_owned(),
                    artists: vec![],
                    release_year: Some(2024),
                    total_tracks: 1,
                    cover_url: None,
                }],
            })
        }
        async fn get_playlist_detail(
            &self,
            id: &PlaylistId,
            _: PriorityLane,
        ) -> Result<PlaylistDetail, NetError> {
            Ok(PlaylistDetail {
                playlist: PlaylistSummary {
                    id: id.clone(),
                    name: "External Mix".to_owned(),
                    owner_name: "synthetic_owner".to_owned(),
                    snapshot_id: "snap_ext".to_owned(),
                    track_count: 1,
                    public: Some(true),
                    collaborative: false,
                    locked: false,
                    playback_prefs: None,
                    cover_url: None,
                },
                description: Some("External playlist".to_owned()),
                tracks: vec![sample_track()],
            })
        }
        async fn search_catalog(
            &self,
            query: &str,
            limit: usize,
            _: PriorityLane,
        ) -> Result<CatalogSearchResults, NetError> {
            assert!(limit <= SEARCH_MAX_LIMIT);
            Ok(CatalogSearchResults {
                query: query.to_owned(),
                tracks: vec![sample_track()],
                albums: vec![],
                artists: vec![],
                playlists: vec![],
            })
        }
        async fn list_user_playlists(
            &self,
            _: PriorityLane,
        ) -> Result<Vec<RemotePlaylistMeta>, NetError> {
            Ok(Vec::new())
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
    async fn catalog_service_resolves_views_validates_inputs_and_maps_404() {
        let net = MockCatalogNet;
        let svc = CatalogService::new();

        let alb = svc.get_album(&net, &AlbumId::from("alb_1")).await.unwrap();
        assert_eq!(alb.tracks.len(), 1);
        assert_eq!(alb.label.as_deref(), Some("Synthetic Records"));

        let art = svc
            .get_artist(&net, &ArtistId::from("art_1"))
            .await
            .unwrap();
        assert_eq!(art.albums.len(), 1);

        let pl = svc
            .get_external_playlist(&net, &PlaylistId::from("pl_ext"))
            .await
            .unwrap();
        assert_eq!(pl.tracks.len(), 1);

        let tr = svc.get_track(&net, "synthetic_1").await.unwrap();
        assert_eq!(tr.name, "Synthetic Track");

        assert!(matches!(
            svc.get_track(&net, "missing").await,
            Err(IpcError::NotFound { .. })
        ));
        assert!(matches!(
            svc.search_catalog(&net, "   ", 10).await,
            Err(IpcError::InvalidArgument { .. })
        ));

        let search = svc.search_catalog(&net, "synth", 50).await.unwrap();
        assert_eq!(search.tracks.len(), 1);
    }
}
