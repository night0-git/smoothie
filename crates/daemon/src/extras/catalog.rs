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
