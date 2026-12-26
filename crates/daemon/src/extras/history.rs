//! Personal listening history, saved Spotify collections, and playlist metadata mutations.
//!
//! Serves Recently Played (`GET /me/player/recently-played`), Top Tracks/Artists
//! (`GET /me/top/{tracks,artists}`), Saved Albums (`GET /me/albums`), Followed Artists
//! (`GET /me/following?type=artist`), unified library save/remove/contains (`/me/library`), and
//! playlist metadata edits (`PUT /playlists/{id}`) through `daemon::net` off the `DaemonCore`
//! actor loop.

use smoothie_protocol::{
    AlbumSummary, ArtistSummary, Command, FollowedArtistsPage, IpcError, PlaylistId, ResponseData,
    TopTimeRange, TrackSummary,
};

use crate::extras::{ExtrasContext, ExtrasReply, ExtrasService};
use crate::net::{NetClient, NetError, PriorityLane};

/// Maximum page size accepted by Spotify's history and personal library endpoints.
const HISTORY_PAGE_MAX_LIMIT: usize = 50;

/// Personal history and saved-collection service owned by `ExtrasHub`.
#[derive(Debug, Clone, Default)]
pub struct HistoryService;

impl HistoryService {
    /// Creates an idle `HistoryService` with no cold-start network I/O.
    pub fn new() -> Self {
        Self
    }

    /// Fetches recently played tracks (`GET /me/player/recently-played`).
    pub async fn get_recently_played<N: NetClient>(
        &self,
        net: &N,
        limit: usize,
    ) -> Result<Vec<TrackSummary>, IpcError> {
        net.get_recently_played(limit.clamp(1, HISTORY_PAGE_MAX_LIMIT))
            .await
            .map_err(map_net_err)
    }

    /// Fetches the user's top tracks (`GET /me/top/tracks`).
    pub async fn get_top_tracks<N: NetClient>(
        &self,
        net: &N,
        time_range: TopTimeRange,
        limit: usize,
    ) -> Result<Vec<TrackSummary>, IpcError> {
        net.get_top_tracks(
            time_range.as_str(),
            limit.clamp(1, HISTORY_PAGE_MAX_LIMIT),
            PriorityLane::Interactive,
        )
        .await
        .map_err(map_net_err)
    }

    /// Fetches the user's top artists (`GET /me/top/artists`).
    pub async fn get_top_artists<N: NetClient>(
        &self,
        net: &N,
        time_range: TopTimeRange,
        limit: usize,
    ) -> Result<Vec<ArtistSummary>, IpcError> {
        net.get_top_artists(
            time_range.as_str(),
            limit.clamp(1, HISTORY_PAGE_MAX_LIMIT),
            PriorityLane::Interactive,
        )
        .await
        .map_err(map_net_err)
    }

    /// Fetches a page of saved albums (`GET /me/albums`).
    pub async fn get_saved_albums<N: NetClient>(
        &self,
        net: &N,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<AlbumSummary>, IpcError> {
        net.get_saved_albums(
            limit.clamp(1, HISTORY_PAGE_MAX_LIMIT),
            offset,
            PriorityLane::Interactive,
        )
        .await
        .map_err(map_net_err)
    }

    /// Fetches a cursor-paginated page of followed artists (`GET /me/following?type=artist`).
    pub async fn get_followed_artists<N: NetClient>(
        &self,
        net: &N,
        limit: usize,
        after: Option<&str>,
    ) -> Result<FollowedArtistsPage, IpcError> {
        net.get_followed_artists(
            limit.clamp(1, HISTORY_PAGE_MAX_LIMIT),
            after,
            PriorityLane::Interactive,
        )
        .await
        .map_err(map_net_err)
    }

    /// Saves one or more Spotify URIs to the user's library (`PUT /me/library`).
    pub async fn save_to_library<N: NetClient>(
        &self,
        net: &N,
        uris: &[String],
    ) -> Result<(), IpcError> {
        validate_uris(uris)?;
        net.save_to_library(uris).await.map_err(map_net_err)
    }

    /// Removes one or more Spotify URIs from the user's library (`DELETE /me/library`).
    pub async fn remove_from_library<N: NetClient>(
        &self,
        net: &N,
        uris: &[String],
    ) -> Result<(), IpcError> {
        validate_uris(uris)?;
        net.remove_from_library(uris).await.map_err(map_net_err)
    }

    /// Checks whether each Spotify URI is saved in the user's library (`GET /me/library/contains`).
    pub async fn check_library_contains<N: NetClient>(
        &self,
        net: &N,
        uris: &[String],
    ) -> Result<Vec<bool>, IpcError> {
        validate_uris(uris)?;
        net.check_library_contains(uris).await.map_err(map_net_err)
    }

    /// Updates playlist metadata (`PUT /playlists/{id}`).
    pub async fn update_playlist_details<N: NetClient>(
        &self,
        net: &N,
        playlist_id: &PlaylistId,
        name: Option<&str>,
        description: Option<&str>,
        public: Option<bool>,
    ) -> Result<(), IpcError> {
        if playlist_id.as_str().trim().is_empty() {
            return Err(IpcError::InvalidArgument {
                detail: "playlist_id must not be empty".to_owned(),
            });
        }
        if name.is_none() && description.is_none() && public.is_none() {
            return Err(IpcError::InvalidArgument {
                detail: "at least one playlist detail field must be provided".to_owned(),
            });
        }
        net.update_playlist_details(playlist_id, name, description, public)
            .await
            .map_err(map_net_err)
    }
}

impl<N: NetClient + Clone + Send + Sync + 'static> ExtrasService<N> for HistoryService {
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
            Command::GetRecentlyPlayed { limit } => {
                tokio::spawn(async move {
                    let res = svc
                        .get_recently_played(&net, limit)
                        .await
                        .map(ResponseData::Tracks);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::GetTopTracks { time_range, limit } => {
                tokio::spawn(async move {
                    let res = svc
                        .get_top_tracks(&net, time_range, limit)
                        .await
                        .map(ResponseData::Tracks);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::GetTopArtists { time_range, limit } => {
                tokio::spawn(async move {
                    let res = svc
                        .get_top_artists(&net, time_range, limit)
                        .await
                        .map(ResponseData::Artists);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::GetSavedAlbums { limit, offset } => {
                tokio::spawn(async move {
                    let res = svc
                        .get_saved_albums(&net, limit, offset)
                        .await
                        .map(ResponseData::Albums);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::GetFollowedArtists { limit, after } => {
                tokio::spawn(async move {
                    let res = svc
                        .get_followed_artists(&net, limit, after.as_deref())
                        .await
                        .map(ResponseData::FollowedArtists);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::SaveToLibrary { uris } => {
                tokio::spawn(async move {
                    let res = svc
                        .save_to_library(&net, &uris)
                        .await
                        .map(|()| ResponseData::Ack);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::RemoveFromLibrary { uris } => {
                tokio::spawn(async move {
                    let res = svc
                        .remove_from_library(&net, &uris)
                        .await
                        .map(|()| ResponseData::Ack);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::CheckLibraryContains { uris } => {
                tokio::spawn(async move {
                    let res = svc
                        .check_library_contains(&net, &uris)
                        .await
                        .map(ResponseData::LibraryContains);
                    let _ = reply.send((seq, res));
                });
                None
            }
            Command::UpdatePlaylistDetails {
                playlist_id,
                name,
                description,
                public,
            } => {
                tokio::spawn(async move {
                    let res = svc
                        .update_playlist_details(
                            &net,
                            &playlist_id,
                            name.as_deref(),
                            description.as_deref(),
                            public,
                        )
                        .await
                        .map(|()| ResponseData::Ack);
                    let _ = reply.send((seq, res));
                });
                None
            }
            other => Some((other, reply)),
        }
    }
}

fn validate_uris(uris: &[String]) -> Result<(), IpcError> {
    if uris.is_empty() || uris.iter().any(|u| u.trim().is_empty()) {
        return Err(IpcError::InvalidArgument {
            detail: "uris must contain at least one non-empty Spotify URI".to_owned(),
        });
    }
    Ok(())
}

fn map_net_err(err: NetError) -> IpcError {
    match err {
        NetError::NotAuthenticated => IpcError::NotAuthenticated,
        NetError::RateLimited { retry_after_secs } => IpcError::RateLimited { retry_after_secs },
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
