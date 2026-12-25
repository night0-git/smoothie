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
        other => IpcError::BackendUnavailable {
            detail: other.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use smoothie_protocol::{
        AlbumDetail, AlbumId, AlbumRef, ArtistDetail, ArtistId, ArtistRef, CatalogSearchResults,
        ContextUri, DeviceId, DeviceInfo, Offset, PlaylistDetail, RepeatMode, TrackUri,
        UserProfile,
    };

    use crate::builder::WritePlan;
    use crate::net::{RemotePlayback, RemotePlaylistMeta, RemoteQueue};
    use crate::store::{PlaylistWriteMeta, StoredPlaylistTrack};

    use super::*;

    #[derive(Clone, Default)]
    struct MockHistoryNet {
        saved: Arc<Mutex<Vec<String>>>,
        updated_playlists: Arc<Mutex<Vec<PlaylistId>>>,
    }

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

    impl NetClient for MockHistoryNet {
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
        async fn get_recently_played(&self, limit: usize) -> Result<Vec<TrackSummary>, NetError> {
            assert!(limit <= HISTORY_PAGE_MAX_LIMIT);
            Ok(vec![sample_track()])
        }
        async fn get_top_tracks(
            &self,
            time_range: &str,
            limit: usize,
            _: PriorityLane,
        ) -> Result<Vec<TrackSummary>, NetError> {
            assert_eq!(time_range, "short_term");
            assert!(limit <= HISTORY_PAGE_MAX_LIMIT);
            Ok(vec![sample_track()])
        }
        async fn get_top_artists(
            &self,
            time_range: &str,
            limit: usize,
            _: PriorityLane,
        ) -> Result<Vec<ArtistSummary>, NetError> {
            assert_eq!(time_range, "long_term");
            assert!(limit <= HISTORY_PAGE_MAX_LIMIT);
            Ok(vec![ArtistSummary {
                id: ArtistId::from("art_1"),
                name: "Synthetic Artist".to_owned(),
                image_url: None,
            }])
        }
        async fn get_saved_albums(
            &self,
            limit: usize,
            _: usize,
            _: PriorityLane,
        ) -> Result<Vec<AlbumSummary>, NetError> {
            assert!(limit <= HISTORY_PAGE_MAX_LIMIT);
            Ok(vec![AlbumSummary {
                id: AlbumId::from("alb_1"),
                name: "Synthetic Album".to_owned(),
                artists: vec![],
                release_year: Some(2024),
                total_tracks: 10,
                cover_url: None,
            }])
        }
        async fn get_followed_artists(
            &self,
            limit: usize,
            _: Option<&str>,
            _: PriorityLane,
        ) -> Result<FollowedArtistsPage, NetError> {
            assert!(limit <= HISTORY_PAGE_MAX_LIMIT);
            Ok(FollowedArtistsPage {
                artists: vec![ArtistSummary {
                    id: ArtistId::from("art_1"),
                    name: "Synthetic Artist".to_owned(),
                    image_url: None,
                }],
                next_cursor: Some("art_1".to_owned()),
            })
        }
        async fn get_track(&self, _: &str, _: PriorityLane) -> Result<TrackSummary, NetError> {
            Ok(sample_track())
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
        ) -> Result<AlbumDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }
        async fn get_artist_detail(
            &self,
            _: &ArtistId,
            _: PriorityLane,
        ) -> Result<ArtistDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }
        async fn get_playlist_detail(
            &self,
            _: &PlaylistId,
            _: PriorityLane,
        ) -> Result<PlaylistDetail, NetError> {
            Err(NetError::NotAuthenticated)
        }
        async fn search_catalog(
            &self,
            query: &str,
            _: usize,
            _: PriorityLane,
        ) -> Result<CatalogSearchResults, NetError> {
            Ok(CatalogSearchResults {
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
            playlist_id: &PlaylistId,
            _: Option<&str>,
            _: Option<&str>,
            _: Option<bool>,
        ) -> Result<(), NetError> {
            self.updated_playlists
                .lock()
                .unwrap()
                .push(playlist_id.clone());
            Ok(())
        }
        async fn save_to_library(&self, uris: &[String]) -> Result<(), NetError> {
            self.saved.lock().unwrap().extend(uris.iter().cloned());
            Ok(())
        }
        async fn remove_from_library(&self, uris: &[String]) -> Result<(), NetError> {
            self.saved.lock().unwrap().retain(|u| !uris.contains(u));
            Ok(())
        }
        async fn check_library_contains(&self, uris: &[String]) -> Result<Vec<bool>, NetError> {
            let saved = self.saved.lock().unwrap();
            Ok(uris.iter().map(|u| saved.contains(u)).collect())
        }
        async fn search_tracks(&self, _: &str, _: usize) -> Result<Vec<TrackSummary>, NetError> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn history_service_serves_collections_mutations_and_validates_inputs() {
        let net = MockHistoryNet::default();
        let svc = HistoryService::new();

        assert_eq!(svc.get_recently_played(&net, 100).await.unwrap().len(), 1);
        assert_eq!(
            svc.get_top_tracks(&net, TopTimeRange::ShortTerm, 100)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            svc.get_top_artists(&net, TopTimeRange::LongTerm, 20)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(svc.get_saved_albums(&net, 20, 0).await.unwrap().len(), 1);

        let followed = svc.get_followed_artists(&net, 20, None).await.unwrap();
        assert_eq!(followed.artists.len(), 1);
        assert_eq!(followed.next_cursor.as_deref(), Some("art_1"));

        let uri = "spotify:track:synthetic_1".to_owned();
        svc.save_to_library(&net, std::slice::from_ref(&uri))
            .await
            .unwrap();
        assert_eq!(
            svc.check_library_contains(&net, std::slice::from_ref(&uri))
                .await
                .unwrap(),
            vec![true]
        );
        svc.remove_from_library(&net, std::slice::from_ref(&uri))
            .await
            .unwrap();
        assert_eq!(
            svc.check_library_contains(&net, std::slice::from_ref(&uri))
                .await
                .unwrap(),
            vec![false]
        );

        assert!(matches!(
            svc.save_to_library(&net, &[]).await,
            Err(IpcError::InvalidArgument { .. })
        ));
        assert!(matches!(
            svc.update_playlist_details(&net, &PlaylistId::from("pl_1"), None, None, None)
                .await,
            Err(IpcError::InvalidArgument { .. })
        ));
        svc.update_playlist_details(
            &net,
            &PlaylistId::from("pl_1"),
            Some("Renamed"),
            None,
            Some(false),
        )
        .await
        .unwrap();
        assert_eq!(net.updated_playlists.lock().unwrap().len(), 1);
    }
}
