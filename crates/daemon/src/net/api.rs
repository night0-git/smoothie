//! Narrow `NetClient` trait and Spotify Web API JSON parsers.

use std::future::Future;

use serde_json::Value;
use smoothie_protocol::{
    AlbumDetail, AlbumId, AlbumRef, AlbumSummary, ArtistDetail, ArtistId, ArtistRef, ArtistSummary,
    CatalogSearchResults, ContextUri, DeviceId, DeviceInfo, FollowedArtistsPage, MediaType, Offset,
    PlaylistDetail, PlaylistId, RepeatMode, TrackSummary, TrackUri, UserProfile,
};

use crate::builder::WritePlan;
use crate::net::{NetError, PriorityLane};
use crate::store::{PlaylistWriteMeta, StoredPlaylistTrack};

/// Strict `fields=` mask applied on `GET /playlists/{id}/items` to cut payload size while retaining
/// canonical track, artist, album, relink, and ISRC identifiers.
pub const PLAYLIST_ITEMS_FIELDS: &str = "total,next,items(added_at,is_local,item(uri,linked_from(uri),external_ids(isrc),name,duration_ms,explicit,album(id,name,release_date,images(url)),artists(id,name)))";

/// Parsed `GET /me/player` playback snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemotePlayback {
    pub is_playing: bool,
    pub progress_ms: u64,
    pub timestamp_ms: i64,
    pub shuffle: bool,
    pub repeat: RepeatMode,
    pub device: Option<DeviceInfo>,
    pub context_uri: Option<ContextUri>,
    pub item: Option<TrackSummary>,
}

/// Parsed `GET /me/player/queue` snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteQueue {
    pub currently_playing: Option<TrackSummary>,
    pub queue: Vec<TrackSummary>,
}

/// Summary playlist row returned by `GET /me/playlists` for `snapshot_id` delta sync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemotePlaylistMeta {
    pub meta: PlaylistWriteMeta,
    pub track_count: u32,
}

/// Narrow async boundary between daemon subsystems (`sync`, `ipc`) and Spotify Web API I/O.
///
/// Implemented by `SpotifyNetClient` in production and mocked in unit tests.
pub trait NetClient: Send + Sync {
    /// Lists visible Spotify Connect devices (`GET /me/player/devices`).
    fn list_devices(&self) -> impl Future<Output = Result<Vec<DeviceInfo>, NetError>> + Send;

    /// Fetches the authenticated Spotify user profile (`GET /me`).
    fn get_current_user_profile(
        &self,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<UserProfile, NetError>> + Send;

    /// Fetches the current playback state (`GET /me/player`), returning `None` on HTTP 204.
    fn get_playback_state(
        &self,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<Option<RemotePlayback>, NetError>> + Send;

    /// Fetches the active playback queue (`GET /me/player/queue`).
    fn get_player_queue(
        &self,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<RemoteQueue, NetError>> + Send;

    /// Transfers active playback to `device_id` (`PUT /me/player`).
    fn transfer_playback(
        &self,
        device_id: &DeviceId,
        play: bool,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Starts playback of `uris` with explicit `offset` and `position_ms` (`PUT /me/player/play`).
    fn play_uris(
        &self,
        device_id: Option<&DeviceId>,
        uris: &[TrackUri],
        offset: usize,
        position_ms: u64,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Starts playback of `context_uri` with optional `offset` and `position_ms`.
    fn play_context(
        &self,
        device_id: Option<&DeviceId>,
        context_uri: &ContextUri,
        offset: Option<&Offset>,
        position_ms: u64,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Pauses playback (`PUT /me/player/pause`).
    fn pause(
        &self,
        device_id: Option<&DeviceId>,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Resumes playback (`PUT /me/player/play` with no body).
    fn resume(
        &self,
        device_id: Option<&DeviceId>,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Skips to the next track (`POST /me/player/next`).
    fn next_track(
        &self,
        device_id: Option<&DeviceId>,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Skips to the previous track (`POST /me/player/previous`).
    fn prev_track(
        &self,
        device_id: Option<&DeviceId>,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Seeks to `position_ms` (`PUT /me/player/seek`).
    fn seek(
        &self,
        device_id: Option<&DeviceId>,
        position_ms: u64,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Sets playback volume percentage `0..=100` (`PUT /me/player/volume`).
    fn set_volume(
        &self,
        device_id: Option<&DeviceId>,
        pct: u8,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Enables or disables shuffle (`PUT /me/player/shuffle`).
    fn set_shuffle(
        &self,
        device_id: Option<&DeviceId>,
        enabled: bool,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Sets repeat mode (`PUT /me/player/repeat`).
    fn set_repeat(
        &self,
        device_id: Option<&DeviceId>,
        mode: RepeatMode,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Fetches recently played tracks (`GET /me/player/recently-played`).
    fn get_recently_played(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<TrackSummary>, NetError>> + Send;

    /// Fetches the user's top tracks (`GET /me/top/tracks`).
    fn get_top_tracks(
        &self,
        time_range: &str,
        limit: usize,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<Vec<TrackSummary>, NetError>> + Send;

    /// Fetches the user's top artists (`GET /me/top/artists`).
    fn get_top_artists(
        &self,
        time_range: &str,
        limit: usize,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<Vec<ArtistSummary>, NetError>> + Send;

    /// Fetches a page of the user's saved albums (`GET /me/albums`).
    fn get_saved_albums(
        &self,
        limit: usize,
        offset: usize,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<Vec<AlbumSummary>, NetError>> + Send;

    /// Fetches a cursor-paginated page of followed artists (`GET /me/following?type=artist`).
    fn get_followed_artists(
        &self,
        limit: usize,
        after: Option<&str>,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<FollowedArtistsPage, NetError>> + Send;

    /// Fetches a single track by Spotify track ID (`GET /tracks/{id}`).
    fn get_track(
        &self,
        track_id: &str,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<TrackSummary, NetError>> + Send;

    /// Fetches all tracks in an album (`GET /albums/{id}` + paginated `/albums/{id}/tracks`),
    /// hydrating album metadata onto every track.
    fn fetch_album_tracks(
        &self,
        album_id: &AlbumId,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<Vec<TrackSummary>, NetError>> + Send;

    /// Fetches a full album detail page (`GET /albums/{id}` + paginated `/albums/{id}/tracks`).
    fn get_album_detail(
        &self,
        album_id: &AlbumId,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<AlbumDetail, NetError>> + Send;

    /// Fetches an artist profile (`GET /artists/{id}`) and discography (`GET /artists/{id}/albums`).
    fn get_artist_detail(
        &self,
        artist_id: &ArtistId,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<ArtistDetail, NetError>> + Send;

    /// Fetches an external playlist detail page (`GET /playlists/{id}` + items).
    fn get_playlist_detail(
        &self,
        playlist_id: &PlaylistId,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<PlaylistDetail, NetError>> + Send;

    /// Searches Spotify's online catalog (`GET /search?type=track,album,artist,playlist`).
    fn search_catalog(
        &self,
        query: &str,
        limit: usize,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<CatalogSearchResults, NetError>> + Send;

    /// Lists all playlists in the user's library (`GET /me/playlists`).
    fn list_user_playlists(
        &self,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<Vec<RemotePlaylistMeta>, NetError>> + Send;

    /// Fetches all tracks in `playlist_id` using `PLAYLIST_ITEMS_FIELDS` projection.
    fn fetch_playlist_items(
        &self,
        playlist_id: &PlaylistId,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<Vec<StoredPlaylistTrack>, NetError>> + Send;

    /// Fetches all saved/liked tracks (`GET /me/tracks`).
    fn fetch_liked_tracks(
        &self,
        lane: PriorityLane,
    ) -> impl Future<Output = Result<Vec<StoredPlaylistTrack>, NetError>> + Send;

    /// Creates a new playlist via `POST /me/playlists`.
    fn create_playlist(
        &self,
        name: &str,
        description: &str,
        public: bool,
    ) -> impl Future<Output = Result<PlaylistWriteMeta, NetError>> + Send;

    /// Executes a planned sequence of playlist mutations against `/playlists/{id}/items`,
    /// chaining write-returned `snapshot_id`s across steps and returning the final snapshot.
    fn apply_playlist_write_plan(
        &self,
        playlist_id: &PlaylistId,
        initial_snapshot_id: Option<&str>,
        plan: &WritePlan,
    ) -> impl Future<Output = Result<String, NetError>> + Send;

    /// Updates playlist metadata (`PUT /playlists/{id}`).
    fn update_playlist_details(
        &self,
        playlist_id: &PlaylistId,
        name: Option<&str>,
        description: Option<&str>,
        public: Option<bool>,
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Saves one or more Spotify URIs to the user's library (`PUT /me/library`).
    fn save_to_library(&self, uris: &[String])
    -> impl Future<Output = Result<(), NetError>> + Send;

    /// Removes one or more Spotify URIs from the user's library (`DELETE /me/library`).
    fn remove_from_library(
        &self,
        uris: &[String],
    ) -> impl Future<Output = Result<(), NetError>> + Send;

    /// Checks whether each Spotify URI is saved in the user's library (`GET /me/library/contains`).
    fn check_library_contains(
        &self,
        uris: &[String],
    ) -> impl Future<Output = Result<Vec<bool>, NetError>> + Send;

    /// Searches Spotify's track catalog (`GET /search?type=track`).
    fn search_tracks(
        &self,
        query: &str,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<TrackSummary>, NetError>> + Send;
}

/// Parses a Spotify track JSON object into a normalized `TrackSummary`.
///
/// Returns `None` for non-track items (episodes, local files, or missing URIs).
pub(crate) fn parse_track_value(val: &Value) -> Option<TrackSummary> {
    parse_track_with_album_fallback(val, None, None, None)
}

/// Parses a Spotify track or simplified album track JSON object, falling back to the
/// enclosing album metadata when Spotify's simplified track object omits `album`.
pub(crate) fn parse_track_with_album_fallback(
    val: &Value,
    fallback_album: Option<&AlbumRef>,
    fallback_release_year: Option<u16>,
    fallback_cover_url: Option<&str>,
) -> Option<TrackSummary> {
    let obj = val.as_object()?;
    let uri = obj.get("uri")?.as_str()?;
    if !uri.starts_with("spotify:track:") {
        return None;
    }

    let linked_from_uri = obj
        .get("linked_from")
        .and_then(|lf| lf.get("uri"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(TrackUri::from);

    let isrc = obj
        .get("external_ids")
        .and_then(|ext| ext.get("isrc"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();

    let artists = obj
        .get("artists")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|a| {
                    let aname = a.get("name")?.as_str()?.to_owned();
                    let id = a
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(ArtistId::from);
                    Some(ArtistRef { id, name: aname })
                })
                .collect()
        })
        .unwrap_or_default();

    let album_obj = obj.get("album").and_then(Value::as_object);
    let album = match album_obj {
        Some(a) => AlbumRef {
            id: a
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(AlbumId::from),
            name: a
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        },
        None => fallback_album.cloned().unwrap_or(AlbumRef {
            id: None,
            name: String::new(),
        }),
    };

    let release_year = album_obj
        .and_then(|a| a.get("release_date"))
        .and_then(Value::as_str)
        .and_then(|d| d.get(..4))
        .and_then(|y| y.parse::<u16>().ok())
        .or(fallback_release_year);

    let cover_url = album_obj
        .and_then(|a| a.get("images"))
        .and_then(Value::as_array)
        .and_then(|imgs| imgs.first())
        .and_then(|img| img.get("url"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| fallback_cover_url.map(str::to_owned));

    let duration_ms = obj.get("duration_ms").and_then(Value::as_u64).unwrap_or(0);
    let explicit = obj
        .get("explicit")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    Some(TrackSummary {
        uri: TrackUri::from(uri),
        media_type: MediaType::Track,
        linked_from_uri,
        isrc,
        name,
        artists,
        album,
        duration_ms,
        explicit,
        release_year,
        cover_url,
    })
}

/// Parses a playable Spotify Web API item (track, podcast episode, local file, audiobook,
/// or future `spotify:` entity) from playback and queue responses.
pub(crate) fn parse_playable_item_value(val: &Value) -> Option<TrackSummary> {
    if let Some(track) = parse_track_value(val) {
        return Some(track);
    }

    let obj = val.as_object()?;
    let uri = obj.get("uri")?.as_str()?;
    if uri.is_empty() || !uri.starts_with("spotify:") {
        return None;
    }

    let entity_type = obj.get("type").and_then(Value::as_str);
    let media_type = MediaType::from_uri_and_entity(uri, entity_type);

    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();

    let show_obj = obj.get("show").and_then(Value::as_object);
    let audiobook_obj = obj.get("audiobook").and_then(Value::as_object);
    let mut artists: Vec<ArtistRef> = obj
        .get("artists")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|a| {
                    let aname = a.get("name")?.as_str()?.to_owned();
                    let id = a
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(ArtistId::from);
                    Some(ArtistRef { id, name: aname })
                })
                .collect()
        })
        .unwrap_or_default();
    if artists.is_empty() {
        let publisher = show_obj
            .and_then(|s| s.get("publisher"))
            .or_else(|| audiobook_obj.and_then(|ab| ab.get("publisher")))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        if let Some(pub_name) = publisher {
            artists.push(ArtistRef {
                id: None,
                name: pub_name.to_owned(),
            });
        }
    }

    let album_obj = obj.get("album").and_then(Value::as_object);
    let album = if let Some(a) = album_obj {
        AlbumRef {
            id: a
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(AlbumId::from),
            name: a
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        }
    } else if let Some(parent) = show_obj.or(audiobook_obj) {
        AlbumRef {
            id: None,
            name: parent
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        }
    } else {
        AlbumRef {
            id: None,
            name: String::new(),
        }
    };

    let release_year = obj
        .get("release_date")
        .or_else(|| album_obj.and_then(|a| a.get("release_date")))
        .and_then(Value::as_str)
        .and_then(|d| d.get(..4))
        .and_then(|y| y.parse::<u16>().ok());

    let first_image_url = |container: Option<&serde_json::Map<String, Value>>| {
        container
            .and_then(|m| m.get("images"))
            .and_then(Value::as_array)
            .and_then(|imgs| imgs.first())
            .and_then(|img| img.get("url"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let cover_url = first_image_url(Some(obj))
        .or_else(|| first_image_url(album_obj))
        .or_else(|| first_image_url(show_obj))
        .or_else(|| first_image_url(audiobook_obj));

    let duration_ms = obj.get("duration_ms").and_then(Value::as_u64).unwrap_or(0);
    let explicit = obj
        .get("explicit")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    Some(TrackSummary {
        uri: TrackUri::from(uri),
        media_type,
        linked_from_uri: None,
        isrc: None,
        name,
        artists,
        album,
        duration_ms,
        explicit,
        release_year,
        cover_url,
    })
}

pub(crate) fn parse_device_value(val: &Value) -> Option<DeviceInfo> {
    let obj = val.as_object()?;
    let id = obj.get("id").and_then(Value::as_str)?;
    Some(DeviceInfo {
        id: DeviceId::from(id),
        name: obj
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        device_type: obj
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("Unknown")
            .to_owned(),
        is_active: obj
            .get("is_active")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        is_local: false,
        is_restricted: obj
            .get("is_restricted")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        volume_pct: obj
            .get("volume_percent")
            .and_then(Value::as_u64)
            .map(|v| v.min(100) as u8),
        supports_volume: obj.get("supports_volume").and_then(Value::as_bool),
    })
}

pub(crate) fn parse_playlist_meta_value(val: &Value) -> Option<RemotePlaylistMeta> {
    let obj = val.as_object()?;
    let id = obj.get("id")?.as_str()?;
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let owner_name = val
        .pointer("/owner/display_name")
        .or_else(|| val.pointer("/owner/id"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let snapshot_id = obj
        .get("snapshot_id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let track_count = val
        .pointer("/items/total")
        .or_else(|| val.pointer("/tracks/total"))
        .and_then(Value::as_u64)
        .unwrap_or(0) as u32;
    let public = obj.get("public").and_then(Value::as_bool);
    let collaborative = obj
        .get("collaborative")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let cover_url = obj
        .get("images")
        .and_then(Value::as_array)
        .and_then(|imgs| imgs.first())
        .and_then(|img| img.get("url"))
        .and_then(Value::as_str)
        .map(str::to_owned);

    Some(RemotePlaylistMeta {
        meta: PlaylistWriteMeta {
            id: PlaylistId::from(id),
            name,
            owner_name,
            snapshot_id,
            public,
            collaborative,
            cover_url,
        },
        track_count,
    })
}

pub(crate) fn parse_playlist_item_entry(val: &Value) -> Option<StoredPlaylistTrack> {
    if val
        .get("is_local")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return None;
    }
    let item_val = val.get("item").or_else(|| val.get("track"))?;
    let track = parse_track_value(item_val)?;
    let added_at = val
        .get("added_at")
        .and_then(Value::as_str)
        .map(str::to_owned);
    Some(StoredPlaylistTrack { track, added_at })
}

pub(crate) fn parse_remote_playback(val: &Value) -> RemotePlayback {
    let repeat = val
        .get("repeat_state")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<RepeatMode>().ok())
        .unwrap_or(RepeatMode::Off);
    let device = val.get("device").and_then(parse_device_value);
    let context_uri = val
        .pointer("/context/uri")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ContextUri::from);
    let item = val.get("item").and_then(parse_playable_item_value);

    RemotePlayback {
        is_playing: val
            .get("is_playing")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        progress_ms: val.get("progress_ms").and_then(Value::as_u64).unwrap_or(0),
        timestamp_ms: val.get("timestamp").and_then(Value::as_i64).unwrap_or(0),
        shuffle: val
            .get("shuffle_state")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        repeat,
        device,
        context_uri,
        item,
    }
}

pub(crate) fn parse_remote_queue(val: &Value) -> RemoteQueue {
    let currently_playing = val
        .get("currently_playing")
        .and_then(parse_playable_item_value);
    let queue = val
        .get("queue")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(parse_playable_item_value).collect())
        .unwrap_or_default();
    RemoteQueue {
        currently_playing,
        queue,
    }
}

pub(crate) fn parse_user_profile(val: &Value) -> Result<UserProfile, NetError> {
    let id = val
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| NetError::Api {
            status: 502,
            message: "GET /me response missing user id".to_owned(),
        })?
        .to_owned();
    let display_name = val
        .get("display_name")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let avatar_url = val
        .get("images")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|img| img.get("url"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let product = val
        .get("product")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let country = val
        .get("country")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    Ok(UserProfile {
        id,
        display_name,
        avatar_url,
        product,
        country,
    })
}

pub(crate) fn parse_album_summary(val: &Value) -> Option<AlbumSummary> {
    let obj = val.as_object()?;
    let id = obj
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())?;
    let name = obj.get("name").and_then(Value::as_str).unwrap_or("");
    let artists = obj
        .get("artists")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|a| {
                    let name = a.get("name").and_then(Value::as_str)?.to_owned();
                    let id = a
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(ArtistId::from);
                    Some(ArtistRef { id, name })
                })
                .collect()
        })
        .unwrap_or_default();
    let release_year = obj
        .get("release_date")
        .and_then(Value::as_str)
        .and_then(|s| s.get(0..4))
        .and_then(|y| y.parse::<u16>().ok());
    let total_tracks = obj.get("total_tracks").and_then(Value::as_u64).unwrap_or(0) as u32;
    let cover_url = obj
        .get("images")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|img| img.get("url"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    Some(AlbumSummary {
        id: AlbumId::from(id),
        name: name.to_owned(),
        artists,
        release_year,
        total_tracks,
        cover_url,
    })
}

pub(crate) fn parse_artist_summary(val: &Value) -> Option<ArtistSummary> {
    let obj = val.as_object()?;
    let id = obj
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())?;
    let name = obj.get("name").and_then(Value::as_str).unwrap_or("");
    let image_url = obj
        .get("images")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|img| img.get("url"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    Some(ArtistSummary {
        id: ArtistId::from(id),
        name: name.to_owned(),
        image_url,
    })
}
