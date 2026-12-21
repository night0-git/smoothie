//! Client-to-daemon `Command` requests and structured `ResponseData` replies.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::ids::{
    AlbumId, ArtistId, ContextUri, DeviceId, PlaylistId, SnapshotId, StageId, TrackUri,
};
use crate::types::{
    AlbumDetail, AlbumSummary, ArtistDetail, ArtistSummary, BrowseHome, BuilderOp,
    CatalogSearchResults, ContextPlaybackPrefs, DaemonSnapshot, DeviceInfo, FollowedArtistsPage,
    HealthTelemetry, LyricsResult, Offset, PlaybackSettings, PlaylistDetail, PlaylistDiffPreview,
    PlaylistSetOp, PlaylistSummary, QueueSlice, QueueSummary, RepeatMode, SessionSnapshotSummary,
    StageSummary, TopTimeRange, TrackSummary, UserProfile,
};

/// Typed commands accepted by the daemon over local IPC.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Command {
    // --- System & Auth ---
    GetSnapshot,
    GetHealthAndTelemetry,
    GetPlaybackSettings,
    SetPlaybackSettings {
        settings: PlaybackSettings,
    },
    /// Returns the cached Spotify account profile, optionally forcing a live `GET /me` refresh.
    GetUserProfile {
        #[serde(default)]
        force_refresh: bool,
    },
    /// Resolves a cover art URL to a local cached file path under `smoothied`'s LRU art cache.
    GetCoverArt {
        url: String,
    },
    /// Resolves synced or plain lyrics for a track from `smoothied`'s local cache or external
    /// lyrics provider.
    GetLyrics {
        track_uri: TrackUri,
        title: String,
        artist: String,
        #[serde(default)]
        album: Option<String>,
        #[serde(default)]
        duration_ms: Option<u64>,
        #[serde(default)]
        force_refresh: bool,
    },
    /// Returns aggregated Home / Browse shelves composed from working 2026 Personal Web API
    /// endpoints, served from a short-TTL cache unless `force_refresh` is set.
    GetBrowseHome {
        #[serde(default)]
        force_refresh: bool,
    },
    /// Fetches an album detail page (`GET /albums/{id}` and track list).
    GetAlbum {
        album_id: AlbumId,
    },
    /// Fetches an artist detail page (`GET /artists/{id}` and discography).
    GetArtist {
        artist_id: ArtistId,
    },
    /// Fetches an external playlist detail page (`GET /playlists/{id}` and items).
    GetExternalPlaylist {
        playlist_id: PlaylistId,
    },
    /// Fetches a single track by Spotify track ID (`GET /tracks/{id}`).
    GetTrack {
        track_id: String,
    },
    /// Searches Spotify's online catalog (`GET /search`, 10-result Personal tier cap).
    SearchCatalog {
        query: String,
        #[serde(default = "default_catalog_search_limit")]
        limit: usize,
    },
    /// Fetches recently played tracks (`GET /me/player/recently-played`).
    GetRecentlyPlayed {
        #[serde(default = "default_history_limit")]
        limit: usize,
    },
    /// Fetches the user's top tracks (`GET /me/top/tracks`).
    GetTopTracks {
        #[serde(default)]
        time_range: TopTimeRange,
        #[serde(default = "default_history_limit")]
        limit: usize,
    },
    /// Fetches the user's top artists (`GET /me/top/artists`).
    GetTopArtists {
        #[serde(default)]
        time_range: TopTimeRange,
        #[serde(default = "default_history_limit")]
        limit: usize,
    },
    /// Fetches a page of the user's saved albums (`GET /me/albums`).
    GetSavedAlbums {
        #[serde(default = "default_history_limit")]
        limit: usize,
        #[serde(default)]
        offset: usize,
    },
    /// Fetches a cursor-paginated page of followed artists (`GET /me/following?type=artist`).
    GetFollowedArtists {
        #[serde(default = "default_history_limit")]
        limit: usize,
        #[serde(default)]
        after: Option<String>,
    },
    /// Saves one or more Spotify URIs to the user's library (`PUT /me/library`).
    SaveToLibrary {
        uris: Vec<String>,
    },
    /// Removes one or more Spotify URIs from the user's library (`DELETE /me/library`).
    RemoveFromLibrary {
        uris: Vec<String>,
    },
    /// Checks whether each Spotify URI is saved in the user's library (`GET /me/library/contains`).
    CheckLibraryContains {
        uris: Vec<String>,
    },
    /// Updates playlist metadata (`PUT /playlists/{id}`).
    UpdatePlaylistDetails {
        playlist_id: PlaylistId,
        #[serde(default)]
        name: Option<String>,
        #[serde(default)]
        description: Option<String>,
        #[serde(default)]
        public: Option<bool>,
    },
    StartOAuthLogin {
        #[serde(default)]
        client_id: Option<String>,
        #[serde(default)]
        redirect_uri: Option<String>,
    },
    ShutdownDaemon,

    // --- Transport ---
    PlayTracks {
        uris: Vec<TrackUri>,
        #[serde(default)]
        offset: usize,
        #[serde(default)]
        position_ms: u64,
    },
    PlayContext {
        context_uri: ContextUri,
        #[serde(default)]
        offset: Option<Offset>,
        #[serde(default)]
        position_ms: u64,
        /// When true, restore the last saved track and position for this context if available.
        #[serde(default)]
        resume_saved: bool,
        /// When true, apply the context's saved shuffle/repeat preferences from SQLite.
        #[serde(default = "default_true")]
        apply_saved_prefs: bool,
    },
    Pause,
    Resume,
    TogglePlay,
    Next,
    Prev,
    Seek {
        position_ms: u64,
    },
    SetVolume {
        pct: u8,
    },
    SetShuffle {
        enabled: bool,
    },
    SetRepeat {
        mode: RepeatMode,
    },

    // --- Sync & Devices ---
    ListDevices,
    ClaimLocal,
    TransferTo {
        device_id: DeviceId,
        /// When true, materialize local custom queue edits onto the destination device.
        #[serde(default = "default_true")]
        handoff_queue: bool,
    },
    ReconcileNow,
    ListSessionSnapshots,
    ResumeSessionSnapshot {
        id: SnapshotId,
    },

    // --- Queue ---
    GetQueueSlice {
        offset: usize,
        limit: usize,
    },
    QueueInsertNext {
        uris: Vec<TrackUri>,
    },
    QueueAppend {
        uris: Vec<TrackUri>,
    },
    QueueRemove {
        indices: Vec<usize>,
    },
    QueueMove {
        from: usize,
        to: usize,
    },
    QueueTransform {
        ops: Vec<BuilderOp>,
    },
    QueueSetLoopManual {
        enabled: bool,
    },
    /// Drains immutable external Spotify `source: "queue"` items on the active local backend
    /// and restores the current track and position.
    QueueClearExternal,
    QueueUndo,
    QueueRedo,
    QueueSaveAsPlaylist {
        name: String,
        #[serde(default)]
        public: bool,
    },

    // --- Library (Local SQLite) ---
    SearchLibrary {
        query: String,
        limit: usize,
    },
    ListPlaylists,
    GetPlaylistTracks {
        playlist_id: PlaylistId,
    },
    /// Returns the user's locally synced Liked Songs from SQLite in reverse-chronological order.
    GetLikedTracks,
    TriggerLibrarySync {
        #[serde(default)]
        force_full: bool,
    },
    SetPlaylistLocked {
        playlist_id: PlaylistId,
        locked: bool,
    },
    GetContextPrefs {
        context_uri: ContextUri,
    },
    SetContextPrefs {
        context_uri: ContextUri,
        prefs: ContextPlaybackPrefs,
    },

    // --- Playlist Staging ---
    StageOpen {
        playlist_id: PlaylistId,
    },
    StageGetTracks {
        stage_id: StageId,
        offset: usize,
        limit: usize,
    },
    StageTransform {
        stage_id: StageId,
        ops: Vec<BuilderOp>,
    },
    StageSetOp {
        stage_id: StageId,
        op: PlaylistSetOp,
        other_playlist_id: PlaylistId,
    },
    StageUndo {
        stage_id: StageId,
    },
    StageRedo {
        stage_id: StageId,
    },
    StagePreviewDiff {
        stage_id: StageId,
    },
    StageCommit {
        stage_id: StageId,
    },
    StageDiscard {
        stage_id: StageId,
    },
}

/// Classifies whether executing a `Command` stays local or may trigger external network egress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandEgress {
    /// Reads or mutates daemon-local state (SQLite, RAM, IPC) with zero external network traffic.
    LocalOnly,
    /// Uses local playback transport when `LocalActive`, or Spotify Web API when `RemoteActive`.
    RouteDependent,
    /// Explicitly performs Spotify Web API or OAuth network I/O.
    Network,
}

impl Command {
    /// Returns the expected external network egress class for this command.
    pub fn egress(&self) -> CommandEgress {
        match self {
            Self::GetSnapshot
            | Self::GetHealthAndTelemetry
            | Self::GetPlaybackSettings
            | Self::SetPlaybackSettings { .. }
            | Self::ShutdownDaemon
            | Self::ListSessionSnapshots
            | Self::GetQueueSlice { .. }
            | Self::QueueInsertNext { .. }
            | Self::QueueAppend { .. }
            | Self::QueueRemove { .. }
            | Self::QueueMove { .. }
            | Self::QueueTransform { .. }
            | Self::QueueSetLoopManual { .. }
            | Self::QueueClearExternal
            | Self::QueueUndo
            | Self::QueueRedo
            | Self::SearchLibrary { .. }
            | Self::ListPlaylists
            | Self::GetPlaylistTracks { .. }
            | Self::GetLikedTracks
            | Self::SetPlaylistLocked { .. }
            | Self::GetContextPrefs { .. }
            | Self::SetContextPrefs { .. }
            | Self::StageOpen { .. }
            | Self::StageGetTracks { .. }
            | Self::StageTransform { .. }
            | Self::StageSetOp { .. }
            | Self::StageUndo { .. }
            | Self::StageRedo { .. }
            | Self::StagePreviewDiff { .. }
            | Self::StageDiscard { .. } => CommandEgress::LocalOnly,

            Self::PlayTracks { .. }
            | Self::PlayContext { .. }
            | Self::Pause
            | Self::Resume
            | Self::TogglePlay
            | Self::Next
            | Self::Prev
            | Self::Seek { .. }
            | Self::SetVolume { .. }
            | Self::SetShuffle { .. }
            | Self::SetRepeat { .. }
            | Self::ClaimLocal
            | Self::ResumeSessionSnapshot { .. } => CommandEgress::RouteDependent,

            Self::StartOAuthLogin { .. }
            | Self::GetAlbum { .. }
            | Self::GetArtist { .. }
            | Self::GetExternalPlaylist { .. }
            | Self::GetTrack { .. }
            | Self::SearchCatalog { .. }
            | Self::GetRecentlyPlayed { .. }
            | Self::GetTopTracks { .. }
            | Self::GetTopArtists { .. }
            | Self::GetSavedAlbums { .. }
            | Self::GetFollowedArtists { .. }
            | Self::SaveToLibrary { .. }
            | Self::RemoveFromLibrary { .. }
            | Self::CheckLibraryContains { .. }
            | Self::UpdatePlaylistDetails { .. }
            | Self::ListDevices
            | Self::TransferTo { .. }
            | Self::ReconcileNow
            | Self::TriggerLibrarySync { .. }
            | Self::QueueSaveAsPlaylist { .. }
            | Self::StageCommit { .. } => CommandEgress::Network,

            Self::GetUserProfile { force_refresh } => {
                if *force_refresh {
                    CommandEgress::Network
                } else {
                    CommandEgress::RouteDependent
                }
            }
            Self::GetCoverArt { .. } => CommandEgress::RouteDependent,
            Self::GetLyrics { force_refresh, .. } | Self::GetBrowseHome { force_refresh } => {
                if *force_refresh {
                    CommandEgress::Network
                } else {
                    CommandEgress::RouteDependent
                }
            }
        }
    }
}

/// Typed reply payload returned inside `ServerFrame::Response`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ResponseData {
    Ack,
    Snapshot(Box<DaemonSnapshot>),
    Health(HealthTelemetry),
    PlaybackSettings(PlaybackSettings),
    UserProfile(Option<UserProfile>),
    CoverArtPath { url: String, path: PathBuf },
    Lyrics(Option<LyricsResult>),
    BrowseHome(BrowseHome),
    AlbumDetail(AlbumDetail),
    ArtistDetail(ArtistDetail),
    PlaylistDetail(PlaylistDetail),
    Track(TrackSummary),
    CatalogSearch(CatalogSearchResults),
    Albums(Vec<AlbumSummary>),
    Artists(Vec<ArtistSummary>),
    FollowedArtists(FollowedArtistsPage),
    LibraryContains(Vec<bool>),
    OAuthUrl { url: String },
    Devices(Vec<DeviceInfo>),
    SessionSnapshots(Vec<SessionSnapshotSummary>),
    QueueSummary(QueueSummary),
    QueueSlice(QueueSlice),
    Tracks(Vec<TrackSummary>),
    Playlists(Vec<PlaylistSummary>),
    PlaylistCreated(PlaylistSummary),
    ContextPrefs(Option<ContextPlaybackPrefs>),
    Stage(StageSummary),
    StageDiff(PlaylistDiffPreview),
}

fn default_true() -> bool {
    true
}

fn default_catalog_search_limit() -> usize {
    10
}

fn default_history_limit() -> usize {
    20
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_egress_classifies_local_route_dependent_and_network_commands() {
        assert_eq!(Command::GetSnapshot.egress(), CommandEgress::LocalOnly);
        assert_eq!(Command::ListPlaylists.egress(), CommandEgress::LocalOnly);
        assert_eq!(
            Command::GetQueueSlice {
                offset: 0,
                limit: 20,
            }
            .egress(),
            CommandEgress::LocalOnly
        );
        assert_eq!(
            Command::SearchLibrary {
                query: "alpha".to_owned(),
                limit: 10,
            }
            .egress(),
            CommandEgress::LocalOnly
        );

        assert_eq!(Command::Pause.egress(), CommandEgress::RouteDependent);
        assert_eq!(
            Command::SetVolume { pct: 50 }.egress(),
            CommandEgress::RouteDependent
        );
        assert_eq!(Command::ClaimLocal.egress(), CommandEgress::RouteDependent);

        assert_eq!(Command::ListDevices.egress(), CommandEgress::Network);
        assert_eq!(Command::ReconcileNow.egress(), CommandEgress::Network);
        assert_eq!(
            Command::TriggerLibrarySync { force_full: false }.egress(),
            CommandEgress::Network
        );
        assert_eq!(
            Command::TransferTo {
                device_id: DeviceId::from("dev_remote"),
                handoff_queue: true,
            }
            .egress(),
            CommandEgress::Network
        );
    }
}
