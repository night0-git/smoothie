//! Read models, state enums, and builder operation descriptors sent over IPC.

use serde::{Deserialize, Serialize};

use crate::ids::{
    AlbumId, ArtistId, ContextUri, DeviceId, PlaylistId, SnapshotId, StageId, TrackUri,
};

/// Reference to a track artist carrying its Spotify ID when available.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtistRef {
    #[serde(default)]
    pub id: Option<ArtistId>,
    pub name: String,
}

impl ArtistRef {
    /// Returns true when `other` refers to the same artist by ID, or by exact
    /// case-insensitive name when either side lacks an ID.
    pub fn matches(&self, other: &Self) -> bool {
        match (&self.id, &other.id) {
            (Some(a), Some(b)) => a == b,
            _ => self.name.trim().to_lowercase() == other.name.trim().to_lowercase(),
        }
    }
}

/// Reference to a track album carrying its Spotify ID when available.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlbumRef {
    #[serde(default)]
    pub id: Option<AlbumId>,
    pub name: String,
}

impl AlbumRef {
    /// Returns true when `other` refers to the same album by ID, or by exact
    /// case-insensitive name when either side lacks an ID.
    pub fn matches(&self, other: &Self) -> bool {
        match (&self.id, &other.id) {
            (Some(a), Some(b)) => a == b,
            _ => self.name.trim().to_lowercase() == other.name.trim().to_lowercase(),
        }
    }
}

/// Category of playable Spotify media item, leaving room for tracks, podcast episodes,
/// local files, audiobooks, and future Spotify entity types.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MediaType {
    #[default]
    Track,
    Episode,
    Local,
    Audiobook,
    #[serde(other)]
    Unknown,
}

impl MediaType {
    /// Classifies a Spotify URI and optional entity type hint into a `MediaType`.
    pub fn from_uri_and_entity(uri: &str, entity_type: Option<&str>) -> Self {
        if uri.starts_with("spotify:track:") {
            return Self::Track;
        }
        if uri.starts_with("spotify:episode:") {
            return Self::Episode;
        }
        if uri.starts_with("spotify:local:") {
            return Self::Local;
        }
        if uri.starts_with("spotify:audiobook:") || uri.starts_with("spotify:chapter:") {
            return Self::Audiobook;
        }

        match entity_type
            .map(|et| et.trim().to_ascii_lowercase())
            .as_deref()
        {
            Some("track") => Self::Track,
            Some("episode") => Self::Episode,
            Some("local") => Self::Local,
            Some("audiobook" | "chapter") => Self::Audiobook,
            _ => Self::Unknown,
        }
    }
}

/// Compact track representation used across playback, queue, library, and search views.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackSummary {
    pub uri: TrackUri,
    /// Media category distinguishing tracks, podcast episodes, local files, audiobooks, and future types.
    #[serde(default)]
    pub media_type: MediaType,
    /// Original track URI before Spotify market relinking, when present.
    #[serde(default)]
    pub linked_from_uri: Option<TrackUri>,
    /// ISO 3901 International Standard Recording Code (`external_ids.isrc`), when present.
    #[serde(default)]
    pub isrc: Option<String>,
    pub name: String,
    pub artists: Vec<ArtistRef>,
    pub album: AlbumRef,
    pub duration_ms: u64,
    #[serde(default)]
    pub explicit: bool,
    #[serde(default)]
    pub release_year: Option<u16>,
    #[serde(default)]
    pub cover_url: Option<String>,
}

/// Time-anchored playback position so clients extrapolate progress locally without timer IPC ticks.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PositionAnchor {
    pub position_ms: u64,
    /// Unix epoch timestamp in milliseconds when `position_ms` was observed.
    pub timestamp_ms: i64,
    /// Playback speed (`1.0` while playing, `0.0` while paused or buffering).
    pub speed: f32,
}

/// Explicit device ownership state machine for Spotify Connect sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SyncState {
    Detached,
    RemoteActive,
    ClaimingLocal,
    LocalActive,
    TransferringOut,
    Reconciling,
}

/// Transport playback status reported by Soloist or Web API reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlaybackStatus {
    Idle,
    Buffering,
    Playing,
    Paused,
}

/// Spotify repeat mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RepeatMode {
    Off,
    Context,
    Track,
}

/// Starting offset within a playback context (`PUT /me/player/play` `offset` object).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Offset {
    /// Zero-based track index inside the context.
    Position(usize),
    /// Explicit track URI inside the context.
    Uri(TrackUri),
}

/// Streaming audio quality preference for the local Soloist playback backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum AudioQuality {
    /// Let Spotify select bitrate automatically.
    #[default]
    Auto,
    /// Normal (96 kbps).
    Normal,
    /// High (160 kbps).
    High,
    /// Very High (320 kbps).
    VeryHigh,
    /// Lossless (FLAC, where available).
    Lossless,
}

impl AudioQuality {
    /// Returns the lowercase wire/CLI identifier for this quality level.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Normal => "normal",
            Self::High => "high",
            Self::VeryHigh => "very_high",
            Self::Lossless => "lossless",
        }
    }

    /// Returns the Spotify Soloist `prefs` enumeration level (`2..=5`), or `None` for `Auto`.
    pub fn soloist_level(&self) -> Option<u8> {
        match self {
            Self::Auto => None,
            Self::Normal => Some(2),
            Self::High => Some(3),
            Self::VeryHigh => Some(4),
            Self::Lossless => Some(5),
        }
    }
}

impl std::str::FromStr for AudioQuality {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "normal" | "low" => Ok(Self::Normal),
            "high" => Ok(Self::High),
            "very_high" | "very-high" | "veryhigh" => Ok(Self::VeryHigh),
            "lossless" | "flac" => Ok(Self::Lossless),
            other => Err(format!("invalid audio quality: {other}")),
        }
    }
}

/// Persistent playback backend settings managed by `smoothied`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaybackSettings {
    #[serde(default)]
    pub quality: AudioQuality,
    #[serde(default = "default_true")]
    pub normalize: bool,
    #[serde(default)]
    pub audio_device: Option<String>,
    #[serde(default = "default_initial_volume")]
    pub initial_volume: u8,
    #[serde(default = "default_cache_size_mb")]
    pub cache_size_mb: u32,
}

impl Default for PlaybackSettings {
    fn default() -> Self {
        Self {
            quality: AudioQuality::Auto,
            normalize: true,
            audio_device: None,
            initial_volume: default_initial_volume(),
            cache_size_mb: default_cache_size_mb(),
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_initial_volume() -> u8 {
    50
}

fn default_cache_size_mb() -> u32 {
    512
}

impl RepeatMode {
    /// Returns the canonical lowercase string form used by Spotify APIs and local storage.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Context => "context",
            Self::Track => "track",
        }
    }
}

impl std::fmt::Display for RepeatMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for RepeatMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "off" => Ok(Self::Off),
            "context" => Ok(Self::Context),
            "track" => Ok(Self::Track),
            other => Err(format!("invalid repeat mode: {other}")),
        }
    }
}

/// Per-context playback preferences and compact resume summary persisted locally in SQLite
/// for every `ContextUri`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextPlaybackPrefs {
    pub shuffle: bool,
    pub repeat: RepeatMode,
    #[serde(default)]
    pub last_track_uri: Option<TrackUri>,
    #[serde(default)]
    pub last_position_ms: u64,
    #[serde(default)]
    pub has_saved_queue: bool,
}

/// Current playback state across either the local Soloist backend or a remote Connect device.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlaybackState {
    pub status: PlaybackStatus,
    /// True only when this daemon's local playback backend owns the active Connect session.
    pub is_local_active: bool,
    #[serde(default)]
    pub active_device: Option<DeviceInfo>,
    #[serde(default)]
    pub context_uri: Option<ContextUri>,
    #[serde(default)]
    pub item: Option<TrackSummary>,
    #[serde(default)]
    pub position: Option<PositionAnchor>,
    pub volume_pct: u8,
    pub shuffle: bool,
    pub repeat: RepeatMode,
}

impl PlaybackState {
    /// Returns the ID of the currently active Connect device, if any.
    pub fn active_device_id(&self) -> Option<&DeviceId> {
        self.active_device.as_ref().map(|d| &d.id)
    }
}

/// Spotify Connect device entry returned by `Command::ListDevices`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceInfo {
    pub id: DeviceId,
    pub name: String,
    pub device_type: String,
    pub is_active: bool,
    pub is_local: bool,
    pub is_restricted: bool,
    #[serde(default)]
    pub volume_pct: Option<u8>,
    #[serde(default)]
    pub supports_volume: Option<bool>,
}

/// Layer origin of an upcoming track in the local queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueueLayer {
    /// Pre-existing Spotify `source: "queue"` entries sitting ahead of `source: "context"`.
    ExternalQueue,
    /// Tracks explicitly queued in our local `manual_queue`.
    Manual,
    /// Upcoming tracks from the active album, playlist, or context.
    Context,
}

/// One row returned by `Command::GetQueueSlice`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueEntry {
    pub index: usize,
    pub layer: QueueLayer,
    pub track: TrackSummary,
}

/// Compact summary broadcast on every queue change; clients fetch visible rows via `GetQueueSlice`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueSummary {
    pub revision: u64,
    #[serde(default)]
    pub current: Option<TrackSummary>,
    pub external_len: usize,
    pub manual_len: usize,
    pub context_len: usize,
    /// Zero-based index within the `Manual` layer of the currently playing track while
    /// cursor-mode manual display is active (`None` outside the manual layer or in normal pop mode).
    #[serde(default)]
    pub manual_cursor: Option<usize>,
    pub loop_manual_only: bool,
    /// True when local queue edits have not yet been flushed to Spotify Connect.
    pub dirty: bool,
    pub can_undo: bool,
    pub can_redo: bool,
}

impl QueueSummary {
    /// Returns the unified `QueueEntry::index` (`external_len + manual_cursor`) of the currently
    /// playing manual entry while cursor-mode manual display is active.
    pub fn active_manual_index(&self) -> Option<usize> {
        self.manual_cursor.map(|idx| self.external_len + idx)
    }
}

/// Paginated slice of queue entries for virtualized UI rendering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueSlice {
    pub revision: u64,
    pub offset: usize,
    pub total_len: usize,
    /// Unified `QueueEntry::index` of the currently playing cursor-mode manual entry, if active.
    #[serde(default)]
    pub active_index: Option<usize>,
    pub entries: Vec<QueueEntry>,
}

/// Local SQLite summary for a user playlist.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaylistSummary {
    pub id: PlaylistId,
    pub name: String,
    pub owner_name: String,
    pub snapshot_id: String,
    pub track_count: u32,
    #[serde(default)]
    pub public: Option<bool>,
    #[serde(default)]
    pub collaborative: bool,
    /// Local daemon-enforced safety flag rejecting destructive edits while enabled.
    #[serde(default)]
    pub locked: bool,
    /// Saved per-playlist shuffle and repeat preferences, if set.
    #[serde(default)]
    pub playback_prefs: Option<ContextPlaybackPrefs>,
    #[serde(default)]
    pub cover_url: Option<String>,
}

/// Sort key supported by `BuilderOp::Sort`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SortField {
    Title,
    Artist,
    Album,
    Duration,
    ReleaseYear,
}

/// Deterministic local track-list transform shared by queue and playlist editing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BuilderOp {
    KeepArtist {
        artist: ArtistRef,
    },
    DropArtist {
        artist: ArtistRef,
    },
    KeepAlbum {
        album: AlbumRef,
    },
    DropAlbum {
        album: AlbumRef,
    },
    FilterText {
        query: String,
        keep: bool,
    },
    FilterDuration {
        min_ms: Option<u64>,
        max_ms: Option<u64>,
    },
    FilterExplicit {
        allow_explicit: bool,
    },
    DedupeExact,
    DedupeSmart,
    Sort {
        by: SortField,
        descending: bool,
    },
    Reverse,
    Shuffle {
        /// Keeps the first `preserve_prefix` tracks fixed and shuffles only the remainder.
        preserve_prefix: usize,
        #[serde(default)]
        seed: Option<u64>,
    },
    InterleaveByArtist,
    Slice {
        start: usize,
        len: Option<usize>,
    },
}

/// Multi-playlist set operation supported by playlist staging buffers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlaylistSetOp {
    Merge,
    Intersect,
    Subtract,
}

/// Current state of an open playlist staging buffer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageSummary {
    pub stage_id: StageId,
    pub playlist_id: PlaylistId,
    pub track_count: usize,
    pub locked: bool,
    pub can_undo: bool,
    pub can_redo: bool,
    pub dirty: bool,
}

/// Staged write preview shown before committing changes to Spotify Web API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaylistDiffPreview {
    pub stage_id: StageId,
    pub playlist_id: PlaylistId,
    pub added: usize,
    pub removed: usize,
    pub moved: usize,
    pub estimated_http_calls: usize,
    pub preserves_added_at: bool,
    pub uses_naive_replace: bool,
}

/// Saved playback/queue checkpoint stored locally in SQLite for deterministic resume.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSnapshotSummary {
    pub id: SnapshotId,
    pub label: String,
    #[serde(default)]
    pub device_name: Option<String>,
    #[serde(default)]
    pub context_uri: Option<ContextUri>,
    pub track: TrackSummary,
    pub position_ms: u64,
    pub queue_len: usize,
    pub shuffle: bool,
    pub repeat: RepeatMode,
    #[serde(default)]
    pub loop_manual_only: bool,
    pub saved_at_ms: i64,
}

/// Progress status for background SQLite delta library synchronization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LibrarySyncPhase {
    Idle,
    Running,
    Failed,
}

/// Current background library sync progress.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LibrarySyncState {
    pub phase: LibrarySyncPhase,
    pub synced_playlists: u32,
    pub total_playlists: u32,
    #[serde(default)]
    pub last_completed_ms: Option<i64>,
}

/// Runtime backend health and network traffic counters exposed for diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthTelemetry {
    pub soloist_connected: bool,
    /// True once Soloist is registered with Spotify Connect and targetable by Web API commands.
    #[serde(default)]
    pub soloist_registered: bool,
    #[serde(default)]
    pub soloist_device_id: Option<DeviceId>,
    #[serde(default)]
    pub soloist_expires_in_days: Option<i32>,
    pub oauth_authenticated: bool,
    pub http_requests_total: u64,
    pub http_bytes_rx: u64,
    pub http_429_count: u64,
    pub background_in_flight: usize,
}

/// Authenticated Spotify account profile returned by `GET /me`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserProfile {
    pub id: String,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub avatar_url: Option<String>,
    #[serde(default)]
    pub product: Option<String>,
    #[serde(default)]
    pub country: Option<String>,
}

/// A single timestamped lyric line parsed from LRC format.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncedLyricLine {
    pub start_ms: u64,
    pub text: String,
}

/// Cached or fetched timed and plain lyrics for a track.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LyricsResult {
    pub track_uri: TrackUri,
    #[serde(default)]
    pub instrumental: bool,
    #[serde(default)]
    pub synced: Vec<SyncedLyricLine>,
    #[serde(default)]
    pub plain: Option<String>,
    pub source: String,
}

/// Lightweight album card used by Browse shelves, Saved Albums, and Artist discography.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlbumSummary {
    pub id: AlbumId,
    pub name: String,
    #[serde(default)]
    pub artists: Vec<ArtistRef>,
    #[serde(default)]
    pub release_year: Option<u16>,
    #[serde(default)]
    pub total_tracks: u32,
    #[serde(default)]
    pub cover_url: Option<String>,
}

/// Lightweight artist card used by Browse shelves, Top Artists, and Followed Artists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtistSummary {
    pub id: ArtistId,
    pub name: String,
    #[serde(default)]
    pub image_url: Option<String>,
}

/// Typed item displayed inside a Home / Browse shelf.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BrowseItem {
    Track(TrackSummary),
    Album(AlbumSummary),
    Artist(ArtistSummary),
    Playlist(PlaylistSummary),
}

/// Named horizontal shelf on the Home / Browse page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowseShelf {
    pub id: String,
    pub title: String,
    pub items: Vec<BrowseItem>,
}

/// Aggregated Home / Browse payload composed from working 2026 Personal Web API endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowseHome {
    pub shelves: Vec<BrowseShelf>,
    pub fetched_at_ms: i64,
}

/// Full album detail page returned by `Command::GetAlbum`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlbumDetail {
    pub album: AlbumSummary,
    #[serde(default)]
    pub album_type: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub tracks: Vec<TrackSummary>,
}

/// Full artist detail page returned by `Command::GetArtist`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtistDetail {
    pub artist: ArtistSummary,
    #[serde(default)]
    pub albums: Vec<AlbumSummary>,
}

/// Full external playlist detail page returned by `Command::GetExternalPlaylist`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaylistDetail {
    pub playlist: PlaylistSummary,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub tracks: Vec<TrackSummary>,
}

/// Online Spotify catalog search results returned by `Command::SearchCatalog`.
///
/// Explicitly separate from instant offline `Command::SearchLibrary` (SQLite FTS5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogSearchResults {
    pub query: String,
    #[serde(default)]
    pub tracks: Vec<TrackSummary>,
    #[serde(default)]
    pub albums: Vec<AlbumSummary>,
    #[serde(default)]
    pub artists: Vec<ArtistSummary>,
    #[serde(default)]
    pub playlists: Vec<PlaylistSummary>,
}

/// Time window accepted by Spotify's `GET /me/top/{tracks,artists}` endpoints.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum TopTimeRange {
    ShortTerm,
    #[default]
    MediumTerm,
    LongTerm,
}

impl TopTimeRange {
    /// Returns the Spotify Web API query parameter string for this time range.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ShortTerm => "short_term",
            Self::MediumTerm => "medium_term",
            Self::LongTerm => "long_term",
        }
    }
}

/// Cursor-paginated followed artists returned by `Command::GetFollowedArtists`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FollowedArtistsPage {
    pub artists: Vec<ArtistSummary>,
    #[serde(default)]
    pub next_cursor: Option<String>,
}

/// Complete state snapshot sent in `ServerFrame::Welcome` and `Command::GetSnapshot`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DaemonSnapshot {
    pub sync_state: SyncState,
    pub playback: PlaybackState,
    pub queue: QueueSummary,
    pub playlist_count: u32,
    pub track_count: u32,
    pub library_sync: LibrarySyncState,
    pub health: HealthTelemetry,
    #[serde(default)]
    pub user_profile: Option<UserProfile>,
}
