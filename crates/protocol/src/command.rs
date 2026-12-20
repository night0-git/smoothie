//! Client-to-daemon `Command` requests and structured `ResponseData` replies.

use serde::{Deserialize, Serialize};

use crate::ids::{ContextUri, DeviceId, PlaylistId, SnapshotId, StageId, TrackUri};
use crate::types::{
    BuilderOp, ContextPlaybackPrefs, DaemonSnapshot, DeviceInfo, HealthTelemetry,
    PlaylistDiffPreview, PlaylistSetOp, PlaylistSummary, QueueSlice, QueueSummary, RepeatMode,
    SessionSnapshotSummary, StageSummary, TrackSummary,
};

/// Typed commands accepted by the daemon over local IPC.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Command {
    // --- System & Auth ---
    GetSnapshot,
    GetHealthAndTelemetry,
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
        offset: Option<usize>,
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

/// Typed reply payload returned inside `ServerFrame::Response`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ResponseData {
    Ack,
    Snapshot(Box<DaemonSnapshot>),
    Health(HealthTelemetry),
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
