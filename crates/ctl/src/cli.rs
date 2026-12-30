//! Command-line argument definitions and `BuilderOp` parsers for `smoothie-ctl`.

use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};
use smoothie_protocol::{
    AlbumId, AlbumRef, ArtistId, ArtistRef, BuilderOp, Endpoint, PlaylistSetOp, RepeatMode,
    SortField, TopTimeRange, default_endpoint,
};

/// Thin CLI client for the `smoothied` daemon.
#[derive(Debug, Parser)]
#[command(
    name = "smoothie-ctl",
    about = "Thin CLI client for smoothied over local IPC"
)]
pub struct Cli {
    /// Override Unix domain socket path.
    #[arg(
        long,
        global = true,
        conflicts_with = "pipe",
        help_heading = "Global Options"
    )]
    pub socket: Option<PathBuf>,

    /// Override Windows named pipe name.
    #[arg(long, global = true, help_heading = "Global Options")]
    pub pipe: Option<String>,

    /// Emit machine-readable JSON output (NDJSON for `watch`).
    #[arg(long, global = true, help_heading = "Global Options")]
    pub json: bool,

    /// Do not auto-spawn `smoothied` when no daemon is listening.
    #[arg(long, global = true, help_heading = "Global Options")]
    pub no_spawn: bool,

    /// Explicit path to the `smoothied` executable used for auto-spawning.
    #[arg(
        long,
        global = true,
        env = "SMOOTHIE_DAEMON_BIN",
        help_heading = "Global Options"
    )]
    pub daemon_bin: Option<PathBuf>,

    /// Load `KEY=VALUE` pairs from `.env` in the current directory before running.
    #[arg(
        long,
        global = true,
        conflicts_with = "env_file",
        help_heading = "Global Options"
    )]
    pub from_env: bool,

    /// Load `KEY=VALUE` pairs from an explicit env file path before running.
    #[arg(
        long,
        global = true,
        value_name = "PATH",
        help_heading = "Global Options"
    )]
    pub env_file: Option<PathBuf>,

    #[command(subcommand)]
    pub command: CliCommand,
}

impl Cli {
    /// Resolves the target IPC endpoint and whether it was explicitly overridden.
    pub fn resolve_endpoint(&self) -> (Endpoint, bool) {
        if let Some(path) = &self.socket {
            (Endpoint::UnixSocket(path.clone()), true)
        } else if let Some(name) = &self.pipe {
            (Endpoint::NamedPipe(name.clone()), true)
        } else {
            (default_endpoint(), false)
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum CliCommand {
    /// Show the current daemon playback, sync, queue, library, and health snapshot.
    Status,

    /// Query daemon health and HTTP/backend telemetry directly.
    Health,

    /// Show or update persisted local playback backend settings (audio quality, normalization,
    /// output device, initial volume, cache size).
    Settings {
        /// Audio quality (`auto`, `normal`, `high`, `very_high`, `lossless`).
        #[arg(long)]
        quality: Option<String>,

        /// Loudness normalization (`true` or `false`).
        #[arg(long)]
        normalize: Option<bool>,

        /// Output audio device name/ID (`default` clears the override).
        #[arg(long)]
        audio_device: Option<String>,

        /// Initial playback volume (`0..=100`).
        #[arg(long, value_parser = clap::value_parser!(u8).range(0..=100))]
        initial_volume: Option<u8>,

        /// Soloist audio cache limit in MiB (`0` = unlimited).
        #[arg(long)]
        cache_size_mb: Option<u32>,
    },

    /// Run live diagnostic and end-to-end verification checks against `smoothied`.
    Doctor {
        /// Comma-separated stages: `all`, `health`, `remote`, `claim`, `queue`, `transfer`,
        /// `sync`, `extras`.
        /// Defaults to non-intrusive `health,sync` unless `--live-playback` is set.
        #[arg(long, conflicts_with = "live_playback")]
        stage: Option<String>,

        /// Run the full live playback, queue, and device transfer suite (`--stage all`).
        #[arg(long)]
        live_playback: bool,

        /// Optional remote Spotify Connect device name or ID for transfer verification.
        #[arg(long)]
        remote_device: Option<String>,

        /// Exit with code 0 even when one or more checks fail.
        #[arg(long)]
        no_fail_exit: bool,
    },

    /// Stream live daemon events (`--json` prints one JSON object per line).
    Watch,

    /// Start interactive Spotify OAuth 2.0 PKCE login and wait for the browser callback.
    Auth {
        /// Spotify Developer OAuth client ID (fallback: `SPOTIFY_CLIENT_ID` or daemon config).
        #[arg(long, env = "SPOTIFY_CLIENT_ID")]
        client_id: Option<String>,

        /// OAuth redirect URI (fallback: `SPOTIFY_REDIRECT_URI` or daemon default).
        #[arg(long, env = "SPOTIFY_REDIRECT_URI")]
        redirect_uri: Option<String>,

        /// Print the authorization URL and exit immediately without waiting for the callback.
        #[arg(long)]
        no_wait: bool,

        /// Start a fresh OAuth flow even if the daemon is already authenticated.
        #[arg(long)]
        force: bool,
    },

    /// Gracefully shut down the running `smoothied` daemon.
    Shutdown,

    /// Start playing track URIs or a Spotify context URI (`--context`).
    Play {
        /// Spotify context URI (`spotify:playlist:...`, `spotify:album:...`, etc.).
        #[arg(long, conflicts_with = "uris")]
        context: Option<String>,

        /// Explicit track URIs to play when `--context` is not provided.
        uris: Vec<String>,

        /// Zero-based starting track offset.
        #[arg(long, conflicts_with = "offset_uri")]
        offset: Option<usize>,

        /// Starting track URI offset inside `--context` (`spotify:track:...`).
        #[arg(
            long,
            requires = "context",
            conflicts_with = "uris",
            conflicts_with = "offset"
        )]
        offset_uri: Option<String>,

        /// Starting playback position in milliseconds.
        #[arg(long, default_value_t = 0)]
        position_ms: u64,

        /// Restore the saved track, position, and queue for `--context` when available.
        #[arg(long, requires = "context", conflicts_with = "uris")]
        resume_saved: bool,

        /// Skip applying saved per-context shuffle/repeat preferences.
        #[arg(long, requires = "context", conflicts_with = "uris")]
        no_saved_prefs: bool,
    },

    /// Pause playback.
    Pause,

    /// Resume playback.
    Resume,

    /// Toggle between playing and paused.
    Toggle,

    /// Skip to the next track.
    Next,

    /// Step to the previous track.
    Prev,

    /// Seek to an absolute position in milliseconds.
    Seek { position_ms: u64 },

    /// Set playback volume (`0..=100`).
    Volume {
        #[arg(value_parser = clap::value_parser!(u8).range(0..=100))]
        pct: u8,
    },

    /// Enable or disable shuffle (`on` / `off`).
    Shuffle { state: ToggleArg },

    /// Set repeat mode (`off` / `context` / `track`).
    Repeat { mode: RepeatArg },

    /// List visible Spotify Connect devices.
    Devices,

    /// Claim active Spotify Connect playback onto the local backend.
    Claim,

    /// Transfer active playback to another Connect device ID.
    Transfer {
        device_id: String,

        /// Transfer without materializing local custom queue edits.
        #[arg(long)]
        no_handoff: bool,
    },

    /// Reconcile local state against Spotify Web API now.
    Reconcile,

    /// Inspect or resume saved local session snapshots.
    Snapshots {
        #[command(subcommand)]
        action: SnapshotSubcommand,
    },

    /// Inspect or mutate the active layered queue.
    Queue {
        #[command(subcommand)]
        action: QueueSubcommand,
    },

    /// Query, sync, lock, or configure local SQLite library state.
    Library {
        #[command(subcommand)]
        action: LibrarySubcommand,
    },

    /// Open, edit, preview, and commit staged playlist buffers.
    Stage {
        #[command(subcommand)]
        action: StageSubcommand,
    },

    /// Fetch the signed-in Spotify account profile.
    Profile {
        /// Bypass daemon cache and fetch a fresh `GET /me` profile.
        #[arg(long)]
        refresh: bool,
    },

    /// Fetch or resolve a cover art image URL into the daemon's local disk cache.
    Art {
        /// Image URL to cache and resolve to a local path.
        url: String,
    },

    /// Fetch synced or plain lyrics (defaults to the currently playing track when metadata flags
    /// are omitted).
    Lyrics {
        /// Track URI (`spotify:track:...`). Defaults to the currently playing track.
        #[arg(long)]
        track_uri: Option<String>,

        /// Track title. Defaults to the currently playing track.
        #[arg(long)]
        title: Option<String>,

        /// Primary artist name. Defaults to the currently playing track.
        #[arg(long)]
        artist: Option<String>,

        /// Optional album name.
        #[arg(long)]
        album: Option<String>,

        /// Optional track duration in milliseconds.
        #[arg(long)]
        duration_ms: Option<u64>,

        /// Bypass the local lyrics cache and query the provider again.
        #[arg(long)]
        refresh: bool,
    },

    /// Fetch aggregated Home / Browse shelves.
    Browse {
        /// Bypass the short-TTL cache and fetch fresh Home shelves.
        #[arg(long)]
        refresh: bool,
    },

    /// Query Spotify's online catalog (albums, artists, external playlists, tracks, search).
    Catalog {
        #[command(subcommand)]
        action: CatalogSubcommand,
    },

    /// Query listening history and top tracks/artists.
    History {
        #[command(subcommand)]
        action: HistorySubcommand,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum ToggleArg {
    On,
    Off,
}

impl ToggleArg {
    pub fn as_bool(self) -> bool {
        matches!(self, Self::On)
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum RepeatArg {
    Off,
    Context,
    Track,
}

impl From<RepeatArg> for RepeatMode {
    fn from(value: RepeatArg) -> Self {
        match value {
            RepeatArg::Off => Self::Off,
            RepeatArg::Context => Self::Context,
            RepeatArg::Track => Self::Track,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum SortArg {
    Title,
    Artist,
    Album,
    Duration,
    Year,
}

impl From<SortArg> for SortField {
    fn from(value: SortArg) -> Self {
        match value {
            SortArg::Title => Self::Title,
            SortArg::Artist => Self::Artist,
            SortArg::Album => Self::Album,
            SortArg::Duration => Self::Duration,
            SortArg::Year => Self::ReleaseYear,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum SetOpArg {
    Merge,
    Intersect,
    Subtract,
}

impl From<SetOpArg> for PlaylistSetOp {
    fn from(value: SetOpArg) -> Self {
        match value {
            SetOpArg::Merge => Self::Merge,
            SetOpArg::Intersect => Self::Intersect,
            SetOpArg::Subtract => Self::Subtract,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum TimeRangeArg {
    Short,
    Medium,
    Long,
}

impl From<TimeRangeArg> for TopTimeRange {
    fn from(value: TimeRangeArg) -> Self {
        match value {
            TimeRangeArg::Short => Self::ShortTerm,
            TimeRangeArg::Medium => Self::MediumTerm,
            TimeRangeArg::Long => Self::LongTerm,
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum SnapshotSubcommand {
    /// List saved session snapshots newest-first.
    List,
    /// Resume playback from a saved snapshot ID.
    Resume { id: i64 },
}

#[derive(Debug, Subcommand)]
pub enum QueueSubcommand {
    /// List upcoming queue entries (`ExternalQueue -> Manual -> Context`).
    List {
        #[arg(long, default_value_t = 0)]
        offset: usize,
        #[arg(long, default_value_t = 30)]
        limit: usize,
    },
    /// Insert track URIs at the front of the manual queue.
    Next {
        #[arg(required = true)]
        uris: Vec<String>,
    },
    /// Append track URIs to the end of the manual queue.
    Append {
        #[arg(required = true)]
        uris: Vec<String>,
    },
    /// Remove upcoming queue items by zero-based index.
    Remove {
        #[arg(required = true)]
        indices: Vec<usize>,
    },
    /// Move one upcoming queue item from `from` to `to`.
    Move { from: usize, to: usize },
    /// Apply deterministic filters, deduplication, sorting, or shuffling to the active queue.
    Transform(Box<TransformArgs>),
    /// Toggle loop-manual-only mode (`on` / `off`).
    LoopManual { state: ToggleArg },
    /// Drain immutable external Spotify queue entries and restore the active track.
    ClearExternal,
    /// Undo the last queue mutation.
    Undo,
    /// Redo an undone queue mutation.
    Redo,
    /// Save the active queue as a new Spotify playlist.
    Save {
        name: String,
        #[arg(long)]
        public: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum LibrarySubcommand {
    /// Full-text search local SQLite tracks (zero network calls).
    Search {
        query: String,
        #[arg(long, default_value_t = 25)]
        limit: usize,
    },
    /// List cached playlists with lock state and saved playback preferences.
    Playlists,
    /// List cached tracks inside a playlist.
    Tracks { playlist_id: String },
    /// List locally synced Liked Songs.
    Liked,
    /// Trigger background delta library synchronization (`--full` forces full refresh; `--liked` forces Liked Songs refresh).
    Sync {
        #[arg(long)]
        full: bool,
        #[arg(long)]
        liked: bool,
    },
    /// Lock a playlist locally against commits.
    Lock { playlist_id: String },
    /// Unlock a playlist locally for commits.
    Unlock { playlist_id: String },
    /// Show saved per-context shuffle/repeat preferences and resume metadata.
    Prefs { context_uri: String },
    /// Save per-context shuffle/repeat preferences.
    SetPrefs {
        context_uri: String,
        #[arg(long)]
        shuffle: ToggleArg,
        #[arg(long)]
        repeat: RepeatArg,
    },
    /// List the user's saved Spotify albums (`GET /me/albums`).
    SavedAlbums {
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long, default_value_t = 0)]
        offset: usize,
    },
    /// List followed Spotify artists (`GET /me/following?type=artist`).
    FollowedArtists {
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long)]
        after: Option<String>,
    },
    /// Save one or more Spotify URIs to the user's library (`PUT /me/library`).
    Save {
        #[arg(required = true)]
        uris: Vec<String>,
    },
    /// Remove one or more Spotify URIs from the user's library (`DELETE /me/library`).
    Remove {
        #[arg(required = true)]
        uris: Vec<String>,
    },
    /// Check whether Spotify URIs are saved in the user's library (`GET /me/library/contains`).
    Contains {
        #[arg(required = true)]
        uris: Vec<String>,
    },
    /// Update Spotify playlist metadata (`PUT /playlists/{id}`).
    UpdatePlaylist {
        playlist_id: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        description: Option<String>,
        #[arg(long)]
        public: Option<bool>,
    },
}

#[derive(Debug, Subcommand)]
pub enum CatalogSubcommand {
    /// Fetch album details and track list (`GET /albums/{id}`).
    Album { album_id: String },
    /// Fetch artist details and discography (`GET /artists/{id}`).
    Artist { artist_id: String },
    /// Fetch an external playlist and its items (`GET /playlists/{id}`).
    Playlist { playlist_id: String },
    /// Fetch a single track by Spotify track ID (`GET /tracks/{id}`).
    Track { track_id: String },
    /// Search Spotify's online catalog (`GET /search`, max 10 per type on Personal tier).
    Search {
        query: String,
        #[arg(long, default_value_t = 10)]
        limit: usize,
    },
}

#[derive(Debug, Subcommand)]
pub enum HistorySubcommand {
    /// Fetch recently played tracks (`GET /me/player/recently-played`).
    Recent {
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Fetch the user's top tracks (`GET /me/top/tracks`).
    TopTracks {
        #[arg(long, default_value = "medium")]
        range: TimeRangeArg,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Fetch the user's top artists (`GET /me/top/artists`).
    TopArtists {
        #[arg(long, default_value = "medium")]
        range: TimeRangeArg,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
}

#[derive(Debug, Subcommand)]
pub enum StageSubcommand {
    /// Open a local staging buffer for a playlist.
    Open { playlist_id: String },
    /// View tracks inside an open staging buffer.
    Tracks {
        stage_id: u64,
        #[arg(long, default_value_t = 0)]
        offset: usize,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Apply builder transforms to an open staging buffer.
    Transform {
        stage_id: u64,
        #[command(flatten)]
        ops: Box<TransformArgs>,
    },
    /// Combine an open staging buffer with another playlist (`merge`, `intersect`, `subtract`).
    SetOp {
        stage_id: u64,
        op: SetOpArg,
        other_playlist_id: String,
    },
    /// Undo the last staged edit.
    Undo { stage_id: u64 },
    /// Redo an undone staged edit.
    Redo { stage_id: u64 },
    /// Preview minimal-diff counts and estimated Spotify HTTP calls before committing.
    Diff { stage_id: u64 },
    /// Commit a staged buffer to Spotify and authoritatively update SQLite.
    Commit { stage_id: u64 },
    /// Discard an open staging buffer without writing.
    Discard { stage_id: u64 },
}

/// Shared track-list transform flags accepted by both `queue transform` and `stage transform`.
#[derive(Debug, Default, Args)]
pub struct TransformArgs {
    /// Keep only tracks matching this artist (`name` or `id:name`).
    #[arg(long)]
    pub keep_artist: Option<String>,

    /// Drop tracks matching this artist (`name` or `id:name`).
    #[arg(long)]
    pub drop_artist: Option<String>,

    /// Keep only tracks matching this album (`name` or `id:name`).
    #[arg(long)]
    pub keep_album: Option<String>,

    /// Drop tracks matching this album (`name` or `id:name`).
    #[arg(long)]
    pub drop_album: Option<String>,

    /// Keep only tracks matching all whitespace-separated text tokens.
    #[arg(long)]
    pub filter_text: Option<String>,

    /// Drop tracks matching all whitespace-separated text tokens.
    #[arg(long)]
    pub drop_text: Option<String>,

    /// Minimum track duration in milliseconds.
    #[arg(long)]
    pub min_ms: Option<u64>,

    /// Maximum track duration in milliseconds.
    #[arg(long)]
    pub max_ms: Option<u64>,

    /// Filter out explicit tracks.
    #[arg(long)]
    pub no_explicit: bool,

    /// Deduplicate exact/relinked track URIs.
    #[arg(long)]
    pub dedupe_exact: bool,

    /// Deduplicate by canonical ISRC / relink identity.
    #[arg(long)]
    pub dedupe_smart: bool,

    /// Sort tracks by the given field.
    #[arg(long)]
    pub sort: Option<SortArg>,

    /// Reverse sort direction when `--sort` is specified.
    #[arg(long, requires = "sort")]
    pub desc: bool,

    /// Reverse track order.
    #[arg(long)]
    pub reverse: bool,

    /// Shuffle tracks deterministically (keeps `--preserve-prefix` tracks fixed at front).
    #[arg(long)]
    pub shuffle: bool,

    /// Number of leading tracks preserved before shuffling.
    #[arg(long, requires = "shuffle")]
    pub preserve_prefix: Option<usize>,

    /// Optional deterministic seed for `--shuffle`.
    #[arg(long, requires = "shuffle")]
    pub seed: Option<u64>,

    /// Spread tracks by the same artist evenly.
    #[arg(long)]
    pub interleave: bool,

    /// Slice starting index.
    #[arg(long)]
    pub slice_start: Option<usize>,

    /// Slice length (used with `--slice-start`).
    #[arg(long, requires = "slice_start")]
    pub slice_len: Option<usize>,
}

impl TransformArgs {
    /// Converts CLI transform flags into an ordered `Vec<BuilderOp>`.
    pub fn to_ops(&self) -> Result<Vec<BuilderOp>, String> {
        let mut ops = Vec::new();
        if let Some(raw) = &self.keep_artist {
            ops.push(BuilderOp::KeepArtist {
                artist: parse_artist_ref(raw),
            });
        }
        if let Some(raw) = &self.drop_artist {
            ops.push(BuilderOp::DropArtist {
                artist: parse_artist_ref(raw),
            });
        }
        if let Some(raw) = &self.keep_album {
            ops.push(BuilderOp::KeepAlbum {
                album: parse_album_ref(raw),
            });
        }
        if let Some(raw) = &self.drop_album {
            ops.push(BuilderOp::DropAlbum {
                album: parse_album_ref(raw),
            });
        }
        if let Some(query) = &self.filter_text {
            ops.push(BuilderOp::FilterText {
                query: query.clone(),
                keep: true,
            });
        }
        if let Some(query) = &self.drop_text {
            ops.push(BuilderOp::FilterText {
                query: query.clone(),
                keep: false,
            });
        }
        if self.min_ms.is_some() || self.max_ms.is_some() {
            ops.push(BuilderOp::FilterDuration {
                min_ms: self.min_ms,
                max_ms: self.max_ms,
            });
        }
        if self.no_explicit {
            ops.push(BuilderOp::FilterExplicit {
                allow_explicit: false,
            });
        }
        if self.dedupe_exact {
            ops.push(BuilderOp::DedupeExact);
        }
        if self.dedupe_smart {
            ops.push(BuilderOp::DedupeSmart);
        }
        if let Some(by) = self.sort {
            ops.push(BuilderOp::Sort {
                by: by.into(),
                descending: self.desc,
            });
        }
        if self.reverse {
            ops.push(BuilderOp::Reverse);
        }
        if self.shuffle {
            ops.push(BuilderOp::Shuffle {
                preserve_prefix: self.preserve_prefix.unwrap_or(0),
                seed: self.seed,
            });
        }
        if self.interleave {
            ops.push(BuilderOp::InterleaveByArtist);
        }
        if let Some(start) = self.slice_start {
            ops.push(BuilderOp::Slice {
                start,
                len: self.slice_len,
            });
        }

        if ops.is_empty() {
            return Err("transform requires at least one operation flag".to_owned());
        }
        Ok(ops)
    }
}

fn parse_artist_ref(raw: &str) -> ArtistRef {
    if let Some((id, name)) = raw.split_once(':')
        && !id.is_empty()
        && !name.is_empty()
    {
        return ArtistRef {
            id: Some(ArtistId::from(id)),
            name: name.to_owned(),
        };
    }
    ArtistRef {
        id: None,
        name: raw.to_owned(),
    }
}

fn parse_album_ref(raw: &str) -> AlbumRef {
    if let Some((id, name)) = raw.split_once(':')
        && !id.is_empty()
        && !name.is_empty()
    {
        return AlbumRef {
            id: Some(AlbumId::from(id)),
            name: name.to_owned(),
        };
    }
    AlbumRef {
        id: None,
        name: raw.to_owned(),
    }
}
