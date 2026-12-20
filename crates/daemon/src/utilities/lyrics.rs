//! Synced lyrics utility skeleton.
//!
//! Planned responsibilities: fetch timed lyrics from an external provider (e.g. LRCLIB) over a
//! dedicated non-Spotify HTTP client, parse LRC timestamps, and cache results in a disposable
//! SQLite database under `cache_dir/lyrics.db`.

use std::path::PathBuf;

/// Service placeholder for timed lyrics fetching and caching.
#[derive(Debug)]
pub struct LyricsService {
    _cache_path: PathBuf,
    _enabled: bool,
}

impl LyricsService {
    /// Creates an idle `LyricsService` configured with its disposable cache path.
    pub fn new(cache_path: PathBuf, enabled: bool) -> Self {
        Self {
            _cache_path: cache_path,
            _enabled: enabled,
        }
    }
}
