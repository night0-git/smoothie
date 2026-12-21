//! Home / Browse shelf aggregation skeleton.
//!
//! Planned responsibilities: compose Home shelves from working 2026 Personal Web API endpoints
//! (Recently Played, Top Items, Saved Albums/Playlists, New Releases) with short-TTL caching so
//! reopening Home avoids redundant HTTP bursts.

/// Service placeholder for Home / Browse shelf composition and short-TTL caching.
#[derive(Debug, Default)]
pub struct BrowseService;

impl BrowseService {
    /// Creates an idle `BrowseService` with no cold-start network I/O.
    pub fn new() -> Self {
        Self
    }
}
