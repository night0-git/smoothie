//! Authenticated Spotify user profile (`GET /me`) utility skeleton.
//!
//! Planned responsibilities: fetch the signed-in account profile through `daemon::net` on
//! `PriorityLane::Background`, persist the compact JSON payload in `library.db` `kv_state`,
//! and surface `UserProfile` on `DaemonSnapshot`.

/// Service placeholder for Spotify account profile retrieval and caching.
#[derive(Debug, Default)]
pub struct ProfileService;

impl ProfileService {
    /// Creates an idle `ProfileService` with no cold-start network I/O.
    pub fn new() -> Self {
        Self
    }
}
