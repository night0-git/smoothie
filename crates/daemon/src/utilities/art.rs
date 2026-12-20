//! Daemon-owned cover art cache utility skeleton.
//!
//! Planned responsibilities: fetch Spotify CDN artwork (`i.scdn.co`) behind a concurrency-capped
//! external HTTP client, maintain a bounded LRU disk cache under `cache_dir/art/`, and return
//! local file paths over IPC so all opt-in frontends and MPRIS/SMTC stay HTTP/TLS-free.

use std::path::PathBuf;

/// Service placeholder for bounded LRU cover art caching.
#[derive(Debug)]
pub struct ArtCacheService {
    _cache_dir: PathBuf,
    _max_bytes: u64,
    _max_concurrency: usize,
}

impl ArtCacheService {
    /// Creates an idle `ArtCacheService` configured with its cache directory and bounds.
    pub fn new(cache_dir: PathBuf, max_bytes: u64, max_concurrency: usize) -> Self {
        Self {
            _cache_dir: cache_dir,
            _max_bytes: max_bytes,
            _max_concurrency: max_concurrency,
        }
    }
}
