//! Spotify catalog & context view service skeleton.
//!
//! Planned responsibilities: fetch Album, Artist (profile + albums), external Playlist, Track,
//! Show/Episode pages, and online Catalog Search (`GET /search`, 10-result Personal tier cap)
//! through `daemon::net` on `PriorityLane::Interactive` without blocking the core actor loop.

use protocol::Command;

use crate::extras::{ExtrasContext, ExtrasReply, ExtrasService};
use crate::net::NetClient;

/// Service placeholder for Spotify catalog views and online catalog search.
#[derive(Debug, Default)]
pub struct CatalogService;

impl CatalogService {
    /// Creates an idle `CatalogService` with no cold-start network I/O.
    pub fn new() -> Self {
        Self
    }
}

impl<N: NetClient + Clone + Send + Sync + 'static> ExtrasService<N> for CatalogService {
    fn try_dispatch(
        &self,
        _ctx: &ExtrasContext<N>,
        cmd: Command,
        _seq: u64,
        reply: ExtrasReply,
    ) -> Result<(), (Command, ExtrasReply)> {
        Err((cmd, reply))
    }
}
