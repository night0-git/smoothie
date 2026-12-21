//! Home / Browse shelf aggregation skeleton.
//!
//! Planned responsibilities: compose Home shelves from working 2026 Personal Web API endpoints
//! (Recently Played, Top Items, Saved Albums/Playlists, New Releases) with short-TTL caching so
//! reopening Home avoids redundant HTTP bursts.

use protocol::Command;

use crate::extras::{ExtrasContext, ExtrasReply, ExtrasService};
use crate::net::NetClient;

/// Service placeholder for Home / Browse shelf composition and short-TTL caching.
#[derive(Debug, Default)]
pub struct BrowseService;

impl BrowseService {
    /// Creates an idle `BrowseService` with no cold-start network I/O.
    pub fn new() -> Self {
        Self
    }
}

impl<N: NetClient + Clone + Send + Sync + 'static> ExtrasService<N> for BrowseService {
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
