//! Personal listening history & saved library collections skeleton.
//!
//! Planned responsibilities: fetch Recently Played (`GET /me/player/recently-played`), Top
//! Tracks/Artists (`GET /me/top/{tracks,artists}`), Saved/Liked Songs, Saved Albums, Followed
//! Artists, and Saved Shows/Episodes through `daemon::net`, plus standard playlist metadata edits.

use protocol::Command;

use crate::extras::{ExtrasContext, ExtrasReply, ExtrasService};
use crate::net::NetClient;

/// Service placeholder for listening history and saved Spotify collections.
#[derive(Debug, Default)]
pub struct HistoryService;

impl HistoryService {
    /// Creates an idle `HistoryService` with no cold-start network I/O.
    pub fn new() -> Self {
        Self
    }
}

impl<N: NetClient + Clone + Send + Sync + 'static> ExtrasService<N> for HistoryService {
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
