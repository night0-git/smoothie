//! Optional non-core daemon utilities isolated from the playback, sync, and builder core.
//!
//! Core subsystems (`playback`, `sync`, `builder`, `store`, `net`) must never depend on this
//! module. Utility commands are dispatched from `ipc` off the single-owner actor loop so slow
//! external I/O (CDN cover downloads, lyrics providers, catalog lookups) cannot stall interactive
//! transport or queue mutations.

pub mod art;
pub mod lyrics;
pub mod profile;

use std::path::{Path, PathBuf};

use protocol::{Command, IpcError, ResponseData};
use tokio::sync::{mpsc, oneshot};

use crate::net::NetClient;

use self::art::ArtCacheService;
use self::lyrics::LyricsService;
use self::profile::ProfileService;

/// Default upper bound for the disposable cover art disk cache (512 MiB).
pub const DEFAULT_ART_CACHE_MAX_BYTES: u64 = 512 * 1024 * 1024;

/// Default concurrency cap for external CDN cover art downloads.
pub const DEFAULT_ART_MAX_CONCURRENCY: usize = 4;

/// Reply channel handed off from `ipc::server` for detached async utility responses.
pub type UtilityReply = oneshot::Sender<(u64, Result<ResponseData, IpcError>)>;

/// Runtime configuration for optional daemon utilities.
#[derive(Debug, Clone)]
pub struct UtilityConfig {
    pub art_cache_dir: PathBuf,
    pub art_cache_max_bytes: u64,
    pub art_max_concurrency: usize,
    pub lyrics_cache_path: PathBuf,
    pub lyrics_enabled: bool,
}

impl UtilityConfig {
    /// Derives disposable utility cache paths beneath `cache_dir`.
    pub fn from_cache_dir(cache_dir: &Path) -> Self {
        Self {
            art_cache_dir: cache_dir.join("art"),
            art_cache_max_bytes: DEFAULT_ART_CACHE_MAX_BYTES,
            art_max_concurrency: DEFAULT_ART_MAX_CONCURRENCY,
            lyrics_cache_path: cache_dir.join("lyrics.db"),
            lyrics_enabled: true,
        }
    }
}

impl Default for UtilityConfig {
    fn default() -> Self {
        Self::from_cache_dir(&std::env::temp_dir().join("smoothie-cache"))
    }
}

/// Asynchronous utility completions delivered back to `DaemonCore` for persistence or fan-out.
#[derive(Debug)]
pub enum UtilityMsg {}

/// Coordinator owning non-core utility services (`profile`, `art`, `lyrics`).
pub struct UtilityHub<N> {
    net: N,
    cfg: UtilityConfig,
    notify_tx: mpsc::UnboundedSender<UtilityMsg>,
    profile: ProfileService,
    art: ArtCacheService,
    lyrics: LyricsService,
}

impl<N: NetClient + Clone + Send + Sync + 'static> UtilityHub<N> {
    /// Creates a new `UtilityHub` without blocking cold-start IPC bind on network or disk I/O.
    pub fn new(net: N, cfg: UtilityConfig, notify_tx: mpsc::UnboundedSender<UtilityMsg>) -> Self {
        let profile = ProfileService::new();
        let art = ArtCacheService::new(
            cfg.art_cache_dir.clone(),
            cfg.art_cache_max_bytes,
            cfg.art_max_concurrency,
        );
        let lyrics = LyricsService::new(cfg.lyrics_cache_path.clone(), cfg.lyrics_enabled);
        Self {
            net,
            cfg,
            notify_tx,
            profile,
            art,
            lyrics,
        }
    }

    /// Returns the active utility configuration.
    pub fn config(&self) -> &UtilityConfig {
        &self.cfg
    }

    /// Hook invoked after Spotify OAuth authentication succeeds (e.g. lazy `GET /me` refresh).
    pub fn on_authenticated(&self) {
        let _ = (&self.net, &self.notify_tx, &self.profile);
    }

    /// Attempts to claim and execute a utility `Command` asynchronously off the `DaemonCore` loop.
    ///
    /// Returns `Ok(())` when a utility service took ownership of `reply`, or `Err((cmd, reply))`
    /// when `cmd` belongs to the core daemon router.
    pub fn try_dispatch(
        &self,
        cmd: Command,
        _seq: u64,
        reply: UtilityReply,
    ) -> Result<(), (Command, UtilityReply)> {
        let _ = (&self.art, &self.lyrics);
        Err((cmd, reply))
    }

    /// Cancels any background utility work during daemon shutdown.
    pub fn shutdown(&mut self) {}
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn utility_config_places_disposable_caches_under_cache_dir() {
        let cfg = UtilityConfig::from_cache_dir(Path::new("/var/cache/smoothie"));
        assert_eq!(cfg.art_cache_dir, Path::new("/var/cache/smoothie/art"));
        assert_eq!(
            cfg.lyrics_cache_path,
            Path::new("/var/cache/smoothie/lyrics.db")
        );
        assert_eq!(cfg.art_max_concurrency, DEFAULT_ART_MAX_CONCURRENCY);
        assert!(cfg.lyrics_enabled);
    }
}
