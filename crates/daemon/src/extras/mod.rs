//! Optional non-core daemon extras isolated from the playback, sync, and builder core.
//!
//! Core subsystems (`playback`, `sync`, `builder`, `store`, `net`) must never depend on this
//! module. Extras commands are dispatched from `ipc` off the single-owner actor loop so slow
//! external I/O (catalog views, browse/history, CDN cover downloads, lyrics providers) cannot
//! stall interactive transport or queue mutations.

pub mod art;
pub mod browse;
pub mod catalog;
pub mod history;
pub mod lyrics;
pub mod profile;

use std::path::{Path, PathBuf};

use smoothie_protocol::{Command, IpcError, ResponseData, UserProfile};
use tokio::sync::{mpsc, oneshot};

use crate::net::NetClient;

use self::art::ArtCacheService;
use self::browse::BrowseService;
use self::catalog::CatalogService;
use self::history::HistoryService;
use self::lyrics::LyricsService;
use self::profile::ProfileService;

/// Default upper bound for the disposable cover art disk cache (512 MiB).
pub const DEFAULT_ART_CACHE_MAX_BYTES: u64 = 512 * 1024 * 1024;

/// Default concurrency cap for external CDN cover art downloads.
pub const DEFAULT_ART_MAX_CONCURRENCY: usize = 4;

/// Reply channel handed off from `ipc::server` for detached async extras responses.
pub type ExtrasReply = oneshot::Sender<(u64, Result<ResponseData, IpcError>)>;

/// Runtime configuration for optional daemon extras.
#[derive(Debug, Clone)]
pub struct ExtrasConfig {
    pub art_cache_dir: PathBuf,
    pub art_cache_max_bytes: u64,
    pub art_max_concurrency: usize,
    pub lyrics_cache_path: PathBuf,
    pub lyrics_enabled: bool,
    pub lyrics_base_url: Option<String>,
}

impl ExtrasConfig {
    /// Derives disposable extras cache paths beneath `cache_dir`.
    pub fn from_cache_dir(cache_dir: &Path) -> Self {
        Self {
            art_cache_dir: cache_dir.join("art"),
            art_cache_max_bytes: DEFAULT_ART_CACHE_MAX_BYTES,
            art_max_concurrency: DEFAULT_ART_MAX_CONCURRENCY,
            lyrics_cache_path: cache_dir.join("lyrics.db"),
            lyrics_enabled: true,
            lyrics_base_url: None,
        }
    }
}

impl Default for ExtrasConfig {
    fn default() -> Self {
        Self::from_cache_dir(&std::env::temp_dir().join("smoothie-cache"))
    }
}

/// Asynchronous extras completions delivered back to `DaemonCore` for persistence or fan-out.
#[derive(Debug)]
pub enum ExtrasMsg {
    UserProfileFetched(UserProfile),
}

/// Shared runtime handles passed to each `ExtrasService`.
pub(crate) struct ExtrasContext<N> {
    pub net: N,
    pub notify_tx: mpsc::UnboundedSender<ExtrasMsg>,
}

/// Uniform dispatch and lifecycle contract implemented by every `daemon::extras` submodule.
pub(crate) trait ExtrasService<N>: Send + Sync {
    /// Attempts to claim and asynchronously execute `cmd` off the `DaemonCore` actor loop.
    ///
    /// Returns `None` when claimed, or `Some((cmd, reply))` to pass to the next service.
    fn try_dispatch(
        &self,
        ctx: &ExtrasContext<N>,
        cmd: Command,
        seq: u64,
        reply: ExtrasReply,
    ) -> Option<(Command, ExtrasReply)>;

    /// Hook invoked after Spotify OAuth authentication completes.
    fn on_authenticated(&self, _ctx: &ExtrasContext<N>) {}

    /// Hook invoked during daemon shutdown to cancel background work.
    fn shutdown(&self) {}
}

/// Coordinator owning non-core extras services (`profile`, `catalog`, `history`, `browse`, `art`,
/// `lyrics`).
pub struct ExtrasHub<N> {
    ctx: ExtrasContext<N>,
    cfg: ExtrasConfig,
    profile: ProfileService,
    catalog: CatalogService,
    history: HistoryService,
    browse: BrowseService,
    art: ArtCacheService,
    lyrics: LyricsService,
}

impl<N: NetClient + Clone + Send + Sync + 'static> ExtrasHub<N> {
    /// Creates a new `ExtrasHub` without blocking cold-start IPC bind on network or disk I/O.
    pub fn new(net: N, cfg: ExtrasConfig, notify_tx: mpsc::UnboundedSender<ExtrasMsg>) -> Self {
        let profile = ProfileService::new();
        let catalog = CatalogService::new();
        let history = HistoryService::new();
        let browse = BrowseService::new();
        let art = ArtCacheService::new(
            cfg.art_cache_dir.clone(),
            cfg.art_cache_max_bytes,
            cfg.art_max_concurrency,
        );
        let lyrics = match &cfg.lyrics_base_url {
            Some(base_url) => LyricsService::with_base_url(
                cfg.lyrics_cache_path.clone(),
                cfg.lyrics_enabled,
                base_url.clone(),
            ),
            None => LyricsService::new(cfg.lyrics_cache_path.clone(), cfg.lyrics_enabled),
        };
        Self {
            ctx: ExtrasContext { net, notify_tx },
            cfg,
            profile,
            catalog,
            history,
            browse,
            art,
            lyrics,
        }
    }

    /// Returns the active extras configuration.
    pub fn config(&self) -> &ExtrasConfig {
        &self.cfg
    }

    /// Hydrates cached extras metadata from SQLite on cold start (zero network I/O).
    pub fn hydrate_user_profile(&self, profile: Option<UserProfile>) {
        self.profile.hydrate_cached(profile);
    }

    /// Returns the cached `UserProfile` for `DaemonSnapshot`.
    pub fn cached_user_profile(&self) -> Option<UserProfile> {
        self.profile.cached()
    }

    fn services(&self) -> [&dyn ExtrasService<N>; 6] {
        [
            &self.profile,
            &self.art,
            &self.catalog,
            &self.history,
            &self.browse,
            &self.lyrics,
        ]
    }

    /// Hook invoked after Spotify OAuth authentication succeeds (e.g. lazy `GET /me` refresh).
    pub fn on_authenticated(&self) {
        for svc in self.services() {
            svc.on_authenticated(&self.ctx);
        }
    }

    /// Attempts to claim and execute an extras `Command` asynchronously off the `DaemonCore` loop.
    ///
    /// Returns `None` when an extras service took ownership of `reply`, or `Some((cmd, reply))`
    /// when `cmd` belongs to the core daemon router.
    pub fn try_dispatch(
        &self,
        mut cmd: Command,
        seq: u64,
        mut reply: ExtrasReply,
    ) -> Option<(Command, ExtrasReply)> {
        for svc in self.services() {
            match svc.try_dispatch(&self.ctx, cmd, seq, reply) {
                None => return None,
                Some((unhandled_cmd, unhandled_reply)) => {
                    cmd = unhandled_cmd;
                    reply = unhandled_reply;
                }
            }
        }
        Some((cmd, reply))
    }

    /// Cancels any background extras work during daemon shutdown.
    pub fn shutdown(&mut self) {
        for svc in self.services() {
            svc.shutdown();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn extras_config_places_disposable_caches_under_cache_dir() {
        let cfg = ExtrasConfig::from_cache_dir(Path::new("/var/cache/smoothie"));
        assert_eq!(cfg.art_cache_dir, Path::new("/var/cache/smoothie/art"));
        assert_eq!(
            cfg.lyrics_cache_path,
            Path::new("/var/cache/smoothie/lyrics.db")
        );
        assert_eq!(cfg.art_max_concurrency, DEFAULT_ART_MAX_CONCURRENCY);
        assert!(cfg.lyrics_enabled);
    }
}
