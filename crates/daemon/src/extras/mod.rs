//! Optional non-core daemon extras isolated from the playback, sync, and builder core.
//!
//! Core subsystems (`playback`, `sync`, `builder`, `store`, `net`) must never depend on this
//! module. Each extra service (`extras-profile`, `extras-art`, `extras-lyrics`, `extras-browse`,
//! `extras-catalog`, `extras-history`) can be enabled independently via Cargo features, and
//! executes asynchronously off the `DaemonCore` actor loop so slow external I/O cannot stall
//! interactive transport or queue mutations.

#[cfg(feature = "extras-art")]
pub mod art;
#[cfg(feature = "extras-browse")]
pub mod browse;
#[cfg(feature = "extras-catalog")]
pub mod catalog;
#[cfg(feature = "extras-history")]
pub mod history;
#[cfg(feature = "extras-lyrics")]
pub mod lyrics;
#[cfg(feature = "extras-profile")]
pub mod profile;

use std::path::{Path, PathBuf};

use smoothie_protocol::{Command, IpcError, ResponseData, UserProfile};
use tokio::sync::{mpsc, oneshot};

use crate::net::NetClient;

#[cfg(feature = "extras-art")]
use self::art::ArtCacheService;
#[cfg(feature = "extras-browse")]
use self::browse::BrowseService;
#[cfg(feature = "extras-catalog")]
use self::catalog::CatalogService;
#[cfg(feature = "extras-history")]
use self::history::HistoryService;
#[cfg(feature = "extras-lyrics")]
use self::lyrics::LyricsService;
#[cfg(feature = "extras-profile")]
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

/// Shared runtime handles passed to each enabled `ExtrasService`.
#[allow(dead_code)]
pub(crate) struct ExtrasContext<N> {
    pub net: N,
    pub notify_tx: mpsc::UnboundedSender<ExtrasMsg>,
}

/// Uniform dispatch and lifecycle contract implemented by every `extras` submodule.
#[allow(dead_code)]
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

/// Coordinator owning whichever non-core extras services are enabled at compile time.
pub struct ExtrasHub<N> {
    #[allow(dead_code)]
    ctx: ExtrasContext<N>,
    cfg: ExtrasConfig,
    #[cfg(feature = "extras-profile")]
    profile: ProfileService,
    #[cfg(feature = "extras-catalog")]
    catalog: CatalogService,
    #[cfg(feature = "extras-history")]
    history: HistoryService,
    #[cfg(feature = "extras-browse")]
    browse: BrowseService,
    #[cfg(feature = "extras-art")]
    art: ArtCacheService,
    #[cfg(feature = "extras-lyrics")]
    lyrics: LyricsService,
}

impl<N: NetClient + Clone + Send + Sync + 'static> ExtrasHub<N> {
    /// Creates a new `ExtrasHub` without blocking cold-start IPC bind on network or disk I/O.
    pub fn new(net: N, cfg: ExtrasConfig, notify_tx: mpsc::UnboundedSender<ExtrasMsg>) -> Self {
        #[cfg(feature = "extras-profile")]
        let profile = ProfileService::new();
        #[cfg(feature = "extras-catalog")]
        let catalog = CatalogService::new();
        #[cfg(feature = "extras-history")]
        let history = HistoryService::new();
        #[cfg(feature = "extras-browse")]
        let browse = BrowseService::new();
        #[cfg(feature = "extras-art")]
        let art = ArtCacheService::new(
            cfg.art_cache_dir.clone(),
            cfg.art_cache_max_bytes,
            cfg.art_max_concurrency,
        );
        #[cfg(feature = "extras-lyrics")]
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
            #[cfg(feature = "extras-profile")]
            profile,
            #[cfg(feature = "extras-catalog")]
            catalog,
            #[cfg(feature = "extras-history")]
            history,
            #[cfg(feature = "extras-browse")]
            browse,
            #[cfg(feature = "extras-art")]
            art,
            #[cfg(feature = "extras-lyrics")]
            lyrics,
        }
    }

    /// Returns the active extras configuration.
    pub fn config(&self) -> &ExtrasConfig {
        &self.cfg
    }

    /// Hydrates cached extras metadata from SQLite on cold start (zero network I/O).
    pub fn hydrate_user_profile(&self, profile: Option<UserProfile>) {
        #[cfg(feature = "extras-profile")]
        self.profile.hydrate_cached(profile);
        #[cfg(not(feature = "extras-profile"))]
        let _ = profile;
    }

    /// Returns the cached `UserProfile` for `DaemonSnapshot`.
    pub fn cached_user_profile(&self) -> Option<UserProfile> {
        #[cfg(feature = "extras-profile")]
        {
            self.profile.cached()
        }
        #[cfg(not(feature = "extras-profile"))]
        {
            None
        }
    }

    /// Hook invoked after Spotify OAuth authentication succeeds (e.g. lazy `GET /me` refresh).
    pub fn on_authenticated(&self) {
        #[cfg(feature = "extras-profile")]
        self.profile.on_authenticated(&self.ctx);
        #[cfg(feature = "extras-art")]
        self.art.on_authenticated(&self.ctx);
        #[cfg(feature = "extras-catalog")]
        self.catalog.on_authenticated(&self.ctx);
        #[cfg(feature = "extras-history")]
        self.history.on_authenticated(&self.ctx);
        #[cfg(feature = "extras-browse")]
        self.browse.on_authenticated(&self.ctx);
        #[cfg(feature = "extras-lyrics")]
        self.lyrics.on_authenticated(&self.ctx);
    }

    /// Attempts to claim and execute an extras `Command` asynchronously off the `DaemonCore` loop.
    ///
    /// Returns `None` when an enabled extras service took ownership of `reply`, or
    /// `Some((cmd, reply))` when `cmd` belongs to the core daemon router (or its feature is off).
    pub fn try_dispatch(
        &self,
        cmd: Command,
        seq: u64,
        reply: ExtrasReply,
    ) -> Option<(Command, ExtrasReply)> {
        #[allow(unused_mut)]
        let mut pending = (cmd, reply);
        #[cfg(feature = "extras-profile")]
        {
            pending = self
                .profile
                .try_dispatch(&self.ctx, pending.0, seq, pending.1)?;
        }
        #[cfg(feature = "extras-art")]
        {
            pending = self
                .art
                .try_dispatch(&self.ctx, pending.0, seq, pending.1)?;
        }
        #[cfg(feature = "extras-catalog")]
        {
            pending = self
                .catalog
                .try_dispatch(&self.ctx, pending.0, seq, pending.1)?;
        }
        #[cfg(feature = "extras-history")]
        {
            pending = self
                .history
                .try_dispatch(&self.ctx, pending.0, seq, pending.1)?;
        }
        #[cfg(feature = "extras-browse")]
        {
            pending = self
                .browse
                .try_dispatch(&self.ctx, pending.0, seq, pending.1)?;
        }
        #[cfg(feature = "extras-lyrics")]
        {
            pending = self
                .lyrics
                .try_dispatch(&self.ctx, pending.0, seq, pending.1)?;
        }
        let _ = seq;
        Some(pending)
    }

    /// Cancels any background extras work during daemon shutdown.
    pub fn shutdown(&mut self) {
        #[cfg(feature = "extras-profile")]
        ExtrasService::<N>::shutdown(&self.profile);
        #[cfg(feature = "extras-art")]
        ExtrasService::<N>::shutdown(&self.art);
        #[cfg(feature = "extras-catalog")]
        ExtrasService::<N>::shutdown(&self.catalog);
        #[cfg(feature = "extras-history")]
        ExtrasService::<N>::shutdown(&self.history);
        #[cfg(feature = "extras-browse")]
        ExtrasService::<N>::shutdown(&self.browse);
        #[cfg(feature = "extras-lyrics")]
        ExtrasService::<N>::shutdown(&self.lyrics);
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
