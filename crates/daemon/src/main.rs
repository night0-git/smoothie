//! Entrypoint for the `smoothied` background daemon binary.
//!
//! Follows a decoupled cold-start boot: open SQLite and bind the local IPC listener
//! immediately so library browsing, search, and queue editing work right away while
//! Soloist startup and background delta library sync run asynchronously in parallel.

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use smoothie_daemon::ipc::{DEFAULT_OAUTH_REDIRECT_URI, DaemonConfig, run_daemon_server};
use smoothie_daemon::log::{LOG_DIR_ENV_VAR, LogConfig};
use smoothie_daemon::net::{AuthManager, SpotifyNetClient};
use smoothie_daemon::playback::{
    DeferredBackend, PlaybackBackend, SoloistBackend, SoloistConfig, download_soloist, pair_soloist,
};
use smoothie_daemon::store::Store;
use smoothie_protocol::{Endpoint, IpcListener, default_endpoint};
use tokio::sync::watch;

struct CliArgs {
    endpoint: Endpoint,
    data_dir: PathBuf,
    cache_dir: PathBuf,
    log_dir: Option<PathBuf>,
    disable_log_file: bool,
    log_full: bool,
    custom_data_dir: bool,
    soloist_bin: Option<PathBuf>,
    soloist_api_key: Option<String>,
    device_name: String,
    oauth_client_id: Option<String>,
    oauth_redirect_uri: String,
    enable_soloist: bool,
    auto_download_soloist: bool,
    pair_soloist_only: bool,
    update_soloist_only: bool,
    auto_sync_on_start: bool,
    verbose: bool,
    show_help: bool,
}

impl CliArgs {
    fn parse() -> Result<Self, String> {
        let mut endpoint = default_endpoint();
        let mut data_dir = default_data_dir();
        let mut cache_dir = default_cache_dir();
        let mut log_dir = env::var_os(LOG_DIR_ENV_VAR)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let mut disable_log_file = false;
        let mut log_full = false;
        let mut custom_data_dir = false;
        let mut soloist_bin = None;
        let mut soloist_api_key = env::var("SPOTIFY_SOLOIST_KEY").ok();
        let mut device_name = "Smoothie".to_owned();
        let mut oauth_client_id = env::var("SPOTIFY_CLIENT_ID").ok();
        let mut oauth_redirect_uri = env::var("SPOTIFY_REDIRECT_URI")
            .unwrap_or_else(|_| DEFAULT_OAUTH_REDIRECT_URI.to_owned());
        let mut enable_soloist = true;
        let mut auto_download_soloist = true;
        let mut pair_soloist_only = false;
        let mut update_soloist_only = false;
        let mut auto_sync_on_start = true;
        let mut verbose = false;
        let mut show_help = false;

        let mut args = env::args().skip(1);
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "-h" | "--help" => {
                    show_help = true;
                }
                "--socket" => {
                    let val = next_value(&mut args, "--socket")?;
                    endpoint = Endpoint::UnixSocket(PathBuf::from(val));
                }
                "--pipe" => {
                    let val = next_value(&mut args, "--pipe")?;
                    endpoint = Endpoint::NamedPipe(val);
                }
                "--data-dir" => {
                    data_dir = PathBuf::from(next_value(&mut args, "--data-dir")?);
                    custom_data_dir = true;
                }
                "--cache-dir" => {
                    cache_dir = PathBuf::from(next_value(&mut args, "--cache-dir")?);
                }
                "--log-dir" => {
                    log_dir = Some(PathBuf::from(next_value(&mut args, "--log-dir")?));
                }
                "--no-log-file" => {
                    disable_log_file = true;
                }
                "--log-full" => {
                    log_full = true;
                }
                "--soloist-bin" => {
                    soloist_bin = Some(PathBuf::from(next_value(&mut args, "--soloist-bin")?));
                }
                "--soloist-key" => {
                    soloist_api_key = Some(next_value(&mut args, "--soloist-key")?);
                }
                "--pair-soloist" => {
                    pair_soloist_only = true;
                }
                "--update-soloist" => {
                    update_soloist_only = true;
                }
                "--no-soloist-download" => {
                    auto_download_soloist = false;
                }
                "--device-name" => {
                    device_name = next_value(&mut args, "--device-name")?;
                }
                "--client-id" => {
                    oauth_client_id = Some(next_value(&mut args, "--client-id")?);
                }
                "--redirect-uri" => {
                    oauth_redirect_uri = next_value(&mut args, "--redirect-uri")?;
                }
                "--no-soloist" => {
                    enable_soloist = false;
                }
                "--no-auto-sync" => {
                    auto_sync_on_start = false;
                }
                "-v" | "--verbose" => {
                    verbose = true;
                }
                other => {
                    return Err(format!("unknown argument: {other}"));
                }
            }
        }

        Ok(Self {
            endpoint,
            data_dir,
            cache_dir,
            log_dir,
            disable_log_file,
            log_full,
            custom_data_dir,
            soloist_bin,
            soloist_api_key,
            device_name,
            oauth_client_id,
            oauth_redirect_uri,
            enable_soloist,
            auto_download_soloist,
            pair_soloist_only,
            update_soloist_only,
            auto_sync_on_start,
            verbose,
            show_help,
        })
    }
}

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn print_usage() {
    println!(
        "smoothied - headless Smoothie Spotify daemon\n\n\
         USAGE:\n\
         \tsmoothied [OPTIONS]\n\n\
         OPTIONS:\n\
         \t--socket <PATH>        Override Unix domain socket path\n\
         \t--pipe <NAME>          Override Windows named pipe name\n\
         \t--data-dir <PATH>      Data directory for SQLite DB, OAuth token, and Soloist state\n\
         \t--cache-dir <PATH>     Cache directory for Soloist audio cache\n\
         \t--log-dir <PATH>       Directory for rotating daemon log files (fallback: SMOOTHIE_LOG_DIR)\n\
         \t--no-log-file          Disable rotating file logging (stderr only)\n\
         \t--log-full             Disable truncation of verbose log payload fields (fallback: SMOOTHIE_LOG_FULL=1)\n\
         \t--soloist-bin <PATH>   Explicit path to the Soloist executable\n\
         \t--soloist-key <KEY>    Soloist API key (fallback: SPOTIFY_SOLOIST_KEY)\n\
         \t--pair-soloist         Run one-time Soloist ZeroConf pairing into --data-dir and exit\n\
         \t--update-soloist       Download or refresh the managed Soloist binary into --data-dir and exit\n\
         \t--no-soloist-download  Do not automatically download Soloist when missing or expired\n\
         \t--device-name <NAME>   Spotify Connect device name (default: Smoothie)\n\
         \t--client-id <ID>       Spotify OAuth client ID (fallback: SPOTIFY_CLIENT_ID)\n\
         \t--redirect-uri <URI>   OAuth redirect URI (fallback: SPOTIFY_REDIRECT_URI)\n\
         \t--no-soloist           Start without launching a local Soloist playback process\n\
         \t--no-auto-sync         Skip automatic background library delta sync on startup\n\
         \t-v, --verbose          Print detailed daemon, IPC, sync, and Soloist logs to stderr\n\
         \t-h, --help             Show this help message"
    );
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = match CliArgs::parse() {
        Ok(c) => c,
        Err(err) => {
            eprintln!("smoothied: {err}\nRun `smoothied --help` for usage.");
            return ExitCode::from(2);
        }
    };

    if cli.show_help {
        print_usage();
        return ExitCode::SUCCESS;
    }

    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("smoothied: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: CliArgs) -> Result<(), String> {
    let resolved_log_dir =
        if cli.disable_log_file || cli.pair_soloist_only || cli.update_soloist_only {
            None
        } else if let Some(dir) = cli.log_dir {
            Some(dir)
        } else if cli.custom_data_dir {
            Some(cli.data_dir.join("logs"))
        } else {
            Some(default_log_dir())
        };
    let _log_guard =
        smoothie_daemon::log::init(LogConfig::new(cli.verbose, !cli.log_full, resolved_log_dir));

    if cli.update_soloist_only {
        let builds_dir = cli.data_dir.join("soloist").join("builds");
        let path = download_soloist(&builds_dir, false)
            .await
            .map_err(|e| e.to_string())?;
        println!("Soloist ready at {}", path.display());
        return Ok(());
    }

    if cli.pair_soloist_only {
        let mut soloist_cfg = SoloistConfig::with_dirs(
            cli.data_dir.join("soloist-data"),
            cli.cache_dir.join("soloist-cache"),
        );
        soloist_cfg.soloist_bin = cli.soloist_bin;
        soloist_cfg.auto_download = cli.auto_download_soloist;
        soloist_cfg.api_key = cli.soloist_api_key;
        soloist_cfg.device_name = cli.device_name;
        return pair_soloist(soloist_cfg).await.map_err(|e| e.to_string());
    }

    // 1. Cold-start local storage and OAuth state before touching the network.
    let db_path = cli.data_dir.join("library.db");
    let token_path = cli.data_dir.join("webapi-token.json");

    let store = Store::open(&db_path)
        .map_err(|e| format!("failed to open SQLite store at {}: {e}", db_path.display()))?;
    let mut auth = AuthManager::open(&token_path).map_err(|e| {
        format!(
            "failed to load OAuth token file at {}: {e}",
            token_path.display()
        )
    })?;
    if let Ok(token_url) = env::var("SMOOTHIE_TOKEN_URL")
        && !token_url.trim().is_empty()
    {
        auth = auth.with_token_url(token_url);
    }
    let oauth_client_id = match cli.oauth_client_id {
        Some(id) => Some(id),
        None => auth.client_id().await,
    };
    let net = match env::var("SMOOTHIE_SPOTIFY_API_BASE")
        .ok()
        .filter(|s| !s.trim().is_empty())
    {
        Some(api_base) => SpotifyNetClient::with_base_and_concurrency(
            auth,
            api_base,
            smoothie_daemon::net::BACKGROUND_MAX_CONCURRENCY,
        ),
        None => SpotifyNetClient::new(auth),
    }
    .map_err(|e| format!("failed to initialize HTTP/2 client: {e}"))?;

    // 2. Bind local IPC immediately so clients can browse/search SQLite and edit queues right away.
    let listener = IpcListener::bind(&cli.endpoint)
        .map_err(|e| format!("failed to bind IPC endpoint {:?}: {e}", cli.endpoint))?;
    tracing::info!(
        target: "daemon::app",
        pid = std::process::id(),
        endpoint = ?cli.endpoint,
        data_dir = %cli.data_dir.display(),
        log_dir = %_log_guard
            .log_dir()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "disabled".to_owned()),
        verbose = cli.verbose,
        "smoothied listening"
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    spawn_signal_watcher(shutdown_tx.clone());

    let playback_settings = store.get_playback_settings().unwrap_or_default();
    let soloist_data_dir = cli.data_dir.join("soloist-data");

    // 3. Bring up Soloist asynchronously in parallel while the IPC server is already live.
    let backend = DeferredBackend::<SoloistBackend>::new();
    let soloist_boot = if cli.enable_soloist {
        let mut soloist_cfg = SoloistConfig::with_dirs(
            soloist_data_dir.clone(),
            cli.cache_dir.join("soloist-cache"),
        );
        soloist_cfg.apply_playback_settings(&playback_settings);
        soloist_cfg.soloist_bin = cli.soloist_bin;
        soloist_cfg.auto_download = cli.auto_download_soloist;
        soloist_cfg.api_key = cli.soloist_api_key;
        soloist_cfg.device_name = cli.device_name;

        let backend_c = backend.clone();
        let event_tx = backend.event_sender();
        let mut boot_shutdown = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            tokio::select! {
                _ = wait_shutdown(&mut boot_shutdown) => {}
                res = SoloistBackend::start(soloist_cfg, event_tx) => {
                    match res {
                        Ok(soloist) => {
                            if *boot_shutdown.borrow() {
                                soloist.shutdown().await;
                            } else {
                                tracing::info!(
                                    target: "daemon::app",
                                    device_id = ?soloist.device_id(),
                                    expires_in_days = ?soloist.expires_in_days(),
                                    "local playback backend attached"
                                );
                                backend_c.attach(soloist).await;
                            }
                        }
                        Err(err) => {
                            tracing::warn!(
                                target: "daemon::app",
                                error = %err,
                                "local playback backend unavailable"
                            );
                            backend_c.emit_startup_failure(&err);
                        }
                    }
                }
            }
        }))
    } else {
        None
    };

    let extras_cfg = {
        let mut cfg = smoothie_daemon::extras::ExtrasConfig::from_cache_dir(&cli.cache_dir);
        if let Ok(lyrics_base) = env::var("SMOOTHIE_LYRICS_API_BASE")
            && !lyrics_base.trim().is_empty()
        {
            cfg.lyrics_base_url = Some(lyrics_base);
        }
        cfg
    };

    let daemon_cfg = DaemonConfig {
        oauth_client_id,
        oauth_redirect_uri: cli.oauth_redirect_uri,
        auto_sync_on_start: cli.auto_sync_on_start,
        extras: extras_cfg,
        ..DaemonConfig::default()
    };

    run_daemon_server(listener, store, backend, net, daemon_cfg, shutdown_tx).await;
    tracing::info!(target: "daemon::app", "smoothied shutting down");

    if let Some(boot) = soloist_boot {
        boot.abort();
        let _ = boot.await;
    }

    Ok(())
}

fn spawn_signal_watcher(shutdown_tx: watch::Sender<bool>) {
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};

            let mut sigterm = signal(SignalKind::terminate()).ok();
            let ctrl_c = tokio::signal::ctrl_c();
            match &mut sigterm {
                Some(term) => {
                    tokio::select! {
                        _ = ctrl_c => {}
                        _ = term.recv() => {}
                    }
                }
                None => {
                    let _ = ctrl_c.await;
                }
            }
        }

        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }

        let _ = shutdown_tx.send(true);
        tracing::info!(target: "daemon::app", "received termination signal");
    });
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

fn default_data_dir() -> PathBuf {
    #[cfg(unix)]
    {
        if let Some(xdg) = env::var_os("XDG_DATA_HOME").filter(|v| !v.is_empty()) {
            return PathBuf::from(xdg).join("smoothie");
        }
        if let Some(home) = env::var_os("HOME").filter(|v| !v.is_empty()) {
            return PathBuf::from(home)
                .join(".local")
                .join("share")
                .join("smoothie");
        }
        env::temp_dir().join("smoothie-data")
    }

    #[cfg(windows)]
    {
        if let Some(local_app) = env::var_os("LOCALAPPDATA").filter(|v| !v.is_empty()) {
            return PathBuf::from(local_app).join("smoothie");
        }
        env::temp_dir().join("smoothie-data")
    }
}

fn default_cache_dir() -> PathBuf {
    #[cfg(unix)]
    {
        if let Some(xdg) = env::var_os("XDG_CACHE_HOME").filter(|v| !v.is_empty()) {
            return PathBuf::from(xdg).join("smoothie");
        }
        if let Some(home) = env::var_os("HOME").filter(|v| !v.is_empty()) {
            return PathBuf::from(home).join(".cache").join("smoothie");
        }
        env::temp_dir().join("smoothie-cache")
    }

    #[cfg(windows)]
    {
        if let Some(local_app) = env::var_os("LOCALAPPDATA").filter(|v| !v.is_empty()) {
            return PathBuf::from(local_app).join("smoothie").join("cache");
        }
        env::temp_dir().join("smoothie-cache")
    }
}

fn default_log_dir() -> PathBuf {
    #[cfg(unix)]
    {
        if let Some(xdg) = env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
            return PathBuf::from(xdg).join("smoothie").join("logs");
        }
        if let Some(home) = env::var_os("HOME").filter(|v| !v.is_empty()) {
            return PathBuf::from(home)
                .join(".local")
                .join("state")
                .join("smoothie")
                .join("logs");
        }
        env::temp_dir().join("smoothie-logs")
    }

    #[cfg(windows)]
    {
        if let Some(local_app) = env::var_os("LOCALAPPDATA").filter(|v| !v.is_empty()) {
            return PathBuf::from(local_app).join("smoothie").join("logs");
        }
        env::temp_dir().join("smoothie-logs")
    }
}
