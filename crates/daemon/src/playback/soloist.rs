//! Spotify Soloist process supervisor and persistent WebSocket playback backend.
//!
//! Reference: <https://developer.spotify.com/personal/documentation/soloist/reference/websocket-api>.

use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use smoothie_protocol::{
    AlbumId, AlbumRef, ArtistId, ArtistRef, AudioQuality, ContextUri, DeviceId, PlaybackSettings,
    PlaybackStatus, PositionAnchor, RepeatMode, TrackSummary, TrackUri,
};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, Notify, broadcast, mpsc};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::playback::PlaybackError;
use crate::playback::backend::{
    BackendEvent, BackendPlaybackSnapshot, BackendQueueItem, BackendQueueSnapshot,
    BackendQueueSource, PlaybackBackend,
};

/// Process exit code emitted by Soloist when its time-limited build has expired.
pub const SOLOIST_EXPIRED_EXIT_CODE: i32 = 10;

const LISTENING_LINE: &str = "websocket server listening on ";
const REGISTERED_CLUSTER_LINE: &str = "hm://connect-state/v1/cluster";
const REGISTERED_CONNECTIVITY_LINE: &str =
    "ConnectConnectivityListener: received new_connection_id";
const INVALID_API_KEY_MARKER: &str = "make sure the API key is valid";
const RECENT_STDIO_LINES: usize = 8;
const STDIO_DRAIN_GRACE: Duration = Duration::from_millis(200);
const EVENT_BROADCAST_CAPACITY: usize = 256;
const FETCH_QUEUE_TIMEOUT: Duration = Duration::from_secs(5);
/// Soloist's own internal settings directory layout under `--data-dir` (logged on boot as
/// `settings_path: <data_dir>/settings`).
const SOLOIST_SETTINGS_DIR: &str = "settings";
const SOLOIST_USERS_DIR: &str = "Users";
const SOLOIST_PREFS_FILE: &str = "prefs";
const SOLOIST_PREFS_TMP_EXT: &str = "smoothie-tmp";

/// Configuration for launching a managed Soloist child process.
#[derive(Debug, Clone)]
pub struct SoloistConfig {
    pub soloist_bin: Option<PathBuf>,
    pub data_dir: PathBuf,
    pub cache_dir: PathBuf,
    pub device_name: String,
    pub api_key: Option<String>,
    pub quality: AudioQuality,
    pub normalize: bool,
    pub audio_device: Option<String>,
    pub initial_volume: u8,
    pub cache_size_mb: u32,
    pub startup_timeout: Duration,
}

impl SoloistConfig {
    /// Creates a configuration with standard defaults for a given state root directory.
    pub fn with_dirs(data_dir: impl Into<PathBuf>, cache_dir: impl Into<PathBuf>) -> Self {
        let defaults = PlaybackSettings::default();
        Self {
            soloist_bin: None,
            data_dir: data_dir.into(),
            cache_dir: cache_dir.into(),
            device_name: "Smoothie".to_owned(),
            api_key: std::env::var("SPOTIFY_SOLOIST_KEY").ok(),
            quality: defaults.quality,
            normalize: defaults.normalize,
            audio_device: defaults.audio_device,
            initial_volume: defaults.initial_volume,
            cache_size_mb: defaults.cache_size_mb,
            startup_timeout: Duration::from_secs(20),
        }
    }

    /// Applies persisted `PlaybackSettings` onto this Soloist launch configuration.
    pub fn apply_playback_settings(&mut self, settings: &PlaybackSettings) {
        self.quality = settings.quality;
        self.normalize = settings.normalize;
        self.audio_device = settings.audio_device.clone();
        self.initial_volume = settings.initial_volume.min(100);
        self.cache_size_mb = settings.cache_size_mb;
    }
}

/// Atomically writes Soloist audio quality and loudness normalization preferences into
/// Soloist's settings files under `--data-dir`.
pub fn apply_soloist_prefs(data_dir: &Path, quality: AudioQuality, normalize: bool) {
    let settings_dir = data_dir.join(SOLOIST_SETTINGS_DIR);
    if fs::create_dir_all(&settings_dir).is_err() {
        return;
    }
    let user_prefs = fs::read_dir(settings_dir.join(SOLOIST_USERS_DIR))
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path().join(SOLOIST_PREFS_FILE))
        .filter(|path| path.is_file());

    for path in std::iter::once(settings_dir.join(SOLOIST_PREFS_FILE)).chain(user_prefs) {
        let existing = match fs::read_to_string(&path) {
            Ok(text) => text,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(_) => continue,
        };
        let updated = render_soloist_prefs(&existing, quality, normalize);
        if updated == existing {
            continue;
        }
        let staged = path.with_extension(SOLOIST_PREFS_TMP_EXT);
        let _ = fs::write(&staged, updated).and_then(|()| fs::rename(&staged, &path));
    }
}

fn render_soloist_prefs(existing: &str, quality: AudioQuality, normalize: bool) -> String {
    const OWNED_KEYS: [&str; 3] = [
        "audio.play_bitrate_enumeration",
        "audio.play_bitrate_non_metered_enumeration",
        "audio.normalize_v2",
    ];
    let mut out = String::new();
    for line in existing.lines() {
        let owned = OWNED_KEYS.iter().any(|key| {
            line.strip_prefix(key)
                .is_some_and(|rest| rest.starts_with('='))
        });
        if !owned {
            out.push_str(line);
            out.push('\n');
        }
    }
    if let Some(level) = quality.soloist_level() {
        out.push_str(&format!("audio.play_bitrate_enumeration={level}\n"));
        out.push_str(&format!(
            "audio.play_bitrate_non_metered_enumeration={level}\n"
        ));
    }
    out.push_str(&format!("audio.normalize_v2={normalize}\n"));
    out
}

struct SoloistRuntime {
    data_dir: Option<PathBuf>,
    device_id: RwLock<Option<DeviceId>>,
    expires_in_days: RwLock<Option<i32>>,
    connected: AtomicBool,
    /// True once Soloist has registered with Spotify Connect (dealer/cluster) and its
    /// `device_id` can be targeted by Web API playback commands.
    registered: AtomicBool,
    /// True once Soloist's WS `auth_state` reports an authenticated Spotify session
    /// (occurs before Connect registration finishes).
    logged_in: AtomicBool,
    cmd_tx: mpsc::UnboundedSender<Value>,
    event_tx: broadcast::Sender<BackendEvent>,
    child: Mutex<Option<Child>>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl SoloistRuntime {
    /// Updates auth/registration flags from an incoming Soloist WS event and fetches
    /// `get_state` once Soloist transitions into a logged-in session.
    fn observe_ws_event(&self, event: &BackendEvent) {
        if let BackendEvent::AuthState {
            logged_in,
            is_active,
        } = event
        {
            let now_logged_in = *logged_in || *is_active;
            let just_logged_in =
                !self.logged_in.swap(now_logged_in, Ordering::AcqRel) && now_logged_in;
            if just_logged_in {
                let _ = self.cmd_tx.send(json!({ "command": "get_state" }));
            }
        }
        if matches!(
            event,
            BackendEvent::DeviceChanged { is_active: true }
                | BackendEvent::AuthState {
                    is_active: true,
                    ..
                }
                | BackendEvent::PlaybackState(BackendPlaybackSnapshot {
                    is_active: true,
                    ..
                })
        ) {
            self.registered.store(true, Ordering::Release);
        }
    }
}

/// Primary playback backend managing a Soloist child process over one persistent WebSocket.
#[derive(Clone)]
pub struct SoloistBackend {
    rt: Arc<SoloistRuntime>,
}

impl SoloistBackend {
    /// Spawns Soloist, discovers its local WS port and stderr `device_id`, and connects the
    /// persistent multiplexed WebSocket stream publishing directly into `event_tx`.
    pub async fn start(
        cfg: SoloistConfig,
        event_tx: broadcast::Sender<BackendEvent>,
    ) -> Result<Self, PlaybackError> {
        let bin = resolve_soloist_bin(cfg.soloist_bin.as_deref())?;
        fs::create_dir_all(&cfg.data_dir)?;
        fs::create_dir_all(&cfg.cache_dir)?;
        apply_soloist_prefs(&cfg.data_dir, cfg.quality, cfg.normalize);

        for stale in ["ws.port", "ws.addr"] {
            let _ = fs::remove_file(cfg.data_dir.join(stale));
        }

        let mut cmd = Command::new(&bin);
        cmd.args([
            "--device-name",
            &cfg.device_name,
            "--ws",
            "127.0.0.1:0",
            "--cache-size",
            &cfg.cache_size_mb.to_string(),
            "--initial-volume",
            &cfg.initial_volume.min(100).to_string(),
            "--verbose",
        ])
        .arg("--data-dir")
        .arg(&cfg.data_dir)
        .arg("--cache-dir")
        .arg(&cfg.cache_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

        if let Some(dev) = cfg
            .audio_device
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            cmd.args(["--audio-device", dev]);
        }

        if let Some(key) = &cfg.api_key {
            cmd.args(["--api-key", key]);
        }

        tracing::info!(
            target: "daemon::soloist",
            bin = %bin.display(),
            device_name = %cfg.device_name,
            audio_device = ?cfg.audio_device,
            quality = ?cfg.quality,
            normalize = cfg.normalize,
            has_api_key = cfg.api_key.is_some(),
            "spawning Soloist process"
        );

        let mut child = cmd
            .spawn()
            .map_err(|e| PlaybackError::SpawnFailed(format!("{}: {e}", bin.display())))?;

        let listening = Arc::new(Notify::new());
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<Value>();

        let stdout = child.stdout.take();
        let stderr = child.stderr.take();

        let rt = Arc::new(SoloistRuntime {
            data_dir: Some(cfg.data_dir.clone()),
            device_id: RwLock::new(None),
            expires_in_days: RwLock::new(None),
            connected: AtomicBool::new(false),
            registered: AtomicBool::new(false),
            logged_in: AtomicBool::new(false),
            cmd_tx,
            event_tx,
            child: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        });

        let recent_output: Arc<std::sync::Mutex<VecDeque<String>>> = Arc::new(
            std::sync::Mutex::new(VecDeque::with_capacity(RECENT_STDIO_LINES)),
        );
        let mut spawned_tasks = Vec::new();
        if let Some(out) = stdout {
            spawned_tasks.push(tokio::spawn(drain_stdio(
                out,
                Arc::clone(&rt),
                Arc::clone(&listening),
                Arc::clone(&recent_output),
            )));
        }
        if let Some(err) = stderr {
            spawned_tasks.push(tokio::spawn(drain_stdio(
                err,
                Arc::clone(&rt),
                Arc::clone(&listening),
                Arc::clone(&recent_output),
            )));
        }

        let port = match wait_for_ws_port(
            &mut child,
            &cfg.data_dir,
            &listening,
            cfg.startup_timeout,
        )
        .await
        {
            Ok(port) => port,
            Err(err) => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                for t in spawned_tasks {
                    let _ = tokio::time::timeout(STDIO_DRAIN_GRACE, t).await;
                }
                let detail = recent_output
                    .lock()
                    .ok()
                    .map(|buf| buf.iter().cloned().collect::<Vec<_>>().join(" | "))
                    .unwrap_or_default();
                let err = match err {
                    PlaybackError::ExitedEarly(status) if !detail.is_empty() => {
                        PlaybackError::ExitedEarly(format!("{status}: {detail}"))
                    }
                    other => other,
                };
                return Err(err);
            }
        };

        let ws_url = format!("ws://127.0.0.1:{port}");
        let ws_task = match spawn_ws_loop(&ws_url, Arc::clone(&rt), cmd_rx).await {
            Ok(task) => task,
            Err(err) => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                for t in spawned_tasks {
                    t.abort();
                }
                return Err(err);
            }
        };
        spawned_tasks.push(ws_task);

        *rt.child.lock().await = Some(child);
        *rt.tasks.lock().await = spawned_tasks;

        Ok(Self { rt })
    }

    /// Connects directly to an existing Soloist-compatible WebSocket endpoint without spawning a
    /// child process (used in offline mock-WebSocket unit tests).
    pub async fn connect_existing_ws(
        ws_url: &str,
        device_id: Option<DeviceId>,
        expires_in_days: Option<i32>,
    ) -> Result<Self, PlaybackError> {
        let (event_tx, _) = broadcast::channel(EVENT_BROADCAST_CAPACITY);
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<Value>();
        let rt = Arc::new(SoloistRuntime {
            data_dir: None,
            device_id: RwLock::new(device_id),
            expires_in_days: RwLock::new(expires_in_days),
            connected: AtomicBool::new(false),
            registered: AtomicBool::new(true),
            logged_in: AtomicBool::new(false),
            cmd_tx,
            event_tx,
            child: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        });

        let ws_task = spawn_ws_loop(ws_url, Arc::clone(&rt), cmd_rx).await?;
        rt.tasks.lock().await.push(ws_task);

        let backend = Self { rt };
        backend.request_state().await?;
        Ok(backend)
    }

    fn send_raw(&self, cmd: Value) -> Result<(), PlaybackError> {
        if !self.rt.connected.load(Ordering::Acquire) {
            return Err(PlaybackError::Disconnected);
        }
        self.rt
            .cmd_tx
            .send(cmd)
            .map_err(|_| PlaybackError::Disconnected)
    }
}

impl PlaybackBackend for SoloistBackend {
    fn device_id(&self) -> Option<DeviceId> {
        self.rt.device_id.read().ok().and_then(|g| g.clone())
    }

    fn expires_in_days(&self) -> Option<i32> {
        self.rt.expires_in_days.read().ok().and_then(|g| *g)
    }

    fn is_connected(&self) -> bool {
        self.rt.connected.load(Ordering::Acquire)
    }

    fn is_registered(&self) -> bool {
        self.rt.connected.load(Ordering::Acquire) && self.rt.registered.load(Ordering::Acquire)
    }

    fn has_saved_credentials(&self) -> bool {
        self.rt
            .data_dir
            .as_deref()
            .is_some_and(has_soloist_user_dir)
    }

    fn apply_settings(&self, settings: &PlaybackSettings) {
        if let Some(dir) = &self.rt.data_dir {
            apply_soloist_prefs(dir, settings.quality, settings.normalize);
        }
    }

    fn subscribe(&self) -> broadcast::Receiver<BackendEvent> {
        self.rt.event_tx.subscribe()
    }

    async fn activate(&self) -> Result<(), PlaybackError> {
        self.send_raw(json!({ "command": "activate" }))
    }

    async fn deactivate(&self) -> Result<(), PlaybackError> {
        self.send_raw(json!({ "command": "deactivate" }))
    }

    async fn resume(&self) -> Result<(), PlaybackError> {
        self.send_raw(json!({ "command": "play" }))
    }

    async fn pause(&self) -> Result<(), PlaybackError> {
        self.send_raw(json!({ "command": "pause" }))
    }

    async fn skip_next(&self) -> Result<(), PlaybackError> {
        self.send_raw(json!({ "command": "skip_next" }))
    }

    async fn skip_prev(&self) -> Result<(), PlaybackError> {
        self.send_raw(json!({ "command": "skip_prev" }))
    }

    async fn seek(&self, position_ms: u64) -> Result<(), PlaybackError> {
        self.send_raw(json!({ "command": "seek", "position_ms": position_ms }))
    }

    async fn set_volume(&self, pct: u8) -> Result<(), PlaybackError> {
        self.send_raw(json!({ "command": "set_volume", "volume": pct.min(100) }))
    }

    async fn set_shuffle(&self, enabled: bool) -> Result<(), PlaybackError> {
        self.send_raw(json!({ "command": "set_shuffle", "enabled": enabled }))
    }

    async fn set_repeat(&self, mode: RepeatMode) -> Result<(), PlaybackError> {
        // Soloist maps repeat onto two boolean commands in a specific transition order.
        match mode {
            RepeatMode::Off => {
                self.send_raw(json!({ "command": "set_repeat_track", "enabled": false }))?;
                self.send_raw(json!({ "command": "set_repeat_context", "enabled": false }))
            }
            RepeatMode::Context => {
                self.send_raw(json!({ "command": "set_repeat_track", "enabled": false }))?;
                self.send_raw(json!({ "command": "set_repeat_context", "enabled": true }))
            }
            RepeatMode::Track => {
                self.send_raw(json!({ "command": "set_repeat_context", "enabled": false }))?;
                self.send_raw(json!({ "command": "set_repeat_track", "enabled": true }))
            }
        }
    }

    async fn request_state(&self) -> Result<(), PlaybackError> {
        if self.rt.logged_in.load(Ordering::Acquire) {
            self.send_raw(json!({ "command": "get_state" }))
        } else {
            // Soloist opens its WS before finishing login; `spawn_ws_loop` automatically sends
            // `get_state` once `auth_state` reports `logged_in: true`.
            self.send_raw(json!({ "command": "get_auth_state" }))
        }
    }

    async fn fetch_queue(&self, limit: usize) -> Result<BackendQueueSnapshot, PlaybackError> {
        // Subscribe before sending so a fast reply cannot race ahead of the receiver.
        let mut rx = self.rt.event_tx.subscribe();
        self.send_raw(json!({ "command": "get_queue", "limit": limit }))?;

        tokio::time::timeout(FETCH_QUEUE_TIMEOUT, async {
            loop {
                match rx.recv().await {
                    Ok(BackendEvent::QueueChanged(snap)) => return Ok(snap),
                    Ok(BackendEvent::Expired) => return Err(PlaybackError::Expired),
                    Ok(BackendEvent::Disconnected { .. }) => {
                        return Err(PlaybackError::Disconnected);
                    }
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => {
                        return Err(PlaybackError::Disconnected);
                    }
                }
            }
        })
        .await
        .map_err(|_| PlaybackError::Timeout("waiting for Soloist queue_changed".to_owned()))?
    }

    async fn shutdown(&self) {
        self.rt.connected.store(false, Ordering::Release);
        if let Some(mut child) = self.rt.child.lock().await.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        let tasks = std::mem::take(&mut *self.rt.tasks.lock().await);
        for task in tasks {
            task.abort();
        }
    }
}

/// Stores the Soloist API key (when provided) and runs interactive `--pair` into `cfg.data_dir`.
///
/// Streams Soloist output to stderr and fails explicitly with `PlaybackError::InvalidApiKey` if
/// Spotify rejects the API key during pairing.
pub async fn pair_soloist(cfg: SoloistConfig) -> Result<(), PlaybackError> {
    let bin = resolve_soloist_bin(cfg.soloist_bin.as_deref())?;
    fs::create_dir_all(&cfg.data_dir)?;

    if let Some(key) = cfg
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|k| !k.is_empty())
    {
        let mut child = Command::new(&bin)
            .args(["setup-api-key", "--data-dir"])
            .arg(&cfg.data_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|e| PlaybackError::SpawnFailed(format!("{}: {e}", bin.display())))?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(key.as_bytes()).await?;
            stdin.write_all(b"\n").await?;
            stdin.shutdown().await?;
        }
        let status = child.wait().await?;
        if !status.success() {
            return Err(PlaybackError::ExitedEarly(format!(
                "setup-api-key exited with {status}"
            )));
        }
    }

    eprintln!(
        "Pairing Soloist as `{}` into {}...\nSelect `{}` in your Spotify app on the same network to finish pairing.",
        cfg.device_name,
        cfg.data_dir.display(),
        cfg.device_name
    );

    let mut child = Command::new(&bin)
        .args(["--device-name", &cfg.device_name, "--data-dir"])
        .arg(&cfg.data_dir)
        .arg("--pair")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| PlaybackError::SpawnFailed(format!("{}: {e}", bin.display())))?;

    let invalid_key = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    if let Some(out) = child.stdout.take() {
        let flag = Arc::clone(&invalid_key);
        readers.push(tokio::spawn(async move {
            let mut lines = BufReader::new(out).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if is_invalid_api_key_line(&line) {
                    flag.store(true, Ordering::Release);
                }
                eprintln!("{line}");
            }
        }));
    }
    if let Some(err) = child.stderr.take() {
        let flag = Arc::clone(&invalid_key);
        readers.push(tokio::spawn(async move {
            let mut lines = BufReader::new(err).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if is_invalid_api_key_line(&line) {
                    flag.store(true, Ordering::Release);
                }
                eprintln!("{line}");
            }
        }));
    }

    let status = child.wait().await?;
    for handle in readers {
        let _ = handle.await;
    }

    if invalid_key.load(Ordering::Acquire) {
        return Err(PlaybackError::InvalidApiKey);
    }
    if status.code() == Some(SOLOIST_EXPIRED_EXIT_CODE) {
        return Err(PlaybackError::Expired);
    }
    if !status.success() {
        return Err(PlaybackError::ExitedEarly(format!(
            "soloist --pair exited with {status}"
        )));
    }
    Ok(())
}

/// Locates an installed Soloist binary using explicit path, `SOLOIST_BIN`, `PATH`, or known local
/// state directories.
pub fn resolve_soloist_bin(explicit: Option<&Path>) -> Result<PathBuf, PlaybackError> {
    if let Some(path) = explicit {
        if path.is_file() {
            return Ok(path.to_path_buf());
        }
        return Err(PlaybackError::BinaryNotFound(path.display().to_string()));
    }

    if let Ok(env_path) = std::env::var("SOLOIST_BIN") {
        let p = PathBuf::from(env_path);
        if p.is_file() {
            return Ok(p);
        }
    }

    let exe_name = if cfg!(windows) {
        "soloist.exe"
    } else {
        "soloist"
    };
    if let Some(paths) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&paths) {
            let candidate = dir.join(exe_name);
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }

    #[cfg(unix)]
    if let Ok(home) = std::env::var("HOME") {
        let builds_dir = PathBuf::from(home).join(".local/state/spotifast/soloist/builds");
        if let Ok(entries) = fs::read_dir(&builds_dir) {
            let mut candidates: Vec<PathBuf> = entries
                .flatten()
                .map(|e| e.path().join("soloist"))
                .filter(|p| p.is_file())
                .collect();
            candidates.sort();
            if let Some(found) = candidates.pop() {
                return Ok(found);
            }
        }
    }

    Err(PlaybackError::BinaryNotFound(
        "set SOLOIST_BIN or install soloist on PATH".to_owned(),
    ))
}

async fn wait_for_ws_port(
    child: &mut Child,
    data_dir: &Path,
    listening: &Notify,
    timeout: Duration,
) -> Result<u16, PlaybackError> {
    tokio::time::timeout(timeout, async {
        loop {
            if let Some(exit) = child.try_wait()? {
                if exit.code() == Some(SOLOIST_EXPIRED_EXIT_CODE) {
                    return Err(PlaybackError::Expired);
                }
                return Err(PlaybackError::ExitedEarly(exit.to_string()));
            }
            if let Ok(text) = tokio::fs::read_to_string(data_dir.join("ws.port")).await
                && let Ok(port) = text.trim().parse::<u16>()
                && port != 0
            {
                return Ok(port);
            }
            tokio::select! {
                _ = listening.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(25)) => {}
            }
        }
    })
    .await
    .map_err(|_| PlaybackError::Timeout("waiting for Soloist ws.port".to_owned()))?
}

async fn drain_stdio<R: AsyncRead + Unpin>(
    stream: R,
    rt: Arc<SoloistRuntime>,
    listening: Arc<Notify>,
    recent_output: Arc<std::sync::Mutex<VecDeque<String>>>,
) {
    let mut lines = BufReader::new(stream).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let cleaned = strip_ansi(&line).trim().to_owned();
        if !cleaned.is_empty() {
            tracing::trace!(target: "daemon::soloist", line = %cleaned, "soloist stdio");
            if let Ok(mut buf) = recent_output.lock() {
                if buf.len() == RECENT_STDIO_LINES {
                    buf.pop_front();
                }
                buf.push_back(cleaned.clone());
            }
        }
        if line.contains(LISTENING_LINE) {
            tracing::debug!(target: "daemon::soloist", "soloist websocket listener ready");
            listening.notify_waiters();
        }
        if is_connect_registered_line(&line) && !rt.registered.swap(true, Ordering::AcqRel) {
            tracing::info!(
                target: "daemon::soloist",
                device_id = ?rt.device_id.read().ok().and_then(|g| g.clone()),
                "soloist registered with Spotify Connect cluster"
            );
        }
        if is_invalid_api_key_line(&line) {
            tracing::error!(
                target: "daemon::soloist",
                "Soloist API key rejected by Spotify"
            );
            rt.registered.store(false, Ordering::Release);
            let _ = rt.event_tx.send(BackendEvent::CommandFailed {
                command: "auth".to_owned(),
                message: "Soloist API key was rejected by Spotify; re-run `smoothied --pair-soloist` with a valid key".to_owned(),
            });
        }
        let mut ready_updated = false;
        if let Some(days) = parse_expires_in_days(&line)
            && let Ok(mut g) = rt.expires_in_days.write()
        {
            tracing::info!(
                target: "daemon::soloist",
                expires_in_days = days,
                "parsed Soloist build expiry"
            );
            *g = Some(days);
            ready_updated = true;
        }
        if let Some(id) = parse_ready_device_id(&line)
            && let Ok(mut g) = rt.device_id.write()
        {
            tracing::info!(
                target: "daemon::soloist",
                device_id = %id,
                "parsed Soloist device_id"
            );
            *g = Some(id);
            ready_updated = true;
        }
        if ready_updated {
            let device_id = rt.device_id.read().ok().and_then(|g| g.clone());
            let expires_in_days = rt.expires_in_days.read().ok().and_then(|g| *g);
            let _ = rt.event_tx.send(BackendEvent::Ready {
                device_id,
                expires_in_days,
            });
        }
    }
}

async fn spawn_ws_loop(
    ws_url: &str,
    rt: Arc<SoloistRuntime>,
    mut cmd_rx: mpsc::UnboundedReceiver<Value>,
) -> Result<tokio::task::JoinHandle<()>, PlaybackError> {
    let (ws, _) = connect_async(ws_url)
        .await
        .map_err(|e| PlaybackError::WebSocket(e.to_string()))?;
    rt.connected.store(true, Ordering::Release);
    tracing::info!(target: "daemon::ws", ws_url = %ws_url, "connected to Soloist websocket");

    let (mut write, mut read) = ws.split();
    let task = tokio::spawn(async move {
        let disconnect_reason = loop {
            tokio::select! {
                Some(mut cmd) = cmd_rx.recv() => {
                    cmd["type"] = json!("command");
                    let cmd_name = cmd
                        .get("command")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown");
                    let serialized = cmd.to_string();
                    tracing::debug!(target: "daemon::ws", command = %cmd_name, "ws tx");
                    tracing::trace!(target: "daemon::ws", payload = %serialized, "ws tx frame");
                    if let Err(err) = write.send(Message::Text(serialized.into())).await {
                        break format!("websocket send error: {err}");
                    }
                }
                incoming = read.next() => {
                    match incoming {
                        Some(Ok(Message::Text(text))) => {
                            tracing::trace!(target: "daemon::ws", payload = %text, "ws rx frame");
                            match serde_json::from_str::<Value>(&text) {
                                Ok(payload) => {
                                    let frame_type = payload
                                        .get("type")
                                        .and_then(Value::as_str)
                                        .unwrap_or("unknown");
                                    if let Some(event) = parse_ws_event(&payload) {
                                        tracing::debug!(
                                            target: "daemon::ws",
                                            frame_type = %frame_type,
                                            "ws rx"
                                        );
                                        rt.observe_ws_event(&event);
                                        let _ = rt.event_tx.send(event);
                                    } else {
                                        tracing::trace!(
                                            target: "daemon::ws",
                                            frame_type = %frame_type,
                                            "ignored ws frame"
                                        );
                                    }
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        target: "daemon::ws",
                                        error = %err,
                                        "failed to parse Soloist websocket JSON frame"
                                    );
                                }
                            }
                        }
                        Some(Ok(Message::Close(_))) | None => {
                            break "websocket closed".to_owned();
                        }
                        Some(Err(err)) => {
                            break format!("websocket read error: {err}");
                        }
                        _ => {}
                    }
                }
            }
        };

        rt.connected.store(false, Ordering::Release);
        rt.registered.store(false, Ordering::Release);
        rt.logged_in.store(false, Ordering::Release);
        // Check whether the child process exited with the expiry code before reporting disconnect.
        let expired = if let Some(child) = rt.child.lock().await.as_mut() {
            matches!(
                child.try_wait().ok().flatten().and_then(|s| s.code()),
                Some(SOLOIST_EXPIRED_EXIT_CODE)
            )
        } else {
            false
        };
        if expired {
            tracing::error!(
                target: "daemon::ws",
                reason = %disconnect_reason,
                "Soloist websocket closed due to expired build"
            );
            let _ = rt.event_tx.send(BackendEvent::Expired);
        } else {
            tracing::warn!(
                target: "daemon::ws",
                reason = %disconnect_reason,
                "Soloist websocket disconnected"
            );
            let _ = rt.event_tx.send(BackendEvent::Disconnected {
                reason: disconnect_reason,
            });
        }
    });

    Ok(task)
}

fn has_soloist_user_dir(data_dir: &Path) -> bool {
    let users_dir = data_dir.join(SOLOIST_SETTINGS_DIR).join(SOLOIST_USERS_DIR);
    fs::read_dir(users_dir)
        .ok()
        .into_iter()
        .flatten()
        .flatten()
        .any(|entry| entry.path().is_dir())
}

/// Strips ANSI CSI escape sequences (such as `\x1b[0m`) from Soloist's colored stderr logs.
fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for seq in chars.by_ref() {
                if ('@'..='~').contains(&seq) {
                    break;
                }
            }
        } else {
            out.push(ch);
        }
    }
    out
}

/// Returns true when a Soloist log line confirms Spotify Connect dealer/cluster registration.
pub(crate) fn is_connect_registered_line(line: &str) -> bool {
    let clean = strip_ansi(line);
    clean.contains(REGISTERED_CLUSTER_LINE) || clean.contains(REGISTERED_CONNECTIVITY_LINE)
}

/// Returns true when a Soloist log line indicates Spotify rejected the Soloist API key.
pub(crate) fn is_invalid_api_key_line(line: &str) -> bool {
    strip_ansi(line).contains(INVALID_API_KEY_MARKER)
}

/// Extracts `device_id=<id>` from Soloist's startup stderr `ready, ...` line.
pub(crate) fn parse_ready_device_id(line: &str) -> Option<DeviceId> {
    let clean = strip_ansi(line);
    if !clean.contains("ready,") {
        return None;
    }
    let idx = clean.find("device_id=")?;
    let tail = &clean[idx + "device_id=".len()..];
    let id = tail.split_whitespace().next()?.trim_end_matches(',');
    if id.is_empty() {
        None
    } else {
        Some(DeviceId::from(id))
    }
}

/// Extracts remaining lifetime days from Soloist's `client expires in <N> days` log line.
pub(crate) fn parse_expires_in_days(line: &str) -> Option<i32> {
    let clean = strip_ansi(line);
    let idx = clean.find("client expires in ")?;
    let tail = &clean[idx + "client expires in ".len()..];
    let num = tail.split_whitespace().next()?;
    num.parse::<i32>().ok()
}

/// Parses an incoming Soloist WebSocket JSON frame into a `BackendEvent`.
pub(crate) fn parse_ws_event(payload: &Value) -> Option<BackendEvent> {
    let kind = payload.get("type")?.as_str()?;
    match kind {
        "auth_state" => {
            let logged_in = payload.get("logged_in")?.as_bool()?;
            let is_active = payload
                .get("is_active")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            Some(BackendEvent::AuthState {
                logged_in: logged_in || is_active,
                is_active,
            })
        }
        "device_changed" => Some(BackendEvent::DeviceChanged {
            is_active: payload
                .get("is_active")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }),
        "playback_state" => Some(BackendEvent::PlaybackState(parse_playback_state(payload))),
        "playback_changed" => {
            let status = parse_status(payload.get("status").and_then(Value::as_str));
            Some(BackendEvent::PlaybackStatusChanged(status))
        }
        "track_changed" => {
            let item = payload.get("item").and_then(parse_soloist_item);
            Some(BackendEvent::TrackChanged(item))
        }
        "context_changed" => {
            let uri = payload
                .pointer("/context/uri")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ContextUri::from);
            Some(BackendEvent::ContextChanged(uri))
        }
        "position_sync" => {
            let pos_val = payload.get("position").unwrap_or(payload);
            let anchor = parse_position_anchor(pos_val)?;
            Some(BackendEvent::PositionSync(anchor))
        }
        "options_changed" => {
            let opts = payload.get("options")?;
            let shuffle = opts
                .get("shuffle")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let repeat = opts
                .get("repeat")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<RepeatMode>().ok())
                .unwrap_or(RepeatMode::Off);
            Some(BackendEvent::OptionsChanged { shuffle, repeat })
        }
        "volume_changed" => {
            let vol = payload.get("volume").and_then(Value::as_u64)?.min(100) as u8;
            Some(BackendEvent::VolumeChanged(vol))
        }
        "queue_changed" => Some(BackendEvent::QueueChanged(parse_queue_snapshot(payload))),
        "command_result" => {
            let error = payload
                .get("error")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())?;
            let command = payload
                .get("command")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_owned();
            Some(BackendEvent::CommandFailed {
                command,
                message: error.to_owned(),
            })
        }
        _ => None,
    }
}

fn parse_playback_state(payload: &Value) -> BackendPlaybackSnapshot {
    let status = parse_status(payload.get("status").and_then(Value::as_str));
    let is_active = payload
        .get("is_active")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let context_uri = payload
        .pointer("/context/uri")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ContextUri::from);
    let item = payload.get("item").and_then(parse_soloist_item);
    let position = payload.get("position").and_then(parse_position_anchor);
    let volume_pct = payload
        .get("volume")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .min(100) as u8;
    let shuffle = payload
        .pointer("/options/shuffle")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let repeat = payload
        .pointer("/options/repeat")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<RepeatMode>().ok())
        .unwrap_or(RepeatMode::Off);

    BackendPlaybackSnapshot {
        status,
        is_active,
        context_uri,
        item,
        position,
        volume_pct,
        shuffle,
        repeat,
    }
}

fn parse_status(raw: Option<&str>) -> PlaybackStatus {
    match raw {
        Some("playing") => PlaybackStatus::Playing,
        Some("paused") => PlaybackStatus::Paused,
        Some("buffering") => PlaybackStatus::Buffering,
        _ => PlaybackStatus::Idle,
    }
}

fn parse_position_anchor(pos: &Value) -> Option<PositionAnchor> {
    let position_ms = pos
        .get("position_ms")
        .and_then(|v| v.as_u64().or_else(|| v.as_f64().map(|f| f.max(0.0) as u64)))?;
    let speed = pos
        .get("speed")
        .and_then(Value::as_f64)
        .unwrap_or(0.0)
        .clamp(0.0, 4.0) as f32;
    let raw_ts = pos
        .get("timestamp_ms")
        .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))
        .unwrap_or(0);
    let timestamp_ms = if raw_ts > 0 {
        raw_ts
    } else if speed > 0.0 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as i64
    } else {
        0
    };
    Some(PositionAnchor {
        position_ms,
        timestamp_ms,
        speed,
    })
}

fn parse_queue_snapshot(payload: &Value) -> BackendQueueSnapshot {
    let parse_entries = |key: &str| -> Vec<BackendQueueItem> {
        payload
            .get(key)
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|entry| {
                        let track = entry.get("item").and_then(parse_soloist_item)?;
                        let uid = entry
                            .get("uid")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned();
                        let source = BackendQueueSource::parse(
                            entry
                                .get("source")
                                .and_then(Value::as_str)
                                .unwrap_or("unknown"),
                        );
                        Some(BackendQueueItem { uid, source, track })
                    })
                    .collect()
            })
            .unwrap_or_default()
    };

    BackendQueueSnapshot {
        previous: parse_entries("previous"),
        upcoming: parse_entries("upcoming"),
    }
}

fn parse_soloist_item(item: &Value) -> Option<TrackSummary> {
    let uri = item.get("uri")?.as_str()?;
    if !uri.starts_with("spotify:track:") {
        return None;
    }

    let name = item
        .pointer("/decorations/identity/name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();

    let artists = item
        .pointer("/decorations/creators")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|creator| {
                    let entity = creator.get("entity")?;
                    let artist_name = entity
                        .pointer("/decorations/identity/name")
                        .and_then(Value::as_str)?
                        .to_owned();
                    let id = entity
                        .get("uri")
                        .and_then(Value::as_str)
                        .and_then(|u| u.strip_prefix("spotify:artist:"))
                        .filter(|s| !s.is_empty())
                        .map(ArtistId::from);
                    Some(ArtistRef {
                        id,
                        name: artist_name,
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    let parent_entity = item.pointer("/decorations/parent/entity");
    let album = AlbumRef {
        id: parent_entity
            .and_then(|e| e.get("uri"))
            .and_then(Value::as_str)
            .and_then(|u| u.strip_prefix("spotify:album:"))
            .filter(|s| !s.is_empty())
            .map(AlbumId::from),
        name: parent_entity
            .and_then(|e| e.pointer("/decorations/identity/name"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
    };

    let duration_ms = item
        .pointer("/decorations/playback/duration_ms")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let explicit = item
        .pointer("/decorations/playback/content_ratings")
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .any(|r| r.eq_ignore_ascii_case("explicit"))
        });

    let cover_url = item
        .pointer("/decorations/visual_identity/cover")
        .and_then(Value::as_array)
        .and_then(|covers| {
            covers
                .iter()
                .find(|c| c.get("size").and_then(Value::as_str) == Some("default"))
                .or_else(|| covers.first())
                .and_then(|c| c.get("url"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        });

    Some(TrackSummary {
        uri: TrackUri::from(uri),
        linked_from_uri: None,
        isrc: None,
        name,
        artists,
        album,
        duration_ms,
        explicit,
        release_year: None,
        cover_url,
    })
}
