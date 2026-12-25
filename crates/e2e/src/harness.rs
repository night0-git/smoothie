//! Process-level E2E harness for spawning real `smoothied` and `smoothie-ctl` binaries.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::json;
use smoothie_protocol::{ConnectOptions, DaemonClient, Endpoint, Event, EventStream};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Isolated temporary filesystem workspace for one E2E test.
pub struct TestEnv {
    pub root: PathBuf,
    pub data_dir: PathBuf,
    pub cache_dir: PathBuf,
    pub endpoint: Endpoint,
    pub lockfile: PathBuf,
}

impl TestEnv {
    /// Creates a unique temp directory with isolated `data_dir`, `cache_dir`, and IPC endpoint.
    pub fn new(label: &str) -> Self {
        let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "smoothie-e2e-{label}-{}-{seq}-{ts}",
            std::process::id()
        ));
        let data_dir = root.join("data");
        let cache_dir = root.join("cache");
        fs::create_dir_all(&data_dir).expect("create e2e data_dir");
        fs::create_dir_all(&cache_dir).expect("create e2e cache_dir");

        #[cfg(unix)]
        let endpoint = Endpoint::UnixSocket(root.join("smoothied.sock"));
        #[cfg(windows)]
        let endpoint = Endpoint::NamedPipe(format!(
            r"\\.\pipe\smoothied-e2e-{}-{seq}",
            std::process::id()
        ));

        let lockfile = root.join("smoothied.lock");
        Self {
            root,
            data_dir,
            cache_dir,
            endpoint,
            lockfile,
        }
    }

    /// Seeds `data_dir/webapi-token.json` with a synthetic OAuth token.
    ///
    /// Pass `expired = true` to test single-flight token refresh.
    pub fn seed_oauth_token(&self, expired: bool) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let expires_at = if expired {
            now.saturating_sub(60)
        } else {
            now + 3600
        };
        let payload = json!({
            "client_id": "synthetic-client-id",
            "access_token": "synthetic-access-token",
            "refresh_token": "synthetic-refresh-token",
            "expires_at_epoch": expires_at,
            "scope": "user-read-playback-state user-modify-playback-state user-top-read"
        });
        fs::write(self.data_dir.join("webapi-token.json"), payload.to_string())
            .expect("write webapi-token.json");
    }

    /// Returns `ConnectOptions` targeting this test's isolated IPC endpoint.
    pub fn connect_options(&self, client_name: &str, auto_spawn: bool) -> ConnectOptions {
        let mut opts = ConnectOptions::new(self.endpoint.clone(), true, auto_spawn, client_name);
        opts.lockfile = self.lockfile.clone();
        opts.daemon_bin = Some(smoothied_bin());
        opts
    }

    /// Connects a `DaemonClient` directly to the running daemon (no auto-spawn).
    pub async fn connect_client(&self, client_name: &str) -> DaemonClient {
        DaemonClient::connect_or_spawn(&self.connect_options(client_name, false))
            .await
            .expect("connect DaemonClient to smoothied")
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Configuration for launching a real `smoothied` child process in E2E tests.
#[derive(Debug, Clone, Default)]
pub struct DaemonSpawnConfig {
    pub spotify_api_base: Option<String>,
    pub token_url: Option<String>,
    pub lyrics_api_base: Option<String>,
    pub soloist_bin: Option<PathBuf>,
    pub enable_soloist: bool,
    pub auto_sync_on_start: bool,
    pub extra_env: HashMap<String, String>,
}

/// Managed real `smoothied` OS child process that is killed automatically on drop.
pub struct DaemonProcess {
    child: Child,
    stderr_log: Arc<Mutex<String>>,
    _stderr_task: Option<tokio::task::JoinHandle<()>>,
}

impl DaemonProcess {
    /// Spawns the real compiled `smoothied` binary and waits until its IPC endpoint accepts
    /// connections.
    pub async fn spawn(env: &TestEnv, cfg: DaemonSpawnConfig) -> Self {
        let mut cmd = Command::new(smoothied_bin());
        match &env.endpoint {
            Endpoint::UnixSocket(p) => {
                cmd.arg("--socket").arg(p);
            }
            Endpoint::NamedPipe(name) => {
                cmd.arg("--pipe").arg(name);
            }
        }
        cmd.arg("--data-dir")
            .arg(&env.data_dir)
            .arg("--cache-dir")
            .arg(&env.cache_dir);

        if cfg.enable_soloist {
            if let Some(bin) = &cfg.soloist_bin {
                cmd.arg("--soloist-bin").arg(bin);
            }
        } else {
            cmd.arg("--no-soloist");
        }
        if !cfg.auto_sync_on_start {
            cmd.arg("--no-auto-sync");
        }

        if let Some(base) = &cfg.spotify_api_base {
            cmd.env("SMOOTHIE_SPOTIFY_API_BASE", base);
        }
        if let Some(url) = &cfg.token_url {
            cmd.env("SMOOTHIE_TOKEN_URL", url);
        }
        if let Some(base) = &cfg.lyrics_api_base {
            cmd.env("SMOOTHIE_LYRICS_API_BASE", base);
        }
        for (k, v) in &cfg.extra_env {
            cmd.env(k, v);
        }

        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = cmd.spawn().expect("spawn smoothied binary");
        let stderr_log = Arc::new(Mutex::new(String::new()));
        let stderr_task = child.stderr.take().map(|stderr| {
            let log = Arc::clone(&stderr_log);
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    let mut buf = log.lock().unwrap();
                    buf.push_str(&line);
                    buf.push('\n');
                }
            })
        });

        // Poll IPC readiness deterministically (fail fast if smoothied exits early).
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(Some(status)) = child.try_wait() {
                panic!(
                    "smoothied exited before IPC bind ({status}): {}",
                    stderr_log.lock().unwrap()
                );
            }
            if DaemonClient::connect_or_spawn(&env.connect_options("e2e-probe", false))
                .await
                .is_ok()
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for smoothied IPC readiness; stderr: {}",
                stderr_log.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        Self {
            child,
            stderr_log,
            _stderr_task: stderr_task,
        }
    }

    /// Returns all stderr output captured from `smoothied` so far.
    pub fn stderr(&self) -> String {
        self.stderr_log.lock().unwrap().clone()
    }

    /// Waits for `smoothied` to exit cleanly within `timeout`.
    pub async fn wait_exit(&mut self, timeout: Duration) -> std::process::ExitStatus {
        tokio::time::timeout(timeout, self.child.wait())
            .await
            .expect("smoothied exit timed out")
            .expect("wait on smoothied")
    }

    /// Force-kills `smoothied` (simulating `SIGKILL` crash).
    pub async fn kill(&mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

/// Output captured from one `smoothie-ctl` CLI invocation.
#[derive(Debug, Clone)]
pub struct CtlOutput {
    pub success: bool,
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

/// Runs the real compiled `smoothie-ctl` binary against `env.endpoint`.
pub async fn run_ctl(env: &TestEnv, args: &[&str], extra_env: &[(&str, &str)]) -> CtlOutput {
    let mut cmd = Command::new(smoothie_ctl_bin());
    match &env.endpoint {
        Endpoint::UnixSocket(p) => {
            cmd.arg("--socket").arg(p);
        }
        Endpoint::NamedPipe(name) => {
            cmd.arg("--pipe").arg(name);
        }
    }
    cmd.args(args)
        .env("SMOOTHIE_DAEMON_BIN", smoothied_bin())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let out = cmd.output().await.expect("execute smoothie-ctl binary");
    CtlOutput {
        success: out.status.success(),
        code: out.status.code(),
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    }
}

/// Waits deterministically on `events` until `predicate` returns `Some(T)` or `timeout` elapses.
pub async fn wait_for_event<T>(
    events: &mut EventStream,
    timeout: Duration,
    mut predicate: impl FnMut(&Event) -> Option<T>,
) -> T {
    tokio::time::timeout(timeout, async {
        loop {
            let (_seq, ev) = events
                .next()
                .await
                .expect("event stream closed before expected event");
            if let Some(matched) = predicate(&ev) {
                return matched;
            }
        }
    })
    .await
    .expect("timed out waiting for expected IPC event")
}

/// Resolves the workspace `target/{debug,release}` directory containing compiled binaries.
fn target_bin_dir() -> PathBuf {
    // Integration test binaries live under `<target>/<profile>/deps/<test-bin>`.
    let exe = std::env::current_exe().expect("current_exe");
    let parent = exe.parent().expect("exe parent");
    if parent.file_name().and_then(|n| n.to_str()) == Some("deps") {
        parent.parent().expect("profile dir").to_path_buf()
    } else {
        parent.to_path_buf()
    }
}

fn bin_path(name: &str) -> PathBuf {
    let file_name = if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_owned()
    };
    let path = target_bin_dir().join(file_name);
    assert!(
        path.is_file(),
        "expected compiled binary at {} (run `cargo build -p smoothie-daemon -p smoothie-ctl -p smoothie-e2e`)",
        path.display()
    );
    path
}

/// Path to the compiled `smoothied` binary.
pub fn smoothied_bin() -> PathBuf {
    bin_path("smoothied")
}

/// Path to the compiled `smoothie-ctl` binary.
pub fn smoothie_ctl_bin() -> PathBuf {
    bin_path("smoothie-ctl")
}

/// Path to the compiled `mock-soloist` test binary.
pub fn mock_soloist_bin() -> PathBuf {
    bin_path("mock-soloist")
}

/// Reads `<data_dir>/soloist-data/settings/prefs` if present.
pub fn read_soloist_prefs(data_dir: &Path) -> Option<String> {
    fs::read_to_string(data_dir.join("soloist-data/settings/prefs")).ok()
}
