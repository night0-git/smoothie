//! Process-level harness for spawning real `smoothied` and `smoothie-ctl` binaries.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use smoothie_protocol::{ConnectOptions, DaemonClient, Endpoint, Event, EventStream};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Shared handle linking a test's live daemon log directory with its pre-allocated failure dump
/// path so structured failures can report the log path inline in one block without a duplicate
/// drop notice.
#[derive(Debug, Clone)]
pub struct FailureLogTarget {
    pub data_log_dir: PathBuf,
    pub out_path: PathBuf,
    pub display_path: String,
    pub reported: Arc<AtomicBool>,
}

/// Isolated temporary filesystem workspace for one E2E test.
pub struct TestEnv {
    pub label: String,
    pub root: PathBuf,
    pub data_dir: PathBuf,
    pub cache_dir: PathBuf,
    pub endpoint: Endpoint,
    pub lockfile: PathBuf,
    failure_log: FailureLogTarget,
}

impl TestEnv {
    /// Creates a unique temp directory with isolated `data_dir`, `cache_dir`, and IPC endpoint.
    pub fn new(label: &str) -> Self {
        let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let ts_secs = (ts_ms / 1000) as u64;
        let root = std::env::temp_dir().join(format!(
            "smoothie-e2e-{label}-{}-{seq}-{ts_ms}",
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
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let workspace_root = manifest_dir
            .parent()
            .and_then(Path::parent)
            .unwrap_or(manifest_dir);
        let file_name = format!("{label}-{ts_secs}.log");
        let out_path = workspace_root
            .join("target")
            .join("e2e-logs")
            .join(&file_name);
        let display_path = format!("target/e2e-logs/{file_name}");
        let failure_log = FailureLogTarget {
            data_log_dir: data_dir.join("logs"),
            out_path,
            display_path,
            reported: Arc::new(AtomicBool::new(false)),
        };

        Self {
            label: label.to_owned(),
            root,
            data_dir,
            cache_dir,
            endpoint,
            lockfile,
            failure_log,
        }
    }

    /// Returns a handle to this test's pre-allocated failure log path and reporting flag.
    pub fn failure_log_target(&self) -> FailureLogTarget {
        self.failure_log.clone()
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

    /// Reads all rotating daemon log files written under `<data_dir>/logs/`.
    pub fn read_daemon_logs(&self) -> String {
        read_logs_in_dir(&self.data_dir.join("logs"))
    }

    /// Saves daemon logs for this test under `<workspace>/target/e2e-logs/` for post-mortem
    /// inspection and returns the saved file path when non-empty.
    pub fn save_failure_logs(&self) -> Option<PathBuf> {
        let content = self.read_daemon_logs();
        if content.trim().is_empty() {
            return None;
        }
        if let Some(parent) = self.failure_log.out_path.parent() {
            fs::create_dir_all(parent).ok()?;
        }
        fs::write(&self.failure_log.out_path, content).ok()?;
        Some(self.failure_log.out_path.clone())
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        if std::thread::panicking()
            && self.save_failure_logs().is_some()
            && !self.failure_log.reported.load(Ordering::Relaxed)
        {
            eprintln!(
                "[e2e] saved daemon log for `{}` -> {}",
                self.label, self.failure_log.display_path
            );
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Configuration for launching a real `smoothied` child process.
#[derive(Debug, Clone, Default)]
pub struct DaemonSpawnConfig {
    pub soloist_bin: Option<PathBuf>,
    pub soloist_key: Option<String>,
    pub device_name: Option<String>,
    pub enable_soloist: bool,
    pub auto_sync_on_start: bool,
    pub verbose: bool,
    pub extra_env: HashMap<String, String>,
}

/// Managed real `smoothied` OS child process killed automatically on drop.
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
            if let Some(key) = &cfg.soloist_key {
                cmd.arg("--soloist-key").arg(key);
            }
            if let Some(name) = &cfg.device_name {
                cmd.arg("--device-name").arg(name);
            }
        } else {
            cmd.arg("--no-soloist");
        }
        if !cfg.auto_sync_on_start {
            cmd.arg("--no-auto-sync");
        }
        if cfg.verbose {
            cmd.arg("--verbose");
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

impl Drop for DaemonProcess {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(Some(_))) {
            return;
        }
        // Send SIGTERM first on Unix so `smoothied` runs its clean shutdown handler, terminates
        // any child Soloist process, flushes rotating logs, and removes its IPC socket.
        #[cfg(unix)]
        if let Some(pid) = self.child.id() {
            let _ = std::process::Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();

            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while std::time::Instant::now() < deadline {
                if matches!(self.child.try_wait(), Ok(Some(_))) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
        let _ = self.child.start_kill();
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

/// Reads and concatenates all `.log` files in `log_dir` sorted chronologically by filename.
pub fn read_logs_in_dir(log_dir: &Path) -> String {
    let Ok(entries) = fs::read_dir(log_dir) else {
        return String::new();
    };
    let mut files: Vec<PathBuf> = entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("log"))
        .collect();
    files.sort();
    let mut combined = String::new();
    for path in files {
        if let Ok(text) = fs::read_to_string(&path) {
            combined.push_str(&text);
        }
    }
    combined
}

/// Waits for an auto-spawned daemon to finish exiting and flushing its rotating log guard after
/// `smoothie-ctl shutdown` returns `Ack`, then returns the concatenated log contents.
pub async fn wait_for_shutdown_logs(env: &TestEnv, log_dir: &Path, timeout: Duration) -> String {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let endpoint_gone = match &env.endpoint {
            Endpoint::UnixSocket(path) => !path.exists(),
            Endpoint::NamedPipe(_) => true,
        };
        let logs = read_logs_in_dir(log_dir);
        if endpoint_gone && logs.contains("smoothied shutting down") {
            return logs;
        }
        if tokio::time::Instant::now() >= deadline {
            return logs;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Resolves the workspace `target/{debug,release}` directory containing compiled binaries.
fn target_bin_dir() -> PathBuf {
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
        "expected compiled binary at {} (run `cargo build -p smoothie-daemon -p smoothie-ctl`)",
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
