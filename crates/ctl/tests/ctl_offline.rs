//! Offline black-box CLI wiring tests for `smoothie-ctl` against `smoothied --no-soloist`.
//!
//! Covers CLI argument validation, `--json` serialization, exit codes, daemon `IpcError`
//! propagation, `--no-spawn` / `shutdown` no-spawn guards, and `--env-file` preloading with
//! strictly zero Spotify API traffic.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use smoothie_protocol::{ConnectOptions, DaemonClient, Endpoint};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command as TokioCommand};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

struct CtlTestEnv {
    root: PathBuf,
    data_dir: PathBuf,
    cache_dir: PathBuf,
    endpoint: Endpoint,
    lockfile: PathBuf,
}

impl CtlTestEnv {
    fn new(label: &str) -> Self {
        let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "smoothie-ctl-test-{label}-{}-{seq}-{ts_ms}",
            std::process::id()
        ));
        let data_dir = root.join("data");
        let cache_dir = root.join("cache");
        fs::create_dir_all(&data_dir).expect("create ctl test data_dir");
        fs::create_dir_all(&cache_dir).expect("create ctl test cache_dir");

        #[cfg(unix)]
        let endpoint = Endpoint::UnixSocket(root.join("smoothied.sock"));
        #[cfg(windows)]
        let endpoint = Endpoint::NamedPipe(format!(
            r"\\.\pipe\smoothied-ctl-test-{}-{seq}",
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

    fn connect_options(&self, client_name: &str) -> ConnectOptions {
        let mut opts = ConnectOptions::new(self.endpoint.clone(), true, false, client_name);
        opts.lockfile = self.lockfile.clone();
        opts.daemon_bin = Some(smoothied_bin());
        opts
    }
}

impl Drop for CtlTestEnv {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct OfflineDaemon {
    child: Child,
    stderr_log: Arc<Mutex<String>>,
    _stderr_task: Option<tokio::task::JoinHandle<()>>,
}

impl OfflineDaemon {
    async fn spawn(env: &CtlTestEnv) -> Self {
        let mut cmd = TokioCommand::new(smoothied_bin());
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
            .arg(&env.cache_dir)
            .arg("--no-soloist")
            .arg("--no-auto-sync")
            .stdin(Stdio::null())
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

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(Some(status)) = child.try_wait() {
                panic!(
                    "smoothied exited before IPC bind ({status}): {}",
                    stderr_log.lock().unwrap()
                );
            }
            if DaemonClient::connect_or_spawn(&env.connect_options("ctl-test-probe"))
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

    async fn wait_exit(&mut self, timeout: Duration) -> ExitStatus {
        tokio::time::timeout(timeout, self.child.wait())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "timed out waiting for smoothied exit; stderr: {}",
                    self.stderr_log.lock().unwrap()
                )
            })
            .expect("wait on smoothied child")
    }
}

impl Drop for OfflineDaemon {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(Some(_))) {
            return;
        }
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

struct CtlOutput {
    success: bool,
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

fn smoothie_ctl_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_smoothie-ctl"))
}

fn smoothied_bin() -> PathBuf {
    let exe = std::env::current_exe().expect("current_exe");
    let parent = exe.parent().expect("exe parent");
    let profile_dir = if parent.file_name().and_then(|n| n.to_str()) == Some("deps") {
        parent.parent().expect("profile dir")
    } else {
        parent
    };
    let file_name = if cfg!(windows) {
        "smoothied.exe"
    } else {
        "smoothied"
    };
    let path = profile_dir.join(file_name);
    assert!(
        path.is_file(),
        "expected compiled smoothied binary at {} (run `cargo build -p smoothie-daemon`)",
        path.display()
    );
    path
}

async fn run_ctl(env: &CtlTestEnv, args: &[&str], extra_env: &[(&str, &str)]) -> CtlOutput {
    let mut cmd = TokioCommand::new(smoothie_ctl_bin());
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

fn read_logs_in_dir(log_dir: &Path) -> String {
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

async fn wait_for_shutdown_logs(env: &CtlTestEnv, log_dir: &Path, timeout: Duration) -> String {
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

async fn ctl_json_ok(env: &CtlTestEnv, args: &[&str]) -> Value {
    let mut full_args = vec!["--no-spawn", "--json"];
    full_args.extend_from_slice(args);
    let out = run_ctl(env, &full_args, &[]).await;
    assert!(
        out.success,
        "expected smoothie-ctl {:?} to succeed (code {:?}): stderr={}",
        args, out.code, out.stderr
    );
    serde_json::from_str(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from smoothie-ctl {:?}: {e}\nstdout={}",
            args, out.stdout
        )
    })
}

async fn ctl_expect_err(env: &CtlTestEnv, args: &[&str]) -> String {
    let mut full_args = vec!["--no-spawn"];
    full_args.extend_from_slice(args);
    let out = run_ctl(env, &full_args, &[]).await;
    assert!(
        !out.success,
        "expected smoothie-ctl {:?} to fail, but succeeded with stdout={}",
        args, out.stdout
    );
    assert!(
        out.code.is_some_and(|c| c != 0),
        "expected non-zero exit code for {:?}, got {:?}",
        args,
        out.code
    );
    assert!(
        !out.stderr.trim().is_empty(),
        "expected error diagnostic on stderr for {:?}",
        args
    );
    out.stderr
}

#[tokio::test]
async fn ctl_no_spawn_and_shutdown_fail_cleanly_when_daemon_offline() {
    let env = CtlTestEnv::new("ctl-no-spawn");

    let status_out = run_ctl(&env, &["--no-spawn", "status"], &[]).await;
    assert!(!status_out.success);
    assert!(status_out.stdout.trim().is_empty());
    assert!(!status_out.stderr.trim().is_empty());

    // `shutdown` must never auto-spawn a fresh daemon even without `--no-spawn`.
    let shut_out = run_ctl(&env, &["shutdown"], &[]).await;
    assert!(!shut_out.success);
    assert!(shut_out.stdout.trim().is_empty());
    assert!(!shut_out.stderr.trim().is_empty());

    #[cfg(unix)]
    if let Endpoint::UnixSocket(ref path) = env.endpoint {
        assert!(
            !path.exists(),
            "offline --no-spawn / shutdown must not leave a daemon socket behind"
        );
    }
}

#[tokio::test]
async fn ctl_json_roundtrips_local_commands_and_error_exit_codes() {
    let env = CtlTestEnv::new("ctl-offline-json");
    let mut daemon = OfflineDaemon::spawn(&env).await;

    // 1. Welcome snapshot and health telemetry.
    let status = ctl_json_ok(&env, &["status"]).await;
    assert_eq!(status["type"], "welcome");
    assert!(status["daemon_pid"].as_u64().is_some());
    assert!(status["seq"].as_u64().is_some());
    assert!(status["snapshot"].is_object());

    let health = ctl_json_ok(&env, &["health"]).await;
    assert_eq!(health["data"]["Health"]["http_requests_total"], 0);

    // 2. PlaybackSettings get/set/clear-default/readback.
    let settings_init = ctl_json_ok(&env, &["settings"]).await;
    assert_eq!(settings_init["data"]["PlaybackSettings"]["quality"], "Auto");
    assert_eq!(
        settings_init["data"]["PlaybackSettings"]["normalize"],
        Value::Bool(true)
    );
    assert!(settings_init["data"]["PlaybackSettings"]["audio_device"].is_null());
    assert_eq!(
        settings_init["data"]["PlaybackSettings"]["initial_volume"],
        50
    );

    let settings_updated = ctl_json_ok(
        &env,
        &[
            "settings",
            "--quality",
            "very_high",
            "--normalize",
            "false",
            "--audio-device",
            "  sink-syn  ",
            "--initial-volume",
            "80",
            "--cache-size-mb",
            "256",
        ],
    )
    .await;
    assert_eq!(
        settings_updated["data"]["PlaybackSettings"]["quality"],
        "VeryHigh"
    );
    assert_eq!(
        settings_updated["data"]["PlaybackSettings"]["normalize"],
        Value::Bool(false)
    );
    assert_eq!(
        settings_updated["data"]["PlaybackSettings"]["audio_device"],
        "sink-syn"
    );
    assert_eq!(
        settings_updated["data"]["PlaybackSettings"]["initial_volume"],
        80
    );
    assert_eq!(
        settings_updated["data"]["PlaybackSettings"]["cache_size_mb"],
        256
    );

    // Passing `--audio-device default` clears the override while retaining other fields.
    let settings_cleared = ctl_json_ok(&env, &["settings", "--audio-device", "default"]).await;
    assert!(settings_cleared["data"]["PlaybackSettings"]["audio_device"].is_null());
    assert_eq!(
        settings_cleared["data"]["PlaybackSettings"]["quality"],
        "VeryHigh"
    );

    let settings_readback = ctl_json_ok(&env, &["settings"]).await;
    assert_eq!(
        settings_readback["data"]["PlaybackSettings"],
        settings_cleared["data"]["PlaybackSettings"]
    );

    // 3. Local layered queue mutations and slice listing.
    let q1 = ctl_json_ok(&env, &["queue", "next", "spotify:track:syn1"]).await;
    assert_eq!(q1["data"]["QueueSummary"]["manual_len"], 1);
    assert_eq!(q1["data"]["QueueSummary"]["dirty"], Value::Bool(true));

    let q2 = ctl_json_ok(&env, &["queue", "append", "spotify:track:syn2"]).await;
    assert_eq!(q2["data"]["QueueSummary"]["manual_len"], 2);

    let slice = ctl_json_ok(&env, &["queue", "list", "--offset", "0", "--limit", "10"]).await;
    let entries = slice["data"]["QueueSlice"]["entries"]
        .as_array()
        .expect("QueueSlice entries array");
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["track"]["uri"], "spotify:track:syn1");
    assert_eq!(entries[1]["track"]["uri"], "spotify:track:syn2");

    let _ = ctl_json_ok(&env, &["queue", "move", "1", "0"]).await;
    let _ = ctl_json_ok(&env, &["queue", "transform", "--reverse"]).await;
    let q_rem = ctl_json_ok(&env, &["queue", "remove", "1"]).await;
    assert_eq!(q_rem["data"]["QueueSummary"]["manual_len"], 1);

    let q_undo = ctl_json_ok(&env, &["queue", "undo"]).await;
    assert_eq!(q_undo["data"]["QueueSummary"]["manual_len"], 2);
    assert_eq!(
        q_undo["data"]["QueueSummary"]["can_redo"],
        Value::Bool(true)
    );

    let q_redo = ctl_json_ok(&env, &["queue", "redo"]).await;
    assert_eq!(q_redo["data"]["QueueSummary"]["manual_len"], 1);

    let q_loop = ctl_json_ok(&env, &["queue", "loop-manual", "on"]).await;
    assert_eq!(
        q_loop["data"]["QueueSummary"]["loop_manual_only"],
        Value::Bool(true)
    );

    // 4. Local SQLite library queries, context prefs, and empty snapshots list.
    let playlists = ctl_json_ok(&env, &["library", "playlists"]).await;
    assert_eq!(
        playlists["data"]["Playlists"].as_array().map(Vec::len),
        Some(0)
    );

    let liked = ctl_json_ok(&env, &["library", "liked"]).await;
    assert_eq!(liked["data"]["Tracks"].as_array().map(Vec::len), Some(0));

    let search = ctl_json_ok(&env, &["library", "search", "syn"]).await;
    assert_eq!(search["data"]["Tracks"].as_array().map(Vec::len), Some(0));

    let set_prefs = ctl_json_ok(
        &env,
        &[
            "library",
            "set-prefs",
            "spotify:playlist:syn_pl",
            "--shuffle",
            "on",
            "--repeat",
            "context",
        ],
    )
    .await;
    assert_eq!(set_prefs["data"], "Ack");

    let prefs = ctl_json_ok(&env, &["library", "prefs", "spotify:playlist:syn_pl"]).await;
    assert_eq!(prefs["data"]["ContextPrefs"]["shuffle"], Value::Bool(true));
    assert_eq!(prefs["data"]["ContextPrefs"]["repeat"], "Context");

    let snaps = ctl_json_ok(&env, &["snapshots", "list"]).await;
    assert_eq!(
        snaps["data"]["SessionSnapshots"].as_array().map(Vec::len),
        Some(0)
    );

    // 5. CLI validation failures and daemon IpcError propagation must exit non-zero with stderr.
    let _ = ctl_expect_err(&env, &["volume", "101"]).await;
    let _ = ctl_expect_err(&env, &["settings", "--quality", "invalid_tier"]).await;
    let _ = ctl_expect_err(&env, &["play"]).await;
    let _ = ctl_expect_err(&env, &["library", "update-playlist", "pl_syn1"]).await;

    let stage_open_err = ctl_expect_err(&env, &["stage", "open", "pl_missing"]).await;
    assert!(
        stage_open_err.to_lowercase().contains("not found")
            || stage_open_err.to_lowercase().contains("playlist"),
        "unexpected stage open error: {stage_open_err}"
    );

    let stage_diff_err = ctl_expect_err(&env, &["stage", "diff", "999"]).await;
    assert!(
        stage_diff_err.to_lowercase().contains("stage")
            || stage_diff_err.to_lowercase().contains("not found"),
        "unexpected stage diff error: {stage_diff_err}"
    );

    let lyrics_err = ctl_expect_err(&env, &["lyrics"]).await;
    assert!(
        lyrics_err.contains("--track-uri"),
        "expected missing --track-uri hint, got: {lyrics_err}"
    );

    let _ = ctl_expect_err(&env, &["pause"]).await;

    // Confirm strictly zero Spotify HTTP egress occurred throughout the entire CLI session.
    let health_after = ctl_json_ok(&env, &["health"]).await;
    assert_eq!(health_after["data"]["Health"]["http_requests_total"], 0);

    let shut = ctl_json_ok(&env, &["shutdown"]).await;
    assert_eq!(shut["data"], "Ack");
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn ctl_env_file_preloads_daemon_bin_and_rejects_missing_file() {
    let env = CtlTestEnv::new("ctl-env-file");

    let missing = env.root.join("does-not-exist.env");
    let missing_s = missing.to_string_lossy().into_owned();
    let bad = run_ctl(
        &env,
        &["--env-file", &missing_s, "--no-spawn", "status"],
        &[],
    )
    .await;
    assert!(!bad.success);
    assert!(
        bad.stderr.contains("failed to read env file"),
        "unexpected missing env-file error: {}",
        bad.stderr
    );

    // Confirm `--env-file` actually overrides the sibling `target/debug/smoothied` fallback:
    // pointing `SMOOTHIE_DAEMON_BIN` at a non-existent path must fail spawn instead of falling back.
    let bogus_bin = env.root.join("nonexistent-smoothied-override");
    let bogus_env_file = env.root.join("bogus-bin.env");
    fs::write(
        &bogus_env_file,
        format!("SMOOTHIE_DAEMON_BIN=\"{}\"\n", bogus_bin.display()),
    )
    .unwrap();
    let mut bogus_cmd = TokioCommand::new(smoothie_ctl_bin());
    match &env.endpoint {
        Endpoint::UnixSocket(p) => {
            bogus_cmd.arg("--socket").arg(p);
        }
        Endpoint::NamedPipe(name) => {
            bogus_cmd.arg("--pipe").arg(name);
        }
    }
    bogus_cmd
        .arg("--env-file")
        .arg(&bogus_env_file)
        .arg("status")
        .env_remove("SMOOTHIE_DAEMON_BIN")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let bogus_out = bogus_cmd.output().await.expect("run bogus env-file ctl");
    let bogus_stderr = String::from_utf8_lossy(&bogus_out.stderr);
    assert!(
        !bogus_out.status.success(),
        "bogus SMOOTHIE_DAEMON_BIN in --env-file must fail instead of using sibling smoothied"
    );
    assert!(
        bogus_stderr.contains("nonexistent-smoothied-override"),
        "expected spawn failure referencing overridden binary path, got: {bogus_stderr}"
    );

    // Preload SMOOTHIE_DAEMON_BIN purely from `--env-file` (omitting it from child env) and verify
    // auto-spawn works in isolated XDG directories with strictly zero network or Soloist download.
    let xdg_data = env.root.join("xdg-data");
    let xdg_cache = env.root.join("xdg-cache");
    let xdg_state = env.root.join("xdg-state");
    let xdg_run = env.root.join("xdg-run");
    fs::create_dir_all(&xdg_data).unwrap();
    fs::create_dir_all(&xdg_cache).unwrap();
    fs::create_dir_all(&xdg_state).unwrap();
    fs::create_dir_all(&xdg_run).unwrap();

    let env_file = env.root.join("smoothie.env");
    #[cfg(unix)]
    let wrapper_marker = {
        use std::os::unix::fs::PermissionsExt;

        let marker = env.root.join("env-file-wrapper-invoked");
        let wrapper = env.root.join("spawn-offline-smoothied.sh");
        let shell_quote = |p: &Path| p.to_string_lossy().replace('\'', "'\\''");
        let script = format!(
            "#!/bin/sh\n: > '{}'\nexec '{}' --no-soloist --no-auto-sync \"$@\"\n",
            shell_quote(&marker),
            shell_quote(&smoothied_bin()),
        );
        fs::write(&wrapper, script).unwrap();
        fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).unwrap();
        fs::write(
            &env_file,
            format!(
                "# comment line\nexport SMOOTHIE_DAEMON_BIN=\"{}\"\n",
                wrapper.display()
            ),
        )
        .unwrap();
        marker
    };
    #[cfg(not(unix))]
    {
        let wrapper = env.root.join("spawn-offline-smoothied.cmd");
        let script = format!(
            "@echo off\r\n\"{}\" --no-soloist --no-auto-sync %*\r\n",
            smoothied_bin().display(),
        );
        fs::write(&wrapper, script).unwrap();
        fs::write(
            &env_file,
            format!(
                "# comment line\nexport SMOOTHIE_DAEMON_BIN=\"{}\"\nSMOOTHIE_SOLOIST_DOWNLOAD_URL=\"http://127.0.0.1:1/disabled\"\n",
                wrapper.display()
            ),
        )
        .unwrap();
    }

    let mut spawn_cmd = TokioCommand::new(smoothie_ctl_bin());
    match &env.endpoint {
        Endpoint::UnixSocket(p) => {
            spawn_cmd.arg("--socket").arg(p);
        }
        Endpoint::NamedPipe(name) => {
            spawn_cmd.arg("--pipe").arg(name);
        }
    }
    spawn_cmd
        .arg("--env-file")
        .arg(&env_file)
        .args(["status", "--json"])
        .env_remove("SMOOTHIE_DAEMON_BIN")
        .env(
            "SMOOTHIE_SOLOIST_DOWNLOAD_URL",
            "http://127.0.0.1:1/disabled",
        )
        .env("XDG_DATA_HOME", &xdg_data)
        .env("XDG_CACHE_HOME", &xdg_cache)
        .env("XDG_STATE_HOME", &xdg_state)
        .env("XDG_RUNTIME_DIR", &xdg_run)
        .env("LOCALAPPDATA", &xdg_data)
        .env("SOLOIST_BIN", "")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    spawn_cmd.env("PATH", "");

    let out = spawn_cmd
        .output()
        .await
        .expect("run smoothie-ctl --env-file");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);

    // Shut down any auto-spawned daemon before running assertions so failures never leak a child.
    let shut = run_ctl(&env, &["--no-spawn", "shutdown"], &[]).await;

    assert!(
        out.status.success(),
        "smoothie-ctl --env-file auto-spawn failed: stderr={stderr}"
    );
    assert!(shut.success, "shutdown failed: {}", shut.stderr);
    let json: Value = serde_json::from_str(&stdout).expect("valid status json");
    assert!(json["daemon_pid"].as_u64().is_some());

    #[cfg(unix)]
    assert!(
        wrapper_marker.is_file(),
        "auto-spawn did not invoke the SMOOTHIE_DAEMON_BIN wrapper loaded from --env-file"
    );

    #[cfg(unix)]
    let log_dir = xdg_state.join("smoothie").join("logs");
    #[cfg(not(unix))]
    let log_dir = xdg_data.join("smoothie").join("logs");
    let logs = wait_for_shutdown_logs(&env, &log_dir, Duration::from_secs(5)).await;
    assert!(
        !logs.contains("downloading official build"),
        "offline auto-spawn test unexpectedly attempted to download Soloist:\n{logs}"
    );
}
