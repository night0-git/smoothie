//! Offline, zero-mock process lifecycle tests for `smoothied` and `smoothie-ctl`.
//!
//! Runs under plain `cargo test` with `--no-soloist --no-auto-sync`.

use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;
use smoothie_e2e::harness::{
    DaemonProcess, DaemonSpawnConfig, TestEnv, run_ctl, smoothie_ctl_bin, smoothied_bin,
    wait_for_shutdown_logs,
};
use smoothie_protocol::{Command, Endpoint, ResponseData};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command as TokioCommand;

fn offline_daemon_cfg() -> DaemonSpawnConfig {
    DaemonSpawnConfig {
        enable_soloist: false,
        auto_sync_on_start: false,
        ..Default::default()
    }
}

#[tokio::test]
async fn auto_spawn_serializes_concurrent_clients() {
    let env = TestEnv::new("auto-spawn");

    let xdg_data = env.root.join("xdg-data");
    let xdg_cache = env.root.join("xdg-cache");
    let xdg_state = env.root.join("xdg-state");
    let xdg_run = env.root.join("xdg-run");
    std::fs::create_dir_all(&xdg_data).unwrap();
    std::fs::create_dir_all(&xdg_cache).unwrap();
    std::fs::create_dir_all(&xdg_state).unwrap();
    std::fs::create_dir_all(&xdg_run).unwrap();

    #[cfg(unix)]
    let daemon_bin_s = {
        use std::os::unix::fs::PermissionsExt;

        let wrapper = env.root.join("spawn-offline-smoothied.sh");
        let shell_quote = |p: &std::path::Path| p.to_string_lossy().replace('\'', "'\\''");
        let script = format!(
            "#!/bin/sh\nexec '{}' --no-soloist --no-auto-sync \"$@\"\n",
            shell_quote(&smoothied_bin()),
        );
        std::fs::write(&wrapper, script).unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        wrapper.to_string_lossy().into_owned()
    };
    #[cfg(not(unix))]
    let daemon_bin_s = {
        let wrapper = env.root.join("spawn-offline-smoothied.cmd");
        let script = format!(
            "@echo off\r\n\"{}\" --no-soloist --no-auto-sync %*\r\n",
            smoothied_bin().display(),
        );
        std::fs::write(&wrapper, script).unwrap();
        wrapper.to_string_lossy().into_owned()
    };

    let xdg_data_s = xdg_data.to_string_lossy().into_owned();
    let xdg_cache_s = xdg_cache.to_string_lossy().into_owned();
    let xdg_state_s = xdg_state.to_string_lossy().into_owned();
    let xdg_run_s = xdg_run.to_string_lossy().into_owned();
    // Prevent auto-spawned smoothied from downloading Soloist or touching the network offline.
    let mut shared_env = vec![
        ("SMOOTHIE_DAEMON_BIN", daemon_bin_s.as_str()),
        (
            "SMOOTHIE_SOLOIST_DOWNLOAD_URL",
            "http://127.0.0.1:1/disabled",
        ),
        ("XDG_DATA_HOME", xdg_data_s.as_str()),
        ("XDG_CACHE_HOME", xdg_cache_s.as_str()),
        ("XDG_STATE_HOME", xdg_state_s.as_str()),
        ("XDG_RUNTIME_DIR", xdg_run_s.as_str()),
        ("LOCALAPPDATA", xdg_data_s.as_str()),
        ("SOLOIST_BIN", ""),
    ];
    #[cfg(unix)]
    shared_env.push(("PATH", ""));

    let (out1, out2) = tokio::join!(
        run_ctl(&env, &["status", "--json"], &shared_env),
        run_ctl(&env, &["status", "--json"], &shared_env),
    );
    let out3 = run_ctl(&env, &["--no-spawn", "status", "--json"], &shared_env).await;

    // Shut down any auto-spawned daemon before running assertions so failures never leak a child.
    let shut = run_ctl(&env, &["--no-spawn", "shutdown"], &shared_env).await;

    assert!(out1.success, "ctl #1 failed: {}", out1.stderr);
    assert!(out2.success, "ctl #2 failed: {}", out2.stderr);

    let j1: Value = serde_json::from_str(&out1.stdout).expect("json #1");
    let j2: Value = serde_json::from_str(&out2.stdout).expect("json #2");
    let pid1 = j1["daemon_pid"].as_u64().expect("pid #1");
    let pid2 = j2["daemon_pid"].as_u64().expect("pid #2");
    assert_eq!(
        pid1, pid2,
        "concurrent auto-spawns must share one daemon PID"
    );

    assert!(out3.success, "warm attach failed: {}", out3.stderr);
    let j3: Value = serde_json::from_str(&out3.stdout).expect("json #3");
    assert_eq!(j3["daemon_pid"].as_u64(), Some(pid1));

    assert!(shut.success, "shutdown failed: {}", shut.stderr);

    #[cfg(unix)]
    let log_dir = xdg_state.join("smoothie").join("logs");
    #[cfg(not(unix))]
    let log_dir = xdg_data.join("smoothie").join("logs");
    let logs = wait_for_shutdown_logs(&env, &log_dir, Duration::from_secs(5)).await;
    assert!(
        logs.contains("daemon::app"),
        "auto-spawned daemon must write rotating logs under isolated state dir:\n{logs}"
    );
    assert!(
        !logs.contains("downloading official build"),
        "offline auto-spawn test unexpectedly attempted to download Soloist:\n{logs}"
    );
}

#[tokio::test]
async fn clean_shutdown_removes_socket() {
    let env = TestEnv::new("clean-shutdown");
    let mut daemon = DaemonProcess::spawn(&env, offline_daemon_cfg()).await;

    #[cfg(unix)]
    if let Endpoint::UnixSocket(ref path) = env.endpoint {
        assert!(path.exists(), "socket must exist while smoothied runs");
    }

    let shut = run_ctl(&env, &["--no-spawn", "shutdown"], &[]).await;
    assert!(shut.success, "shutdown failed: {}", shut.stderr);
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());

    #[cfg(unix)]
    if let Endpoint::UnixSocket(ref path) = env.endpoint {
        assert!(
            !path.exists(),
            "clean shutdown must remove the Unix socket file"
        );
    }
}

#[tokio::test]
async fn sigkill_recovers_stale_socket() {
    let env = TestEnv::new("stale-socket");
    let mut d1 = DaemonProcess::spawn(&env, offline_daemon_cfg()).await;
    d1.kill().await;

    #[cfg(unix)]
    if let Endpoint::UnixSocket(ref path) = env.endpoint {
        assert!(path.exists(), "SIGKILL leaves a stale socket on disk");
    }

    let mut d2 = DaemonProcess::spawn(&env, offline_daemon_cfg()).await;
    let status = run_ctl(&env, &["--no-spawn", "status", "--json"], &[]).await;
    assert!(
        status.success,
        "smoothied failed to recover stale socket: {}",
        status.stderr
    );

    let shut = run_ctl(&env, &["--no-spawn", "shutdown"], &[]).await;
    assert!(shut.success);
    assert!(d2.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn watch_streams_monotonic_events() {
    let env = TestEnv::new("watch-stream");
    let mut daemon = DaemonProcess::spawn(&env, offline_daemon_cfg()).await;

    let mut watch_cmd = TokioCommand::new(smoothie_ctl_bin());
    match &env.endpoint {
        Endpoint::UnixSocket(p) => {
            watch_cmd.arg("--socket").arg(p);
        }
        Endpoint::NamedPipe(name) => {
            watch_cmd.arg("--pipe").arg(name);
        }
    }
    watch_cmd
        .args(["--no-spawn", "watch", "--json"])
        .env("SMOOTHIE_DAEMON_BIN", smoothied_bin())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut watch_child = watch_cmd.spawn().expect("spawn smoothie-ctl watch");
    let mut lines = BufReader::new(watch_child.stdout.take().unwrap()).lines();

    let first_line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
        .await
        .expect("welcome timeout")
        .expect("read welcome")
        .expect("welcome EOF");
    let welcome: Value = serde_json::from_str(&first_line).expect("welcome json");
    assert_eq!(welcome["type"], "welcome");
    let welcome_seq = welcome["seq"].as_u64().expect("welcome seq");

    let append = run_ctl(
        &env,
        &["--no-spawn", "queue", "append", "spotify:track:t1"],
        &[],
    )
    .await;
    assert!(append.success, "queue append failed: {}", append.stderr);

    let event = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines
                .next_line()
                .await
                .expect("read event line")
                .expect("watch EOF");
            let v: Value = serde_json::from_str(&line).expect("event json");
            if v["type"] == "event" && v["event"]["QueueChanged"].is_object() {
                return v;
            }
        }
    })
    .await
    .expect("timed out waiting for QueueChanged");

    let ev_seq = event["seq"].as_u64().expect("event seq");
    assert!(ev_seq > welcome_seq, "event seq must advance monotonically");

    let _ = watch_child.kill().await;
    let shut = run_ctl(&env, &["--no-spawn", "shutdown"], &[]).await;
    assert!(shut.success);
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn rotating_log_flushes_on_shutdown() {
    let env = TestEnv::new("log-flush");
    let mut daemon = DaemonProcess::spawn(&env, offline_daemon_cfg()).await;

    let (handle, _events) = env.connect_client("log-flush-check").await.split();
    let (_, resp) = handle
        .request(Command::GetHealthAndTelemetry)
        .await
        .unwrap();
    assert!(matches!(
        resp,
        ResponseData::Health(h)
            if !h.soloist_connected && h.http_requests_total == 0 && h.http_429_count == 0
    ));

    let (_, _) = handle.request(Command::ShutdownDaemon).await.unwrap();
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());

    let logs = env.read_daemon_logs();
    assert!(logs.contains("daemon::app"), "missing daemon::app:\n{logs}");
    assert!(logs.contains("daemon::ipc"), "missing daemon::ipc:\n{logs}");
    assert!(
        logs.contains("smoothied shutting down"),
        "missing clean shutdown log line:\n{logs}"
    );
}
