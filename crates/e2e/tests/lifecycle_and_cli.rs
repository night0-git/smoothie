//! End-to-end process lifecycle, on-demand auto-spawn, CLI streaming, and crash recovery tests
//! exercising the real compiled `smoothied` and `smoothie-ctl` binaries.

use std::collections::HashMap;
use std::process::Stdio;
use std::time::{Duration, Instant};

use serde_json::Value;
use smoothie_e2e::harness::{
    DaemonProcess, DaemonSpawnConfig, TestEnv, mock_soloist_bin, run_ctl, smoothie_ctl_bin,
    wait_for_event,
};
use smoothie_e2e::mock_spotify::MockSpotifyServer;
use smoothie_protocol::{Command, Endpoint, Event, ResponseData};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command as TokioCommand;

#[tokio::test]
async fn concurrent_ctl_auto_spawn_serializes_onto_single_daemon_and_reattaches_warm() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("autospawn");

    let xdg_data = env.root.join("xdg-data");
    let xdg_cache = env.root.join("xdg-cache");
    let xdg_state = env.root.join("xdg-state");
    let xdg_run = env.root.join("xdg-run");
    std::fs::create_dir_all(&xdg_data).unwrap();
    std::fs::create_dir_all(&xdg_cache).unwrap();
    std::fs::create_dir_all(&xdg_state).unwrap();
    std::fs::create_dir_all(&xdg_run).unwrap();

    let api_base = spotify.api_base();
    let soloist_str = mock_soloist_bin().to_string_lossy().into_owned();
    let xdg_data_s = xdg_data.to_string_lossy().into_owned();
    let xdg_cache_s = xdg_cache.to_string_lossy().into_owned();
    let xdg_state_s = xdg_state.to_string_lossy().into_owned();
    let xdg_run_s = xdg_run.to_string_lossy().into_owned();

    let shared_env = [
        ("XDG_DATA_HOME", xdg_data_s.as_str()),
        ("XDG_CACHE_HOME", xdg_cache_s.as_str()),
        ("XDG_STATE_HOME", xdg_state_s.as_str()),
        ("XDG_RUNTIME_DIR", xdg_run_s.as_str()),
        ("SMOOTHIE_SPOTIFY_API_BASE", api_base.as_str()),
        ("SOLOIST_BIN", soloist_str.as_str()),
    ];

    // Race two cold `smoothie-ctl status --json` invocations against the same fresh socket.
    let (out1, out2) = tokio::join!(
        run_ctl(&env, &["status", "--json"], &shared_env),
        run_ctl(&env, &["status", "--json"], &shared_env),
    );
    assert!(out1.success, "ctl #1 failed: {}", out1.stderr);
    assert!(out2.success, "ctl #2 failed: {}", out2.stderr);

    let j1: Value = serde_json::from_str(&out1.stdout).expect("json #1");
    let j2: Value = serde_json::from_str(&out2.stdout).expect("json #2");
    let pid1 = j1["daemon_pid"].as_u64().expect("pid #1");
    let pid2 = j2["daemon_pid"].as_u64().expect("pid #2");
    assert_eq!(
        pid1, pid2,
        "racing auto-spawns must serialize onto one daemon PID"
    );

    // A third invocation attaches warm to the exact same running daemon.
    let out3 = run_ctl(&env, &["--no-spawn", "status", "--json"], &shared_env).await;
    assert!(out3.success, "warm attach failed: {}", out3.stderr);
    let j3: Value = serde_json::from_str(&out3.stdout).expect("json #3");
    assert_eq!(j3["daemon_pid"].as_u64(), Some(pid1));

    // Cleanly shut down the auto-spawned daemon so no background process leaks.
    let shut = run_ctl(&env, &["--no-spawn", "shutdown"], &shared_env).await;
    assert!(shut.success, "shutdown failed: {}", shut.stderr);

    // Even when auto-spawned with Stdio::null(), smoothied writes rotating logs under XDG_STATE_HOME.
    let log_dir = xdg_state.join("smoothie").join("logs");
    let has_log = std::fs::read_dir(&log_dir)
        .ok()
        .into_iter()
        .flatten()
        .flatten()
        .any(|e| e.path().extension().and_then(|s| s.to_str()) == Some("log"));
    assert!(
        has_log,
        "expected auto-spawned smoothied to create a log file in {}",
        log_dir.display()
    );
}

#[tokio::test]
async fn decoupled_cold_start_serves_local_ipc_before_soloist_finishes_booting() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("coldstart");
    env.seed_oauth_token(false);

    let mut extra_env = HashMap::new();
    extra_env.insert("MOCK_SOLOIST_DELAY_MS".to_owned(), "800".to_owned());

    let mut daemon = DaemonProcess::spawn(
        &env,
        DaemonSpawnConfig {
            spotify_api_base: Some(spotify.api_base()),
            token_url: Some(spotify.token_url()),
            soloist_bin: Some(mock_soloist_bin()),
            enable_soloist: true,
            auto_sync_on_start: false,
            extra_env,
            ..Default::default()
        },
    )
    .await;

    let started = Instant::now();
    let client = env.connect_client("e2e-coldstart").await;
    let (handle, mut events) = client.split();

    let (_seq, snap) = handle.request(Command::GetSnapshot).await.unwrap();
    let (_seq, search) = handle
        .request(Command::SearchLibrary {
            query: "synthetic".to_owned(),
            limit: 10,
        })
        .await
        .unwrap();
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_millis(500),
        "cold-start local IPC must not block on Soloist startup (took {elapsed:?})"
    );
    assert!(matches!(search, ResponseData::Tracks(_)));
    let initially_connected = match snap {
        ResponseData::Snapshot(s) => s.health.soloist_connected,
        other => panic!("unexpected snapshot: {other:?}"),
    };
    assert!(
        !initially_connected,
        "Soloist should still be booting while local IPC is already serving"
    );

    // Deterministically await `Event::HealthChanged` when delayed `mock-soloist` attaches.
    wait_for_event(&mut events, Duration::from_secs(5), |ev| match ev {
        Event::HealthChanged(h) if h.soloist_connected => Some(()),
        _ => None,
    })
    .await;

    let _ = handle.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn ctl_watch_json_streams_welcome_and_monotonic_events() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("watch");
    env.seed_oauth_token(false);

    let mut daemon = DaemonProcess::spawn(
        &env,
        DaemonSpawnConfig {
            spotify_api_base: Some(spotify.api_base()),
            token_url: Some(spotify.token_url()),
            enable_soloist: false,
            auto_sync_on_start: false,
            ..Default::default()
        },
    )
    .await;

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
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut watch_child = watch_cmd.spawn().expect("spawn smoothie-ctl watch");
    let stdout = watch_child.stdout.take().expect("watch stdout");
    let mut lines = BufReader::new(stdout).lines();

    let first_line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
        .await
        .expect("welcome timeout")
        .expect("read welcome line")
        .expect("welcome eof");
    let welcome: Value = serde_json::from_str(&first_line).expect("welcome ndjson");
    assert_eq!(welcome["type"], "welcome");
    let welcome_seq = welcome["seq"].as_u64().expect("welcome seq");

    // Mutate queue from a second real `smoothie-ctl` process.
    let append = run_ctl(
        &env,
        &["--no-spawn", "queue", "append", "spotify:track:trk_001"],
        &[],
    )
    .await;
    assert!(append.success, "queue append failed: {}", append.stderr);

    // Wait for the QueueChanged NDJSON event with strictly higher `seq`.
    let event_val = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = lines
                .next_line()
                .await
                .expect("read event line")
                .expect("watch eof");
            let v: Value = serde_json::from_str(&line).expect("event ndjson");
            if v["type"] == "event" && v["event"].get("QueueChanged").is_some() {
                return v;
            }
        }
    })
    .await
    .expect("timed out waiting for QueueChanged on watch --json");

    let ev_seq = event_val["seq"].as_u64().expect("event seq");
    assert!(
        ev_seq > welcome_seq,
        "event seq ({ev_seq}) must be strictly greater than welcome seq ({welcome_seq})"
    );

    let _ = watch_child.kill().await;
    let shut = run_ctl(&env, &["--no-spawn", "shutdown"], &[]).await;
    assert!(shut.success);
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn clean_shutdown_removes_socket_and_sigkill_stale_socket_recovers() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("recovery");
    env.seed_oauth_token(false);

    let cfg = DaemonSpawnConfig {
        spotify_api_base: Some(spotify.api_base()),
        token_url: Some(spotify.token_url()),
        enable_soloist: false,
        auto_sync_on_start: false,
        ..Default::default()
    };

    // 1. Clean shutdown removes the Unix socket file.
    let mut d1 = DaemonProcess::spawn(&env, cfg.clone()).await;
    #[cfg(unix)]
    if let Endpoint::UnixSocket(ref path) = env.endpoint {
        assert!(path.exists(), "socket must exist while smoothied runs");
    }
    let shut = run_ctl(&env, &["--no-spawn", "shutdown"], &[]).await;
    assert!(shut.success);
    assert!(d1.wait_exit(Duration::from_secs(5)).await.success());
    #[cfg(unix)]
    if let Endpoint::UnixSocket(ref path) = env.endpoint {
        assert!(
            !path.exists(),
            "clean shutdown must remove the Unix socket file"
        );
    }

    // 2. Hard SIGKILL leaves a stale socket; next smoothied replaces it cleanly.
    let mut d2 = DaemonProcess::spawn(&env, cfg.clone()).await;
    d2.kill().await;
    #[cfg(unix)]
    if let Endpoint::UnixSocket(ref path) = env.endpoint {
        assert!(path.exists(), "SIGKILL leaves stale socket on disk");
    }

    let mut d3 = DaemonProcess::spawn(&env, cfg).await;
    let status = run_ctl(&env, &["--no-spawn", "status", "--json"], &[]).await;
    assert!(
        status.success,
        "smoothied failed to recover stale socket: {}",
        status.stderr
    );

    let shut2 = run_ctl(&env, &["--no-spawn", "shutdown"], &[]).await;
    assert!(shut2.success);
    assert!(d3.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn rotating_log_file_captures_daemon_ipc_ws_and_http_events() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("rotating-logs");
    env.seed_oauth_token(false);

    let mut daemon = DaemonProcess::spawn(
        &env,
        DaemonSpawnConfig {
            spotify_api_base: Some(spotify.api_base()),
            token_url: Some(spotify.token_url()),
            soloist_bin: Some(mock_soloist_bin()),
            enable_soloist: true,
            auto_sync_on_start: false,
            ..Default::default()
        },
    )
    .await;

    let (handle, mut events) = env.connect_client("log-check").await.split();
    if !handle.initial_snapshot().health.soloist_connected {
        wait_for_event(&mut events, Duration::from_secs(5), |ev| match ev {
            Event::HealthChanged(h) if h.soloist_connected => Some(()),
            _ => None,
        })
        .await;
    }

    let (_, resp) = handle.request(Command::ListDevices).await.unwrap();
    assert!(matches!(resp, ResponseData::Devices(_)));

    let (_, _) = handle.request(Command::ShutdownDaemon).await.unwrap();
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());

    let log_dir = env.data_dir.join("logs");
    let log_files: Vec<_> = std::fs::read_dir(&log_dir)
        .expect("log dir must be created under custom data_dir")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("log"))
        .collect();
    assert_eq!(log_files.len(), 1, "expected one rotating log file");

    let contents = std::fs::read_to_string(&log_files[0]).unwrap();
    assert!(
        contents.contains("daemon::app"),
        "missing daemon::app logs:\n{contents}"
    );
    assert!(
        contents.contains("daemon::ipc"),
        "missing daemon::ipc logs:\n{contents}"
    );
    assert!(
        contents.contains("daemon::ws"),
        "missing daemon::ws logs:\n{contents}"
    );
    assert!(
        contents.contains("daemon::http"),
        "missing daemon::http logs:\n{contents}"
    );
    assert!(
        contents.contains("/me/player/devices"),
        "expected HTTP path in log file:\n{contents}"
    );
    assert!(
        contents.contains("smoothied shutting down"),
        "expected clean shutdown flush in log file:\n{contents}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn auto_downloads_soloist_once_and_reuses_managed_build_untouched_on_restart() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("soloist-autodownload");
    env.seed_oauth_token(false);

    // Pack compiled `mock-soloist` into a `.tar.gz` named `soloist` alongside a dummy changelog.
    let staging = env.root.join("archive-src");
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::copy(mock_soloist_bin(), staging.join("soloist")).unwrap();
    std::fs::write(staging.join("CHANGELOG.md"), b"synthetic changelog\n").unwrap();
    let archive_path = env.root.join("soloist_release.tar.gz");
    let tar_status = std::process::Command::new("tar")
        .args([
            "-czf",
            archive_path.to_str().unwrap(),
            "-C",
            staging.to_str().unwrap(),
            "CHANGELOG.md",
            "soloist",
        ])
        .status()
        .expect("tar must be available on Unix");
    assert!(tar_status.success(), "failed creating synthetic tar.gz");
    let archive_bytes = Arc::new(std::fs::read(&archive_path).unwrap());

    let hits = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits_srv = Arc::clone(&hits);
    let body_srv = Arc::clone(&archive_bytes);
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 4096];
            let _ = stream.read(&mut buf).await;
            hits_srv.fetch_add(1, Ordering::Relaxed);
            let header = format!(
                "HTTP/1.1 200 OK\r\nETag: \"e2e-v1\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body_srv.len()
            );
            let _ = stream.write_all(header.as_bytes()).await;
            let _ = stream.write_all(&body_srv).await;
        }
    });

    let mut extra_env = HashMap::new();
    extra_env.insert("SOLOIST_BIN".to_owned(), String::new());
    extra_env.insert("PATH".to_owned(), String::new());
    extra_env.insert(
        "SMOOTHIE_SOLOIST_DOWNLOAD_URL".to_owned(),
        format!("http://{addr}/soloist_release_x86_64.tar.gz"),
    );

    let cfg = DaemonSpawnConfig {
        spotify_api_base: Some(spotify.api_base()),
        token_url: Some(spotify.token_url()),
        soloist_bin: None,
        enable_soloist: true,
        auto_sync_on_start: false,
        extra_env,
        ..Default::default()
    };

    // 1. First boot has no Soloist binary -> downloads once and attaches cleanly.
    let mut d1 = DaemonProcess::spawn(&env, cfg.clone()).await;
    let (h1, mut ev1) = env.connect_client("dl-first").await.split();
    if !h1.initial_snapshot().health.soloist_connected {
        wait_for_event(&mut ev1, Duration::from_secs(10), |ev| match ev {
            Event::HealthChanged(h) if h.soloist_connected => Some(()),
            _ => None,
        })
        .await;
    }
    assert_eq!(
        hits.load(Ordering::Relaxed),
        1,
        "expected exactly 1 download"
    );
    let _ = h1.request(Command::ShutdownDaemon).await;
    assert!(d1.wait_exit(Duration::from_secs(5)).await.success());

    // 2. Second boot finds the managed build locally and makes zero download requests.
    let mut d2 = DaemonProcess::spawn(&env, cfg).await;
    let (h2, mut ev2) = env.connect_client("dl-second").await.split();
    if !h2.initial_snapshot().health.soloist_connected {
        wait_for_event(&mut ev2, Duration::from_secs(10), |ev| match ev {
            Event::HealthChanged(h) if h.soloist_connected => Some(()),
            _ => None,
        })
        .await;
    }
    assert_eq!(
        hits.load(Ordering::Relaxed),
        1,
        "subsequent daemon startups must reuse the installed Soloist build with 0 HTTP hits"
    );
    let _ = h2.request(Command::ShutdownDaemon).await;
    assert!(d2.wait_exit(Duration::from_secs(5)).await.success());

    server.abort();
}
