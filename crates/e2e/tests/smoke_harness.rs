//! End-to-end harness smoke test verifying real `smoothied`, `smoothie-ctl`, `mock-soloist`,
//! `MockSpotifyServer`, and `MockExternalServers` wire up cleanly.

use std::time::Duration;

use smoothie_e2e::harness::{
    DaemonProcess, DaemonSpawnConfig, TestEnv, mock_soloist_bin, run_ctl, wait_for_event,
};
use smoothie_e2e::mock_external::MockExternalServers;
use smoothie_e2e::mock_spotify::MockSpotifyServer;
use smoothie_protocol::{Command, Event, ResponseData};

#[tokio::test]
async fn e2e_harness_boots_real_binaries_against_mock_servers() {
    let spotify = MockSpotifyServer::start().await;
    let external = MockExternalServers::start().await;
    let env = TestEnv::new("smoke");
    env.seed_oauth_token(false);

    let mut daemon = DaemonProcess::spawn(
        &env,
        DaemonSpawnConfig {
            spotify_api_base: Some(spotify.api_base()),
            token_url: Some(spotify.token_url()),
            lyrics_api_base: Some(external.lyrics_base_url()),
            soloist_bin: Some(mock_soloist_bin()),
            enable_soloist: true,
            auto_sync_on_start: false,
            ..Default::default()
        },
    )
    .await;

    let client = env.connect_client("e2e-smoke").await;
    let (handle, mut events) = client.split();

    // Wait for `mock-soloist` to attach and broadcast `HealthChanged` if not already connected.
    let (_seq, snap) = handle.request(Command::GetSnapshot).await.unwrap();
    let connected = match snap {
        ResponseData::Snapshot(s) => s.health.soloist_connected,
        other => panic!("unexpected snapshot: {other:?}"),
    };
    if !connected {
        wait_for_event(&mut events, Duration::from_secs(5), |ev| match ev {
            Event::HealthChanged(h) if h.soloist_connected => Some(()),
            _ => None,
        })
        .await;
    }

    // Exercise real `smoothie-ctl --no-spawn status --json`.
    let out = run_ctl(&env, &["--no-spawn", "status", "--json"], &[]).await;
    assert!(out.success, "smoothie-ctl status failed: {}", out.stderr);
    let parsed: serde_json::Value = serde_json::from_str(&out.stdout).expect("valid json status");
    assert_eq!(parsed["snapshot"]["health"]["soloist_connected"], true);
    assert_eq!(parsed["snapshot"]["health"]["oauth_authenticated"], true);

    // Clean shutdown via real `smoothie-ctl shutdown`.
    let shut = run_ctl(&env, &["--no-spawn", "shutdown"], &[]).await;
    assert!(
        shut.success,
        "smoothie-ctl shutdown failed: {}",
        shut.stderr
    );
    let exit = daemon.wait_exit(Duration::from_secs(5)).await;
    assert!(exit.success(), "smoothied did not exit cleanly: {exit}");
}
