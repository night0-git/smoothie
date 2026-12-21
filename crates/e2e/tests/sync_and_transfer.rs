//! End-to-end Sync FSM, context-aware local claim, local QueueBuilder flushing, external queue
//! draining, and cross-device transfer handoff tests against real `smoothied` + `mock-soloist`.

use std::collections::HashMap;
use std::time::Duration;

use protocol::{
    BuilderOp, ClientError, Command, DeviceId, Event, IpcError, ResponseData, SyncState, TrackUri,
};
use serde_json::Value;
use smoothie_e2e::harness::{
    DaemonProcess, DaemonSpawnConfig, TestEnv, mock_soloist_bin, wait_for_event,
};
use smoothie_e2e::mock_spotify::MockSpotifyServer;

async fn wait_for_sync_state(
    handle: &protocol::DaemonHandle,
    events: &mut protocol::EventStream,
    expected: SyncState,
) {
    let (_seq, snap) = handle.request(Command::GetSnapshot).await.unwrap();
    if let ResponseData::Snapshot(s) = snap
        && s.sync_state == expected
    {
        return;
    }
    wait_for_event(events, Duration::from_secs(5), |ev| match ev {
        Event::SyncStateChanged { state, .. } if *state == expected => Some(()),
        _ => None,
    })
    .await;
}

#[tokio::test]
async fn standard_context_claim_uses_ws_activate_zero_http_and_remote_volume_403_is_clean() {
    let spotify = MockSpotifyServer::start().await;
    spotify.state().lock().unwrap().disallow_remote_volume = true;

    let env = TestEnv::new("sync-claim-std");
    env.seed_oauth_token(false);

    let mut extra_env = HashMap::new();
    extra_env.insert("MOCK_SOLOIST_INITIAL_ACTIVE".to_owned(), "0".to_owned());
    extra_env.insert(
        "MOCK_SOLOIST_INITIAL_CONTEXT".to_owned(),
        "spotify:playlist:pl_alpha".to_owned(),
    );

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

    let client = env.connect_client("e2e-claim-std").await;
    let (handle, mut events) = client.split();
    wait_for_sync_state(&handle, &mut events, SyncState::RemoteActive).await;

    // Remote device volume 403 (`VOLUME_CONTROL_DISALLOW`) surfaces cleanly without breaking sync.
    let vol_err = handle
        .request(Command::SetVolume { pct: 50 })
        .await
        .expect_err("remote volume 403 must surface error");
    assert!(
        matches!(vol_err, ClientError::Daemon(IpcError::BackendUnavailable { ref detail }) if detail.contains("VOLUME_CONTROL_DISALLOW")),
        "expected VOLUME_CONTROL_DISALLOW, got {vol_err:?}"
    );

    let put_player_before = spotify.count_requests("PUT", "/v1/me/player");
    let put_play_before = spotify.count_requests("PUT", "/v1/me/player/play");

    // Claiming a standard playlist context must use local WS `activate` with 0 Web API HTTP calls.
    handle.request(Command::ClaimLocal).await.unwrap();
    wait_for_sync_state(&handle, &mut events, SyncState::LocalActive).await;

    assert_eq!(
        spotify.count_requests("PUT", "/v1/me/player"),
        put_player_before,
        "standard context claim must not call PUT /me/player"
    );
    assert_eq!(
        spotify.count_requests("PUT", "/v1/me/player/play"),
        put_play_before,
        "standard context claim must not call PUT /me/player/play"
    );

    let _ = handle.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn synthetic_webapi_claim_bypasses_ws_activate_and_pulls_via_direct_play_uris() {
    let spotify = MockSpotifyServer::start().await;
    {
        let st = spotify.state();
        let mut guard = st.lock().unwrap();
        guard.active_context_uri = Some("spotify:webapi:synthetic".to_owned());
    }

    let env = TestEnv::new("sync-claim-webapi");
    env.seed_oauth_token(false);

    let mut extra_env = HashMap::new();
    extra_env.insert("MOCK_SOLOIST_INITIAL_ACTIVE".to_owned(), "0".to_owned());
    extra_env.insert(
        "MOCK_SOLOIST_INITIAL_CONTEXT".to_owned(),
        "spotify:webapi:synthetic".to_owned(),
    );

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

    let client = env.connect_client("e2e-claim-webapi").await;
    let (handle, mut events) = client.split();
    wait_for_sync_state(&handle, &mut events, SyncState::RemoteActive).await;

    // Ensure Soloist has finished attaching and pushed the synthetic context.
    let (_seq, snap) = handle.request(Command::GetSnapshot).await.unwrap();
    if let ResponseData::Snapshot(s) = snap
        && !s.health.soloist_connected
    {
        wait_for_event(&mut events, Duration::from_secs(5), |ev| match ev {
            Event::HealthChanged(h) if h.soloist_connected => Some(()),
            _ => None,
        })
        .await;
    }

    let play_before = spotify.count_requests("PUT", "/v1/me/player/play");
    let transfer_before = spotify
        .requests()
        .into_iter()
        .filter(|r| r.method == "PUT" && r.path == "/v1/me/player")
        .count();

    handle.request(Command::ClaimLocal).await.unwrap();

    // Must bypass PUT /me/player and issue direct PUT /me/player/play with uris + offset + position_ms.
    let transfer_after = spotify
        .requests()
        .into_iter()
        .filter(|r| r.method == "PUT" && r.path == "/v1/me/player")
        .count();
    assert_eq!(
        transfer_after, transfer_before,
        "synthetic spotify:webapi: claim must bypass PUT /me/player"
    );
    assert_eq!(
        spotify.count_requests("PUT", "/v1/me/player/play"),
        play_before + 1,
        "synthetic spotify:webapi: claim must pull via direct PUT /me/player/play"
    );

    let play_req = spotify
        .requests()
        .into_iter()
        .rev()
        .find(|r| r.method == "PUT" && r.path == "/v1/me/player/play")
        .expect("direct play request");
    assert!(
        play_req.query.contains("device_id=mock-soloist-dev-1"),
        "direct pull must target local Soloist device_id, query={}",
        play_req.query
    );
    let body: Value = serde_json::from_str(&play_req.body).expect("json body");
    assert!(
        body["uris"].as_array().is_some_and(|a| !a.is_empty()),
        "direct pull must include uris"
    );
    assert_eq!(body["offset"]["position"], 0);
    assert!(body["position_ms"].is_u64());

    let _ = handle.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn local_queue_mutations_are_zero_http_until_next_flush_and_external_drain_works() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("sync-queue-flush");
    env.seed_oauth_token(false);

    let mut extra_env = HashMap::new();
    extra_env.insert("MOCK_SOLOIST_INITIAL_ACTIVE".to_owned(), "1".to_owned());
    extra_env.insert(
        "MOCK_SOLOIST_EXTERNAL_QUEUE".to_owned(),
        "spotify:track:ext_a,spotify:track:ext_b".to_owned(),
    );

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

    let client = env.connect_client("e2e-queue-flush").await;
    let (handle, mut events) = client.split();
    wait_for_sync_state(&handle, &mut events, SyncState::LocalActive).await;

    let play_before = spotify.count_requests("PUT", "/v1/me/player/play");

    // Local QueueBuilder mutations must incur zero Web API playback calls while playing.
    handle
        .request(Command::QueueAppend {
            uris: vec![
                TrackUri::from("spotify:track:trk_002"),
                TrackUri::from("spotify:track:trk_002"),
                TrackUri::from("spotify:track:trk_003"),
            ],
        })
        .await
        .unwrap();
    handle
        .request(Command::QueueInsertNext {
            uris: vec![TrackUri::from("spotify:track:trk_004")],
        })
        .await
        .unwrap();
    handle
        .request(Command::QueueTransform {
            ops: vec![BuilderOp::DedupeExact],
        })
        .await
        .unwrap();
    handle
        .request(Command::QueueSetLoopManual { enabled: true })
        .await
        .unwrap();
    handle.request(Command::QueueUndo).await.unwrap();
    handle.request(Command::QueueRedo).await.unwrap();

    assert_eq!(
        spotify.count_requests("PUT", "/v1/me/player/play"),
        play_before,
        "mid-track QueueBuilder edits must stay 100% local (0 playback HTTP calls)"
    );

    // Skipping to Next flushes the dirty queue in 1 PUT /me/player/play with offset + position_ms.
    handle.request(Command::Next).await.unwrap();
    assert_eq!(
        spotify.count_requests("PUT", "/v1/me/player/play"),
        play_before + 1,
        "Next on dirty queue must flush in exactly 1 PUT /me/player/play"
    );

    // QueueClearExternal drains external `source: "queue"` items and restores cleanly.
    let (_seq, cleared) = handle.request(Command::QueueClearExternal).await.unwrap();
    match cleared {
        ResponseData::QueueSummary(q) => {
            assert_eq!(
                q.external_len, 0,
                "QueueClearExternal must drain all external queue items"
            );
        }
        other => panic!("unexpected QueueClearExternal reply: {other:?}"),
    }

    let _ = handle.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn transfer_out_direct_uris_handoff_and_cooldown_gating() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("sync-transfer-out");
    env.seed_oauth_token(false);

    let mut extra_env = HashMap::new();
    extra_env.insert("MOCK_SOLOIST_INITIAL_ACTIVE".to_owned(), "1".to_owned());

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

    let client = env.connect_client("e2e-transfer-out").await;
    let (handle, mut events) = client.split();
    wait_for_sync_state(&handle, &mut events, SyncState::LocalActive).await;

    handle
        .request(Command::QueueAppend {
            uris: vec![
                TrackUri::from("spotify:track:trk_002"),
                TrackUri::from("spotify:track:trk_003"),
            ],
        })
        .await
        .unwrap();

    let play_before = spotify.count_requests("PUT", "/v1/me/player/play");
    let created_before = spotify.count_requests("POST", "/v1/me/playlists");

    handle
        .request(Command::TransferTo {
            device_id: DeviceId::from("remote-phone-1"),
            handoff_queue: true,
        })
        .await
        .unwrap();

    assert_eq!(
        spotify.count_requests("PUT", "/v1/me/player/play"),
        play_before + 1,
        "<= 1,000 track handoff must send 1 direct PUT /me/player/play"
    );
    assert_eq!(
        spotify.count_requests("POST", "/v1/me/playlists"),
        created_before,
        "<= 1,000 track handoff must not create a scratch playlist"
    );

    let play_req = spotify
        .requests()
        .into_iter()
        .rev()
        .find(|r| r.method == "PUT" && r.path == "/v1/me/player/play")
        .expect("transfer play request");
    assert!(
        play_req.query.contains("device_id=remote-phone-1"),
        "handoff must target destination device_id, query={}",
        play_req.query
    );
    let body: Value = serde_json::from_str(&play_req.body).expect("json body");
    assert_eq!(body["offset"]["position"], 0);
    assert!(body["position_ms"].is_u64());

    // Immediate overlapping transfer inside cooldown must be rejected with TransferInFlight.
    let second = handle
        .request(Command::TransferTo {
            device_id: DeviceId::from("remote-phone-1"),
            handoff_queue: true,
        })
        .await
        .expect_err("overlapping transfer within cooldown must fail");
    assert!(
        matches!(second, ClientError::Daemon(IpcError::TransferInFlight)),
        "expected TransferInFlight, got {second:?}"
    );

    let _ = handle.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}
