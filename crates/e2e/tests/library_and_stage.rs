//! End-to-end delta library sync, offline FTS5 search, daemon-enforced playlist lock,
//! staged LCS minimal-diff commits, and per-context resume tests against real `smoothied`.

use std::collections::HashMap;
use std::time::Duration;

use serde_json::Value;
use smoothie_e2e::harness::{
    DaemonProcess, DaemonSpawnConfig, TestEnv, mock_soloist_bin, wait_for_event,
};
use smoothie_e2e::mock_spotify::MockSpotifyServer;
use smoothie_protocol::{
    BuilderOp, ClientError, Command, ContextPlaybackPrefs, ContextUri, Event, IpcError,
    LibrarySyncPhase, PlaylistId, PlaylistSetOp, RepeatMode, ResponseData, TrackUri,
};

async fn trigger_and_wait_sync(
    handle: &smoothie_protocol::DaemonHandle,
    events: &mut smoothie_protocol::EventStream,
    force_full: bool,
) {
    handle
        .request(Command::TriggerLibrarySync { force_full })
        .await
        .unwrap();
    wait_for_event(events, Duration::from_secs(5), |ev| match ev {
        Event::LibrarySyncProgress(p) if p.phase == LibrarySyncPhase::Idle => Some(()),
        _ => None,
    })
    .await;
}

#[tokio::test]
async fn delta_library_sync_skips_unchanged_playlists_and_fts5_works_offline() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("lib-delta-sync");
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

    let client = env.connect_client("e2e-delta-sync").await;
    let (handle, mut events) = client.split();

    // 1. Initial sync fetches both playlists with strict `fields=` projection.
    trigger_and_wait_sync(&handle, &mut events, false).await;

    let items_reqs: Vec<_> = spotify
        .requests()
        .into_iter()
        .filter(|r| r.method == "GET" && r.path.ends_with("/items"))
        .collect();
    assert_eq!(
        items_reqs.len(),
        2,
        "initial sync must fetch both playlists"
    );
    for req in &items_reqs {
        assert!(
            req.query.contains("external_ids") && req.query.contains("linked_from"),
            "playlist items fetch must include fields= projection with isrc + linked_from: {}",
            req.query
        );
    }

    // 2. Second delta sync with unchanged snapshot_ids must issue 0 `/items` HTTP calls.
    trigger_and_wait_sync(&handle, &mut events, false).await;
    let items_after_second = spotify.count_requests("GET", "/items");
    assert_eq!(
        items_after_second, 2,
        "unchanged snapshot_ids must incur 0 playlist /items fetches"
    );

    // 3. Updating only `pl_alpha`'s snapshot_id must fetch only `pl_alpha`.
    {
        let st = spotify.state();
        let mut guard = st.lock().unwrap();
        let alpha = guard.playlists.get_mut("pl_alpha").unwrap();
        alpha.snapshot_id = "snap_alpha_2".to_owned();
        alpha.track_ids.push("trk_005".to_owned());
    }
    trigger_and_wait_sync(&handle, &mut events, false).await;
    assert_eq!(
        spotify.count_requests("GET", "/items"),
        3,
        "changed snapshot_id must fetch only the modified playlist"
    );
    assert_eq!(
        spotify.count_requests("GET", "/v1/playlists/pl_alpha/items"),
        2
    );
    assert_eq!(
        spotify.count_requests("GET", "/v1/playlists/pl_beta/items"),
        1
    );

    // 4. Local FTS5 search succeeds with 0 HTTP calls.
    let total_http_before = spotify.requests().len();
    let (_seq, res) = handle
        .request(Command::SearchLibrary {
            query: "trk_005".to_owned(),
            limit: 10,
        })
        .await
        .unwrap();
    match res {
        ResponseData::Tracks(tracks) => {
            assert!(
                tracks
                    .iter()
                    .any(|t| t.uri.as_str() == "spotify:track:trk_005"),
                "newly delta-synced track must be searchable immediately in SQLite FTS5"
            );
        }
        other => panic!("unexpected SearchLibrary reply: {other:?}"),
    }
    assert_eq!(
        spotify.requests().len(),
        total_http_before,
        "SearchLibrary must make 0 HTTP requests"
    );

    let _ = handle.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn playlist_lock_and_staged_lcs_diff_commit_chain_snapshot_ids_without_repoll() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("lib-stage-commit");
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

    let client = env.connect_client("e2e-stage-commit").await;
    let (handle, mut events) = client.split();
    trigger_and_wait_sync(&handle, &mut events, false).await;

    let pl_alpha = PlaylistId::from("pl_alpha");
    let pl_beta = PlaylistId::from("pl_beta");

    // Lock pl_alpha and open a staging buffer.
    handle
        .request(Command::SetPlaylistLocked {
            playlist_id: pl_alpha.clone(),
            locked: true,
        })
        .await
        .unwrap();

    let stage_id = match handle
        .request(Command::StageOpen {
            playlist_id: pl_alpha.clone(),
        })
        .await
        .unwrap()
        .1
    {
        ResponseData::Stage(s) => {
            assert!(s.locked);
            s.stage_id
        }
        other => panic!("unexpected StageOpen: {other:?}"),
    };

    // Merge pl_beta into pl_alpha, test undo/redo, and preview diff (0 HTTP calls).
    let http_before_edits = spotify.requests().len();
    handle
        .request(Command::StageSetOp {
            stage_id,
            op: PlaylistSetOp::Merge,
            other_playlist_id: pl_beta,
        })
        .await
        .unwrap();
    handle
        .request(Command::StageTransform {
            stage_id,
            ops: vec![BuilderOp::DedupeExact],
        })
        .await
        .unwrap();
    handle
        .request(Command::StageUndo { stage_id })
        .await
        .unwrap();
    handle
        .request(Command::StageRedo { stage_id })
        .await
        .unwrap();

    let diff = match handle
        .request(Command::StagePreviewDiff { stage_id })
        .await
        .unwrap()
        .1
    {
        ResponseData::StageDiff(d) => d,
        other => panic!("unexpected StagePreviewDiff: {other:?}"),
    };
    assert_eq!(diff.added, 1, "merging pl_beta should add trk_004");
    assert_eq!(
        spotify.requests().len(),
        http_before_edits,
        "staged edits and diff preview must make 0 HTTP calls"
    );

    // Committing while locked must fail with PlaylistLocked and 0 write HTTP calls.
    let locked_err = handle
        .request(Command::StageCommit { stage_id })
        .await
        .expect_err("StageCommit must fail while playlist is locked");
    assert!(
        matches!(
            locked_err,
            ClientError::Daemon(IpcError::PlaylistLocked { .. })
        ),
        "expected PlaylistLocked, got {locked_err:?}"
    );
    assert_eq!(spotify.requests().len(), http_before_edits);

    // Unlock and commit: must write to Spotify and update local SQLite without re-polling /me/playlists.
    handle
        .request(Command::SetPlaylistLocked {
            playlist_id: pl_alpha.clone(),
            locked: false,
        })
        .await
        .unwrap();

    let playlists_polls_before = spotify.count_requests("GET", "/v1/me/playlists");
    handle
        .request(Command::StageCommit { stage_id })
        .await
        .unwrap();

    assert_eq!(
        spotify.count_requests("GET", "/v1/me/playlists"),
        playlists_polls_before,
        "StageCommit must commit authoritatively to SQLite without re-polling /me/playlists"
    );
    {
        let st = spotify.state();
        let guard = st.lock().unwrap();
        let alpha = guard.playlists.get("pl_alpha").unwrap();
        assert!(
            alpha.track_ids.contains(&"trk_004".to_owned()),
            "MockSpotifyServer pl_alpha must contain committed trk_004: {:?}",
            alpha.track_ids
        );
    }

    // Local GetPlaylistTracks reflects the committed tracks immediately with 0 extra HTTP.
    let http_after_commit = spotify.requests().len();
    let (_seq, local_tracks) = handle
        .request(Command::GetPlaylistTracks {
            playlist_id: pl_alpha,
        })
        .await
        .unwrap();
    match local_tracks {
        ResponseData::Tracks(tracks) => {
            assert!(
                tracks
                    .iter()
                    .any(|t| t.uri.as_str() == "spotify:track:trk_004"),
                "local SQLite must reflect committed playlist tracks immediately"
            );
        }
        other => panic!("unexpected GetPlaylistTracks: {other:?}"),
    }
    assert_eq!(spotify.requests().len(), http_after_commit);

    let _ = handle.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn play_context_restores_saved_prefs_and_resume_position() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("lib-context-resume");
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

    let client = env.connect_client("e2e-context-resume").await;
    let (handle, mut events) = client.split();
    trigger_and_wait_sync(&handle, &mut events, false).await;

    let ctx_uri = ContextUri::from("spotify:playlist:pl_alpha");
    handle
        .request(Command::SetContextPrefs {
            context_uri: ctx_uri.clone(),
            prefs: ContextPlaybackPrefs {
                shuffle: true,
                repeat: RepeatMode::Context,
                last_track_uri: Some(TrackUri::from("spotify:track:trk_002")),
                last_position_ms: 45_000,
                has_saved_queue: false,
            },
        })
        .await
        .unwrap();

    handle
        .request(Command::PlayContext {
            context_uri: ctx_uri,
            offset: None,
            position_ms: 0,
            resume_saved: true,
            apply_saved_prefs: true,
        })
        .await
        .unwrap();

    let play_req = spotify
        .requests()
        .into_iter()
        .rev()
        .find(|r| r.method == "PUT" && r.path == "/v1/me/player/play")
        .expect("PlayContext must send PUT /me/player/play");
    let body: Value = serde_json::from_str(&play_req.body).expect("json body");
    assert_eq!(body["context_uri"], "spotify:playlist:pl_alpha");
    assert_eq!(body["position_ms"], 45_000);
    assert_eq!(body["offset"]["position"], 1);

    let _ = handle.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}
