//! Live SQLite delta library sync, offline FTS5 search, playlist safety locks, `PlaylistStage`
//! minimal-diff commits, and per-context playback resume E2E tests.
//!
//! Run serially with:
//! `cargo test -p smoothie-e2e --test live_library_stage -- --ignored --test-threads=1`

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use smoothie_e2e::live::{
    LIVE_SYNC_TEST_TIMEOUT, LiveFailureKind, LiveResultExt, LiveSession, fail_live,
    with_test_timeout,
};
use smoothie_protocol::{
    BuilderOp, ClientError, Command, ContextPlaybackPrefs, ContextUri, IpcError, PlaylistId,
    PlaylistSetOp, RepeatMode, ResponseData, SyncState, TrackUri,
};

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn delta_library_sync_and_offline_search() {
    with_test_timeout(
        "delta_library_sync_and_offline_search",
        LIVE_SYNC_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-library-sync").await;

            let http_before_cold = session.http_requests_total().await;
            let cold_sync = session
                .trigger_and_wait_library_sync(false, Duration::from_secs(30))
                .await;
            let http_cold_calls = session.http_requests_total().await - http_before_cold;
            assert!(
                cold_sync.total_playlists > 0,
                "expected signed-in account to have at least 1 playlist"
            );
            if cold_sync.synced_playlists < cold_sync.total_playlists {
                let logs = session.logs();
                let raw = logs.raw();
                if raw.contains("status=502")
                    || raw.contains("status=503")
                    || raw.contains("status=504")
                {
                    fail_live(
                        LiveFailureKind::NetworkTimeout,
                        "delta_library_sync(cold_sync)",
                        &format!(
                            "Spotify returned transient 5xx during library sync ({}/{} playlists synced)",
                            cold_sync.synced_playlists, cold_sync.total_playlists
                        ),
                        "",
                    );
                }
                if !raw.contains("status=403") {
                    fail_live(
                        LiveFailureKind::DeterministicBug,
                        "delta_library_sync(cold_sync)",
                        &format!(
                            "library sync only stored {}/{} playlists without upstream 403/5xx",
                            cold_sync.synced_playlists, cold_sync.total_playlists
                        ),
                        "",
                    );
                }
            }

            let ResponseData::Playlists(playlists) = session.req(Command::ListPlaylists).await
            else {
                panic!("expected Playlists");
            };
            assert_eq!(playlists.len() as u32, cold_sync.synced_playlists);

            let ResponseData::Tracks(liked) = session.req(Command::GetLikedTracks).await else {
                panic!("expected Tracks for Liked Songs");
            };

            // Pick a real synced track title from local SQLite (preferring a >= 4-char
            // alphanumeric token so FTS5 unicode61 matches unambiguously) and verify offline
            // FTS5 search uses 0 HTTP.
            let mut candidates = liked;
            if !candidates
                .iter()
                .any(|t| longest_alnum_token(&t.name).is_some_and(|tok| tok.len() >= 4))
            {
                for pl in &playlists {
                    if let ResponseData::Tracks(tracks) = session
                        .req(Command::GetPlaylistTracks {
                            playlist_id: pl.id.clone(),
                        })
                        .await
                    {
                        let found_good = tracks.iter().any(|t| {
                            longest_alnum_token(&t.name).is_some_and(|tok| tok.len() >= 4)
                        });
                        candidates.extend(tracks);
                        if found_good {
                            break;
                        }
                    }
                }
            }
            let sample_track = candidates
                .iter()
                .find(|t| longest_alnum_token(&t.name).is_some_and(|tok| tok.len() >= 4))
                .or_else(|| {
                    candidates
                        .iter()
                        .find(|t| longest_alnum_token(&t.name).is_some())
                })
                .or_else(|| candidates.first())
                .cloned()
                .expect("expected at least one track in synced library");

            let token = longest_alnum_token(&sample_track.name).unwrap_or(&sample_track.name);

            let http_before_search = session.http_requests_total().await;
            let ResponseData::Tracks(matches) = session
                .req(Command::SearchLibrary {
                    query: token.to_owned(),
                    limit: 500,
                })
                .await
            else {
                panic!("expected Tracks from SearchLibrary");
            };
            assert!(
                matches.iter().any(|t| t.uri == sample_track.uri),
                "offline FTS5 search for {token:?} missed track {} ({})",
                sample_track.name,
                sample_track.uri
            );
            assert_eq!(
                session.http_requests_total().await,
                http_before_search,
                "SearchLibrary must execute strictly offline with 0 HTTP calls"
            );

            // Second non-full delta sync must skip unchanged playlists and not refetch /me/tracks.
            let liked_fetches_before = session.logs().lines_matching("path=/v1/me/tracks").len();
            let http_before_delta = session.http_requests_total().await;
            let delta_sync = session
                .trigger_and_wait_library_sync(false, Duration::from_secs(20))
                .await;
            let http_delta_calls = session.http_requests_total().await - http_before_delta;
            let liked_fetches_after = session.logs().lines_matching("path=/v1/me/tracks").len();
            assert_eq!(delta_sync.synced_playlists, cold_sync.synced_playlists);
            assert!(
                http_delta_calls < http_cold_calls,
                "unchanged delta sync should make fewer HTTP calls than cold sync (delta={http_delta_calls}, cold={http_cold_calls})"
            );
            assert_eq!(
                liked_fetches_after, liked_fetches_before,
                "unchanged delta sync must not refetch /v1/me/tracks (before={liked_fetches_before}, after={liked_fetches_after})"
            );

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn locked_playlist_rejects_stage_commit_locally() {
    with_test_timeout(
        "locked_playlist_rejects_stage_commit_locally",
        LIVE_SYNC_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start_seeded("live-stage-lock").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(3)
                .await
                .unwrap_live("sample_distinct_playable_tracks");

            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let guard = session
                .truth
                .create_temp_playlist(&format!("Smoothie E2E Lock {ts}"), &tracks[..3])
                .await
                .unwrap_live("create_temp_playlist");
            let playlist_id = PlaylistId::from(guard.id());

            sync_temp_playlists_into_store(&mut session, &[(&playlist_id, 3)]).await;

            session
                .req_ack(Command::SetPlaylistLocked {
                    playlist_id: playlist_id.clone(),
                    locked: true,
                })
                .await;

            let ResponseData::Stage(stage) = session
                .req(Command::StageOpen {
                    playlist_id: playlist_id.clone(),
                })
                .await
            else {
                panic!("expected Stage");
            };
            assert!(stage.locked);

            let resp = session
                .req(Command::StageTransform {
                    stage_id: stage.stage_id,
                    ops: vec![BuilderOp::Reverse],
                })
                .await;
            assert!(
                matches!(resp, ResponseData::Stage(s) if s.track_count == 3 && s.dirty && s.can_undo)
            );

            let http_before_commit = session.http_requests_total().await;
            let commit_err = session
                .req_result(Command::StageCommit {
                    stage_id: stage.stage_id,
                })
                .await
                .expect_err("StageCommit must fail on locked playlist");
            assert!(
                matches!(
                    commit_err,
                    ClientError::Daemon(IpcError::PlaylistLocked { playlist_id: ref pid })
                        if pid == &playlist_id
                ),
                "expected Daemon(PlaylistLocked), got {commit_err:?}"
            );
            assert_eq!(
                session.http_requests_total().await,
                http_before_commit,
                "locked StageCommit must reject locally with 0 HTTP calls"
            );

            // Independent Spotify Web API must confirm the remote playlist is completely untouched.
            session
                .truth
                .wait_playlist_items(
                    guard.id(),
                    Duration::from_secs(10),
                    "locked playlist remains untouched",
                    |uris| uris == &tracks[..3],
                )
                .await;

            guard.cleanup().await;
            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn stage_transform_undo_redo_preview_and_commit() {
    with_test_timeout(
        "stage_transform_undo_redo_preview_and_commit",
        LIVE_SYNC_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start_seeded("live-stage-commit").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(4)
                .await
                .unwrap_live("sample_distinct_playable_tracks");

            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let guard = session
                .truth
                .create_temp_playlist(&format!("Smoothie E2E Stage {ts}"), &tracks[..4])
                .await
                .unwrap_live("create_temp_playlist");
            let playlist_id = PlaylistId::from(guard.id());

            sync_temp_playlists_into_store(&mut session, &[(&playlist_id, 4)]).await;

            let ResponseData::Stage(stage) = session
                .req(Command::StageOpen {
                    playlist_id: playlist_id.clone(),
                })
                .await
            else {
                panic!("expected Stage");
            };
            assert_eq!(stage.track_count, 4);
            assert!(!stage.dirty);

            // Reverse [t0, t1, t2, t3] -> [t3, t2, t1, t0], then slice first 3 -> [t3, t2, t1].
            let resp = session
                .req(Command::StageTransform {
                    stage_id: stage.stage_id,
                    ops: vec![BuilderOp::Reverse],
                })
                .await;
            assert!(
                matches!(resp, ResponseData::Stage(s) if s.track_count == 4 && s.dirty && s.can_undo)
            );
            let resp = session
                .req(Command::StageTransform {
                    stage_id: stage.stage_id,
                    ops: vec![BuilderOp::Slice {
                        start: 0,
                        len: Some(3),
                    }],
                })
                .await;
            assert!(matches!(resp, ResponseData::Stage(s) if s.track_count == 3 && s.can_undo));

            // Verify StageUndo / StageRedo round-trip cleanly.
            let resp = session
                .req(Command::StageUndo {
                    stage_id: stage.stage_id,
                })
                .await;
            assert!(matches!(resp, ResponseData::Stage(s) if s.track_count == 4 && s.can_redo));

            let resp = session
                .req(Command::StageRedo {
                    stage_id: stage.stage_id,
                })
                .await;
            assert!(matches!(resp, ResponseData::Stage(s) if s.track_count == 3 && s.dirty));

            let ResponseData::Tracks(staged_tracks) = session
                .req(Command::StageGetTracks {
                    stage_id: stage.stage_id,
                    offset: 0,
                    limit: 10,
                })
                .await
            else {
                panic!("expected Tracks from StageGetTracks");
            };
            let expected = vec![tracks[3].clone(), tracks[2].clone(), tracks[1].clone()];
            let staged_uris: Vec<String> = staged_tracks
                .iter()
                .map(|t| t.uri.as_str().to_owned())
                .collect();
            assert_eq!(staged_uris, expected);

            // Preview diff must select incremental minimal-diff preserving added_at.
            let ResponseData::StageDiff(diff) = session
                .req(Command::StagePreviewDiff {
                    stage_id: stage.stage_id,
                })
                .await
            else {
                panic!("expected StageDiff");
            };
            assert_eq!(diff.removed, 1);
            assert_eq!(diff.added, 0);
            assert!(diff.estimated_http_calls >= 1);
            assert!(diff.preserves_added_at);
            assert!(!diff.uses_naive_replace);

            // Commit to Spotify and verify exact track order against independent Spotify Web API.
            session
                .req_ack(Command::StageCommit {
                    stage_id: stage.stage_id,
                })
                .await;

            session
                .truth
                .wait_playlist_items(
                    guard.id(),
                    Duration::from_secs(10),
                    "StageCommit playlist readback",
                    |uris| uris == expected.as_slice(),
                )
                .await;

            // Also verify StageOpen + StageDiscard cleans up cleanly.
            let ResponseData::Stage(stage2) = session
                .req(Command::StageOpen {
                    playlist_id: playlist_id.clone(),
                })
                .await
            else {
                panic!("expected Stage");
            };
            session
                .req_ack(Command::StageDiscard {
                    stage_id: stage2.stage_id,
                })
                .await;

            guard.cleanup().await;
            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn context_prefs_and_saved_resume() {
    with_test_timeout(
        "context_prefs_and_saved_resume",
        LIVE_SYNC_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start_seeded("live-context-resume").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(4)
                .await
                .unwrap_live("sample_distinct_playable_tracks");

            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let guard = session
                .truth
                .create_temp_playlist(&format!("Smoothie E2E Resume {ts}"), &tracks[..4])
                .await
                .unwrap_live("create_temp_playlist");
            let context_uri = ContextUri::from(guard.uri());

            // Sync library so local SQLite has the playlist tracks needed to resolve resume offset.
            let playlist_id = PlaylistId::from(guard.id());
            sync_temp_playlists_into_store(&mut session, &[(&playlist_id, 4)]).await;

            let saved_prefs = ContextPlaybackPrefs {
                shuffle: true,
                repeat: RepeatMode::Context,
                last_track_uri: Some(TrackUri::from(tracks[2].clone())),
                last_position_ms: 25_000,
                has_saved_queue: false,
            };
            session
                .req_ack(Command::SetContextPrefs {
                    context_uri: context_uri.clone(),
                    prefs: saved_prefs.clone(),
                })
                .await;

            let got_resp = session
                .req(Command::GetContextPrefs {
                    context_uri: context_uri.clone(),
                })
                .await;
            assert_eq!(got_resp, ResponseData::ContextPrefs(Some(saved_prefs)));

            session.ensure_local_active().await;
            session
                .req_ack(Command::PlayContext {
                    context_uri: context_uri.clone(),
                    offset: None,
                    position_ms: 0,
                    resume_saved: true,
                    apply_saved_prefs: true,
                })
                .await;

            let local_id = session.local_device_id.as_str().to_owned();
            let expected_ctx = guard.uri();
            let expected_isrc = session.truth.get_track_isrc(&tracks[2]).await;
            session
                .wait_snapshot(Duration::from_secs(10), "local active for mute", |s| {
                    s.sync_state == SyncState::LocalActive
                })
                .await;
            let _ = session.req_result(Command::SetVolume { pct: 0 }).await;

            session
                .wait_synced_playback(
                    Duration::from_secs(12),
                    "resumed context at tracks[2], 25s, shuffle=true, repeat=Context",
                    |s| {
                        s.sync_state == SyncState::LocalActive
                            && s.playback.context_uri.as_ref().map(|c| c.as_str())
                                == Some(expected_ctx.as_str())
                            && s.playback.shuffle
                            && s.playback.repeat == RepeatMode::Context
                    },
                    |pb| {
                        pb.device_id.as_deref() == Some(local_id.as_str())
                            && pb.context_uri.as_deref() == Some(expected_ctx.as_str())
                            && pb.matches_track_or_isrc(&tracks[2], expected_isrc.as_deref())
                            && pb.progress_ms >= 23_000
                            && pb.shuffle_state
                            && pb.repeat_state == RepeatMode::Context
                    },
                )
                .await;
            let _ = session.req_result(Command::SetVolume { pct: 0 }).await;
            let _ = session
                .req_result(Command::SetShuffle { enabled: false })
                .await;
            let _ = session
                .req_result(Command::SetRepeat {
                    mode: RepeatMode::Off,
                })
                .await;

            guard.cleanup().await;
            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn stage_set_op_merge_intersect_subtract_and_commit() {
    with_test_timeout(
        "stage_set_op_merge_intersect_subtract_and_commit",
        LIVE_SYNC_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start_seeded("live-stage-set-op").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(4)
                .await
                .unwrap_live("sample_distinct_playable_tracks");

            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let guard_a = session
                .truth
                .create_temp_playlist(&format!("Smoothie E2E SetOp A {ts}"), &tracks[0..3])
                .await
                .unwrap_live("create_temp_playlist(A)");
            let guard_b = session
                .truth
                .create_temp_playlist(&format!("Smoothie E2E SetOp B {ts}"), &tracks[1..4])
                .await
                .unwrap_live("create_temp_playlist(B)");
            let playlist_a = PlaylistId::from(guard_a.id());
            let playlist_b = PlaylistId::from(guard_b.id());

            sync_temp_playlists_into_store(&mut session, &[(&playlist_a, 3), (&playlist_b, 3)])
                .await;

            let ResponseData::Stage(stage) = session
                .req(Command::StageOpen {
                    playlist_id: playlist_a.clone(),
                })
                .await
            else {
                panic!("expected Stage");
            };
            assert_eq!(stage.track_count, 3);

            let http_before = session.http_requests_total().await;

            // Merge [t0, t1, t2] with [t1, t2, t3] -> [t0, t1, t2, t3].
            let resp = session
                .req(Command::StageSetOp {
                    stage_id: stage.stage_id,
                    op: PlaylistSetOp::Merge,
                    other_playlist_id: playlist_b.clone(),
                })
                .await;
            assert!(matches!(resp, ResponseData::Stage(s) if s.track_count == 4 && s.dirty));
            assert_eq!(
                staged_track_uris(&mut session, stage.stage_id).await,
                vec![
                    tracks[0].clone(),
                    tracks[1].clone(),
                    tracks[2].clone(),
                    tracks[3].clone()
                ]
            );

            // Undo and test Intersect: [t0, t1, t2] ∩ [t1, t2, t3] -> [t1, t2].
            let resp = session
                .req(Command::StageUndo {
                    stage_id: stage.stage_id,
                })
                .await;
            assert!(matches!(resp, ResponseData::Stage(s) if s.track_count == 3));

            let resp = session
                .req(Command::StageSetOp {
                    stage_id: stage.stage_id,
                    op: PlaylistSetOp::Intersect,
                    other_playlist_id: playlist_b.clone(),
                })
                .await;
            assert!(matches!(resp, ResponseData::Stage(s) if s.track_count == 2));
            assert_eq!(
                staged_track_uris(&mut session, stage.stage_id).await,
                vec![tracks[1].clone(), tracks[2].clone()]
            );

            // Undo and test Subtract: [t0, t1, t2] \ [t1, t2, t3] -> [t0].
            let resp = session
                .req(Command::StageUndo {
                    stage_id: stage.stage_id,
                })
                .await;
            assert!(matches!(resp, ResponseData::Stage(s) if s.track_count == 3));

            let resp = session
                .req(Command::StageSetOp {
                    stage_id: stage.stage_id,
                    op: PlaylistSetOp::Subtract,
                    other_playlist_id: playlist_b.clone(),
                })
                .await;
            assert!(matches!(resp, ResponseData::Stage(s) if s.track_count == 1));
            assert_eq!(
                staged_track_uris(&mut session, stage.stage_id).await,
                vec![tracks[0].clone()]
            );

            // Undo back to [t0, t1, t2] and Merge again so StageCommit appends t3 cleanly.
            let resp = session
                .req(Command::StageUndo {
                    stage_id: stage.stage_id,
                })
                .await;
            assert!(matches!(resp, ResponseData::Stage(s) if s.track_count == 3 && s.can_redo));
            let resp = session
                .req(Command::StageSetOp {
                    stage_id: stage.stage_id,
                    op: PlaylistSetOp::Merge,
                    other_playlist_id: playlist_b,
                })
                .await;
            assert!(matches!(resp, ResponseData::Stage(s) if s.track_count == 4));

            assert_eq!(
                session.http_requests_total().await,
                http_before,
                "StageSetOp and StageUndo must execute locally with 0 Spotify HTTP calls"
            );

            let expected = tracks[0..4].to_vec();
            session
                .req_ack(Command::StageCommit {
                    stage_id: stage.stage_id,
                })
                .await;

            session
                .truth
                .wait_playlist_items(
                    guard_a.id(),
                    Duration::from_secs(10),
                    "StageSetOp StageCommit readback",
                    |uris| uris == expected.as_slice(),
                )
                .await;

            guard_a.cleanup().await;
            guard_b.cleanup().await;
            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

async fn staged_track_uris(
    session: &mut LiveSession,
    stage_id: smoothie_protocol::StageId,
) -> Vec<String> {
    let ResponseData::Tracks(tracks) = session
        .req(Command::StageGetTracks {
            stage_id,
            offset: 0,
            limit: 50,
        })
        .await
    else {
        panic!("expected Tracks from StageGetTracks");
    };
    tracks
        .into_iter()
        .map(|t| t.uri.as_str().to_owned())
        .collect()
}

fn longest_alnum_token(name: &str) -> Option<&str> {
    name.split(|c: char| !c.is_alphanumeric())
        .filter(|s| s.len() >= 2)
        .max_by_key(|s| s.len())
}

/// Runs a delta library sync and confirms each newly created temp playlist has propagated into
/// local SQLite with `expected_len` tracks (0 extra HTTP calls on the normal path; 1 bounded
/// retry after 1.5s if Spotify's `/me/playlists` edge cache lags right after playlist creation).
async fn sync_temp_playlists_into_store(
    session: &mut LiveSession,
    expected: &[(&PlaylistId, usize)],
) {
    for attempt in 0..2 {
        session
            .trigger_and_wait_library_sync(false, Duration::from_secs(30))
            .await;

        let mut all_ready = true;
        for (pid, expected_len) in expected {
            let ready = matches!(
                session
                    .req_result(Command::GetPlaylistTracks {
                        playlist_id: (*pid).clone(),
                    })
                    .await,
                Ok(ResponseData::Tracks(tracks)) if tracks.len() == *expected_len
            );
            if !ready {
                all_ready = false;
                break;
            }
        }
        if all_ready || attempt == 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1_500)).await;
    }
}
