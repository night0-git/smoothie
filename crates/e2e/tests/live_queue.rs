//! Live layered queue (`QueueBuilder`), loop-manual, external queue drain, and queue-save E2E
//! tests against real `smoothied`, Soloist, and Spotify Web API.
//!
//! Run serially with:
//! `cargo test -p smoothie-e2e --test live_queue -- --ignored --test-threads=1`

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use smoothie_e2e::live::{
    LIVE_TEST_TIMEOUT, LiveResultExt, LiveSession, SpotifyGroundTruth, TempPlaylistGuard,
    with_test_timeout,
};
use smoothie_protocol::{
    BuilderOp, Command, Event, PlaybackStatus, QueueLayer, ResponseData, TrackUri,
};

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn local_queue_edits_stay_zero_http_until_flush() {
    with_test_timeout(
        "local_queue_edits_stay_zero_http_until_flush",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-queue-local").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(5)
                .await
                .unwrap_live("sample_distinct_playable_tracks");

            // Playing all 5 tracks once hydrates their metadata into local SQLite so subsequent
            // local QueueBuilder edits incur zero Spotify Web API calls until track skip flushes.
            session.start_muted_playback(&tracks[..5]).await;
            session.normalize_linear_playback().await;
            let _ = session.req_result(Command::QueueClearExternal).await;

            let snap = session.snapshot().await;
            let ext = snap.queue.external_len;
            let http_before = session.http_requests_total().await;

            let ResponseData::QueueSummary(s_ins) = session
                .req(Command::QueueInsertNext {
                    uris: vec![TrackUri::from(tracks[4].clone())],
                })
                .await
            else {
                panic!("expected QueueSummary from QueueInsertNext");
            };
            assert!(s_ins.dirty && s_ins.manual_len == 1 && s_ins.can_undo);

            let ResponseData::QueueSummary(s_app) = session
                .req(Command::QueueAppend {
                    uris: vec![TrackUri::from(tracks[3].clone())],
                })
                .await
            else {
                panic!("expected QueueSummary from QueueAppend");
            };
            assert!(s_app.dirty && s_app.manual_len == 2 && s_app.revision > s_ins.revision);

            // Manual layer is [t4, t3]; move t3 before t4 -> [t3, t4].
            let ResponseData::QueueSummary(s_move) = session
                .req(Command::QueueMove {
                    from: ext + 1,
                    to: ext,
                })
                .await
            else {
                panic!("expected QueueSummary from QueueMove");
            };
            assert!(
                s_move.dirty
                    && s_move.manual_len == 2
                    && s_move.can_undo
                    && s_move.revision > s_app.revision
            );
            let ResponseData::QueueSlice(moved_slice) = session
                .req(Command::GetQueueSlice {
                    offset: ext,
                    limit: 2,
                })
                .await
            else {
                panic!("expected QueueSlice after QueueMove");
            };
            assert_eq!(moved_slice.entries.len(), 2);
            assert_eq!(
                moved_slice.entries[0].track.uri.as_str(),
                tracks[3].as_str()
            );
            assert_eq!(
                moved_slice.entries[1].track.uri.as_str(),
                tracks[4].as_str()
            );

            // Reverse manual + context -> manual becomes [t4, t3].
            let ResponseData::QueueSummary(s_rev) = session
                .req(Command::QueueTransform {
                    ops: vec![BuilderOp::Reverse],
                })
                .await
            else {
                panic!("expected QueueSummary from QueueTransform");
            };
            assert!(
                s_rev.dirty
                    && s_rev.manual_len == 2
                    && s_rev.can_undo
                    && s_rev.revision > s_move.revision
            );

            // Remove second manual item (t3), then undo/redo/undo back to [t4, t3].
            let resp = session
                .req(Command::QueueRemove {
                    indices: vec![ext + 1],
                })
                .await;
            assert!(matches!(resp, ResponseData::QueueSummary(s) if s.manual_len == 1));

            let resp = session.req(Command::QueueUndo).await;
            assert!(
                matches!(resp, ResponseData::QueueSummary(s) if s.manual_len == 2 && s.can_redo)
            );

            let resp = session.req(Command::QueueRedo).await;
            assert!(matches!(resp, ResponseData::QueueSummary(s) if s.manual_len == 1));

            let resp = session.req(Command::QueueUndo).await;
            assert!(matches!(resp, ResponseData::QueueSummary(s) if s.manual_len == 2));

            let ResponseData::QueueSlice(slice) = session
                .req(Command::GetQueueSlice {
                    offset: ext,
                    limit: 2,
                })
                .await
            else {
                panic!("expected QueueSlice");
            };
            assert_eq!(slice.entries.len(), 2);
            assert_eq!(slice.entries[0].track.uri.as_str(), tracks[4].as_str());
            assert_eq!(slice.entries[1].track.uri.as_str(), tracks[3].as_str());

            // Zero HTTP requests must have been sent during all 8 local queue mutations.
            let http_after_edits = session.http_requests_total().await;
            assert_eq!(
                http_after_edits, http_before,
                "local queue mutations must make 0 Spotify HTTP requests (before={http_before}, after={http_after_edits})"
            );

            // Skipping next flushes the dirty local queue in a single PUT /me/player/play call.
            session.req_ack(Command::Next).await;

            let http_after_flush = session.http_requests_total().await;
            assert_eq!(
                http_after_flush,
                http_before + 1,
                "flushing dirty queue on Next must perform exactly 1 HTTP call"
            );

            let local_id = session.local_device_id.as_str().to_owned();
            let t3_isrc = session.truth.get_track_isrc(&tracks[3]).await;
            let t4_isrc = session.truth.get_track_isrc(&tracks[4]).await;
            session
                .truth
                .wait_playback(Duration::from_secs(12), "flushed track t4 active", |pb| {
                    pb.device_id.as_deref() == Some(local_id.as_str())
                        && pb.matches_track_or_isrc(&tracks[4], t4_isrc.as_deref())
                })
                .await;

            // Spotify's GET /me/player/queue lags ~2-3s behind PUT /me/player/play.
            session
                .truth
                .wait_queue(Duration::from_secs(12), "flushed queue next=t3", |q| {
                    q.matches_current(&tracks[4], t4_isrc.as_deref())
                        && q.matches_upcoming_at(0, &tracks[3], t3_isrc.as_deref())
                })
                .await;

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn loop_manual_repeats_manual_layer_without_context() {
    with_test_timeout(
        "loop_manual_repeats_manual_layer_without_context",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-queue-loop-manual").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(4)
                .await
                .unwrap_live("sample_distinct_playable_tracks");
            session.start_muted_playback(&tracks[..2]).await;
            session.normalize_linear_playback().await;
            let _ = session.req_result(Command::QueueClearExternal).await;

            let resp = session
                .req(Command::QueueInsertNext {
                    uris: vec![
                        TrackUri::from(tracks[2].clone()),
                        TrackUri::from(tracks[3].clone()),
                    ],
                })
                .await;
            assert!(matches!(resp, ResponseData::QueueSummary(s) if s.manual_len == 2));

            let resp = session
                .req(Command::QueueSetLoopManual { enabled: true })
                .await;
            assert!(matches!(resp, ResponseData::QueueSummary(s) if s.loop_manual_only));

            // Flush onto Soloist via Next; active track becomes t2 and upcoming cycles [t3, t2, ...].
            let t1_isrc = session.truth.get_track_isrc(&tracks[1]).await;
            let t2_isrc = session.truth.get_track_isrc(&tracks[2]).await;
            let t3_isrc = session.truth.get_track_isrc(&tracks[3]).await;
            session.req_ack(Command::Next).await;

            let snap_after_next = session.snapshot().await;
            assert_eq!(snap_after_next.queue.manual_len, 2);
            assert_eq!(snap_after_next.queue.manual_cursor, Some(0));
            assert!(snap_after_next.queue.loop_manual_only);

            let local_id = session.local_device_id.as_str().to_owned();
            session
                .truth
                .wait_playback(Duration::from_secs(12), "manual loop playing t2", |pb| {
                    pb.device_id.as_deref() == Some(local_id.as_str())
                        && pb.matches_track_or_isrc(&tracks[2], t2_isrc.as_deref())
                })
                .await;

            let queue_truth = session
                .truth
                .wait_queue(
                    Duration::from_secs(12),
                    "manual loop repeats [t3, t2] without context track t1",
                    |q| {
                        q.matches_current(&tracks[2], t2_isrc.as_deref())
                            && q.upcoming_uris.len() >= 3
                            && q.matches_upcoming_at(0, &tracks[3], t3_isrc.as_deref())
                            && q.matches_upcoming_at(1, &tracks[2], t2_isrc.as_deref())
                            && q.matches_upcoming_at(2, &tracks[3], t3_isrc.as_deref())
                    },
                )
                .await;
            assert!(
                !queue_truth.contains_upcoming(&tracks[1], t1_isrc.as_deref()),
                "context track {} leaked into loop_manual_only queue: {:?}",
                tracks[1],
                queue_truth.upcoming_uris
            );

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn clear_external_drains_spotify_queue_and_restores_track() {
    with_test_timeout(
        "clear_external_drains_spotify_queue_and_restores_track",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-queue-clear-ext").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(3)
                .await
                .unwrap_live("sample_distinct_playable_tracks");
            session.start_muted_playback(&tracks[..2]).await;
            session.normalize_linear_playback().await;
            let _ = session.req_result(Command::QueueClearExternal).await;

            session
                .req_ack(Command::Seek {
                    position_ms: 20_000,
                })
                .await;
            session
                .wait_synced_playback(
                    Duration::from_secs(10),
                    "seeked past 18s",
                    |s| s.playback.position.is_some_and(|p| p.position_ms >= 18_000),
                    |pb| pb.progress_ms >= 18_000,
                )
                .await;

            // Pause and set lossless 20% volume so we verify exact volume restoration silently.
            session.req_ack(Command::Pause).await;
            session
                .wait_synced_playback(
                    Duration::from_secs(10),
                    "paused",
                    |s| s.playback.status == PlaybackStatus::Paused,
                    |pb| !pb.is_playing,
                )
                .await;

            session.req_ack(Command::SetVolume { pct: 20 }).await;
            session
                .wait_synced_playback(
                    Duration::from_secs(10),
                    "volume 20% before drain",
                    |s| s.playback.volume_pct == 20,
                    |pb| pb.volume_pct == Some(20),
                )
                .await;

            // Seed a real external Spotify `source: "queue"` entry bypassing smoothied.
            let local_id = session.local_device_id.as_str().to_owned();
            let t0_isrc = session.truth.get_track_isrc(&tracks[0]).await;
            let t2_isrc = session.truth.get_track_isrc(&tracks[2]).await;
            session
                .truth
                .add_to_queue_direct(&local_id, &tracks[2])
                .await
                .unwrap_live("POST /me/player/queue");

            session
                .truth
                .wait_queue(
                    Duration::from_secs(12),
                    "external track t2 visible in Spotify queue",
                    |q| q.contains_upcoming(&tracks[2], t2_isrc.as_deref()),
                )
                .await;

            // Ensure Soloist's local Connect queue mirror has received the external entry before
            // invoking QueueClearExternal so `fetch_queue(0)` never observes a stale 0 count.
            session
                .wait_snapshot(
                    Duration::from_secs(8),
                    "daemon saw external queue entry",
                    |s| s.queue.external_len > 0,
                )
                .await;

            // Drain buffered events so post-command assertions only inspect events emitted by
            // QueueClearExternal and its immediate backend flush.
            while matches!(
                tokio::time::timeout(Duration::from_millis(1), session.events.next()).await,
                Ok(Some(_))
            ) {}

            let ResponseData::QueueSummary(summary) =
                session.req(Command::QueueClearExternal).await
            else {
                panic!("expected QueueSummary");
            };
            assert_eq!(summary.external_len, 0);

            // Inspect PlaybackChanged events flushed right after the drain to ensure neither the
            // temporary mute (volume_pct == 0) nor the drained external track leaked to clients.
            let flush_deadline = tokio::time::Instant::now() + Duration::from_millis(250);
            while let Ok(Some((_, ev))) =
                tokio::time::timeout_at(flush_deadline, session.events.next()).await
            {
                if let Event::PlaybackChanged(pb) = ev {
                    assert_ne!(
                        pb.volume_pct, 0,
                        "QueueClearExternal leaked muted volume_pct=0 in PlaybackChanged"
                    );
                    if let Some(item) = pb.item.as_ref() {
                        let leaked_drained_track = item.uri.as_str() == tracks[2].as_str()
                            || item
                                .linked_from_uri
                                .as_ref()
                                .is_some_and(|u| u.as_str() == tracks[2].as_str())
                            || t2_isrc.as_deref().is_some_and(|exp| {
                                item.isrc
                                    .as_deref()
                                    .is_some_and(|got| got.eq_ignore_ascii_case(exp))
                            });
                        assert!(
                            !leaked_drained_track,
                            "QueueClearExternal leaked drained external track {:?} (isrc={:?}) in PlaybackChanged",
                            item.uri, item.isrc
                        );
                    }
                }
            }

            // Independent Spotify ground truth must confirm original track, position, paused state,
            // and 20% volume are all restored while the external queue entry is gone.
            session
                .wait_synced_playback(
                    Duration::from_secs(12),
                    "restored track t0, paused, volume 20%",
                    |s| {
                        s.playback.status == PlaybackStatus::Paused
                            && s.playback.volume_pct == 20
                            && s.playback.position.is_some_and(|p| p.position_ms >= 15_000)
                    },
                    |pb| {
                        pb.device_id.as_deref() == Some(local_id.as_str())
                            && pb.matches_track_or_isrc(&tracks[0], t0_isrc.as_deref())
                            && !pb.is_playing
                            && pb.volume_pct == Some(20)
                            && pb.progress_ms >= 15_000
                    },
                )
                .await;

            session
                .truth
                .wait_queue(
                    Duration::from_secs(12),
                    "external track t2 drained from Spotify queue",
                    |q| !q.contains_upcoming(&tracks[2], t2_isrc.as_deref()),
                )
                .await;

            let _ = session.req_result(Command::SetVolume { pct: 0 }).await;
            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn save_queue_as_playlist_creates_real_playlist() {
    with_test_timeout(
        "save_queue_as_playlist_creates_real_playlist",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-queue-save-pl").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(3)
                .await
                .unwrap_live("sample_distinct_playable_tracks");
            session.start_muted_playback(&tracks[..2]).await;
            session.normalize_linear_playback().await;
            let _ = session.req_result(Command::QueueClearExternal).await;

            let resp = session
                .req(Command::QueueInsertNext {
                    uris: vec![TrackUri::from(tracks[2].clone())],
                })
                .await;
            assert!(
                matches!(resp, ResponseData::QueueSummary(s) if s.dirty && s.manual_len == 1 && s.can_undo)
            );

            // Capture expected_uris before enabling loop_manual_only so saving is checked against
            // a single pass of [current, manual, context] rather than an unrolled manual loop.
            let snap = session.snapshot().await;
            let ResponseData::QueueSlice(slice) = session
                .req(Command::GetQueueSlice {
                    offset: 0,
                    limit: 100,
                })
                .await
            else {
                panic!("expected QueueSlice");
            };
            let mut expected_uris = Vec::new();
            if let Some(cur) = snap.queue.current {
                expected_uris.push(cur.uri.as_str().to_owned());
            }
            for entry in slice.entries {
                if entry.layer != QueueLayer::ExternalQueue {
                    expected_uris.push(entry.track.uri.as_str().to_owned());
                }
            }
            assert!(
                expected_uris.len() >= 3
                    && uri_matches_or_isrc(&session.truth, &expected_uris[0], &tracks[0]).await
                    && expected_uris[1] == tracks[2]
                    && uri_matches_or_isrc(&session.truth, &expected_uris[2], &tracks[1]).await,
                "expected materialized queue prefix [t0, t2, t1], got {expected_uris:?}"
            );

            // Enable loop_manual_only before saving to ensure QueueSaveAsPlaylist does not unroll
            // the manual loop into repeated copies.
            let resp = session
                .req(Command::QueueSetLoopManual { enabled: true })
                .await;
            assert!(matches!(resp, ResponseData::QueueSummary(s) if s.loop_manual_only));

            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let name = format!("Smoothie E2E Queue {ts}");
            let ResponseData::PlaylistCreated(created) = session
                .req(Command::QueueSaveAsPlaylist {
                    name: name.clone(),
                    public: false,
                })
                .await
            else {
                panic!("expected PlaylistCreated");
            };
            let guard =
                TempPlaylistGuard::from_existing(session.truth.clone(), created.id.as_str());
            assert_eq!(created.name, name);
            assert_eq!(
                created.track_count as usize,
                expected_uris.len(),
                "QueueSaveAsPlaylist must save expected_uris once without unrolling loop_manual_only"
            );

            // Verify created playlist contents directly against Spotify Web API with progressive
            // backoff to handle write-readback eventual consistency (allowing regional relink back
            // to the original `market=from_token` URIs for tracks[0]/tracks[1]).
            session
                .truth
                .wait_playlist_items(
                    guard.id(),
                    Duration::from_secs(10),
                    "QueueSaveAsPlaylist items readback",
                    |uris| {
                        uris.len() == expected_uris.len()
                            && uris.iter().enumerate().all(|(i, u)| {
                                u == &expected_uris[i]
                                    || (i == 0 && u == &tracks[0])
                                    || (i == 2 && u == &tracks[1])
                            })
                    },
                )
                .await;

            guard.cleanup().await;
            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

/// Returns true when `actual` equals `expected` (0 HTTP calls) or resolves to the same ISO 3901
/// ISRC after Soloist regional relinking.
async fn uri_matches_or_isrc(truth: &SpotifyGroundTruth, actual: &str, expected: &str) -> bool {
    if actual == expected {
        return true;
    }
    let Some(exp_isrc) = truth.get_track_isrc(expected).await else {
        return false;
    };
    truth
        .get_track_isrc(actual)
        .await
        .is_some_and(|got_isrc| got_isrc.eq_ignore_ascii_case(&exp_isrc))
}
