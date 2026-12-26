//! Live playback E2E tests against real `smoothied`, real Spotify Soloist, and real Spotify Web API.
//!
//! Run serially with:
//! `cargo test -p smoothie-e2e --test live_playback -- --ignored --test-threads=1`

use std::fs;
use std::time::Duration;

use smoothie_e2e::live::{LIVE_TEST_TIMEOUT, LiveResultExt, LiveSession, with_test_timeout};
use smoothie_protocol::{
    AudioQuality, Command, ContextUri, Event, PlaybackSettings, PlaybackStatus, RepeatMode,
    ResponseData, SyncState,
};

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn play_tracks_pause_and_resume() {
    with_test_timeout("play_tracks_pause_and_resume", LIVE_TEST_TIMEOUT, async {
        let mut session = LiveSession::start("live-play-pause").await;
        let tracks = session
            .truth
            .sample_distinct_playable_tracks(3)
            .await
            .unwrap_live("sample_distinct_playable_tracks");

        session.start_muted_playback(&tracks[..3]).await;

        // Verify Spotify ground truth and daemon snapshot agree on active track + playing status.
        let t0_isrc = session.truth.get_track_isrc(&tracks[0]).await;
        let truth_playing = session
            .truth
            .wait_playback(Duration::from_secs(10), "playing first track", |pb| {
                pb.is_playing && pb.matches_track_or_isrc(&tracks[0], t0_isrc.as_deref())
            })
            .await;
        assert_eq!(
            truth_playing.device_id.as_deref(),
            Some(session.local_device_id.as_str())
        );

        // Pause via daemon and verify against independent Spotify Web API.
        session.req_ack(Command::Pause).await;
        session
            .wait_synced_playback(
                Duration::from_secs(10),
                "paused",
                |s| s.playback.status == PlaybackStatus::Paused,
                |pb| !pb.is_playing,
            )
            .await;

        // Resume via daemon and verify against independent Spotify Web API.
        session.req_ack(Command::Resume).await;
        session
            .wait_synced_playback(
                Duration::from_secs(10),
                "resumed",
                |s| s.playback.status == PlaybackStatus::Playing,
                |pb| pb.is_playing,
            )
            .await;

        // TogglePlay must pause while playing, then resume while paused.
        session.req_ack(Command::TogglePlay).await;
        session
            .wait_synced_playback(
                Duration::from_secs(10),
                "toggled to paused",
                |s| s.playback.status == PlaybackStatus::Paused,
                |pb| !pb.is_playing,
            )
            .await;

        session.req_ack(Command::TogglePlay).await;
        session
            .wait_synced_playback(
                Duration::from_secs(10),
                "toggled back to playing",
                |s| s.playback.status == PlaybackStatus::Playing,
                |pb| pb.is_playing,
            )
            .await;

        let snap = session.snapshot().await;
        assert_eq!(snap.playback.status, PlaybackStatus::Playing);

        let logs = session.shutdown().await;
        logs.assert_no_errors();
        logs.assert_contains("daemon::ws");
        logs.assert_contains("daemon::http");
        let ready_events = logs.lines_matching("backend event received event=Ready(");
        assert_eq!(
            ready_events.len(),
            1,
            "expected exactly 1 backend Ready event on startup, got {}: {ready_events:?}",
            ready_events.len()
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn next_and_prev_step_between_tracks() {
    with_test_timeout(
        "next_and_prev_step_between_tracks",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-next-prev").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(3)
                .await
                .unwrap_live("sample_distinct_playable_tracks");

            session.start_muted_playback(&tracks[..3]).await;
            // Clear any pre-existing external queue and normalize shuffle/repeat locally (0 HTTP)
            // so standalone runs deterministically step tracks[0] -> tracks[1] -> tracks[0].
            session.normalize_linear_playback().await;
            let _ = session.req_result(Command::QueueClearExternal).await;

            let local_id = session.local_device_id.as_str().to_owned();
            let t0_isrc = session.truth.get_track_isrc(&tracks[0]).await;
            let t1_isrc = session.truth.get_track_isrc(&tracks[1]).await;

            // Soloist WS frames omit `linked_from` and `isrc` on an empty local DB, so local gates
            // wait on relink-safe presence/URI transitions while SpotifyGroundTruth verifies the
            // exact track/ISRC identity.
            session
                .wait_synced_playback(
                    Duration::from_secs(10),
                    "playing tracks[0]",
                    |s| s.playback.item.is_some(),
                    |pb| {
                        pb.device_id.as_deref() == Some(local_id.as_str())
                            && pb.matches_track_or_isrc(&tracks[0], t0_isrc.as_deref())
                    },
                )
                .await;

            // Step forward to tracks[1] via Next.
            let t0_local_uri = session
                .snapshot()
                .await
                .playback
                .item
                .map(|t| t.uri)
                .expect("local snapshot must include active track for tracks[0]");
            session.req_ack(Command::Next).await;
            session
                .wait_synced_playback(
                    Duration::from_secs(12),
                    "skipped next to tracks[1]",
                    |s| {
                        s.playback
                            .item
                            .as_ref()
                            .is_some_and(|t| t.uri != t0_local_uri)
                    },
                    |pb| {
                        pb.device_id.as_deref() == Some(local_id.as_str())
                            && pb.matches_track_or_isrc(&tracks[1], t1_isrc.as_deref())
                    },
                )
                .await;

            let t1_local_uri = session
                .snapshot()
                .await
                .playback
                .item
                .map(|t| t.uri)
                .expect("local snapshot must include active track for tracks[1]");

            // Rewind tracks[1] to 0ms over local Soloist WS and wait for Soloist's PositionSync
            // confirmation (0 HTTP, bounded to 800ms) so Prev always executes well under Spotify's
            // ~3s restart-vs-previous threshold.
            while matches!(
                tokio::time::timeout(Duration::from_millis(1), session.events.next()).await,
                Ok(Some(_))
            ) {}
            session.req_ack(Command::Seek { position_ms: 0 }).await;
            let _ = tokio::time::timeout(Duration::from_millis(800), async {
                let mut near_zero_events = 0u8;
                while let Some((_, ev)) = session.events.next().await {
                    if let Event::PositionCorrected(anchor) = ev
                        && anchor.position_ms < 1_000
                    {
                        near_zero_events += 1;
                        // 1st event is SyncEngine::seek's optimistic anchor; 2nd is Soloist's WS
                        // PositionSync confirming the rewind completed.
                        if near_zero_events >= 2 {
                            break;
                        }
                    }
                }
            })
            .await;
            session.req_ack(Command::Prev).await;

            session
                .wait_synced_playback(
                    Duration::from_secs(12),
                    "stepped prev back to tracks[0]",
                    |s| {
                        s.playback
                            .item
                            .as_ref()
                            .is_some_and(|t| t.uri != t1_local_uri)
                    },
                    |pb| {
                        pb.device_id.as_deref() == Some(local_id.as_str())
                            && pb.matches_track_or_isrc(&tracks[0], t0_isrc.as_deref())
                    },
                )
                .await;

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn playback_settings_persist_and_apply_to_soloist() {
    with_test_timeout(
        "playback_settings_persist_and_apply_to_soloist",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-playback-settings").await;
            let http_before = session.http_requests_total().await;

            let initial = session.req(Command::GetPlaybackSettings).await;
            assert_eq!(
                initial,
                ResponseData::PlaybackSettings(PlaybackSettings::default())
            );

            // Exercise normalization/clamping (volume > 100, untrimmed audio_device) and Soloist
            // prefs file projection.
            let requested = PlaybackSettings {
                quality: AudioQuality::VeryHigh,
                normalize: false,
                audio_device: Some("  test-audio-sink  ".to_owned()),
                initial_volume: 120,
                cache_size_mb: 256,
            };
            let expected = PlaybackSettings {
                quality: AudioQuality::VeryHigh,
                normalize: false,
                audio_device: Some("test-audio-sink".to_owned()),
                initial_volume: 100,
                cache_size_mb: 256,
            };
            let updated = session
                .req(Command::SetPlaybackSettings {
                    settings: requested,
                })
                .await;
            assert_eq!(updated, ResponseData::PlaybackSettings(expected.clone()));

            let persisted = session.req(Command::GetPlaybackSettings).await;
            assert_eq!(persisted, ResponseData::PlaybackSettings(expected));

            let prefs_path = session
                .env
                .data_dir
                .join("soloist-data")
                .join("settings")
                .join("prefs");
            let prefs_text = fs::read_to_string(&prefs_path)
                .expect("SetPlaybackSettings must write Soloist settings/prefs");
            assert!(
                prefs_text.contains("audio.play_bitrate_enumeration=4"),
                "missing VeryHigh bitrate pref:\n{prefs_text}"
            );
            assert!(
                prefs_text.contains("audio.play_bitrate_non_metered_enumeration=4"),
                "missing VeryHigh non-metered bitrate pref:\n{prefs_text}"
            );
            assert!(
                prefs_text.contains("audio.normalize_v2=false"),
                "missing normalize=false pref:\n{prefs_text}"
            );

            // Clearing audio_device with whitespace and returning quality to Auto drops bitrate
            // overrides and restores normalize=true.
            let reset_req = PlaybackSettings {
                quality: AudioQuality::Auto,
                normalize: true,
                audio_device: Some("   ".to_owned()),
                initial_volume: 50,
                cache_size_mb: 512,
            };
            let reset_expected = PlaybackSettings::default();
            let reset_resp = session
                .req(Command::SetPlaybackSettings {
                    settings: reset_req,
                })
                .await;
            assert_eq!(
                reset_resp,
                ResponseData::PlaybackSettings(reset_expected.clone())
            );
            assert_eq!(
                session.req(Command::GetPlaybackSettings).await,
                ResponseData::PlaybackSettings(reset_expected)
            );

            let prefs_after = fs::read_to_string(&prefs_path).expect("read reset Soloist prefs");
            assert!(
                !prefs_after.contains("audio.play_bitrate_enumeration="),
                "Auto quality must remove explicit bitrate override:\n{prefs_after}"
            );
            assert!(
                prefs_after.contains("audio.normalize_v2=true"),
                "missing normalize=true pref after reset:\n{prefs_after}"
            );

            assert_eq!(
                session.http_requests_total().await,
                http_before,
                "GetPlaybackSettings / SetPlaybackSettings must execute locally with 0 HTTP calls"
            );

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn seek_updates_spotify_progress() {
    with_test_timeout("seek_updates_spotify_progress", LIVE_TEST_TIMEOUT, async {
        let mut session = LiveSession::start("live-seek").await;
        let tracks = session
            .truth
            .sample_distinct_playable_tracks(2)
            .await
            .unwrap_live("sample_distinct_playable_tracks");
        session.start_muted_playback(&tracks[..2]).await;

        let target_ms = 35_000u64;
        session
            .req_ack(Command::Seek {
                position_ms: target_ms,
            })
            .await;

        let truth = session
            .wait_synced_playback(
                Duration::from_secs(10),
                "seeked near 35s",
                |s| s.playback.position.is_some_and(|p| p.position_ms >= 30_000),
                |pb| pb.progress_ms >= 30_000 && pb.progress_ms <= 50_000,
            )
            .await;
        assert!(
            truth.progress_ms >= 30_000,
            "expected progress >= 30s, got {}",
            truth.progress_ms
        );

        let logs = session.shutdown().await;
        logs.assert_no_errors();
    })
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn volume_updates_active_soloist() {
    with_test_timeout("volume_updates_active_soloist", LIVE_TEST_TIMEOUT, async {
        let mut session = LiveSession::start("live-volume").await;
        let tracks = session
            .truth
            .sample_distinct_playable_tracks(2)
            .await
            .unwrap_live("sample_distinct_playable_tracks");
        session.start_muted_playback(&tracks[..2]).await;

        // Pause before raising volume above 0 so host speakers stay silent.
        session.req_ack(Command::Pause).await;
        session
            .wait_synced_playback(
                Duration::from_secs(10),
                "paused before volume test",
                |s| s.playback.status == PlaybackStatus::Paused,
                |pb| !pb.is_playing,
            )
            .await;

        // Multiples of 20 map losslessly across Spotify Connect's 16-bit volume scale
        // (20 * 65535 / 100 = 13107 exactly), so both Soloist and Web API must match identically.
        session.req_ack(Command::SetVolume { pct: 20 }).await;

        session
            .wait_synced_playback(
                Duration::from_secs(10),
                "volume 20%",
                |s| s.playback.volume_pct == 20,
                |pb| pb.volume_pct == Some(20),
            )
            .await;

        let snap = session.snapshot().await;
        assert_eq!(snap.playback.volume_pct, 20);

        // Restore volume to 0 and verify exact round-trip back to 0.
        session.req_ack(Command::SetVolume { pct: 0 }).await;
        session
            .wait_synced_playback(
                Duration::from_secs(10),
                "volume 0%",
                |s| s.playback.volume_pct == 0,
                |pb| pb.volume_pct == Some(0),
            )
            .await;

        let logs = session.shutdown().await;
        logs.assert_no_errors();
    })
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn shuffle_and_repeat_stay_in_sync_with_spotify() {
    with_test_timeout(
        "shuffle_and_repeat_stay_in_sync_with_spotify",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-shuffle-repeat").await;
            session.ensure_local_active().await;
            let (playlist_uri, _) = session
                .truth
                .sample_playable_playlist(3)
                .await
                .unwrap_live("sample_playable_playlist");

            // Start a real playlist context (shuffle/repeat are fully valid on playlist contexts).
            session
                .req_ack(Command::PlayContext {
                    context_uri: ContextUri::from(playlist_uri.clone()),
                    offset: None,
                    position_ms: 0,
                    resume_saved: false,
                    apply_saved_prefs: false,
                })
                .await;

            let local_id = session.local_device_id.as_str().to_owned();
            session
                .wait_synced_playback(
                    Duration::from_secs(12),
                    "playlist active on soloist",
                    |s| {
                        s.sync_state == SyncState::LocalActive
                            && s.playback.context_uri.as_ref().map(|c| c.as_str())
                                == Some(playlist_uri.as_str())
                    },
                    |pb| {
                        pb.device_id.as_deref() == Some(local_id.as_str())
                            && pb.context_uri.as_deref() == Some(playlist_uri.as_str())
                    },
                )
                .await;
            let _ = session.req_result(Command::SetVolume { pct: 0 }).await;

            // 1. Toggle shuffle ON directly via Spotify Web API (bypassing smoothied) and verify
            //    smoothied reflects shuffle=true accurately from live Soloist pushes.
            session
                .truth
                .set_shuffle_direct(&local_id, true)
                .await
                .unwrap_live("set_shuffle_direct(true)");
            session
                .truth
                .wait_playback(Duration::from_secs(10), "truth shuffle=true", |pb| {
                    pb.shuffle_state
                })
                .await;

            session
                .wait_snapshot(
                    Duration::from_secs(8),
                    "daemon hydrated external shuffle=true",
                    |snap| snap.playback.shuffle,
                )
                .await;

            // 2. Toggle shuffle OFF and repeat Context -> Track -> Off through smoothied and verify
            //    against independent Spotify Web API ground truth.
            session
                .req_ack(Command::SetShuffle { enabled: false })
                .await;
            session
                .wait_synced_playback(
                    Duration::from_secs(10),
                    "truth shuffle=false",
                    |s| !s.playback.shuffle,
                    |pb| !pb.shuffle_state,
                )
                .await;

            for mode in [RepeatMode::Context, RepeatMode::Track, RepeatMode::Off] {
                session.req_ack(Command::SetRepeat { mode }).await;
                session
                    .wait_synced_playback(
                        Duration::from_secs(10),
                        &format!("truth repeat={mode:?}"),
                        |s| s.playback.repeat == mode,
                        |pb| pb.repeat_state == mode,
                    )
                    .await;
            }

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}
