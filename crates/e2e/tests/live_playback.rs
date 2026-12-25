//! Live playback E2E tests against real `smoothied`, real Spotify Soloist, and real Spotify Web API.
//!
//! Run serially with:
//! `cargo test -p smoothie-e2e --test live_playback -- --ignored --test-threads=1`

use std::time::Duration;

use smoothie_e2e::live::LiveSession;
use smoothie_protocol::{Command, ContextUri, PlaybackStatus, RepeatMode, ResponseData};

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn play_tracks_pause_and_resume() {
    let mut session = LiveSession::start("live-play-pause").await;
    let tracks = session
        .truth
        .sample_playable_tracks(3)
        .await
        .expect("sample playable tracks");

    session.start_muted_playback(&tracks[..3]).await;

    // Verify Spotify ground truth and daemon snapshot agree on active track + playing status.
    let truth_playing = session
        .truth
        .wait_playback(Duration::from_secs(10), "playing first track", |pb| {
            pb.is_playing && pb.track_uri.as_deref() == Some(tracks[0].as_str())
        })
        .await;
    assert_eq!(
        truth_playing.device_id.as_deref(),
        Some(session.local_device_id.as_str())
    );

    // Pause via daemon and verify against independent Spotify Web API.
    let (_, ack) = session.handle.request(Command::Pause).await.unwrap();
    assert!(matches!(ack, ResponseData::Ack));
    session
        .truth
        .wait_playback(Duration::from_secs(10), "paused", |pb| !pb.is_playing)
        .await;

    // Resume via daemon and verify against independent Spotify Web API.
    let (_, ack) = session.handle.request(Command::Resume).await.unwrap();
    assert!(matches!(ack, ResponseData::Ack));
    session
        .truth
        .wait_playback(Duration::from_secs(10), "resumed", |pb| pb.is_playing)
        .await;

    let (_, snap_resp) = session.handle.request(Command::GetSnapshot).await.unwrap();
    let ResponseData::Snapshot(snap) = snap_resp else {
        panic!("expected Snapshot");
    };
    assert_eq!(snap.playback.status, PlaybackStatus::Playing);

    let logs = session.shutdown().await;
    logs.assert_no_errors();
    logs.assert_contains("daemon::ws");
    logs.assert_contains("daemon::http");
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn seek_updates_spotify_progress() {
    let mut session = LiveSession::start("live-seek").await;
    let tracks = session
        .truth
        .sample_playable_tracks(2)
        .await
        .expect("sample playable tracks");
    session.start_muted_playback(&tracks[..2]).await;

    let target_ms = 35_000u64;
    let (_, ack) = session
        .handle
        .request(Command::Seek {
            position_ms: target_ms,
        })
        .await
        .unwrap();
    assert!(matches!(ack, ResponseData::Ack));

    let truth = session
        .truth
        .wait_playback(Duration::from_secs(10), "seeked near 35s", |pb| {
            pb.progress_ms >= 30_000 && pb.progress_ms <= 50_000
        })
        .await;
    assert!(
        truth.progress_ms >= 30_000,
        "expected progress >= 30s, got {}",
        truth.progress_ms
    );

    let logs = session.shutdown().await;
    logs.assert_no_errors();
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn volume_updates_active_soloist() {
    let mut session = LiveSession::start("live-volume").await;
    let tracks = session
        .truth
        .sample_playable_tracks(2)
        .await
        .expect("sample playable tracks");
    session.start_muted_playback(&tracks[..2]).await;

    // Pause before raising volume above 0 so host speakers stay silent.
    let (_, ack) = session.handle.request(Command::Pause).await.unwrap();
    assert!(matches!(ack, ResponseData::Ack));
    session
        .truth
        .wait_playback(Duration::from_secs(10), "paused before volume test", |pb| {
            !pb.is_playing
        })
        .await;

    // Multiples of 20 map losslessly across Spotify Connect's 16-bit volume scale
    // (20 * 65535 / 100 = 13107 exactly), so both Soloist and Web API must match identically.
    let (_, ack) = session
        .handle
        .request(Command::SetVolume { pct: 20 })
        .await
        .unwrap();
    assert!(matches!(ack, ResponseData::Ack));

    session
        .truth
        .wait_playback(Duration::from_secs(10), "volume 20%", |pb| {
            pb.volume_pct == Some(20)
        })
        .await;

    let (_, snap_resp) = session.handle.request(Command::GetSnapshot).await.unwrap();
    let ResponseData::Snapshot(snap) = snap_resp else {
        panic!("expected Snapshot");
    };
    assert_eq!(snap.playback.volume_pct, 20);

    // Restore volume to 0 and verify exact round-trip back to 0.
    let (_, ack) = session
        .handle
        .request(Command::SetVolume { pct: 0 })
        .await
        .unwrap();
    assert!(matches!(ack, ResponseData::Ack));
    session
        .truth
        .wait_playback(Duration::from_secs(10), "volume 0%", |pb| {
            pb.volume_pct == Some(0)
        })
        .await;

    let logs = session.shutdown().await;
    logs.assert_no_errors();
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn shuffle_and_repeat_stay_in_sync_with_spotify() {
    let mut session = LiveSession::start("live-shuffle-repeat").await;
    session.ensure_local_active().await;
    let (playlist_uri, _) = session
        .truth
        .sample_playable_playlist(3)
        .await
        .expect("sample playable playlist");

    // Start a real playlist context (shuffle/repeat are fully valid on playlist contexts).
    let (_, ack) = session
        .handle
        .request(Command::PlayContext {
            context_uri: ContextUri::from(playlist_uri.clone()),
            offset: None,
            position_ms: 0,
            resume_saved: false,
            apply_saved_prefs: false,
        })
        .await
        .unwrap();
    assert!(matches!(ack, ResponseData::Ack));

    let local_id = session.local_device_id.as_str().to_owned();
    session
        .truth
        .wait_playback(
            Duration::from_secs(12),
            "playlist active on soloist",
            |pb| {
                pb.device_id.as_deref() == Some(local_id.as_str())
                    && pb.context_uri.as_deref() == Some(playlist_uri.as_str())
            },
        )
        .await;
    let _ = session.handle.request(Command::SetVolume { pct: 0 }).await;

    // 1. Toggle shuffle ON directly via Spotify Web API (bypassing smoothied) and verify
    //    smoothied reflects shuffle=true accurately from live Soloist pushes.
    session
        .truth
        .set_shuffle_direct(&local_id, true)
        .await
        .expect("direct shuffle=true");
    session
        .truth
        .wait_playback(Duration::from_secs(10), "truth shuffle=true", |pb| {
            pb.shuffle_state
        })
        .await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let (_, resp) = session.handle.request(Command::GetSnapshot).await.unwrap();
        if let ResponseData::Snapshot(snap) = resp
            && snap.playback.shuffle
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "smoothied failed to hydrate external shuffle=true; log tail:\n{}",
            session.logs().tail(20, 240)
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    // 2. Toggle shuffle OFF and repeat Context -> Track -> Off through smoothied and verify
    //    against independent Spotify Web API ground truth.
    let (_, ack) = session
        .handle
        .request(Command::SetShuffle { enabled: false })
        .await
        .unwrap();
    assert!(matches!(ack, ResponseData::Ack));
    session
        .truth
        .wait_playback(Duration::from_secs(10), "truth shuffle=false", |pb| {
            !pb.shuffle_state
        })
        .await;

    for mode in [RepeatMode::Context, RepeatMode::Track, RepeatMode::Off] {
        let (_, ack) = session
            .handle
            .request(Command::SetRepeat { mode })
            .await
            .unwrap();
        assert!(matches!(ack, ResponseData::Ack));
        session
            .truth
            .wait_playback(
                Duration::from_secs(10),
                &format!("truth repeat={mode:?}"),
                |pb| pb.repeat_state == mode,
            )
            .await;
    }

    let logs = session.shutdown().await;
    logs.assert_no_errors();
}
