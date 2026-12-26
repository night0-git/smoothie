//! Live Spotify Connect sync, reconciliation, position anchor, and transfer E2E tests.
//!
//! Run serially with:
//! `cargo test -p smoothie-e2e --test live_sync -- --ignored --test-threads=1`

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use smoothie_e2e::live::{
    LIVE_SYNC_TEST_TIMEOUT, LIVE_TEST_TIMEOUT, LiveResultExt, LiveSession, with_test_timeout,
};
use smoothie_protocol::{
    Command, ContextUri, DeviceId, PlaybackStatus, ResponseData, SyncState, TrackUri,
};

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn list_devices_matches_spotify_connect() {
    with_test_timeout(
        "list_devices_matches_spotify_connect",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-sync-devices").await;

            let truth_devices = session
                .truth
                .get_devices()
                .await
                .unwrap_live("GET /me/player/devices");
            let ResponseData::Devices(daemon_devices) = session.req(Command::ListDevices).await
            else {
                panic!("expected Devices");
            };

            let local_id = session.local_device_id.as_str();
            assert!(
                truth_devices.iter().any(|d| d.id == local_id),
                "ground-truth devices missing local Soloist {local_id}"
            );
            let local_entry = daemon_devices
                .iter()
                .find(|d| d.id.as_str() == local_id)
                .expect("daemon ListDevices missing local Soloist");
            assert!(local_entry.is_local, "local Soloist must set is_local=true");
            assert!(
                daemon_devices
                    .iter()
                    .filter(|d| d.id.as_str() != local_id)
                    .all(|d| !d.is_local),
                "non-local Connect devices must set is_local=false"
            );

            // Every device returned by smoothied must correspond to a live Spotify Connect device.
            for dev in &daemon_devices {
                assert!(
                    truth_devices.iter().any(|t| t.id == dev.id.as_str()),
                    "daemon reported unknown device {} not in Spotify ground truth",
                    dev.id
                );
            }

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn reconcile_converges_external_spotify_changes() {
    with_test_timeout(
        "reconcile_converges_external_spotify_changes",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-sync-reconcile").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(3)
                .await
                .unwrap_live("sample_distinct_playable_tracks");
            session.start_muted_playback(&tracks[..2]).await;

            // Mutate playback directly via Spotify Web API bypassing smoothied.
            let local_id = session.local_device_id.as_str().to_owned();
            let t2_isrc = session.truth.get_track_isrc(&tracks[2]).await;
            session
                .truth
                .play_uris_direct(&local_id, &tracks[2..3])
                .await
                .unwrap_live("play_uris_direct");
            session
                .truth
                .wait_playback(Duration::from_secs(10), "external track active", |pb| {
                    pb.device_id.as_deref() == Some(local_id.as_str())
                        && pb.matches_track_or_isrc(&tracks[2], t2_isrc.as_deref())
                })
                .await;

            session.req_ack(Command::ReconcileNow).await;

            let snap = session.snapshot().await;
            assert_eq!(snap.sync_state, SyncState::LocalActive);
            let item = snap
                .playback
                .item
                .as_ref()
                .expect("reconciled snapshot must include active track");
            let daemon_matches = item.uri.as_str() == tracks[2].as_str()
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
                daemon_matches,
                "reconciled daemon track {:?} (isrc={:?}) did not match {} (isrc={:?})",
                item.uri, item.isrc, tracks[2], t2_isrc
            );

            let logs = session.shutdown().await;
            logs.assert_no_errors();
            logs.assert_contains("daemon::http");
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn position_anchor_tracks_live_playback() {
    with_test_timeout(
        "position_anchor_tracks_live_playback",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-sync-anchor").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(2)
                .await
                .unwrap_live("sample_distinct_playable_tracks");
            session.start_muted_playback(&tracks[..2]).await;

            session
                .req_ack(Command::Seek {
                    position_ms: 25_000,
                })
                .await;

            let truth_before = session
                .wait_synced_playback(
                    Duration::from_secs(10),
                    "seeked past 25s",
                    |s| {
                        s.playback.status == PlaybackStatus::Playing
                            && s.playback.position.is_some_and(|p| p.position_ms >= 24_000)
                    },
                    |pb| pb.is_playing && pb.progress_ms >= 24_000,
                )
                .await;

            session.req_ack(Command::ReconcileNow).await;

            let snap_playing = session.snapshot().await;
            let anchor = snap_playing
                .playback
                .position
                .expect("playing snapshot must include PositionAnchor");
            assert_eq!(anchor.speed, 1.0);
            assert!(anchor.position_ms >= 24_000);

            tokio::time::sleep(Duration::from_secs(2)).await;
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            let extrapolated_ms = anchor
                .position_ms
                .saturating_add(now_ms.saturating_sub(anchor.timestamp_ms).max(0) as u64);
            let truth_after = session
                .truth
                .get_playback()
                .await
                .unwrap_live("GET /me/player")
                .expect("playback active");
            assert!(
                truth_after.progress_ms > truth_before.progress_ms,
                "live Spotify progress did not advance: before={}, after={}",
                truth_before.progress_ms,
                truth_after.progress_ms
            );
            assert!(
                extrapolated_ms > anchor.position_ms,
                "PositionAnchor failed to extrapolate forward"
            );

            // Pausing must freeze PositionAnchor speed at 0.0.
            session.req_ack(Command::Pause).await;
            session
                .wait_synced_playback(
                    Duration::from_secs(10),
                    "paused",
                    |s| s.playback.status == PlaybackStatus::Paused,
                    |pb| !pb.is_playing,
                )
                .await;

            let snap_paused = session
                .wait_snapshot(Duration::from_secs(8), "daemon paused", |s| {
                    s.playback.status == PlaybackStatus::Paused
                })
                .await;
            let paused_anchor = snap_paused
                .playback
                .position
                .expect("paused snapshot must retain PositionAnchor");
            assert_eq!(paused_anchor.speed, 0.0);

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn session_snapshot_resumes_saved_track_and_position() {
    with_test_timeout(
        "session_snapshot_resumes_saved_track_and_position",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-sync-snapshot").await;
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(3)
                .await
                .unwrap_live("sample_distinct_playable_tracks");
            session.start_muted_playback(&tracks[..2]).await;

            session
                .req_ack(Command::Seek {
                    position_ms: 40_000,
                })
                .await;
            session
                .wait_synced_playback(
                    Duration::from_secs(10),
                    "seeked near 40s",
                    |s| s.playback.position.is_some_and(|p| p.position_ms >= 38_000),
                    |pb| pb.progress_ms >= 38_000,
                )
                .await;

            // Pause before taking the snapshot so the saved position stays deterministic.
            session.req_ack(Command::Pause).await;
            session
                .wait_synced_playback(
                    Duration::from_secs(10),
                    "paused before snapshot",
                    |s| s.playback.status == PlaybackStatus::Paused,
                    |pb| !pb.is_playing,
                )
                .await;
            session.req_ack(Command::ReconcileNow).await;

            // TransferTo targeting local device records a real session snapshot without requiring
            // a second physical Connect device.
            let local_id = session.local_device_id.clone();
            session
                .req_ack(Command::TransferTo {
                    device_id: local_id,
                    handoff_queue: false,
                })
                .await;

            let ResponseData::SessionSnapshots(snaps) =
                session.req(Command::ListSessionSnapshots).await
            else {
                panic!("expected SessionSnapshots");
            };
            let t0_isrc = session.truth.get_track_isrc(&tracks[0]).await;
            let saved = snaps
                .first()
                .expect("expected at least one saved session snapshot");
            let saved_matches = saved.track.uri.as_str() == tracks[0].as_str()
                || saved
                    .track
                    .linked_from_uri
                    .as_ref()
                    .is_some_and(|u| u.as_str() == tracks[0].as_str())
                || t0_isrc.as_deref().is_some_and(|exp| {
                    saved
                        .track
                        .isrc
                        .as_deref()
                        .is_some_and(|got| got.eq_ignore_ascii_case(exp))
                });
            assert!(
                saved_matches,
                "saved snapshot track {:?} (isrc={:?}) did not match {} (isrc={:?})",
                saved.track.uri, saved.track.isrc, tracks[0], t0_isrc
            );
            assert!(
                saved.position_ms >= 38_000,
                "expected saved snapshot position >= 38s, got {}",
                saved.position_ms
            );

            // Switch playback to a different track at 0ms so resuming genuinely restores prior state.
            let t2_isrc = session.truth.get_track_isrc(&tracks[2]).await;
            session
                .req_ack(Command::PlayTracks {
                    uris: vec![TrackUri::from(tracks[2].clone())],
                    offset: 0,
                    position_ms: 0,
                })
                .await;
            session
                .truth
                .wait_playback(Duration::from_secs(10), "switched to tracks[2]", |pb| {
                    pb.matches_track_or_isrc(&tracks[2], t2_isrc.as_deref())
                })
                .await;

            // Resume saved session snapshot and verify Spotify ground truth restores track + position.
            session
                .req_ack(Command::ResumeSessionSnapshot { id: saved.id })
                .await;

            session
                .truth
                .wait_playback(
                    Duration::from_secs(12),
                    "snapshot track and position restored",
                    |pb| {
                        pb.device_id.as_deref() == Some(session.local_device_id.as_str())
                            && pb.matches_track_or_isrc(&tracks[0], t0_isrc.as_deref())
                            && pb.progress_ms >= 38_000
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
async fn transfer_to_remote_and_claim_local() {
    with_test_timeout(
        "transfer_to_remote_and_claim_local",
        LIVE_SYNC_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-sync-transfer").await;
            let local_id = session.local_device_id.as_str().to_owned();

            let devices = session
                .truth
                .get_devices()
                .await
                .unwrap_live("GET /me/player/devices");
            let Some(remote) = devices
                .into_iter()
                .find(|d| d.id != local_id && !d.is_restricted)
            else {
                eprintln!(
                    "[e2e] skipping remote transfer assertions: no secondary Connect device online"
                );
                let logs = session.shutdown().await;
                logs.assert_no_errors();
                return;
            };

            let (playlist_uri, _) = session
                .truth
                .sample_playable_playlist(3)
                .await
                .unwrap_live("sample_playable_playlist");
            let tracks = session
                .truth
                .sample_distinct_playable_tracks(2)
                .await
                .unwrap_live("sample_distinct_playable_tracks");

            // 1. Standard playlist context: play locally (muted & paused), transfer to remote, then
            //    claim back via WS activate.
            session.ensure_local_active().await;
            session
                .req_ack(Command::PlayContext {
                    context_uri: ContextUri::from(playlist_uri.clone()),
                    offset: None,
                    position_ms: 0,
                    resume_saved: false,
                    apply_saved_prefs: false,
                })
                .await;
            session
                .wait_synced_playback(
                    Duration::from_secs(12),
                    "playlist active locally",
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
            session.req_ack(Command::Pause).await;
            session
                .wait_synced_playback(
                    Duration::from_secs(10),
                    "paused before transfer",
                    |s| s.playback.status == PlaybackStatus::Paused,
                    |pb| !pb.is_playing,
                )
                .await;

            session
                .req_ack(Command::TransferTo {
                    device_id: DeviceId::from(remote.id.clone()),
                    handoff_queue: false,
                })
                .await;

            session
                .wait_synced_playback(
                    Duration::from_secs(12),
                    "remote active after transfer",
                    |s| s.sync_state == SyncState::RemoteActive,
                    |pb| pb.device_id.as_deref() == Some(remote.id.as_str()),
                )
                .await;

            // While RemoteActive, reported volume must reflect the remote device rather than the
            // muted local Soloist backend.
            let remote_snap = session.snapshot().await;
            if let Some(dev_vol) = remote_snap
                .playback
                .active_device
                .as_ref()
                .and_then(|d| d.volume_pct)
            {
                assert_eq!(
                    remote_snap.playback.volume_pct, dev_vol,
                    "RemoteActive playback volume_pct must match active remote device volume"
                );
            }

            // Respect the daemon's 1.5s transfer cooldown if Spotify Connect confirmed
            // the outbound transfer faster than the cooldown window.
            let claim_deadline = tokio::time::Instant::now() + Duration::from_secs(4);
            loop {
                match session.req_result(Command::ClaimLocal).await {
                    Ok(ResponseData::Ack) => break,
                    Err(smoothie_protocol::ClientError::Daemon(
                        smoothie_protocol::IpcError::TransferInFlight,
                    )) if tokio::time::Instant::now() < claim_deadline => {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                    other => panic!("unexpected ClaimLocal response: {other:?}"),
                }
            }

            session
                .wait_synced_playback(
                    Duration::from_secs(12),
                    "local soloist reclaimed playlist",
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

            // 2. Null-context / synthetic webapi session on remote: start uris directly on remote,
            //    reconcile, and verify ClaimLocal reclaims via direct play_uris.
            let t0_isrc = session.truth.get_track_isrc(&tracks[0]).await;
            session
                .truth
                .play_uris_direct(&remote.id, &tracks[..2])
                .await
                .unwrap_live("play_uris_direct(remote)");
            session
                .truth
                .wait_playback(
                    Duration::from_secs(12),
                    "remote playing direct uris",
                    |pb| {
                        pb.device_id.as_deref() == Some(remote.id.as_str())
                            && pb.matches_track_or_isrc(&tracks[0], t0_isrc.as_deref())
                    },
                )
                .await;

            session.req_ack(Command::ReconcileNow).await;
            // Respect the daemon's 1.5s transfer cooldown if Spotify Connect confirmed
            // the outbound transfer faster than the cooldown window.
            let claim_deadline = tokio::time::Instant::now() + Duration::from_secs(4);
            loop {
                match session.req_result(Command::ClaimLocal).await {
                    Ok(ResponseData::Ack) => break,
                    Err(smoothie_protocol::ClientError::Daemon(
                        smoothie_protocol::IpcError::TransferInFlight,
                    )) if tokio::time::Instant::now() < claim_deadline => {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                    other => panic!("unexpected ClaimLocal response: {other:?}"),
                }
            }

            session
                .truth
                .wait_playback(
                    Duration::from_secs(12),
                    "local soloist reclaimed null-context session",
                    |pb| {
                        pb.device_id.as_deref() == Some(local_id.as_str())
                            && pb.matches_track_or_isrc(&tracks[0], t0_isrc.as_deref())
                    },
                )
                .await;
            let _ = session.req_result(Command::SetVolume { pct: 0 }).await;

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}
