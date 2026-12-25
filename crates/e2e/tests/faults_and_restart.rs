//! End-to-end fault injection, rate-limit policy, single-flight token refresh, Soloist failure
//! modes, and full cross-restart durability tests against real `smoothied` processes.

use std::collections::HashMap;
use std::time::Duration;

use smoothie_e2e::harness::{
    DaemonProcess, DaemonSpawnConfig, TestEnv, mock_soloist_bin, read_soloist_prefs, wait_for_event,
};
use smoothie_e2e::mock_external::MockExternalServers;
use smoothie_e2e::mock_spotify::MockSpotifyServer;
use smoothie_protocol::{
    AudioQuality, ClientError, Command, ContextPlaybackPrefs, ContextUri, Event, IpcError,
    LibrarySyncPhase, NoticeCode, PlaybackSettings, PlaylistId, RepeatMode, ResponseData, TrackUri,
};

#[tokio::test]
async fn rate_limit_429_fails_fast_on_interactive_and_waits_on_background() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("ratelimit");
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

    let client = env.connect_client("e2e-429").await;
    let (handle, mut events) = client.split();

    // 1. Interactive command must fail fast with IpcError::RateLimited on HTTP 429.
    {
        let st = spotify.state();
        let mut guard = st.lock().unwrap();
        guard.next_429_count = 1;
        guard.retry_after_secs = 1;
    }
    let err = handle
        .request(Command::ListDevices)
        .await
        .expect_err("interactive ListDevices must fail fast on 429");
    assert!(
        matches!(
            err,
            ClientError::Daemon(IpcError::RateLimited {
                retry_after_secs: 1..=2
            })
        ),
        "expected RateLimited, got {err:?}"
    );

    // 2. Background library sync waits for the Retry-After window and retries cleanly.
    let (_seq, _) = handle
        .request(Command::TriggerLibrarySync { force_full: true })
        .await
        .unwrap();
    wait_for_event(&mut events, Duration::from_secs(6), |ev| match ev {
        Event::LibrarySyncProgress(p) if p.phase == LibrarySyncPhase::Idle => Some(()),
        _ => None,
    })
    .await;

    let (_seq, pls) = handle.request(Command::ListPlaylists).await.unwrap();
    match pls {
        ResponseData::Playlists(list) => assert_eq!(list.len(), 2),
        other => panic!("unexpected playlists: {other:?}"),
    }

    let _ = handle.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn expired_oauth_token_triggers_single_flight_refresh_across_concurrent_clients() {
    let spotify = MockSpotifyServer::start().await;
    let env = TestEnv::new("token-refresh");
    env.seed_oauth_token(true);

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

    let client = env.connect_client("e2e-refresh").await;
    let (h1, _events) = client.split();
    let (h2, h3, h4) = (h1.clone(), h1.clone(), h1.clone());

    let (r1, r2, r3, r4) = tokio::join!(
        h1.request(Command::ListDevices),
        h2.request(Command::GetTrack {
            track_id: "trk_001".to_owned(),
        }),
        h3.request(Command::GetRecentlyPlayed { limit: 5 }),
        h4.request(Command::GetUserProfile {
            force_refresh: true,
        }),
    );

    assert!(r1.is_ok(), "r1 failed: {r1:?}");
    assert!(r2.is_ok(), "r2 failed: {r2:?}");
    assert!(r3.is_ok(), "r3 failed: {r3:?}");
    assert!(r4.is_ok(), "r4 failed: {r4:?}");
    assert_eq!(
        spotify.state().lock().unwrap().token_refresh_count,
        1,
        "concurrent expired-token requests must coalesce into exactly one OAuth refresh"
    );

    let _ = h1.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn soloist_expired_early_crash_and_ansi_device_id_are_handled_cleanly() {
    let spotify = MockSpotifyServer::start().await;

    // Subcase A: Soloist exits with code 10 -> daemon emits SoloistExpired notice and stays alive.
    {
        let env = TestEnv::new("soloist-expire");
        env.seed_oauth_token(false);
        let mut extra_env = HashMap::new();
        extra_env.insert("MOCK_SOLOIST_MODE".to_owned(), "expire".to_owned());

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

        let client = env.connect_client("e2e-expire").await;
        let (handle, mut events) = client.split();

        // Depending on race, Soloist may already have exited before connect or right after.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut saw_expired = daemon.stderr().contains("expired");
        if !saw_expired {
            let _ = tokio::time::timeout(Duration::from_secs(2), async {
                while let Some((_seq, ev)) = events.next().await {
                    if matches!(
                        ev,
                        Event::Notice {
                            code: NoticeCode::SoloistExpired,
                            ..
                        }
                    ) {
                        saw_expired = true;
                        break;
                    }
                    if tokio::time::Instant::now() >= deadline {
                        break;
                    }
                }
            })
            .await;
        }
        assert!(
            saw_expired || daemon.stderr().contains("expired"),
            "expected SoloistExpired notice or expiry log, stderr={}",
            daemon.stderr()
        );

        // Daemon must remain responsive for local commands.
        let (_seq, res) = handle
            .request(Command::QueueAppend {
                uris: vec![TrackUri::from("spotify:track:trk_001")],
            })
            .await
            .unwrap();
        assert!(matches!(res, ResponseData::QueueSummary(_)));

        let _ = handle.request(Command::ShutdownDaemon).await;
        assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
    }

    // Subcase B: Early crash emits the exact Soloist stderr error message.
    {
        let env = TestEnv::new("soloist-crash");
        env.seed_oauth_token(false);
        let mut extra_env = HashMap::new();
        extra_env.insert("MOCK_SOLOIST_MODE".to_owned(), "crash".to_owned());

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

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !daemon
            .stderr()
            .contains("fatal: mock soloist startup failure")
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            daemon
                .stderr()
                .contains("fatal: mock soloist startup failure"),
            "expected smoothied stderr to surface Soloist crash detail, got: {}",
            daemon.stderr()
        );

        let client = env.connect_client("e2e-crash").await;
        let (handle, _events) = client.split();
        let _ = handle.request(Command::ShutdownDaemon).await;
        assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
    }

    // Subcase C: ANSI-escaped stderr device_id is stripped cleanly.
    {
        let env = TestEnv::new("soloist-ansi");
        env.seed_oauth_token(false);
        let mut extra_env = HashMap::new();
        extra_env.insert("MOCK_SOLOIST_ANSI".to_owned(), "1".to_owned());
        extra_env.insert(
            "MOCK_SOLOIST_DEVICE_ID".to_owned(),
            "ansi-clean-dev-9".to_owned(),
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

        let client = env.connect_client("e2e-ansi").await;
        let (handle, mut events) = client.split();
        let (_seq, snap) = handle.request(Command::GetSnapshot).await.unwrap();
        let dev_id = match snap {
            ResponseData::Snapshot(s) if s.health.soloist_connected => s.health.soloist_device_id,
            _ => {
                wait_for_event(&mut events, Duration::from_secs(5), |ev| match ev {
                    Event::HealthChanged(h) if h.soloist_connected => {
                        Some(h.soloist_device_id.clone())
                    }
                    _ => None,
                })
                .await
            }
        };
        assert_eq!(
            dev_id.as_ref().map(|d| d.as_str()),
            Some("ansi-clean-dev-9"),
            "ANSI escape sequences must be stripped from Soloist device_id"
        );

        let _ = handle.request(Command::ShutdownDaemon).await;
        assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
    }
}

#[tokio::test]
async fn full_cross_restart_durability_restores_all_local_state_with_zero_http() {
    let spotify = MockSpotifyServer::start().await;
    let external = MockExternalServers::start().await;
    let env = TestEnv::new("durability");
    env.seed_oauth_token(false);

    let art_url = external.art_url("cover_restart");
    let base_cfg = DaemonSpawnConfig {
        spotify_api_base: Some(spotify.api_base()),
        token_url: Some(spotify.token_url()),
        lyrics_api_base: Some(external.lyrics_base_url()),
        enable_soloist: false,
        auto_sync_on_start: false,
        ..Default::default()
    };

    // --- Boot #1: populate every durable and cached subsystem ---
    let mut d1 = DaemonProcess::spawn(&env, base_cfg.clone()).await;
    {
        let client = env.connect_client("e2e-durability-1").await;
        let (handle, mut events) = client.split();

        let _ = handle
            .request(Command::TriggerLibrarySync { force_full: true })
            .await
            .unwrap();
        wait_for_event(&mut events, Duration::from_secs(5), |ev| match ev {
            Event::LibrarySyncProgress(p) if p.phase == LibrarySyncPhase::Idle => Some(()),
            _ => None,
        })
        .await;

        handle
            .request(Command::SetPlaylistLocked {
                playlist_id: PlaylistId::from("pl_alpha"),
                locked: true,
            })
            .await
            .unwrap();

        let custom_settings = PlaybackSettings {
            quality: AudioQuality::VeryHigh,
            normalize: false,
            audio_device: Some("alsa_output.synthetic".to_owned()),
            initial_volume: 55,
            cache_size_mb: 768,
        };
        handle
            .request(Command::SetPlaybackSettings {
                settings: custom_settings.clone(),
            })
            .await
            .unwrap();

        handle
            .request(Command::SetContextPrefs {
                context_uri: ContextUri::from("spotify:playlist:pl_alpha"),
                prefs: ContextPlaybackPrefs {
                    shuffle: true,
                    repeat: RepeatMode::Context,
                    last_track_uri: Some(TrackUri::from("spotify:track:trk_002")),
                    last_position_ms: 42_000,
                    has_saved_queue: false,
                },
            })
            .await
            .unwrap();

        handle
            .request(Command::QueueAppend {
                uris: vec![
                    TrackUri::from("spotify:track:trk_001"),
                    TrackUri::from("spotify:track:trk_002"),
                ],
            })
            .await
            .unwrap();

        let (_seq, prof) = handle
            .request(Command::GetUserProfile {
                force_refresh: false,
            })
            .await
            .unwrap();
        assert!(matches!(prof, ResponseData::UserProfile(Some(_))));

        let (_seq, art) = handle
            .request(Command::GetCoverArt {
                url: art_url.clone(),
            })
            .await
            .unwrap();
        assert!(matches!(art, ResponseData::CoverArtPath { .. }));

        let (_seq, lyr) = handle
            .request(Command::GetLyrics {
                track_uri: TrackUri::from("spotify:track:trk_001"),
                title: "Synthetic Track trk_001".to_owned(),
                artist: "Synthetic Artist".to_owned(),
                album: Some("Synthetic Album".to_owned()),
                duration_ms: Some(180_000),
                force_refresh: false,
            })
            .await
            .unwrap();
        assert!(matches!(lyr, ResponseData::Lyrics(Some(_))));

        let _ = handle.request(Command::ShutdownDaemon).await;
    }
    assert!(d1.wait_exit(Duration::from_secs(5)).await.success());

    // Record network counters before Boot #2; nothing below should trigger external HTTP.
    // Note: smoothied does a one-shot background `GET /me/player` initial reconcile on startup
    // when authenticated, so we assert zero calls to `/me`, `/me/playlists`, CDN, and LRCLIB.
    let me_before = spotify.count_requests("GET", "/v1/me");
    let playlists_before = spotify.count_requests("GET", "/v1/me/playlists");
    let cdn_before = external.cdn_hits();
    let lrclib_before = external.lrclib_hits();

    // --- Boot #2: verify all state restores from disk/SQLite ---
    let mut d2 = DaemonProcess::spawn(&env, base_cfg).await;
    {
        let client = env.connect_client("e2e-durability-2").await;
        let (handle, _events) = client.split();

        let snap = handle.initial_snapshot();
        assert_eq!(
            snap.user_profile.as_ref().map(|p| p.id.as_str()),
            Some("synthetic_user_1"),
            "UserProfile must hydrate from SQLite into Welcome snapshot"
        );

        let (_seq, prof) = handle
            .request(Command::GetUserProfile {
                force_refresh: false,
            })
            .await
            .unwrap();
        assert!(matches!(prof, ResponseData::UserProfile(Some(_))));

        let (_seq, settings) = handle.request(Command::GetPlaybackSettings).await.unwrap();
        match settings {
            ResponseData::PlaybackSettings(s) => {
                assert_eq!(s.quality, AudioQuality::VeryHigh);
                assert!(!s.normalize);
                assert_eq!(s.audio_device.as_deref(), Some("alsa_output.synthetic"));
                assert_eq!(s.initial_volume, 55);
                assert_eq!(s.cache_size_mb, 768);
            }
            other => panic!("unexpected settings: {other:?}"),
        }

        let (_seq, pls) = handle.request(Command::ListPlaylists).await.unwrap();
        match pls {
            ResponseData::Playlists(list) => {
                let alpha = list
                    .iter()
                    .find(|p| p.id.as_str() == "pl_alpha")
                    .expect("pl_alpha restored");
                assert!(alpha.locked, "playlist lock must persist across restarts");
            }
            other => panic!("unexpected playlists: {other:?}"),
        }

        let (_seq, prefs) = handle
            .request(Command::GetContextPrefs {
                context_uri: ContextUri::from("spotify:playlist:pl_alpha"),
            })
            .await
            .unwrap();
        match prefs {
            ResponseData::ContextPrefs(Some(p)) => {
                assert!(p.shuffle);
                assert_eq!(p.repeat, RepeatMode::Context);
                assert_eq!(p.last_position_ms, 42_000);
            }
            other => panic!("unexpected context prefs: {other:?}"),
        }

        let (_seq, slice) = handle
            .request(Command::GetQueueSlice {
                offset: 0,
                limit: 10,
            })
            .await
            .unwrap();
        match slice {
            ResponseData::QueueSlice(q) => {
                assert_eq!(
                    q.total_len, 2,
                    "queue checkpoint must restore across restarts"
                );
            }
            other => panic!("unexpected queue slice: {other:?}"),
        }

        let (_seq, search) = handle
            .request(Command::SearchLibrary {
                query: "Synthetic".to_owned(),
                limit: 10,
            })
            .await
            .unwrap();
        match search {
            ResponseData::Tracks(tracks) => {
                assert!(!tracks.is_empty(), "FTS5 index must survive restart");
            }
            other => panic!("unexpected search: {other:?}"),
        }

        let (_seq, art) = handle
            .request(Command::GetCoverArt { url: art_url })
            .await
            .unwrap();
        match art {
            ResponseData::CoverArtPath { path, .. } => assert!(path.is_file()),
            other => panic!("unexpected art: {other:?}"),
        }

        let (_seq, lyr) = handle
            .request(Command::GetLyrics {
                track_uri: TrackUri::from("spotify:track:trk_001"),
                title: "Synthetic Track trk_001".to_owned(),
                artist: "Synthetic Artist".to_owned(),
                album: Some("Synthetic Album".to_owned()),
                duration_ms: Some(180_000),
                force_refresh: false,
            })
            .await
            .unwrap();
        assert!(matches!(lyr, ResponseData::Lyrics(Some(_))));

        // Confirm zero extra network requests to cached endpoints across Boot #2.
        let me_exact_after = spotify
            .requests()
            .into_iter()
            .filter(|r| r.method == "GET" && r.path == "/v1/me")
            .count();
        assert_eq!(me_exact_after, 1, "GET /me must not re-fetch on Boot #2");
        assert_eq!(
            spotify.count_requests("GET", "/v1/me/playlists"),
            playlists_before,
            "GET /me/playlists must not run when auto_sync_on_start is false"
        );
        assert_eq!(
            external.cdn_hits(),
            cdn_before,
            "cover art must hit disk cache with 0 CDN calls"
        );
        assert_eq!(
            external.lrclib_hits(),
            lrclib_before,
            "lyrics must hit lyrics.db with 0 LRCLIB calls"
        );
        let _ = me_before;
        let _ = read_soloist_prefs(&env.data_dir);

        let _ = handle.request(Command::ShutdownDaemon).await;
    }
    assert!(d2.wait_exit(Duration::from_secs(5)).await.success());
}
