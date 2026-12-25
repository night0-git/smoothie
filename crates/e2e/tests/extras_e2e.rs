//! End-to-end tests for all 6 `daemon::extras` services (`profile`, `art`, `lyrics`, `browse`,
//! `catalog`, `history`) and actor-loop isolation under slow external I/O against real `smoothied`.

use std::time::{Duration, Instant};

use smoothie_e2e::harness::{DaemonProcess, DaemonSpawnConfig, TestEnv, wait_for_event};
use smoothie_e2e::mock_external::MockExternalServers;
use smoothie_e2e::mock_spotify::MockSpotifyServer;
use smoothie_protocol::{
    AlbumId, ArtistId, ClientError, Command, Event, IpcError, PlaylistId, ResponseData,
    TopTimeRange, TrackUri,
};

#[tokio::test]
async fn all_six_extras_services_round_trip_coalesce_and_cache_over_real_ipc() {
    let spotify = MockSpotifyServer::start().await;
    let external = MockExternalServers::start().await;
    let env = TestEnv::new("extras-all");
    env.seed_oauth_token(false);

    let mut daemon = DaemonProcess::spawn(
        &env,
        DaemonSpawnConfig {
            spotify_api_base: Some(spotify.api_base()),
            token_url: Some(spotify.token_url()),
            lyrics_api_base: Some(external.lyrics_base_url()),
            enable_soloist: false,
            auto_sync_on_start: false,
            ..Default::default()
        },
    )
    .await;

    let client = env.connect_client("e2e-extras").await;
    let (handle, mut events) = client.split();

    // 1. Profile: cold fetch (1 HTTP + event), cached hit (0 HTTP), force_refresh (1 HTTP).
    let (_seq, prof1) = handle
        .request(Command::GetUserProfile {
            force_refresh: false,
        })
        .await
        .unwrap();
    match prof1 {
        ResponseData::UserProfile(Some(p)) => assert_eq!(p.id, "synthetic_user_1"),
        other => panic!("unexpected profile: {other:?}"),
    }
    wait_for_event(&mut events, Duration::from_secs(3), |ev| match ev {
        Event::UserProfileUpdated(p) if p.id == "synthetic_user_1" => Some(()),
        _ => None,
    })
    .await;
    let me_calls_1 = spotify
        .requests()
        .into_iter()
        .filter(|r| r.method == "GET" && r.path == "/v1/me")
        .count();
    assert_eq!(me_calls_1, 1);

    let _ = handle
        .request(Command::GetUserProfile {
            force_refresh: false,
        })
        .await
        .unwrap();
    let me_calls_2 = spotify
        .requests()
        .into_iter()
        .filter(|r| r.method == "GET" && r.path == "/v1/me")
        .count();
    assert_eq!(
        me_calls_2, 1,
        "cached GetUserProfile must make 0 HTTP calls"
    );

    let _ = handle
        .request(Command::GetUserProfile {
            force_refresh: true,
        })
        .await
        .unwrap();
    let me_calls_3 = spotify
        .requests()
        .into_iter()
        .filter(|r| r.method == "GET" && r.path == "/v1/me")
        .count();
    assert_eq!(me_calls_3, 2, "force_refresh must issue 1 fresh GET /me");

    // 2. Art cache: concurrent identical requests coalesce into 1 CDN hit; repeat hits disk (0 HTTP).
    external.set_cdn_delay(Some(Duration::from_millis(60)));
    let art_url = external.art_url("coalesce_cover");
    let (a1, a2, a3) = tokio::join!(
        handle.request(Command::GetCoverArt {
            url: art_url.clone(),
        }),
        handle.request(Command::GetCoverArt {
            url: art_url.clone(),
        }),
        handle.request(Command::GetCoverArt {
            url: art_url.clone(),
        }),
    );
    let path1 = match a1.unwrap().1 {
        ResponseData::CoverArtPath { path, .. } => path,
        other => panic!("unexpected art #1: {other:?}"),
    };
    let path2 = match a2.unwrap().1 {
        ResponseData::CoverArtPath { path, .. } => path,
        other => panic!("unexpected art #2: {other:?}"),
    };
    let path3 = match a3.unwrap().1 {
        ResponseData::CoverArtPath { path, .. } => path,
        other => panic!("unexpected art #3: {other:?}"),
    };
    assert_eq!(path1, path2);
    assert_eq!(path2, path3);
    assert!(path1.is_file());
    assert_eq!(
        external.cdn_hits(),
        1,
        "concurrent identical GetCoverArt calls must coalesce into 1 CDN fetch"
    );
    external.set_cdn_delay(None);

    let _ = handle
        .request(Command::GetCoverArt { url: art_url })
        .await
        .unwrap();
    assert_eq!(external.cdn_hits(), 1, "cached cover art must hit disk");

    // 3. Lyrics: concurrent requests coalesce, positive and 404 negative results cache in lyrics.db.
    external.set_lrclib_delay(Some(Duration::from_millis(60)));
    let lyr_cmd = Command::GetLyrics {
        track_uri: TrackUri::from("spotify:track:trk_001"),
        title: "Synthetic Track trk_001".to_owned(),
        artist: "Synthetic Artist".to_owned(),
        album: Some("Synthetic Album".to_owned()),
        duration_ms: Some(180_000),
        force_refresh: false,
    };
    let (l1, l2) = tokio::join!(
        handle.request(lyr_cmd.clone()),
        handle.request(lyr_cmd.clone())
    );
    match l1.unwrap().1 {
        ResponseData::Lyrics(Some(l)) => {
            assert_eq!(l.synced.len(), 2);
            assert_eq!(l.synced[0].start_ms, 1_000);
        }
        other => panic!("unexpected lyrics #1: {other:?}"),
    }
    assert!(matches!(l2.unwrap().1, ResponseData::Lyrics(Some(_))));
    assert_eq!(external.lrclib_hits(), 1);
    external.set_lrclib_delay(None);

    let _ = handle.request(lyr_cmd).await.unwrap();
    assert_eq!(
        external.lrclib_hits(),
        1,
        "cached lyrics must hit lyrics.db"
    );

    let missing_lyr = Command::GetLyrics {
        track_uri: TrackUri::from("spotify:track:trk_missing"),
        title: "Missing".to_owned(),
        artist: "Synthetic Artist".to_owned(),
        album: None,
        duration_ms: None,
        force_refresh: false,
    };
    assert!(matches!(
        handle.request(missing_lyr.clone()).await.unwrap().1,
        ResponseData::Lyrics(None)
    ));
    assert_eq!(external.lrclib_hits(), 2);
    assert!(matches!(
        handle.request(missing_lyr).await.unwrap().1,
        ResponseData::Lyrics(None)
    ));
    assert_eq!(
        external.lrclib_hits(),
        2,
        "404 lyrics miss must be negatively cached"
    );

    // 4. Browse Home: aggregates 5 shelves, caches within TTL (0 HTTP), tolerates partial 403.
    let (_seq, home1) = handle
        .request(Command::GetBrowseHome {
            force_refresh: false,
        })
        .await
        .unwrap();
    match home1 {
        ResponseData::BrowseHome(h) => assert_eq!(h.shelves.len(), 5),
        other => panic!("unexpected BrowseHome: {other:?}"),
    }
    let http_after_home1 = spotify.requests().len();
    let _ = handle
        .request(Command::GetBrowseHome {
            force_refresh: false,
        })
        .await
        .unwrap();
    assert_eq!(
        spotify.requests().len(),
        http_after_home1,
        "cached GetBrowseHome must issue 0 HTTP calls"
    );

    spotify.state().lock().unwrap().fail_top_with_403 = true;
    let (_seq, home2) = handle
        .request(Command::GetBrowseHome {
            force_refresh: true,
        })
        .await
        .unwrap();
    match home2 {
        ResponseData::BrowseHome(h) => {
            let ids: Vec<&str> = h.shelves.iter().map(|s| s.id.as_str()).collect();
            assert_eq!(
                ids,
                vec!["recently_played", "saved_albums", "your_playlists"]
            );
        }
        other => panic!("unexpected degraded BrowseHome: {other:?}"),
    }
    spotify.state().lock().unwrap().fail_top_with_403 = false;

    // 5. Catalog views & online search (including Personal tier limit <= 10 clamp and 404 mapping).
    assert!(matches!(
        handle
            .request(Command::GetAlbum {
                album_id: AlbumId::from("alb_001"),
            })
            .await
            .unwrap()
            .1,
        ResponseData::AlbumDetail(d) if d.tracks.len() == 2
    ));
    assert!(matches!(
        handle
            .request(Command::GetArtist {
                artist_id: ArtistId::from("art_001"),
            })
            .await
            .unwrap()
            .1,
        ResponseData::ArtistDetail(d) if d.albums.len() == 1
    ));
    assert!(matches!(
        handle
            .request(Command::GetExternalPlaylist {
                playlist_id: PlaylistId::from("pl_alpha"),
            })
            .await
            .unwrap()
            .1,
        ResponseData::PlaylistDetail(d) if d.tracks.len() == 3
    ));
    assert!(matches!(
        handle
            .request(Command::GetTrack {
                track_id: "trk_001".to_owned(),
            })
            .await
            .unwrap()
            .1,
        ResponseData::Track(t) if t.uri.as_str() == "spotify:track:trk_001"
    ));
    let missing_track = handle
        .request(Command::GetTrack {
            track_id: "missing".to_owned(),
        })
        .await
        .expect_err("404 track must map to NotFound");
    assert!(matches!(
        missing_track,
        ClientError::Daemon(IpcError::NotFound { .. })
    ));
    assert!(matches!(
        handle
            .request(Command::SearchCatalog {
                query: "synthetic".to_owned(),
                limit: 50,
            })
            .await
            .unwrap()
            .1,
        ResponseData::CatalogSearch(s) if !s.tracks.is_empty() && !s.albums.is_empty()
    ));

    // 6. History, saved collections, library mutations, and playlist metadata edit.
    assert!(matches!(
        handle
            .request(Command::GetRecentlyPlayed { limit: 10 })
            .await
            .unwrap()
            .1,
        ResponseData::Tracks(ts) if ts.len() == 2
    ));
    assert!(matches!(
        handle
            .request(Command::GetTopTracks {
                time_range: TopTimeRange::ShortTerm,
                limit: 10,
            })
            .await
            .unwrap()
            .1,
        ResponseData::Tracks(ts) if ts.len() == 1
    ));
    assert!(matches!(
        handle
            .request(Command::GetTopArtists {
                time_range: TopTimeRange::LongTerm,
                limit: 10,
            })
            .await
            .unwrap()
            .1,
        ResponseData::Artists(arts) if arts.len() == 1
    ));
    assert!(matches!(
        handle
            .request(Command::GetSavedAlbums {
                limit: 10,
                offset: 0,
            })
            .await
            .unwrap()
            .1,
        ResponseData::Albums(albs) if albs.len() == 1
    ));
    assert!(matches!(
        handle
            .request(Command::GetFollowedArtists {
                limit: 10,
                after: None,
            })
            .await
            .unwrap()
            .1,
        ResponseData::FollowedArtists(page) if page.artists.len() == 1 && page.next_cursor.as_deref() == Some("art_001")
    ));

    let lib_uri = vec!["spotify:track:trk_009".to_owned()];
    handle
        .request(Command::SaveToLibrary {
            uris: lib_uri.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(
        handle
            .request(Command::CheckLibraryContains {
                uris: lib_uri.clone(),
            })
            .await
            .unwrap()
            .1,
        ResponseData::LibraryContains(flags) if flags == vec![true]
    ));
    handle
        .request(Command::RemoveFromLibrary {
            uris: lib_uri.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(
        handle
            .request(Command::CheckLibraryContains { uris: lib_uri })
            .await
            .unwrap()
            .1,
        ResponseData::LibraryContains(flags) if flags == vec![false]
    ));

    handle
        .request(Command::UpdatePlaylistDetails {
            playlist_id: PlaylistId::from("pl_alpha"),
            name: Some("Renamed Alpha".to_owned()),
            description: Some("Updated bio".to_owned()),
            public: Some(true),
        })
        .await
        .unwrap();
    assert_eq!(
        spotify
            .state()
            .lock()
            .unwrap()
            .playlists
            .get("pl_alpha")
            .unwrap()
            .name,
        "Renamed Alpha"
    );

    let _ = handle.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}

#[tokio::test]
async fn slow_extras_requests_never_stall_core_daemon_actor_loop() {
    let spotify = MockSpotifyServer::start().await;
    let external = MockExternalServers::start().await;
    external.set_cdn_delay(Some(Duration::from_millis(450)));
    external.set_lrclib_delay(Some(Duration::from_millis(450)));

    let env = TestEnv::new("extras-isolation");
    env.seed_oauth_token(false);

    let mut daemon = DaemonProcess::spawn(
        &env,
        DaemonSpawnConfig {
            spotify_api_base: Some(spotify.api_base()),
            token_url: Some(spotify.token_url()),
            lyrics_api_base: Some(external.lyrics_base_url()),
            enable_soloist: false,
            auto_sync_on_start: false,
            ..Default::default()
        },
    )
    .await;

    let client = env.connect_client("e2e-isolation").await;
    let (h_core, _events) = client.split();
    let h_art = h_core.clone();
    let h_lyr = h_core.clone();

    let art_url = external.art_url("slow_cover");
    let slow_art = tokio::spawn(async move {
        h_art
            .request(Command::GetCoverArt { url: art_url })
            .await
            .unwrap()
    });
    let slow_lyr = tokio::spawn(async move {
        h_lyr
            .request(Command::GetLyrics {
                track_uri: TrackUri::from("spotify:track:trk_slow"),
                title: "Slow Track".to_owned(),
                artist: "Synthetic Artist".to_owned(),
                album: None,
                duration_ms: None,
                force_refresh: false,
            })
            .await
            .unwrap()
    });

    // Give the two slow extras requests a moment to enter flight on detached tasks.
    tokio::time::sleep(Duration::from_millis(30)).await;

    let started = Instant::now();
    let _ = h_core.request(Command::GetSnapshot).await.unwrap();
    let _ = h_core
        .request(Command::SearchLibrary {
            query: "synthetic".to_owned(),
            limit: 10,
        })
        .await
        .unwrap();
    let _ = h_core
        .request(Command::QueueAppend {
            uris: vec![TrackUri::from("spotify:track:trk_001")],
        })
        .await
        .unwrap();
    let core_elapsed = started.elapsed();

    assert!(
        core_elapsed < Duration::from_millis(200),
        "core daemon commands must never wait on 450 ms extras requests (took {core_elapsed:?})"
    );

    // Ensure both slow extras requests also complete cleanly.
    let _ = slow_art.await.unwrap();
    let _ = slow_lyr.await.unwrap();

    let _ = h_core.request(Command::ShutdownDaemon).await;
    assert!(daemon.wait_exit(Duration::from_secs(5)).await.success());
}
