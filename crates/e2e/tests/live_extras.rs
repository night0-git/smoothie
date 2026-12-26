//! Live `daemon::extras` E2E tests covering profile, cover art CDN cache, LRCLIB lyrics cache,
//! Home / Browse aggregation, catalog detail + search, history/collections, library save/remove,
//! and playlist metadata edits against real Spotify Web API, `i.scdn.co`, and LRCLIB.
//!
//! Run serially with:
//! `cargo test -p smoothie-e2e --test live_extras -- --ignored --test-threads=1`

use std::fs;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use smoothie_e2e::live::{LIVE_TEST_TIMEOUT, LiveResultExt, LiveSession, with_test_timeout};
use smoothie_protocol::{
    AlbumId, ArtistId, Command, PlaylistId, ResponseData, TopTimeRange, TrackUri,
};

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn user_profile_caches_and_force_refreshes() {
    with_test_timeout(
        "user_profile_caches_and_force_refreshes",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-extras-profile").await;
            let (truth_id, truth_display_name) =
                session.truth.get_me().await.unwrap_live("GET /me");

            let http_before_force = session.http_requests_total().await;
            let ResponseData::UserProfile(Some(profile)) = session
                .req(Command::GetUserProfile {
                    force_refresh: true,
                })
                .await
            else {
                panic!("expected UserProfile(Some(_))");
            };
            assert_eq!(profile.id, truth_id);
            assert_eq!(profile.display_name, truth_display_name);
            assert!(
                session.http_requests_total().await > http_before_force,
                "force_refresh=true must trigger a live GET /me"
            );

            // Subsequent non-forced call must serve from memory cache with 0 HTTP calls.
            let http_before_cached = session.http_requests_total().await;
            let cached_resp = session
                .req(Command::GetUserProfile {
                    force_refresh: false,
                })
                .await;
            assert_eq!(cached_resp, ResponseData::UserProfile(Some(profile)));
            assert_eq!(
                session.http_requests_total().await,
                http_before_cached,
                "cached GetUserProfile must make 0 HTTP calls"
            );

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn cover_art_downloads_and_hits_disk_cache() {
    with_test_timeout(
        "cover_art_downloads_and_hits_disk_cache",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-extras-art").await;
            let sample = session
                .truth
                .sample_track_with_details()
                .await
                .unwrap_live("sample_track_with_details");
            let url = sample.cover_url.expect("sampled track must have cover_url");

            let ResponseData::CoverArtPath {
                url: ret_url,
                path: path1,
            } = session.req(Command::GetCoverArt { url: url.clone() }).await
            else {
                panic!("expected CoverArtPath");
            };
            assert_eq!(ret_url, url);
            assert!(
                path1.starts_with(&session.env.cache_dir),
                "cover art must live inside isolated cache_dir: {}",
                path1.display()
            );
            let bytes = fs::read(&path1).expect("read cached cover art file");
            let looks_like_image = bytes.starts_with(&[0xFF, 0xD8])
                || bytes.starts_with(&[0x89, 0x50, 0x4E, 0x47])
                || bytes.starts_with(b"RIFF");
            assert!(
                looks_like_image,
                "downloaded cover art does not start with JPEG/PNG/WebP magic bytes"
            );
            let mtime1 = fs::metadata(&path1)
                .expect("stat cached cover art")
                .modified()
                .ok();

            let ResponseData::CoverArtPath { path: path2, .. } =
                session.req(Command::GetCoverArt { url: url.clone() }).await
            else {
                panic!("expected CoverArtPath on cache hit");
            };
            assert_eq!(path2, path1);
            let mtime2 = fs::metadata(&path2)
                .expect("stat cached cover art second time")
                .modified()
                .ok();
            // ArtCacheService touches mtime on disk cache hits to maintain LRU recency.
            assert!(
                mtime2 >= mtime1,
                "LRU cache hit mtime should not move backwards (before={mtime1:?}, after={mtime2:?})"
            );

            let logs = session.shutdown().await;
            logs.assert_no_errors();
            assert_eq!(
                logs.lines_matching("cover art fetched").len(),
                1,
                "second GetCoverArt must not re-download from CDN"
            );
            assert!(
                !logs.lines_matching("cover art cache hit").is_empty(),
                "expected disk cache hit log entry for second GetCoverArt"
            );
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn lyrics_queries_lrclib_and_caches_in_sqlite() {
    with_test_timeout(
        "lyrics_queries_lrclib_and_caches_in_sqlite",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-extras-lyrics").await;
            let sample = session
                .truth
                .sample_track_with_details()
                .await
                .unwrap_live("sample_track_with_details");

            let cmd = Command::GetLyrics {
                track_uri: TrackUri::from(sample.uri.clone()),
                title: sample.name.clone(),
                artist: sample.artist_name.clone(),
                album: Some(sample.album_name.clone()),
                duration_ms: Some(sample.duration_ms),
                force_refresh: false,
            };

            let ResponseData::Lyrics(first) = session.req(cmd.clone()).await else {
                panic!("expected Lyrics");
            };
            if let Some(lyrics) = &first {
                assert_eq!(lyrics.track_uri.as_str(), sample.uri.as_str());
                assert!(!lyrics.source.is_empty());
            }
            assert!(
                session.env.cache_dir.join("lyrics.db").is_file(),
                "expected lyrics SQLite cache file under cache_dir"
            );

            // Second request must return the identical SQLite-cached result (hit or cached miss).
            let resp2 = session.req(cmd).await;
            assert_eq!(resp2, ResponseData::Lyrics(first));

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn browse_home_aggregates_shelves_and_caches() {
    with_test_timeout(
        "browse_home_aggregates_shelves_and_caches",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-extras-browse").await;

            let http_before = session.http_requests_total().await;
            let ResponseData::BrowseHome(home1) = session
                .req(Command::GetBrowseHome {
                    force_refresh: true,
                })
                .await
            else {
                panic!("expected BrowseHome");
            };
            assert!(
                !home1.shelves.is_empty(),
                "expected at least one populated Home / Browse shelf"
            );
            for shelf in &home1.shelves {
                assert!(!shelf.id.is_empty());
                assert!(!shelf.title.is_empty());
            }
            assert!(
                session.http_requests_total().await > http_before,
                "force_refresh BrowseHome must query Spotify Web API"
            );

            // Immediate non-forced read must hit the RAM TTL cache with 0 HTTP calls.
            let http_before_cache = session.http_requests_total().await;
            let ResponseData::BrowseHome(home2) = session
                .req(Command::GetBrowseHome {
                    force_refresh: false,
                })
                .await
            else {
                panic!("expected BrowseHome on cache hit");
            };
            assert_eq!(home2.fetched_at_ms, home1.fetched_at_ms);
            assert_eq!(home2.shelves.len(), home1.shelves.len());
            assert_eq!(
                session.http_requests_total().await,
                http_before_cache,
                "cached GetBrowseHome must perform 0 Spotify HTTP calls"
            );

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn catalog_detail_and_search_respect_personal_tier_limits() {
    with_test_timeout(
        "catalog_detail_and_search_respect_personal_tier_limits",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-extras-catalog").await;
            let sample = session
                .truth
                .sample_track_with_details()
                .await
                .unwrap_live("sample_track_with_details");
            let (playlist_uri, _) = session
                .truth
                .sample_playable_playlist(1)
                .await
                .unwrap_live("sample_playable_playlist");
            let playlist_id_str = playlist_uri
                .strip_prefix("spotify:playlist:")
                .expect("canonical playlist URI");

            let ResponseData::Track(track) = session
                .req(Command::GetTrack {
                    track_id: sample.id.clone(),
                })
                .await
            else {
                panic!("expected Track");
            };
            assert_eq!(track.uri.as_str(), sample.uri.as_str());
            assert_eq!(track.name, sample.name);

            let album_id =
                AlbumId::from(sample.album_id.expect("sampled track must have album_id"));
            let ResponseData::AlbumDetail(album) = session
                .req(Command::GetAlbum {
                    album_id: album_id.clone(),
                })
                .await
            else {
                panic!("expected AlbumDetail");
            };
            assert_eq!(album.album.id, album_id);
            assert!(!album.tracks.is_empty());

            let artist_id =
                ArtistId::from(sample.artist_id.expect("sampled track must have artist_id"));
            let ResponseData::ArtistDetail(artist) = session
                .req(Command::GetArtist {
                    artist_id: artist_id.clone(),
                })
                .await
            else {
                panic!("expected ArtistDetail");
            };
            assert_eq!(artist.artist.id, artist_id);

            let playlist_id = PlaylistId::from(playlist_id_str);
            let ResponseData::PlaylistDetail(pl) = session
                .req(Command::GetExternalPlaylist {
                    playlist_id: playlist_id.clone(),
                })
                .await
            else {
                panic!("expected PlaylistDetail");
            };
            assert_eq!(pl.playlist.id, playlist_id);
            assert!(!pl.tracks.is_empty());

            // Request limit=25 to verify daemon clamps to Spotify's 2026 Personal tier cap (10).
            let ResponseData::CatalogSearch(res) = session
                .req(Command::SearchCatalog {
                    query: sample.artist_name.clone(),
                    limit: 25,
                })
                .await
            else {
                panic!("expected CatalogSearch");
            };
            assert!(res.tracks.len() <= 10);
            assert!(res.albums.len() <= 10);
            assert!(res.artists.len() <= 10);
            assert!(res.playlists.len() <= 10);
            assert!(
                res.tracks.len() + res.albums.len() + res.artists.len() + res.playlists.len() > 0,
                "expected non-empty catalog search results for {:?}",
                sample.artist_name
            );

            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "live Spotify + Soloist"]
async fn history_collections_library_mutations_and_playlist_details() {
    with_test_timeout(
        "history_collections_library_mutations_and_playlist_details",
        LIVE_TEST_TIMEOUT,
        async {
            let mut session = LiveSession::start("live-extras-history").await;

            // 1. Read-only history and collection endpoints.
            let resp = session.req(Command::GetRecentlyPlayed { limit: 5 }).await;
            assert!(matches!(resp, ResponseData::Tracks(v) if v.len() <= 5));

            let resp = session
                .req(Command::GetTopTracks {
                    time_range: TopTimeRange::ShortTerm,
                    limit: 5,
                })
                .await;
            assert!(matches!(resp, ResponseData::Tracks(v) if v.len() <= 5));

            let resp = session
                .req(Command::GetTopArtists {
                    time_range: TopTimeRange::ShortTerm,
                    limit: 5,
                })
                .await;
            assert!(matches!(resp, ResponseData::Artists(v) if v.len() <= 5));

            let resp = session
                .req(Command::GetSavedAlbums {
                    limit: 5,
                    offset: 0,
                })
                .await;
            assert!(matches!(resp, ResponseData::Albums(v) if v.len() <= 5));

            let resp = session
                .req(Command::GetFollowedArtists {
                    limit: 5,
                    after: None,
                })
                .await;
            assert!(matches!(resp, ResponseData::FollowedArtists(p) if p.artists.len() <= 5));

            // 2. Playlist metadata edit + library contains/remove/save on a disposable private
            //    playlist so real user library items are never modified.
            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let guard = session
                .truth
                .create_temp_playlist(&format!("Smoothie E2E Details {ts}"), &[])
                .await
                .unwrap_live("create_temp_playlist");
            let playlist_id = PlaylistId::from(guard.id());
            let playlist_uri = guard.uri();

            let updated_name = format!("Smoothie E2E Updated {ts}");
            let updated_desc = "Updated by Smoothie live E2E";
            session
                .req_ack(Command::UpdatePlaylistDetails {
                    playlist_id: playlist_id.clone(),
                    name: Some(updated_name.clone()),
                    description: Some(updated_desc.to_owned()),
                    public: Some(false),
                })
                .await;

            session
                .truth
                .wait_playlist_details(
                    guard.id(),
                    Duration::from_secs(10),
                    "UpdatePlaylistDetails readback",
                    |name, desc| name == updated_name && desc == Some(updated_desc),
                )
                .await;

            // Wait for Spotify's library index to reflect the new playlist, then verify
            // CheckLibraryContains agrees (initially true).
            session
                .truth
                .wait_library_contains(
                    std::slice::from_ref(&playlist_uri),
                    Duration::from_secs(10),
                    "library contains=true initially",
                    |flags| flags == [true],
                )
                .await;
            let contains_resp = session
                .req(Command::CheckLibraryContains {
                    uris: vec![playlist_uri.clone()],
                })
                .await;
            assert_eq!(contains_resp, ResponseData::LibraryContains(vec![true]));

            // RemoveFromLibrary -> false, then SaveToLibrary -> true, then cleanup removes it.
            session
                .req_ack(Command::RemoveFromLibrary {
                    uris: vec![playlist_uri.clone()],
                })
                .await;
            session
                .truth
                .wait_library_contains(
                    std::slice::from_ref(&playlist_uri),
                    Duration::from_secs(10),
                    "library contains=false after RemoveFromLibrary",
                    |flags| flags == [false],
                )
                .await;

            session
                .req_ack(Command::SaveToLibrary {
                    uris: vec![playlist_uri.clone()],
                })
                .await;
            session
                .truth
                .wait_library_contains(
                    std::slice::from_ref(&playlist_uri),
                    Duration::from_secs(10),
                    "library contains=true after SaveToLibrary",
                    |flags| flags == [true],
                )
                .await;

            guard.cleanup().await;
            let logs = session.shutdown().await;
            logs.assert_no_errors();
        },
    )
    .await;
}
