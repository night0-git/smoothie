//! Single network egress module for all Spotify Web API traffic.
//!
//! Provides OAuth 2.0 PKCE authentication, a persistent HTTP/2 pool, 3-lane priority scheduling
//! (`Interactive > Reconcile > Background`), strict `Retry-After` gating, single-flight `GET`
//! coalescing, and the narrow `NetClient` trait used by `sync`.

pub mod api;
pub mod auth;
pub mod client;
pub mod scheduler;

use thiserror::Error;

pub use api::{NetClient, PLAYLIST_ITEMS_FIELDS, RemotePlayback, RemotePlaylistMeta, RemoteQueue};
pub use auth::{AuthManager, StoredToken, WEBAPI_SCOPES};
pub use client::SpotifyNetClient;
pub use scheduler::{
    BACKGROUND_MAX_CONCURRENCY, NetTelemetry, NetTelemetrySnapshot, PriorityLane, Scheduler,
};

/// Errors produced by Spotify Web API authentication, scheduling, or HTTP execution.
#[derive(Debug, Error)]
pub enum NetError {
    #[error("spotify authentication is required before making API requests")]
    NotAuthenticated,

    #[error("authentication failed: {0}")]
    AuthFailed(String),

    #[error("spotify rate limit active; retry after {retry_after_secs}s")]
    RateLimited { retry_after_secs: u64 },

    #[error("spotify api error (HTTP {status}): {message}")]
    Api { status: u16, message: String },

    #[error("invalid network configuration: {0}")]
    InvalidConfig(String),

    #[error("coalesced request failed: {0}")]
    CoalescedFailure(String),

    #[error("playlist write plan failed after {completed_ops} op(s): {cause}")]
    PartialWritePlan {
        completed_ops: usize,
        last_snapshot_id: Option<String>,
        #[source]
        cause: Box<NetError>,
    },

    #[error("network scheduler closed")]
    Closed,

    #[error("http transport error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("json decode error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("filesystem I/O error: {0}")]
    Io(#[from] std::io::Error),
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use serde_json::{Value, json};
    use smoothie_protocol::{DeviceId, MediaType, PlaylistId, RepeatMode, TrackUri};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;

    use super::*;
    use crate::builder::{PlaylistWriteOp, WritePlan, WriteStrategy};

    #[derive(Debug, Clone)]
    struct RecordedReq {
        method: String,
        target: String,
        headers: HashMap<String, String>,
        body: String,
    }

    struct MockResponse {
        status: u16,
        headers: Vec<(String, String)>,
        body: String,
        delay: Duration,
    }

    impl MockResponse {
        fn ok_json(val: Value) -> Self {
            Self {
                status: 200,
                headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
                body: val.to_string(),
                delay: Duration::ZERO,
            }
        }

        fn no_content() -> Self {
            Self {
                status: 204,
                headers: Vec::new(),
                body: String::new(),
                delay: Duration::ZERO,
            }
        }
    }

    /// Minimal local HTTP/1.1 mock server for deterministic offline tests of `SpotifyNetClient`.
    async fn spawn_mock_server<F>(
        handler: F,
    ) -> (
        String,
        Arc<Mutex<Vec<RecordedReq>>>,
        tokio::task::JoinHandle<()>,
    )
    where
        F: Fn(RecordedReq) -> MockResponse + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_clone = Arc::clone(&recorded);
        let handler = Arc::new(handler);

        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let recorded_conn = Arc::clone(&recorded_clone);
                let handler_conn = Arc::clone(&handler);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 64 * 1024];
                    let mut filled = 0usize;
                    let header_end = loop {
                        let Ok(n) = stream.read(&mut buf[filled..]).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        filled += n;
                        if let Some(pos) = find_header_end(&buf[..filled]) {
                            break pos;
                        }
                    };

                    let header_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let mut lines = header_str.split("\r\n");
                    let req_line = lines.next().unwrap_or_default();
                    let mut parts = req_line.split_whitespace();
                    let method = parts.next().unwrap_or_default().to_owned();
                    let target = parts.next().unwrap_or_default().to_owned();

                    let mut headers = HashMap::new();
                    for line in lines {
                        if let Some((k, v)) = line.split_once(':') {
                            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
                        }
                    }

                    let content_len: usize = headers
                        .get("content-length")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    let body_start = header_end + 4;
                    while filled - body_start < content_len {
                        let Ok(n) = stream.read(&mut buf[filled..]).await else {
                            return;
                        };
                        if n == 0 {
                            break;
                        }
                        filled += n;
                    }
                    let body = String::from_utf8_lossy(
                        &buf[body_start..(body_start + content_len).min(filled)],
                    )
                    .to_string();

                    let rec = RecordedReq {
                        method,
                        target,
                        headers,
                        body,
                    };
                    recorded_conn.lock().await.push(rec.clone());
                    let resp = handler_conn(rec);
                    if !resp.delay.is_zero() {
                        tokio::time::sleep(resp.delay).await;
                    }

                    let mut raw = format!(
                        "HTTP/1.1 {} OK\r\nContent-Length: {}\r\nConnection: close\r\n",
                        resp.status,
                        resp.body.len()
                    );
                    for (k, v) in resp.headers {
                        raw.push_str(&format!("{k}: {v}\r\n"));
                    }
                    raw.push_str("\r\n");
                    let _ = stream.write_all(raw.as_bytes()).await;
                    let _ = stream.write_all(resp.body.as_bytes()).await;
                    let _ = stream.flush().await;
                });
            }
        });

        (format!("http://{addr}"), recorded, task)
    }

    fn find_header_end(buf: &[u8]) -> Option<usize> {
        buf.windows(4).position(|w| w == b"\r\n\r\n")
    }

    fn valid_token() -> StoredToken {
        StoredToken {
            client_id: "test-client".to_owned(),
            access_token: "access-valid".to_owned(),
            refresh_token: "refresh-1".to_owned(),
            expires_at_epoch: crate::net::auth::now_epoch_secs() + 3600,
            scope: Some(WEBAPI_SCOPES.to_owned()),
        }
    }

    #[tokio::test]
    async fn bodyless_writes_send_content_length_zero_and_play_uris_includes_offset() {
        let (base, recorded, server) = spawn_mock_server(|_| MockResponse::no_content()).await;
        let auth = AuthManager::in_memory(Some(valid_token()), None);
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();

        let dev = DeviceId::from("dev-1");
        client.pause(Some(&dev)).await.unwrap();
        client.set_shuffle(Some(&dev), true).await.unwrap();
        client
            .set_repeat(Some(&dev), RepeatMode::Context)
            .await
            .unwrap();
        client
            .play_uris(
                Some(&dev),
                &[
                    TrackUri::from("spotify:track:t1"),
                    TrackUri::from("spotify:track:t2"),
                ],
                1,
                45_000,
            )
            .await
            .unwrap();

        let reqs = recorded.lock().await;
        assert_eq!(reqs.len(), 4);
        for req in &reqs[..3] {
            assert_eq!(req.method, "PUT");
            assert_eq!(
                req.headers.get("content-length").map(String::as_str),
                Some("0")
            );
            assert!(req.body.is_empty());
        }

        let play_body: Value = serde_json::from_str(&reqs[3].body).unwrap();
        assert_eq!(play_body["offset"]["position"], 1);
        assert_eq!(play_body["position_ms"], 45_000);
        assert_eq!(
            play_body["uris"],
            json!(["spotify:track:t1", "spotify:track:t2"])
        );

        server.abort();
    }

    #[tokio::test]
    async fn playlist_items_projection_parses_isrc_relink_and_canonical_ids() {
        let (base, recorded, server) = spawn_mock_server(|_| {
            MockResponse::ok_json(json!({
                "total": 2,
                "next": null,
                "items": [
                    {
                        "added_at": "2026-01-01T00:00:00Z",
                        "is_local": false,
                        "item": {
                            "uri": "spotify:track:t_market",
                            "linked_from": { "uri": "spotify:track:t_orig" },
                            "external_ids": { "isrc": "US0002600001" },
                            "name": "Sample Song",
                            "duration_ms": 205000,
                            "explicit": true,
                            "album": {
                                "id": "alb_1",
                                "name": "Sample Album",
                                "release_date": "2026-03-14",
                                "images": [{ "url": "https://example.invalid/cover.jpg" }]
                            },
                            "artists": [{ "id": "art_1", "name": "Artist Alpha" }]
                        }
                    },
                    {
                        "added_at": "2026-01-02T00:00:00Z",
                        "is_local": true,
                        "item": {
                            "uri": "spotify:local:::Local:120",
                            "name": "Local File"
                        }
                    }
                ]
            }))
        })
        .await;

        let auth = AuthManager::in_memory(Some(valid_token()), None);
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();
        let items = client
            .fetch_playlist_items(&PlaylistId::from("pl_1"), PriorityLane::Background)
            .await
            .unwrap();

        assert_eq!(items.len(), 1);
        let t = &items[0].track;
        assert_eq!(t.uri.as_str(), "spotify:track:t_market");
        assert_eq!(
            t.linked_from_uri.as_ref().map(TrackUri::as_str),
            Some("spotify:track:t_orig")
        );
        assert_eq!(t.isrc.as_deref(), Some("US0002600001"));
        assert_eq!(t.artists[0].id.as_ref().unwrap().as_str(), "art_1");
        assert_eq!(t.album.id.as_ref().unwrap().as_str(), "alb_1");
        assert_eq!(t.release_year, Some(2026));
        assert_eq!(
            t.cover_url.as_deref(),
            Some("https://example.invalid/cover.jpg")
        );

        let reqs = recorded.lock().await;
        assert!(reqs[0].target.contains("market=from_token"));
        assert!(reqs[0].target.contains("external_ids"));
        assert!(reqs[0].target.contains("linked_from"));

        server.abort();
    }

    #[tokio::test]
    async fn apply_playlist_write_plan_chains_snapshot_ids() {
        let step = Arc::new(AtomicUsize::new(0));
        let step_c = Arc::clone(&step);
        let (base, recorded, server) = spawn_mock_server(move |_| {
            let n = step_c.fetch_add(1, Ordering::SeqCst) + 1;
            MockResponse::ok_json(json!({ "snapshot_id": format!("snap-{n}") }))
        })
        .await;

        let auth = AuthManager::in_memory(Some(valid_token()), None);
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();
        let plan = WritePlan {
            strategy: WriteStrategy::MinimalDiff,
            ops: vec![
                PlaylistWriteOp::Remove {
                    uris: vec![TrackUri::from("spotify:track:drop1")],
                },
                PlaylistWriteOp::Reorder {
                    range_start: 2,
                    insert_before: 0,
                    range_length: 1,
                },
                PlaylistWriteOp::Add {
                    uris: vec![TrackUri::from("spotify:track:add1")],
                    position: 1,
                },
            ],
            remove_calls: 1,
            reorder_calls: 1,
            add_calls: 1,
            replace_calls: 0,
        };

        let final_snap = client
            .apply_playlist_write_plan(&PlaylistId::from("pl_1"), Some("snap-0"), &plan)
            .await
            .unwrap();
        assert_eq!(final_snap, "snap-3");

        let reqs = recorded.lock().await;
        assert_eq!(reqs.len(), 3);
        assert_eq!(reqs[0].method, "DELETE");
        let b0: Value = serde_json::from_str(&reqs[0].body).unwrap();
        assert_eq!(b0["snapshot_id"], "snap-0");
        assert_eq!(b0["items"][0]["uri"], "spotify:track:drop1");

        assert_eq!(reqs[1].method, "PUT");
        let b1: Value = serde_json::from_str(&reqs[1].body).unwrap();
        assert_eq!(b1["snapshot_id"], "snap-1");
        assert_eq!(b1["range_start"], 2);

        assert_eq!(reqs[2].method, "POST");
        let b2: Value = serde_json::from_str(&reqs[2].body).unwrap();
        assert_eq!(b2["position"], 1);

        server.abort();
    }

    #[tokio::test]
    async fn concurrent_identical_gets_are_coalesced_into_one_request() {
        let (base, recorded, server) = spawn_mock_server(|_| {
            let mut resp = MockResponse::ok_json(json!({
                "devices": [{
                    "id": "d1",
                    "name": "Desktop",
                    "type": "Computer",
                    "is_active": true,
                    "is_restricted": false,
                    "volume_percent": 50
                }]
            }));
            resp.delay = Duration::from_millis(60);
            resp
        })
        .await;

        let auth = AuthManager::in_memory(Some(valid_token()), None);
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();

        let (r1, r2, r3, r4) = tokio::join!(
            client.list_devices(),
            client.list_devices(),
            client.list_devices(),
            client.list_devices()
        );
        for res in [r1, r2, r3, r4] {
            let devs = res.unwrap();
            assert_eq!(devs.len(), 1);
            assert_eq!(devs[0].id.as_str(), "d1");
        }
        assert_eq!(recorded.lock().await.len(), 1);
        assert_eq!(client.telemetry_snapshot().http_requests_total, 1);

        server.abort();
    }

    #[tokio::test]
    async fn rate_limit_surfaces_on_interactive_and_waits_on_background() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_c = Arc::clone(&calls);
        let (base, _, server) = spawn_mock_server(move |_| {
            let n = calls_c.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                MockResponse {
                    status: 429,
                    headers: vec![("Retry-After".to_owned(), "1".to_owned())],
                    body: r#"{"error":{"status":429,"message":"rate limited"}}"#.to_owned(),
                    delay: Duration::ZERO,
                }
            } else {
                MockResponse::ok_json(json!({ "items": [], "next": null }))
            }
        })
        .await;

        let auth = AuthManager::in_memory(Some(valid_token()), None);
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();

        let err = client.list_devices().await.unwrap_err();
        assert!(matches!(
            err,
            NetError::RateLimited {
                retry_after_secs: 1
            }
        ));
        assert_eq!(client.telemetry_snapshot().http_429_count, 1);

        // Background lane waits out the 1 s Retry-After window automatically and succeeds.
        let playlists = client
            .list_user_playlists(PriorityLane::Background)
            .await
            .unwrap();
        assert!(playlists.is_empty());

        server.abort();
    }

    #[tokio::test]
    async fn expired_token_triggers_single_flight_refresh() {
        let token_hits = Arc::new(AtomicUsize::new(0));
        let token_hits_c = Arc::clone(&token_hits);
        let (base, recorded, server) = spawn_mock_server(move |req| {
            if req.target == "/api/token" {
                token_hits_c.fetch_add(1, Ordering::SeqCst);
                let mut resp = MockResponse::ok_json(json!({
                    "access_token": "access-refreshed",
                    "expires_in": 3600
                }));
                resp.delay = Duration::from_millis(40);
                resp
            } else {
                assert_eq!(
                    req.headers.get("authorization").map(String::as_str),
                    Some("Bearer access-refreshed")
                );
                MockResponse::ok_json(json!({ "items": [], "next": null }))
            }
        })
        .await;

        let expired = StoredToken {
            expires_at_epoch: 1,
            ..valid_token()
        };
        let auth = AuthManager::in_memory(Some(expired), Some(format!("{base}/api/token")));
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();

        let p1 = PlaylistId::from("p1");
        let p2 = PlaylistId::from("p2");
        let p3 = PlaylistId::from("p3");
        let (a, b, c) = tokio::join!(
            client.fetch_playlist_items(&p1, PriorityLane::Background),
            client.fetch_playlist_items(&p2, PriorityLane::Background),
            client.fetch_playlist_items(&p3, PriorityLane::Background),
        );
        a.unwrap();
        b.unwrap();
        c.unwrap();

        assert_eq!(token_hits.load(Ordering::SeqCst), 1);
        assert_eq!(recorded.lock().await.len(), 4);

        server.abort();
    }

    #[tokio::test]
    async fn background_lane_respects_concurrency_cap() {
        let scheduler = Scheduler::new(2);
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));

        let mut tasks = Vec::new();
        for _ in 0..6 {
            let sched = scheduler.clone();
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            tasks.push(tokio::spawn(async move {
                let _permit = sched.acquire(PriorityLane::Background).await.unwrap();
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(25)).await;
                active.fetch_sub(1, Ordering::SeqCst);
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert!(peak.load(Ordering::SeqCst) <= 2);
        assert_eq!(scheduler.telemetry_snapshot().background_in_flight, 0);
    }

    #[tokio::test]
    async fn library_endpoints_and_album_hydration_follow_2026_contract() {
        let (base, recorded, server) = spawn_mock_server(|req| {
            if req.target.starts_with("/me/library/contains") {
                MockResponse::ok_json(json!([true, false]))
            } else if req.target.starts_with("/me/library") {
                MockResponse::no_content()
            } else if req.target.starts_with("/albums/alb_9") {
                MockResponse::ok_json(json!({
                    "id": "alb_9",
                    "name": "Hydrated Album",
                    "release_date": "2025-07-01",
                    "images": [{ "url": "https://example.invalid/alb.jpg" }],
                    "tracks": {
                        "next": null,
                        "items": [{
                            "uri": "spotify:track:alb_t1",
                            "name": "Opening Track",
                            "duration_ms": 180000,
                            "explicit": false,
                            "artists": [{ "id": "art_9", "name": "Artist Nine" }]
                        }]
                    }
                }))
            } else {
                MockResponse::no_content()
            }
        })
        .await;

        let auth = AuthManager::in_memory(Some(valid_token()), None);
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();

        let uris = vec![
            "spotify:track:t1".to_owned(),
            "spotify:playlist:p1".to_owned(),
        ];
        client.save_to_library(&uris).await.unwrap();
        let saved = client.check_library_contains(&uris).await.unwrap();
        assert_eq!(saved, vec![true, false]);
        client.remove_from_library(&uris).await.unwrap();

        let album_tracks = client
            .fetch_album_tracks(
                &smoothie_protocol::AlbumId::from("alb_9"),
                PriorityLane::Interactive,
            )
            .await
            .unwrap();
        assert_eq!(album_tracks.len(), 1);
        assert_eq!(album_tracks[0].album.name, "Hydrated Album");
        assert_eq!(album_tracks[0].album.id.as_ref().unwrap().as_str(), "alb_9");
        assert_eq!(album_tracks[0].release_year, Some(2025));
        assert_eq!(
            album_tracks[0].cover_url.as_deref(),
            Some("https://example.invalid/alb.jpg")
        );

        let reqs = recorded.lock().await;
        assert_eq!(reqs[0].method, "PUT");
        assert_eq!(
            reqs[0].headers.get("content-length").map(String::as_str),
            Some("0")
        );
        assert!(reqs[0].target.starts_with("/me/library?uris="));
        assert_eq!(reqs[2].method, "DELETE");

        server.abort();
    }

    #[tokio::test]
    async fn background_get_retries_transient_502_while_interactive_surfaces_immediately() {
        let bg_hits = Arc::new(AtomicUsize::new(0));
        let bg_hits_c = Arc::clone(&bg_hits);
        let interactive_hits = Arc::new(AtomicUsize::new(0));
        let interactive_hits_c = Arc::clone(&interactive_hits);

        let (base, _recorded, server) = spawn_mock_server(move |req| {
            if req.target.starts_with("/me/playlists") {
                if bg_hits_c.fetch_add(1, Ordering::SeqCst) == 0 {
                    MockResponse {
                        status: 502,
                        headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
                        body: r#"{"error":{"status":502,"message":"Bad Gateway"}}"#.to_owned(),
                        delay: Duration::ZERO,
                    }
                } else {
                    MockResponse::ok_json(json!({ "items": [], "next": null }))
                }
            } else if req.target == "/me/player/devices" {
                interactive_hits_c.fetch_add(1, Ordering::SeqCst);
                MockResponse {
                    status: 502,
                    headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
                    body: r#"{"error":{"status":502,"message":"Bad Gateway"}}"#.to_owned(),
                    delay: Duration::ZERO,
                }
            } else {
                MockResponse::no_content()
            }
        })
        .await;

        let auth = AuthManager::in_memory(Some(valid_token()), None);
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();

        let playlists = client
            .list_user_playlists(PriorityLane::Background)
            .await
            .expect("background GET must retry transient 502 once and succeed");
        assert!(playlists.is_empty());
        assert_eq!(bg_hits.load(Ordering::SeqCst), 2);

        let err = client
            .list_devices()
            .await
            .expect_err("interactive GET must surface 502 immediately without retrying");
        assert!(matches!(err, NetError::Api { status: 502, .. }));
        assert_eq!(interactive_hits.load(Ordering::SeqCst), 1);

        server.abort();
    }

    #[test]
    fn remote_playback_and_queue_preserve_non_track_spotify_media() {
        let episode_payload = json!({
            "is_playing": true,
            "progress_ms": 42000,
            "timestamp": 1700000000000i64,
            "shuffle_state": false,
            "repeat_state": "off",
            "item": {
                "uri": "spotify:episode:ep_web_1",
                "type": "episode",
                "name": "Synthetic Web Episode",
                "duration_ms": 900000,
                "explicit": true,
                "release_date": "2026-04-01",
                "show": {
                    "name": "Synthetic Show",
                    "publisher": "Synthetic Network",
                    "images": [{ "url": "https://example.invalid/ep_show.jpg" }]
                }
            }
        });
        let playback = api::parse_remote_playback(&episode_payload);
        let ep = playback
            .item
            .expect("GET /me/player must preserve episode items");
        assert_eq!(ep.uri.as_str(), "spotify:episode:ep_web_1");
        assert_eq!(ep.media_type, MediaType::Episode);
        assert_eq!(ep.name, "Synthetic Web Episode");
        assert_eq!(ep.artists.len(), 1);
        assert_eq!(ep.artists[0].name, "Synthetic Network");
        assert_eq!(ep.album.name, "Synthetic Show");
        assert_eq!(ep.release_year, Some(2026));
        assert_eq!(
            ep.cover_url.as_deref(),
            Some("https://example.invalid/ep_show.jpg")
        );

        let local_payload = json!({
            "is_playing": false,
            "progress_ms": 0,
            "timestamp": 1700000000001i64,
            "shuffle_state": false,
            "repeat_state": "off",
            "item": {
                "uri": "spotify:local:Artist:Album:Local+Track:180",
                "type": "track",
                "name": "Local Track",
                "duration_ms": 180000,
                "artists": [{ "name": "Local Artist" }],
                "album": { "name": "Local Album" }
            }
        });
        let local_pb = api::parse_remote_playback(&local_payload);
        let local = local_pb
            .item
            .expect("GET /me/player must preserve local file items");
        assert_eq!(local.media_type, MediaType::Local);
        assert_eq!(local.artists[0].name, "Local Artist");
        assert_eq!(local.album.name, "Local Album");

        let queue_payload = json!({
            "currently_playing": episode_payload["item"],
            "queue": [
                local_payload["item"],
                {
                    "uri": "spotify:future:42",
                    "name": "Future Media",
                    "duration_ms": 60000
                }
            ]
        });
        let rq = api::parse_remote_queue(&queue_payload);
        assert_eq!(
            rq.currently_playing.as_ref().map(|t| t.media_type),
            Some(MediaType::Episode)
        );
        assert_eq!(rq.queue.len(), 2);
        assert_eq!(rq.queue[0].media_type, MediaType::Local);
        assert_eq!(rq.queue[1].media_type, MediaType::Unknown);
    }

    #[tokio::test]
    async fn coalescer_partitions_interactive_and_background_lanes() {
        let (base, recorded, server) = spawn_mock_server(|_| {
            let mut resp = MockResponse::ok_json(json!({
                "id": "user-synth-1",
                "display_name": "Synthetic User"
            }));
            resp.delay = Duration::from_millis(60);
            resp
        })
        .await;

        let auth = AuthManager::in_memory(Some(valid_token()), None);
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();

        let (interactive, background) = tokio::join!(
            client.get_current_user_profile(PriorityLane::Interactive),
            client.get_current_user_profile(PriorityLane::Background),
        );
        assert_eq!(interactive.unwrap().id, "user-synth-1");
        assert_eq!(background.unwrap().id, "user-synth-1");
        assert_eq!(recorded.lock().await.len(), 2);

        server.abort();
    }

    #[tokio::test]
    async fn coalesced_joiners_receive_structured_net_errors() {
        let (rl_base, rl_recorded, rl_server) = spawn_mock_server(|_| MockResponse {
            status: 429,
            headers: vec![("Retry-After".to_owned(), "7".to_owned())],
            body: r#"{"error":{"status":429,"message":"rate limited"}}"#.to_owned(),
            delay: Duration::from_millis(50),
        })
        .await;

        let auth_rl = AuthManager::in_memory(Some(valid_token()), None);
        let client_rl = SpotifyNetClient::with_base_and_concurrency(auth_rl, rl_base, 4).unwrap();
        let (r1, r2) = tokio::join!(client_rl.list_devices(), client_rl.list_devices());
        assert!(matches!(
            r1.unwrap_err(),
            NetError::RateLimited {
                retry_after_secs: 7
            }
        ));
        assert!(matches!(
            r2.unwrap_err(),
            NetError::RateLimited {
                retry_after_secs: 7
            }
        ));
        assert_eq!(rl_recorded.lock().await.len(), 1);
        rl_server.abort();

        let (unauth_base, unauth_recorded, unauth_server) = spawn_mock_server(|req| {
            if req.target == "/api/token" {
                MockResponse {
                    status: 400,
                    headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
                    body: r#"{"error":"invalid_grant"}"#.to_owned(),
                    delay: Duration::ZERO,
                }
            } else {
                MockResponse {
                    status: 401,
                    headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
                    body: r#"{"error":{"status":401,"message":"unauthorized"}}"#.to_owned(),
                    delay: Duration::from_millis(50),
                }
            }
        })
        .await;

        let auth_unauth = AuthManager::in_memory(
            Some(valid_token()),
            Some(format!("{unauth_base}/api/token")),
        );
        let client_unauth =
            SpotifyNetClient::with_base_and_concurrency(auth_unauth, unauth_base, 4).unwrap();
        let (u1, u2) = tokio::join!(client_unauth.list_devices(), client_unauth.list_devices());
        assert!(matches!(u1.unwrap_err(), NetError::NotAuthenticated));
        assert!(matches!(u2.unwrap_err(), NetError::NotAuthenticated));
        let device_hits = unauth_recorded
            .lock()
            .await
            .iter()
            .filter(|r| r.target == "/me/player/devices")
            .count();
        assert_eq!(device_hits, 1);
        unauth_server.abort();
    }

    #[tokio::test]
    async fn get_playback_state_requests_episodes_and_parses_episode_item() {
        let (base, recorded, server) = spawn_mock_server(|_| {
            MockResponse::ok_json(json!({
                "is_playing": true,
                "progress_ms": 15000,
                "timestamp": 1700000000100i64,
                "shuffle_state": false,
                "repeat_state": "off",
                "item": {
                    "uri": "spotify:episode:synth_ep_42",
                    "type": "episode",
                    "name": "Synthetic Episode",
                    "duration_ms": 600000,
                    "explicit": false,
                    "release_date": "2026-05-01",
                    "show": {
                        "name": "Synthetic Show",
                        "publisher": "Synthetic Publisher",
                        "images": [{ "url": "https://example.invalid/show.jpg" }]
                    }
                }
            }))
        })
        .await;

        let auth = AuthManager::in_memory(Some(valid_token()), None);
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();

        let playback = client
            .get_playback_state(PriorityLane::Interactive)
            .await
            .unwrap()
            .expect("playback state must be present");
        let ep = playback.item.expect("episode item must be parsed");
        assert_eq!(ep.uri.as_str(), "spotify:episode:synth_ep_42");
        assert_eq!(ep.media_type, MediaType::Episode);
        assert_eq!(ep.name, "Synthetic Episode");
        assert_eq!(ep.album.name, "Synthetic Show");
        assert_eq!(ep.artists[0].name, "Synthetic Publisher");

        let reqs = recorded.lock().await;
        let parsed = url::Url::parse(&format!("http://localhost{}", reqs[0].target)).unwrap();
        let params: HashMap<String, String> = parsed.query_pairs().into_owned().collect();
        assert_eq!(params.get("market").map(String::as_str), Some("from_token"));
        assert_eq!(
            params.get("additional_types").map(String::as_str),
            Some("track,episode")
        );

        server.abort();
    }

    #[tokio::test]
    async fn http_401_triggers_single_flight_refresh_and_retries_once() {
        let token_hits = Arc::new(AtomicUsize::new(0));
        let token_hits_c = Arc::clone(&token_hits);
        let (base, recorded, server) = spawn_mock_server(move |req| {
            if req.target == "/api/token" {
                token_hits_c.fetch_add(1, Ordering::SeqCst);
                let mut resp = MockResponse::ok_json(json!({
                    "access_token": "access-refreshed-401",
                    "expires_in": 3600
                }));
                resp.delay = Duration::from_millis(40);
                resp
            } else if req.headers.get("authorization").map(String::as_str)
                == Some("Bearer access-refreshed-401")
            {
                MockResponse::ok_json(json!({ "items": [], "next": null }))
            } else {
                MockResponse {
                    status: 401,
                    headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
                    body: r#"{"error":{"status":401,"message":"token expired"}}"#.to_owned(),
                    delay: Duration::ZERO,
                }
            }
        })
        .await;

        let stale_but_unexpired = StoredToken {
            access_token: "access-stale".to_owned(),
            ..valid_token()
        };
        let auth =
            AuthManager::in_memory(Some(stale_but_unexpired), Some(format!("{base}/api/token")));
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();

        let p1 = PlaylistId::from("pl_401_1");
        let p2 = PlaylistId::from("pl_401_2");
        let p3 = PlaylistId::from("pl_401_3");
        let (a, b, c) = tokio::join!(
            client.fetch_playlist_items(&p1, PriorityLane::Background),
            client.fetch_playlist_items(&p2, PriorityLane::Background),
            client.fetch_playlist_items(&p3, PriorityLane::Background),
        );
        a.unwrap();
        b.unwrap();
        c.unwrap();

        assert_eq!(token_hits.load(Ordering::SeqCst), 1);
        let retried_ok = recorded
            .lock()
            .await
            .iter()
            .filter(|r| {
                r.target.starts_with("/playlists/")
                    && r.headers.get("authorization").map(String::as_str)
                        == Some("Bearer access-refreshed-401")
            })
            .count();
        assert_eq!(retried_ok, 3);

        server.abort();
    }

    #[tokio::test]
    async fn oauth_invalid_grant_clears_authentication_state() {
        let (base, _recorded, server) = spawn_mock_server(|req| {
            assert_eq!(req.target, "/api/token");
            MockResponse {
                status: 400,
                headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
                body: r#"{"error":"invalid_grant","error_description":"revoked"}"#.to_owned(),
                delay: Duration::ZERO,
            }
        })
        .await;

        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let token_path = std::env::temp_dir().join(format!(
            "smoothie-oauth-revoked-{}-{unique}.json",
            std::process::id()
        ));
        let expired = StoredToken {
            expires_at_epoch: 1,
            ..valid_token()
        };
        std::fs::write(&token_path, serde_json::to_string(&expired).unwrap()).unwrap();

        let auth = AuthManager::open(&token_path)
            .unwrap()
            .with_token_url(format!("{base}/api/token"));
        assert!(auth.is_authenticated().await);

        let http = reqwest::Client::new();
        let err = auth.valid_access_token(&http).await.unwrap_err();
        assert!(matches!(err, NetError::NotAuthenticated));
        assert!(!auth.is_authenticated().await);
        assert!(!token_path.exists());

        server.abort();
    }

    #[tokio::test]
    async fn oauth_bind_supports_ipv6_loopback_and_callback_ignores_noise() {
        let ipv4_url = url::Url::parse("http://127.0.0.1:0/callback").unwrap();
        let ipv4_listener = auth::bind_oauth_listener(&ipv4_url).await.unwrap();
        assert!(ipv4_listener.local_addr().unwrap().is_ipv4());

        let ipv6_url = url::Url::parse("http://[::1]:0/callback").unwrap();
        match auth::bind_oauth_listener(&ipv6_url).await {
            Ok(v6_listener) => {
                let addr = v6_listener.local_addr().unwrap();
                assert!(addr.is_ipv6());
                assert_eq!(
                    addr.ip(),
                    std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST)
                );
            }
            Err(NetError::Io(err))
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::AddrNotAvailable | std::io::ErrorKind::PermissionDenied
                ) => {}
            Err(err) => panic!("unexpected IPv6 loopback bind error: {err}"),
        }

        let addr = ipv4_listener.local_addr().unwrap();
        let cb_task = tokio::spawn(async move {
            auth::accept_oauth_callback(ipv4_listener, "/callback", "state-synth-1").await
        });

        // 1. Empty preconnect socket closed without sending bytes.
        let preconnect = tokio::net::TcpStream::connect(addr).await.unwrap();
        drop(preconnect);

        // 2. Unrelated browser request such as /favicon.ico receives 404 and does not abort wait.
        let mut favicon = tokio::net::TcpStream::connect(addr).await.unwrap();
        favicon
            .write_all(b"GET /favicon.ico HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        let mut fav_buf = Vec::new();
        favicon.read_to_end(&mut fav_buf).await.unwrap();
        let fav_resp = String::from_utf8_lossy(&fav_buf);
        assert!(fav_resp.starts_with("HTTP/1.1 404 Not Found"));

        // 3. Valid callback request succeeds and returns the authorization code.
        let mut callback = tokio::net::TcpStream::connect(addr).await.unwrap();
        callback
            .write_all(
                b"GET /callback?code=synth-code-9&state=state-synth-1 HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
            )
            .await
            .unwrap();
        let mut cb_buf = Vec::new();
        callback.read_to_end(&mut cb_buf).await.unwrap();
        let cb_resp = String::from_utf8_lossy(&cb_buf);
        assert!(cb_resp.starts_with("HTTP/1.1 200 OK"));

        let code = tokio::time::timeout(Duration::from_secs(2), cb_task)
            .await
            .expect("callback task must complete promptly")
            .unwrap()
            .unwrap();
        assert_eq!(code, "synth-code-9");
    }

    #[tokio::test]
    async fn apply_playlist_write_plan_reports_partial_write_after_completed_ops() {
        let step = Arc::new(AtomicUsize::new(0));
        let step_c = Arc::clone(&step);
        let (base, _recorded, server) = spawn_mock_server(move |_| {
            let n = step_c.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                MockResponse::ok_json(json!({ "snapshot_id": "snap-after-op0" }))
            } else {
                MockResponse {
                    status: 500,
                    headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
                    body: r#"{"error":{"status":500,"message":"upstream failure"}}"#.to_owned(),
                    delay: Duration::ZERO,
                }
            }
        })
        .await;

        let auth = AuthManager::in_memory(Some(valid_token()), None);
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4).unwrap();
        let plan = WritePlan {
            strategy: WriteStrategy::MinimalDiff,
            ops: vec![
                PlaylistWriteOp::Remove {
                    uris: vec![TrackUri::from("spotify:track:synth_drop_1")],
                },
                PlaylistWriteOp::Add {
                    uris: vec![TrackUri::from("spotify:track:synth_add_1")],
                    position: 0,
                },
            ],
            remove_calls: 1,
            reorder_calls: 0,
            add_calls: 1,
            replace_calls: 0,
        };

        let err = client
            .apply_playlist_write_plan(&PlaylistId::from("pl_partial"), Some("snap-0"), &plan)
            .await
            .unwrap_err();
        match err {
            NetError::PartialWritePlan {
                completed_ops,
                last_snapshot_id,
                cause,
            } => {
                assert_eq!(completed_ops, 1);
                assert_eq!(last_snapshot_id.as_deref(), Some("snap-after-op0"));
                assert!(matches!(cause.as_ref(), NetError::Api { status: 500, .. }));
            }
            other => panic!("expected NetError::PartialWritePlan, got {other:?}"),
        }

        // When op 0 itself fails (completed_ops == 0), surface the underlying error unchanged.
        let err0 = client
            .apply_playlist_write_plan(&PlaylistId::from("pl_partial"), Some("snap-0"), &plan)
            .await
            .unwrap_err();
        assert!(matches!(err0, NetError::Api { status: 500, .. }));

        server.abort();
    }

    #[tokio::test]
    async fn transport_recovery_hook_fires_once_after_transport_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let base = format!("http://{addr}/v1");
        let auth = AuthManager::in_memory(Some(valid_token()), None);
        let recoveries = Arc::new(AtomicUsize::new(0));
        let recoveries_c = Arc::clone(&recoveries);
        let client = SpotifyNetClient::with_base_and_concurrency(auth, base, 4)
            .unwrap()
            .with_transport_recovery_hook(move || {
                recoveries_c.fetch_add(1, Ordering::AcqRel);
            });

        // 1. Connection refused produces NetError::Http without firing recovery hook.
        let err = client.list_devices().await.unwrap_err();
        assert!(matches!(err, NetError::Http(_)));
        assert_eq!(recoveries.load(Ordering::Acquire), 0);

        // 2. Bind server on the same port and issue two successful requests; hook fires once.
        let listener = TcpListener::bind(addr).await.unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let body = r#"{"devices":[]}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        assert!(client.list_devices().await.unwrap().is_empty());
        assert_eq!(recoveries.load(Ordering::Acquire), 1);
        assert!(client.list_devices().await.unwrap().is_empty());
        assert_eq!(
            recoveries.load(Ordering::Acquire),
            1,
            "consecutive successful calls must not re-fire the recovery hook"
        );

        server.abort();
    }
}
