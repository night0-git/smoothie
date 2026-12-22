//! Stateful local mock Spotify Web API + OAuth token server for black-box E2E tests.
//!
//! Supports playback, Connect devices, playlists (`snapshot_id` chaining + `/items`), albums,
//! artists, search (`limit <= 10` Personal tier guard), history, library mutations, `GET /me`,
//! single-flight `POST /api/token`, and injectable HTTP 429 / 403 faults.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use url::Url;

/// One recorded HTTP request received by `MockSpotifyServer`.
#[derive(Debug, Clone)]
pub struct RecordedRequest {
    pub method: String,
    pub path: String,
    pub query: String,
    pub headers: HashMap<String, String>,
    pub body: String,
}

/// Mutable state backing `MockSpotifyServer` that tests can inspect or configure on the fly.
#[derive(Debug)]
pub struct SpotifyState {
    pub requests: Vec<RecordedRequest>,
    pub token_refresh_count: usize,
    pub active_device_id: Option<String>,
    pub active_context_uri: Option<String>,
    pub current_track_id: Option<String>,
    /// Server-side upcoming track IDs returned by `GET /v1/me/player/queue` (external queue +
    /// remaining context tracks, updated by `PUT /v1/me/player/play` and `POST /v1/me/player/queue`).
    pub queue_track_ids: Vec<String>,
    pub is_playing: bool,
    pub progress_ms: u64,
    pub shuffle: bool,
    pub repeat_state: String,
    pub volume_pct: u8,
    pub devices: Vec<Value>,
    pub playlists: HashMap<String, MockPlaylist>,
    pub saved_uris: HashSet<String>,
    pub next_429_count: usize,
    pub retry_after_secs: u64,
    pub disallow_remote_volume: bool,
    pub fail_top_with_403: bool,
    pub artificial_delay: Option<Duration>,
}

/// Synthetic playlist stored in `SpotifyState`.
#[derive(Debug, Clone)]
pub struct MockPlaylist {
    pub id: String,
    pub name: String,
    pub owner_name: String,
    pub description: String,
    pub snapshot_id: String,
    pub public: bool,
    pub collaborative: bool,
    pub track_ids: Vec<String>,
}

impl Default for SpotifyState {
    fn default() -> Self {
        let mut playlists = HashMap::new();
        playlists.insert(
            "pl_alpha".to_owned(),
            MockPlaylist {
                id: "pl_alpha".to_owned(),
                name: "Synthetic Alpha Mix".to_owned(),
                owner_name: "synthetic_user".to_owned(),
                description: "Synthetic playlist alpha".to_owned(),
                snapshot_id: "snap_alpha_1".to_owned(),
                public: false,
                collaborative: false,
                track_ids: vec![
                    "trk_001".to_owned(),
                    "trk_002".to_owned(),
                    "trk_003".to_owned(),
                ],
            },
        );
        playlists.insert(
            "pl_beta".to_owned(),
            MockPlaylist {
                id: "pl_beta".to_owned(),
                name: "Synthetic Beta Mix".to_owned(),
                owner_name: "synthetic_user".to_owned(),
                description: "Synthetic playlist beta".to_owned(),
                snapshot_id: "snap_beta_1".to_owned(),
                public: true,
                collaborative: false,
                track_ids: vec!["trk_002".to_owned(), "trk_004".to_owned()],
            },
        );

        Self {
            requests: Vec::new(),
            token_refresh_count: 0,
            active_device_id: Some("remote-phone-1".to_owned()),
            active_context_uri: Some("spotify:playlist:pl_alpha".to_owned()),
            current_track_id: Some("trk_001".to_owned()),
            queue_track_ids: vec!["trk_002".to_owned(), "trk_003".to_owned()],
            is_playing: true,
            progress_ms: 15_000,
            shuffle: false,
            repeat_state: "off".to_owned(),
            volume_pct: 60,
            devices: vec![
                json!({
                    "id": "remote-phone-1",
                    "name": "Synthetic Phone",
                    "type": "Smartphone",
                    "is_active": true,
                    "is_restricted": false,
                    "volume_percent": 60,
                    "supports_volume": false
                }),
                json!({
                    "id": "mock-soloist-dev-1",
                    "name": "Smoothie",
                    "type": "Computer",
                    "is_active": false,
                    "is_restricted": false,
                    "volume_percent": 80,
                    "supports_volume": true
                }),
            ],
            playlists,
            saved_uris: HashSet::from(["spotify:track:trk_001".to_owned()]),
            next_429_count: 0,
            retry_after_secs: 1,
            disallow_remote_volume: false,
            fail_top_with_403: false,
            artificial_delay: None,
        }
    }
}

/// Running local HTTP server emulating Spotify Web API (`/v1/...`) and OAuth `/api/token`.
pub struct MockSpotifyServer {
    addr: SocketAddr,
    state: Arc<Mutex<SpotifyState>>,
    task: JoinHandle<()>,
}

impl MockSpotifyServer {
    /// Starts a new mock Spotify HTTP server on an ephemeral loopback port.
    pub async fn start() -> Self {
        Self::start_with_state(SpotifyState::default()).await
    }

    /// Starts a mock Spotify HTTP server initialized with custom state.
    pub async fn start_with_state(initial: SpotifyState) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock spotify listener");
        let addr = listener.local_addr().expect("mock spotify addr");
        let state = Arc::new(Mutex::new(initial));
        let state_loop = Arc::clone(&state);

        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let st = Arc::clone(&state_loop);
                tokio::spawn(async move {
                    handle_connection(stream, st).await;
                });
            }
        });

        Self { addr, state, task }
    }

    /// Base URL for `SMOOTHIE_SPOTIFY_API_BASE` (`http://127.0.0.1:<port>/v1`).
    pub fn api_base(&self) -> String {
        format!("http://{}/v1", self.addr)
    }

    /// Token refresh URL for `SMOOTHIE_TOKEN_URL` (`http://127.0.0.1:<port>/api/token`).
    pub fn token_url(&self) -> String {
        format!("http://{}/api/token", self.addr)
    }

    /// Shared handle to inspect or mutate mock Spotify state.
    pub fn state(&self) -> Arc<Mutex<SpotifyState>> {
        Arc::clone(&self.state)
    }

    /// Returns total recorded requests matching `path_contains`.
    pub fn count_requests(&self, method: &str, path_contains: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|r| r.method == method && r.path.contains(path_contains))
            .count()
    }

    /// Returns a snapshot of all recorded requests.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state.lock().unwrap().requests.clone()
    }
}

impl Drop for MockSpotifyServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle_connection(mut stream: TcpStream, state: Arc<Mutex<SpotifyState>>) {
    let Ok(req) = read_http_request(&mut stream).await else {
        return;
    };

    let delay = state.lock().unwrap().artificial_delay;
    if let Some(d) = delay {
        tokio::time::sleep(d).await;
    }

    let (status, extra_headers, body) = route_request(&req, &state);
    let mut header_block = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in extra_headers {
        header_block.push_str(&format!("{k}: {v}\r\n"));
    }
    header_block.push_str("\r\n");

    let _ = stream.write_all(header_block.as_bytes()).await;
    let _ = stream.write_all(body.as_bytes()).await;
}

fn route_request(
    req: &RecordedRequest,
    state: &Arc<Mutex<SpotifyState>>,
) -> (&'static str, Vec<(&'static str, String)>, String) {
    let mut st = state.lock().unwrap();
    st.requests.push(req.clone());

    if req.path == "/api/token" && req.method == "POST" {
        st.token_refresh_count += 1;
        let payload = json!({
            "access_token": format!("synthetic-refreshed-token-{}", st.token_refresh_count),
            "token_type": "Bearer",
            "expires_in": 3600,
            "refresh_token": "synthetic-refresh-token",
            "scope": "user-read-playback-state user-modify-playback-state user-top-read"
        });
        return ("200 OK", vec![], payload.to_string());
    }

    if st.next_429_count > 0 {
        st.next_429_count -= 1;
        let retry = st.retry_after_secs.to_string();
        return (
            "429 Too Many Requests",
            vec![("Retry-After", retry)],
            json!({ "error": { "status": 429, "message": "Rate limit exceeded" } }).to_string(),
        );
    }

    // Enforce Spotify's real edge-proxy HTTP 411 behavior on bodyless writes.
    if matches!(req.method.as_str(), "PUT" | "POST" | "PATCH")
        && req.body.is_empty()
        && !req.headers.contains_key("content-length")
    {
        return (
            "411 Length Required",
            vec![],
            json!({ "error": { "status": 411, "message": "Length Required" } }).to_string(),
        );
    }

    let query_params: HashMap<String, String> =
        Url::parse(&format!("http://localhost{}?{}", req.path, req.query))
            .map(|u| {
                u.query_pairs()
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect()
            })
            .unwrap_or_default();

    let path = req.path.as_str();
    match (req.method.as_str(), path) {
        ("GET", "/v1/me") => (
            "200 OK",
            vec![],
            json!({
                "id": "synthetic_user_1",
                "display_name": "Synthetic Listener",
                "images": [{ "url": "https://example.invalid/avatar.jpg" }],
                "product": "premium",
                "country": "US"
            })
            .to_string(),
        ),
        ("GET", "/v1/me/player/devices") => (
            "200 OK",
            vec![],
            json!({ "devices": st.devices }).to_string(),
        ),
        ("GET", "/v1/me/player") => {
            let Some(track_id) = st.current_track_id.clone() else {
                return ("204 No Content", vec![], String::new());
            };
            let device = st
                .active_device_id
                .as_deref()
                .and_then(|id| {
                    st.devices
                        .iter()
                        .find(|d| d.get("id").and_then(Value::as_str) == Some(id))
                        .cloned()
                })
                .unwrap_or(Value::Null);
            let context = st
                .active_context_uri
                .as_ref()
                .map(|uri| json!({ "uri": uri }))
                .unwrap_or(Value::Null);
            let payload = json!({
                "is_playing": st.is_playing,
                "progress_ms": st.progress_ms,
                "timestamp": 1_700_000_000_000i64,
                "shuffle_state": st.shuffle,
                "repeat_state": st.repeat_state,
                "device": device,
                "context": context,
                "item": synthetic_track_json(&track_id),
            });
            ("200 OK", vec![], payload.to_string())
        }
        ("GET", "/v1/me/player/queue") => {
            let current = st
                .current_track_id
                .as_deref()
                .map(synthetic_track_json)
                .unwrap_or(Value::Null);
            let queue: Vec<Value> = st
                .queue_track_ids
                .iter()
                .take(20)
                .map(|id| synthetic_track_json(id))
                .collect();
            (
                "200 OK",
                vec![],
                json!({
                    "currently_playing": current,
                    "queue": queue
                })
                .to_string(),
            )
        }
        ("POST", "/v1/me/player/queue") => {
            if let Some(uri) = query_params.get("uri") {
                st.queue_track_ids
                    .push(uri.trim_start_matches("spotify:track:").to_owned());
            }
            ("204 No Content", vec![], String::new())
        }
        ("PUT", "/v1/me/player") => {
            if let Ok(val) = serde_json::from_str::<Value>(&req.body)
                && let Some(id) = val
                    .get("device_ids")
                    .and_then(Value::as_array)
                    .and_then(|a| a.first())
                    .and_then(Value::as_str)
            {
                st.active_device_id = Some(id.to_owned());
                for d in &mut st.devices {
                    let is_target = d.get("id").and_then(Value::as_str) == Some(id);
                    d["is_active"] = json!(is_target);
                }
            }
            ("204 No Content", vec![], String::new())
        }
        ("PUT", "/v1/me/player/play") => {
            if let Some(dev) = query_params.get("device_id") {
                st.active_device_id = Some(dev.clone());
            } else if st.active_device_id.is_none() {
                return (
                    "404 Not Found",
                    vec![],
                    json!({
                        "error": {
                            "status": 404,
                            "message": "Player command failed: No active device found",
                            "reason": "NO_ACTIVE_DEVICE"
                        }
                    })
                    .to_string(),
                );
            }
            if let Ok(val) = serde_json::from_str::<Value>(&req.body) {
                if let Some(uris) = val.get("uris").and_then(Value::as_array) {
                    let ids: Vec<String> = uris
                        .iter()
                        .filter_map(Value::as_str)
                        .map(|u| u.trim_start_matches("spotify:track:").to_owned())
                        .collect();
                    let offset = val
                        .pointer("/offset/position")
                        .and_then(Value::as_u64)
                        .map(|p| p as usize)
                        .unwrap_or(0);
                    if let Some(curr) = ids.get(offset) {
                        st.current_track_id = Some(curr.clone());
                        st.queue_track_ids = ids.get(offset + 1..).unwrap_or(&[]).to_vec();
                        st.active_context_uri = Some("spotify:webapi:synthetic".to_owned());
                    }
                }
                if let Some(ctx) = val.get("context_uri").and_then(Value::as_str) {
                    st.active_context_uri = Some(ctx.to_owned());
                    if let Some(pl_id) = ctx.strip_prefix("spotify:playlist:")
                        && let Some(pl) = st.playlists.get(pl_id).cloned()
                    {
                        let offset = val
                            .pointer("/offset/position")
                            .and_then(Value::as_u64)
                            .map(|p| p as usize)
                            .unwrap_or(0);
                        if let Some(curr) = pl.track_ids.get(offset) {
                            st.current_track_id = Some(curr.clone());
                            st.queue_track_ids =
                                pl.track_ids.get(offset + 1..).unwrap_or(&[]).to_vec();
                        }
                    }
                }
                if let Some(pos) = val.get("position_ms").and_then(Value::as_u64) {
                    st.progress_ms = pos;
                }
            }
            st.is_playing = true;
            ("204 No Content", vec![], String::new())
        }
        ("PUT", "/v1/me/player/pause") => {
            st.is_playing = false;
            ("204 No Content", vec![], String::new())
        }
        ("POST", "/v1/me/player/next") | ("POST", "/v1/me/player/previous") => {
            ("204 No Content", vec![], String::new())
        }
        ("PUT", "/v1/me/player/seek") => {
            if let Some(pos) = query_params
                .get("position_ms")
                .and_then(|s| s.parse::<u64>().ok())
            {
                st.progress_ms = pos;
            }
            ("204 No Content", vec![], String::new())
        }
        ("PUT", "/v1/me/player/volume") => {
            if st.disallow_remote_volume {
                return (
                    "403 Forbidden",
                    vec![],
                    json!({
                        "error": {
                            "status": 403,
                            "message": "Player command failed: Cannot control device volume",
                            "reason": "VOLUME_CONTROL_DISALLOW"
                        }
                    })
                    .to_string(),
                );
            }
            if let Some(vol) = query_params
                .get("volume_percent")
                .and_then(|s| s.parse::<u8>().ok())
            {
                st.volume_pct = vol.min(100);
            }
            ("204 No Content", vec![], String::new())
        }
        ("PUT", "/v1/me/player/shuffle") => {
            st.shuffle = query_params.get("state").map(String::as_str) == Some("true");
            ("204 No Content", vec![], String::new())
        }
        ("PUT", "/v1/me/player/repeat") => {
            if let Some(mode) = query_params.get("state") {
                st.repeat_state = mode.clone();
            }
            ("204 No Content", vec![], String::new())
        }
        ("GET", "/v1/me/player/recently-played") => (
            "200 OK",
            vec![],
            json!({
                "items": [
                    { "track": synthetic_track_json("trk_001") },
                    { "track": synthetic_track_json("trk_002") }
                ]
            })
            .to_string(),
        ),
        ("GET", "/v1/me/top/tracks") => {
            if st.fail_top_with_403 {
                return (
                    "403 Forbidden",
                    vec![],
                    json!({ "error": { "status": 403, "message": "missing user-top-read" } })
                        .to_string(),
                );
            }
            (
                "200 OK",
                vec![],
                json!({ "items": [synthetic_track_json("trk_003")] }).to_string(),
            )
        }
        ("GET", "/v1/me/top/artists") => {
            if st.fail_top_with_403 {
                return (
                    "403 Forbidden",
                    vec![],
                    json!({ "error": { "status": 403, "message": "missing user-top-read" } })
                        .to_string(),
                );
            }
            (
                "200 OK",
                vec![],
                json!({ "items": [synthetic_artist_json("art_001")] }).to_string(),
            )
        }
        ("GET", "/v1/me/albums") => (
            "200 OK",
            vec![],
            json!({
                "items": [{ "album": synthetic_album_json("alb_001") }]
            })
            .to_string(),
        ),
        ("GET", "/v1/me/following") => (
            "200 OK",
            vec![],
            json!({
                "artists": {
                    "items": [synthetic_artist_json("art_001")],
                    "cursors": { "after": "art_001" }
                }
            })
            .to_string(),
        ),
        ("GET", "/v1/me/tracks") => (
            "200 OK",
            vec![],
            json!({
                "items": [{
                    "added_at": "2026-01-01T00:00:00Z",
                    "track": synthetic_track_json("trk_001")
                }],
                "next": null
            })
            .to_string(),
        ),
        ("PUT", "/v1/me/library") => {
            if let Some(uris) = query_params.get("uris") {
                for u in uris.split(',').filter(|s| !s.is_empty()) {
                    st.saved_uris.insert(u.to_owned());
                }
            }
            ("200 OK", vec![], String::new())
        }
        ("DELETE", "/v1/me/library") => {
            if let Some(uris) = query_params.get("uris") {
                for u in uris.split(',').filter(|s| !s.is_empty()) {
                    st.saved_uris.remove(u);
                }
            }
            ("200 OK", vec![], String::new())
        }
        ("GET", "/v1/me/library/contains") => {
            let flags: Vec<bool> = query_params
                .get("uris")
                .map(|uris| {
                    uris.split(',')
                        .filter(|s| !s.is_empty())
                        .map(|u| st.saved_uris.contains(u))
                        .collect()
                })
                .unwrap_or_default();
            ("200 OK", vec![], json!(flags).to_string())
        }
        ("GET", "/v1/me/playlists") => {
            let mut list: Vec<&MockPlaylist> = st.playlists.values().collect();
            list.sort_by(|a, b| a.id.cmp(&b.id));
            let items: Vec<Value> = list.into_iter().map(playlist_meta_json).collect();
            (
                "200 OK",
                vec![],
                json!({ "items": items, "next": null }).to_string(),
            )
        }
        ("POST", "/v1/me/playlists") => {
            let body: Value = serde_json::from_str(&req.body).unwrap_or(Value::Null);
            let id = format!("pl_created_{}", st.playlists.len() + 1);
            let pl = MockPlaylist {
                id: id.clone(),
                name: body
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("Synthetic Created")
                    .to_owned(),
                owner_name: "synthetic_user".to_owned(),
                description: body
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
                snapshot_id: format!("snap_{id}_1"),
                public: body.get("public").and_then(Value::as_bool).unwrap_or(false),
                collaborative: false,
                track_ids: Vec::new(),
            };
            let json_out = playlist_meta_json(&pl);
            st.playlists.insert(id, pl);
            ("201 Created", vec![], json_out.to_string())
        }
        ("GET", "/v1/search") => {
            let limit = query_params
                .get("limit")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(10);
            if limit > 10 {
                return (
                    "400 Bad Request",
                    vec![],
                    json!({ "error": { "status": 400, "message": "Invalid limit" } }).to_string(),
                );
            }
            let pl_json = st
                .playlists
                .values()
                .next()
                .map(playlist_meta_json)
                .unwrap_or(Value::Null);
            (
                "200 OK",
                vec![],
                json!({
                    "tracks": { "items": [synthetic_track_json("trk_001")] },
                    "albums": { "items": [synthetic_album_json("alb_001")] },
                    "artists": { "items": [synthetic_artist_json("art_001")] },
                    "playlists": { "items": [pl_json] }
                })
                .to_string(),
            )
        }
        _ => route_dynamic_path(&req.method, path, &req.body, &mut st),
    }
}

fn route_dynamic_path(
    method: &str,
    path: &str,
    body: &str,
    st: &mut SpotifyState,
) -> (&'static str, Vec<(&'static str, String)>, String) {
    if let Some(track_id) = path.strip_prefix("/v1/tracks/")
        && method == "GET"
    {
        if track_id == "missing" {
            return (
                "404 Not Found",
                vec![],
                json!({ "error": { "status": 404, "message": "track not found" } }).to_string(),
            );
        }
        return ("200 OK", vec![], synthetic_track_json(track_id).to_string());
    }

    if let Some(rest) = path.strip_prefix("/v1/albums/")
        && method == "GET"
    {
        if rest.ends_with("/tracks") {
            return (
                "200 OK",
                vec![],
                json!({
                    "items": [synthetic_track_json("trk_001")],
                    "next": null
                })
                .to_string(),
            );
        }
        let mut alb = synthetic_album_json(rest);
        alb["album_type"] = json!("album");
        alb["label"] = json!("Synthetic Records");
        alb["tracks"] = json!({
            "items": [synthetic_track_json("trk_001"), synthetic_track_json("trk_002")],
            "next": null
        });
        return ("200 OK", vec![], alb.to_string());
    }

    if let Some(rest) = path.strip_prefix("/v1/artists/")
        && method == "GET"
    {
        if rest.ends_with("/albums") {
            return (
                "200 OK",
                vec![],
                json!({ "items": [synthetic_album_json("alb_001")] }).to_string(),
            );
        }
        return ("200 OK", vec![], synthetic_artist_json(rest).to_string());
    }

    if let Some(rest) = path.strip_prefix("/v1/playlists/") {
        if let Some(pl_id) = rest.strip_suffix("/items") {
            return handle_playlist_items(method, pl_id, body, st);
        }
        if method == "GET" {
            let Some(pl) = st.playlists.get(rest) else {
                return (
                    "404 Not Found",
                    vec![],
                    json!({ "error": { "status": 404, "message": "playlist not found" } })
                        .to_string(),
                );
            };
            return ("200 OK", vec![], playlist_meta_json(pl).to_string());
        }
        if method == "PUT" {
            if let Some(pl) = st.playlists.get_mut(rest)
                && let Ok(val) = serde_json::from_str::<Value>(body)
            {
                if let Some(n) = val.get("name").and_then(Value::as_str) {
                    pl.name = n.to_owned();
                }
                if let Some(d) = val.get("description").and_then(Value::as_str) {
                    pl.description = d.to_owned();
                }
                if let Some(p) = val.get("public").and_then(Value::as_bool) {
                    pl.public = p;
                }
            }
            return ("200 OK", vec![], String::new());
        }
    }

    (
        "404 Not Found",
        vec![],
        json!({ "error": { "status": 404, "message": format!("unhandled {method} {path}") } })
            .to_string(),
    )
}

fn handle_playlist_items(
    method: &str,
    pl_id: &str,
    body: &str,
    st: &mut SpotifyState,
) -> (&'static str, Vec<(&'static str, String)>, String) {
    let Some(pl) = st.playlists.get_mut(pl_id) else {
        return (
            "404 Not Found",
            vec![],
            json!({ "error": { "status": 404, "message": "playlist not found" } }).to_string(),
        );
    };

    match method {
        "GET" => {
            let items: Vec<Value> = pl
                .track_ids
                .iter()
                .map(|tid| {
                    json!({
                        "added_at": "2026-01-01T00:00:00Z",
                        "is_local": false,
                        "item": synthetic_track_json(tid),
                    })
                })
                .collect();
            (
                "200 OK",
                vec![],
                json!({
                    "total": items.len(),
                    "next": null,
                    "items": items
                })
                .to_string(),
            )
        }
        "POST" | "PUT" | "DELETE" => {
            let val: Value = serde_json::from_str(body).unwrap_or(Value::Null);
            if method == "PUT"
                && let Some(uris) = val.get("uris").and_then(Value::as_array)
            {
                pl.track_ids = uris
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|u| u.trim_start_matches("spotify:track:").to_owned())
                    .collect();
            } else if method == "POST"
                && let Some(uris) = val.get("uris").and_then(Value::as_array)
            {
                let pos = val
                    .get("position")
                    .and_then(Value::as_u64)
                    .map(|p| p as usize)
                    .unwrap_or(pl.track_ids.len())
                    .min(pl.track_ids.len());
                let added: Vec<String> = uris
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|u| u.trim_start_matches("spotify:track:").to_owned())
                    .collect();
                pl.track_ids.splice(pos..pos, added);
            } else if method == "DELETE"
                && let Some(items) = val.get("items").and_then(Value::as_array)
            {
                let to_remove: HashSet<String> = items
                    .iter()
                    .filter_map(|v| v.get("uri").and_then(Value::as_str))
                    .map(|u| u.trim_start_matches("spotify:track:").to_owned())
                    .collect();
                pl.track_ids.retain(|id| !to_remove.contains(id));
            }
            pl.snapshot_id = format!("{}_next", pl.snapshot_id);
            (
                "200 OK",
                vec![],
                json!({ "snapshot_id": pl.snapshot_id }).to_string(),
            )
        }
        _ => ("405 Method Not Allowed", vec![], String::new()),
    }
}

fn playlist_meta_json(pl: &MockPlaylist) -> Value {
    json!({
        "id": pl.id,
        "name": pl.name,
        "description": pl.description,
        "owner": { "display_name": pl.owner_name, "id": pl.owner_name },
        "snapshot_id": pl.snapshot_id,
        "public": pl.public,
        "collaborative": pl.collaborative,
        "images": [{ "url": format!("https://example.invalid/{}.jpg", pl.id) }],
        "items": { "total": pl.track_ids.len() },
        "tracks": { "total": pl.track_ids.len() }
    })
}

/// Builds a synthetic Spotify track JSON object matching 2026 Personal Web API fields.
pub fn synthetic_track_json(id: &str) -> Value {
    json!({
        "id": id,
        "uri": format!("spotify:track:{id}"),
        "external_ids": { "isrc": format!("US-SYN-26-{id}") },
        "name": format!("Synthetic Track {id}"),
        "duration_ms": 180_000,
        "explicit": false,
        "album": {
            "id": "alb_001",
            "name": "Synthetic Album",
            "release_date": "2026-01-01",
            "images": [{ "url": "https://example.invalid/alb_001.jpg" }]
        },
        "artists": [{
            "id": "art_001",
            "name": "Synthetic Artist"
        }]
    })
}

/// Builds a synthetic Spotify album JSON object.
pub fn synthetic_album_json(id: &str) -> Value {
    json!({
        "id": id,
        "name": format!("Synthetic Album {id}"),
        "artists": [{ "id": "art_001", "name": "Synthetic Artist" }],
        "release_date": "2026-01-01",
        "total_tracks": 2,
        "images": [{ "url": format!("https://example.invalid/{id}.jpg") }]
    })
}

/// Builds a synthetic Spotify artist JSON object.
pub fn synthetic_artist_json(id: &str) -> Value {
    json!({
        "id": id,
        "name": format!("Synthetic Artist {id}"),
        "images": [{ "url": format!("https://example.invalid/{id}.jpg") }]
    })
}

async fn read_http_request(stream: &mut TcpStream) -> std::io::Result<RecordedRequest> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "eof before headers",
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };

    let header_str = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_str.lines();
    let req_line = lines.next().unwrap_or("");
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_owned();
    let raw_target = parts.next().unwrap_or("/");
    let (path, query) = match raw_target.split_once('?') {
        Some((p, q)) => (p.to_owned(), q.to_owned()),
        None => (raw_target.to_owned(), String::new()),
    };

    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }

    let content_len = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body_bytes = buf[header_end + 4..].to_vec();
    while body_bytes.len() < content_len {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        body_bytes.extend_from_slice(&chunk[..n]);
    }
    body_bytes.truncate(content_len);

    Ok(RecordedRequest {
        method,
        path,
        query,
        headers,
        body: String::from_utf8_lossy(&body_bytes).into_owned(),
    })
}
