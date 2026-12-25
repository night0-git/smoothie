//! Live E2E harness driving real `smoothied`, real Spotify Soloist, and real Spotify Web API,
//! paired with an independent `SpotifyGroundTruth` verifier and `LogInspector`.

use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use smoothie_protocol::{
    Command, DaemonHandle, DeviceId, Event, EventStream, RepeatMode, ResponseData, SyncState,
    TrackUri,
};
use tokio::sync::Mutex;

use crate::harness::{
    CtlOutput, DaemonProcess, DaemonSpawnConfig, TestEnv, read_logs_in_dir, run_ctl, wait_for_event,
};

const SPOTIFY_API_BASE: &str = "https://api.spotify.com/v1";
const SPOTIFY_TOKEN_URL: &str = "https://accounts.spotify.com/api/token";
const TOKEN_REFRESH_MARGIN_SECS: u64 = 120;
const GROUND_TRUTH_POLL_INTERVAL: Duration = Duration::from_millis(400);

/// Environment variable overriding the seed directory containing `webapi-token.json` and
/// `soloist-data/`. Falls back to the daemon's standard platform data directory.
pub const E2E_SEED_DIR_ENV: &str = "SMOOTHIE_E2E_SEED_DIR";

/// Live Spotify playback state queried directly from `GET /me/player`, independent of `smoothied`.
#[derive(Debug, Clone)]
pub struct LivePlaybackTruth {
    pub is_playing: bool,
    pub device_id: Option<String>,
    pub device_name: Option<String>,
    pub volume_pct: Option<u8>,
    pub shuffle_state: bool,
    pub repeat_state: RepeatMode,
    pub progress_ms: u64,
    pub context_uri: Option<String>,
    pub track_uri: Option<String>,
}

/// Live Connect device entry queried directly from `GET /me/player/devices`.
#[derive(Debug, Clone)]
pub struct LiveDeviceTruth {
    pub id: String,
    pub name: String,
    pub is_active: bool,
    pub is_restricted: bool,
    pub volume_pct: Option<u8>,
}

/// Live queue snapshot queried directly from `GET /me/player/queue`.
#[derive(Debug, Clone)]
pub struct LiveQueueTruth {
    pub current_uri: Option<String>,
    pub upcoming_uris: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredToken {
    client_id: String,
    access_token: String,
    refresh_token: String,
    expires_at_epoch: u64,
    #[serde(default)]
    scope: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RefreshResponse {
    access_token: String,
    refresh_token: Option<String>,
    expires_in: u64,
    #[serde(default)]
    scope: Option<String>,
}

/// Independent Spotify Web API client used as ground truth so live E2E tests never trust
/// `smoothied` or `smoothie-ctl` as their own oracle.
#[derive(Clone)]
pub struct SpotifyGroundTruth {
    http: Client,
    token_path: PathBuf,
    token: Arc<Mutex<StoredToken>>,
}

impl SpotifyGroundTruth {
    /// Loads OAuth credentials from `token_path` (inside the isolated temp test directory).
    pub fn open(token_path: PathBuf) -> Result<Self, String> {
        let raw = fs::read_to_string(&token_path)
            .map_err(|e| format!("failed reading {}: {e}", token_path.display()))?;
        let token: StoredToken = serde_json::from_str(&raw)
            .map_err(|e| format!("failed parsing {}: {e}", token_path.display()))?;
        let http = Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .map_err(|e| format!("failed creating ground-truth HTTP client: {e}"))?;
        Ok(Self {
            http,
            token_path,
            token: Arc::new(Mutex::new(token)),
        })
    }

    async fn bearer(&self) -> Result<String, String> {
        let mut guard = self.token.lock().await;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        if guard.expires_at_epoch > now.saturating_add(TOKEN_REFRESH_MARGIN_SECS) {
            return Ok(guard.access_token.clone());
        }

        let resp = self
            .http
            .post(SPOTIFY_TOKEN_URL)
            .form(&[
                ("client_id", guard.client_id.as_str()),
                ("grant_type", "refresh_token"),
                ("refresh_token", guard.refresh_token.as_str()),
            ])
            .send()
            .await
            .map_err(|e| format!("ground-truth token refresh failed: {e}"))?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| format!("read refresh body: {e}"))?;
        if !status.is_success() {
            return Err(format!("ground-truth token refresh HTTP {status}: {body}"));
        }
        let parsed: RefreshResponse = serde_json::from_str(&body)
            .map_err(|e| format!("parse token refresh response: {e}"))?;
        guard.access_token = parsed.access_token;
        if let Some(rt) = parsed.refresh_token {
            guard.refresh_token = rt;
        }
        if let Some(sc) = parsed.scope {
            guard.scope = Some(sc);
        }
        guard.expires_at_epoch = now.saturating_add(parsed.expires_in);
        if let Ok(json_str) = serde_json::to_string_pretty(&*guard) {
            let _ = fs::write(&self.token_path, json_str);
        }
        Ok(guard.access_token.clone())
    }

    async fn get_json(&self, path: &str) -> Result<(u16, Value), String> {
        let token = self.bearer().await?;
        let url = format!("{SPOTIFY_API_BASE}{path}");
        let resp = self
            .http
            .get(&url)
            .bearer_auth(&token)
            .send()
            .await
            .map_err(|e| format!("GET {path} failed: {e}"))?;
        let status = resp.status().as_u16();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("read GET {path} body: {e}"))?;
        if status == 204 || text.trim().is_empty() {
            return Ok((status, Value::Null));
        }
        if !(200..300).contains(&status) {
            return Err(format!("GET {path} returned HTTP {status}: {text}"));
        }
        let val = serde_json::from_str(&text)
            .map_err(|e| format!("parse GET {path} JSON failed: {e}"))?;
        Ok((status, val))
    }

    async fn put_json(&self, path: &str, body: Option<&Value>) -> Result<u16, String> {
        let token = self.bearer().await?;
        let url = format!("{SPOTIFY_API_BASE}{path}");
        let mut req = self.http.put(&url).bearer_auth(&token);
        if let Some(payload) = body {
            req = req.json(payload);
        } else {
            req = req.header(reqwest::header::CONTENT_LENGTH, "0");
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("PUT {path} failed: {e}"))?;
        let status = resp.status().as_u16();
        let text = resp.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(format!("PUT {path} returned HTTP {status}: {text}"));
        }
        Ok(status)
    }

    /// Queries `GET /me/player?market=from_token` directly.
    pub async fn get_playback(&self) -> Result<Option<LivePlaybackTruth>, String> {
        let (status, val) = self.get_json("/me/player?market=from_token").await?;
        if status == 204 || val.is_null() {
            return Ok(None);
        }
        let repeat_state = match val.get("repeat_state").and_then(Value::as_str) {
            Some("context") => RepeatMode::Context,
            Some("track") => RepeatMode::Track,
            _ => RepeatMode::Off,
        };
        let device = val.get("device");
        Ok(Some(LivePlaybackTruth {
            is_playing: val
                .get("is_playing")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            device_id: device
                .and_then(|d| d.get("id"))
                .and_then(Value::as_str)
                .map(str::to_owned),
            device_name: device
                .and_then(|d| d.get("name"))
                .and_then(Value::as_str)
                .map(str::to_owned),
            volume_pct: device
                .and_then(|d| d.get("volume_percent"))
                .and_then(Value::as_u64)
                .map(|v| v.min(100) as u8),
            shuffle_state: val
                .get("shuffle_state")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            repeat_state,
            progress_ms: val.get("progress_ms").and_then(Value::as_u64).unwrap_or(0),
            context_uri: val
                .get("context")
                .and_then(|c| c.get("uri"))
                .and_then(Value::as_str)
                .map(str::to_owned),
            track_uri: val
                .get("item")
                .and_then(|i| i.get("uri"))
                .and_then(Value::as_str)
                .map(str::to_owned),
        }))
    }

    /// Queries `GET /me/player/devices` directly.
    pub async fn get_devices(&self) -> Result<Vec<LiveDeviceTruth>, String> {
        let (_, val) = self.get_json("/me/player/devices").await?;
        let devices = val
            .get("devices")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|d| {
                        Some(LiveDeviceTruth {
                            id: d.get("id")?.as_str()?.to_owned(),
                            name: d
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_owned(),
                            is_active: d.get("is_active").and_then(Value::as_bool).unwrap_or(false),
                            is_restricted: d
                                .get("is_restricted")
                                .and_then(Value::as_bool)
                                .unwrap_or(false),
                            volume_pct: d
                                .get("volume_percent")
                                .and_then(Value::as_u64)
                                .map(|v| v.min(100) as u8),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(devices)
    }

    /// Queries `GET /me/player/queue` directly.
    pub async fn get_queue(&self) -> Result<LiveQueueTruth, String> {
        let (_, val) = self.get_json("/me/player/queue").await?;
        let current_uri = val
            .get("currently_playing")
            .and_then(|i| i.get("uri"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let upcoming_uris = val
            .get("queue")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|i| i.get("uri").and_then(Value::as_str).map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        Ok(LiveQueueTruth {
            current_uri,
            upcoming_uris,
        })
    }

    /// Polls `GET /me/player` until `predicate` returns `true` or `timeout` elapses.
    pub async fn wait_playback(
        &self,
        timeout: Duration,
        label: &str,
        mut predicate: impl FnMut(&LivePlaybackTruth) -> bool,
    ) -> LivePlaybackTruth {
        let deadline = Instant::now() + timeout;
        loop {
            let last = match self.get_playback().await {
                Ok(Some(pb)) if predicate(&pb) => return pb,
                Ok(pb) => pb,
                Err(err) => {
                    panic!("ground-truth GET /me/player failed while waiting ({label}): {err}")
                }
            };
            assert!(
                Instant::now() < deadline,
                "timed out waiting for Spotify ground truth ({label}); last={last:?}"
            );
            tokio::time::sleep(GROUND_TRUTH_POLL_INTERVAL).await;
        }
    }

    /// Directly calls `PUT /me/player/shuffle` bypassing `smoothied` to seed external Spotify state.
    pub async fn set_shuffle_direct(&self, device_id: &str, enabled: bool) -> Result<(), String> {
        let path = format!("/me/player/shuffle?state={enabled}&device_id={device_id}");
        self.put_json(&path, None).await?;
        Ok(())
    }

    /// Directly calls `PUT /me/player/play` bypassing `smoothied` to seed external Spotify state.
    pub async fn play_uris_direct(&self, device_id: &str, uris: &[String]) -> Result<(), String> {
        let path = format!("/me/player/play?device_id={device_id}");
        let body = json!({
            "uris": uris,
            "offset": { "position": 0 },
            "position_ms": 0
        });
        self.put_json(&path, Some(&body)).await?;
        Ok(())
    }

    /// Dynamically discovers playable track URIs from the signed-in user's own Liked Songs or
    /// playlists so tests never hardcode real catalog URIs in source code.
    pub async fn sample_playable_tracks(&self, min_count: usize) -> Result<Vec<String>, String> {
        let mut uris = Vec::new();
        if let Ok((_, val)) = self.get_json("/me/tracks?limit=20&market=from_token").await
            && let Some(items) = val.get("items").and_then(Value::as_array)
        {
            for entry in items {
                let Some(track) = entry.get("track") else {
                    continue;
                };
                if track.get("is_playable").and_then(Value::as_bool) == Some(false)
                    || track.get("is_local").and_then(Value::as_bool) == Some(true)
                {
                    continue;
                }
                if let Some(uri) = track.get("uri").and_then(Value::as_str)
                    && uri.starts_with("spotify:track:")
                    && !uris.iter().any(|u| u == uri)
                {
                    uris.push(uri.to_owned());
                }
            }
        }
        if uris.len() >= min_count {
            return Ok(uris);
        }

        // Fallback: sample from the user's playlists if Liked Songs has fewer than `min_count`.
        if let Ok((_, pl_val)) = self.get_json("/me/playlists?limit=10").await
            && let Some(playlists) = pl_val.get("items").and_then(Value::as_array)
        {
            for pl in playlists {
                let Some(id) = pl.get("id").and_then(Value::as_str) else {
                    continue;
                };
                let path = format!("/playlists/{id}/items?limit=20&market=from_token");
                if let Ok((_, items_val)) = self.get_json(&path).await
                    && let Some(items) = items_val.get("items").and_then(Value::as_array)
                {
                    for entry in items {
                        let item = entry.get("item").or_else(|| entry.get("track"));
                        let Some(track) = item else {
                            continue;
                        };
                        if track.get("is_playable").and_then(Value::as_bool) == Some(false)
                            || track.get("is_local").and_then(Value::as_bool) == Some(true)
                        {
                            continue;
                        }
                        if let Some(uri) = track.get("uri").and_then(Value::as_str)
                            && uri.starts_with("spotify:track:")
                            && !uris.iter().any(|u| u == uri)
                        {
                            uris.push(uri.to_owned());
                        }
                    }
                }
                if uris.len() >= min_count {
                    return Ok(uris);
                }
            }
        }

        Err(format!(
            "need at least {min_count} playable tracks in the test account's library (found {})",
            uris.len()
        ))
    }

    /// Finds a user playlist context URI (`spotify:playlist:<id>`) with at least `min_tracks`
    /// playable tracks.
    pub async fn sample_playable_playlist(
        &self,
        min_tracks: usize,
    ) -> Result<(String, Vec<String>), String> {
        let (_, pl_val) = self.get_json("/me/playlists?limit=20").await?;
        let playlists = pl_val
            .get("items")
            .and_then(Value::as_array)
            .ok_or_else(|| "GET /me/playlists returned no items".to_owned())?;

        for pl in playlists {
            let Some(id) = pl.get("id").and_then(Value::as_str) else {
                continue;
            };
            let path = format!("/playlists/{id}/items?limit=20&market=from_token");
            let Ok((_, items_val)) = self.get_json(&path).await else {
                continue;
            };
            let Some(items) = items_val.get("items").and_then(Value::as_array) else {
                continue;
            };
            let mut uris = Vec::new();
            for entry in items {
                let item = entry.get("item").or_else(|| entry.get("track"));
                let Some(track) = item else {
                    continue;
                };
                if track.get("is_playable").and_then(Value::as_bool) == Some(false)
                    || track.get("is_local").and_then(Value::as_bool) == Some(true)
                {
                    continue;
                }
                if let Some(uri) = track.get("uri").and_then(Value::as_str)
                    && uri.starts_with("spotify:track:")
                {
                    uris.push(uri.to_owned());
                }
            }
            if uris.len() >= min_tracks {
                return Ok((format!("spotify:playlist:{id}"), uris));
            }
        }

        Err(format!(
            "no playlist with at least {min_tracks} playable tracks found in test account"
        ))
    }
}

/// Structured reader over `smoothied`'s rotating log files under `<data_dir>/logs/`.
#[derive(Debug, Clone)]
pub struct LogInspector {
    content: String,
}

impl LogInspector {
    /// Loads all rotating log files currently present in `log_dir`.
    pub fn from_dir(log_dir: &Path) -> Self {
        Self {
            content: read_logs_in_dir(log_dir),
        }
    }

    /// Returns raw concatenated log contents.
    pub fn raw(&self) -> &str {
        &self.content
    }

    /// Asserts that `needle` appears at least once in the daemon logs.
    pub fn assert_contains(&self, needle: &str) {
        assert!(
            self.content.contains(needle),
            "expected daemon logs to contain {needle:?}, got:\n{}",
            self.content
        );
    }

    /// Asserts that zero `ERROR` lines were emitted by `smoothied` during the test.
    pub fn assert_no_errors(&self) {
        let errors: Vec<&str> = self
            .content
            .lines()
            .filter(|line| line.contains(" ERROR "))
            .collect();
        assert!(
            errors.is_empty(),
            "unexpected ERROR lines in smoothied log:\n{}",
            errors.join("\n")
        );
    }

    /// Returns the last `n` lines of the log, each truncated to `max_chars` for concise panic
    /// summaries.
    pub fn tail(&self, n: usize, max_chars: usize) -> String {
        let lines: Vec<&str> = self.content.lines().collect();
        let start = lines.len().saturating_sub(n);
        lines[start..]
            .iter()
            .map(|line| {
                let mut chars = line.chars();
                let prefix: String = chars.by_ref().take(max_chars).collect();
                if chars.next().is_some() {
                    format!("{prefix}...")
                } else {
                    prefix
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
    /// Returns every log line containing `needle`.
    pub fn lines_matching(&self, needle: &str) -> Vec<&str> {
        self.content
            .lines()
            .filter(|line| line.contains(needle))
            .collect()
    }
}

/// Live E2E session running real `smoothied` + real Spotify Soloist in an isolated temp directory
/// seeded from `.env` or the daemon's standard data directory.
pub struct LiveSession {
    pub daemon: DaemonProcess,
    pub handle: DaemonHandle,
    pub events: EventStream,
    pub truth: SpotifyGroundTruth,
    pub local_device_id: DeviceId,
    // Declared last so `daemon` is stopped before `TestEnv::drop` saves failure logs and cleans up.
    pub env: TestEnv,
}

impl LiveSession {
    /// Boots a real `smoothied` + paired Soloist session and waits until Soloist is both
    /// connected locally and visible in Spotify Connect (`GET /me/player/devices`).
    pub async fn start(label: &str) -> Self {
        let dotenv = load_workspace_dotenv();
        let seed_dir = resolve_seed_dir(&dotenv);

        let token_src = seed_dir.join("webapi-token.json");
        let soloist_src = seed_dir.join("soloist-data");
        assert!(
            token_src.is_file(),
            "missing OAuth token at {} (run `smoothie-ctl auth` or set {E2E_SEED_DIR_ENV} in .env)",
            token_src.display()
        );
        assert!(
            soloist_src.is_dir(),
            "missing paired Soloist data at {} (run `smoothied --pair-soloist` or set {E2E_SEED_DIR_ENV} in .env)",
            soloist_src.display()
        );

        let env = TestEnv::new(label);
        fs::copy(&token_src, env.data_dir.join("webapi-token.json"))
            .expect("copy seed webapi-token.json into isolated test dir");
        copy_dir_recursive(&soloist_src, &env.data_dir.join("soloist-data"))
            .expect("copy seed soloist-data into isolated test dir");

        // Reuse managed Soloist builds if already present in seed_dir so live tests stay fast.
        let builds_src = seed_dir.join("soloist").join("builds");
        if builds_src.is_dir() {
            let _ = copy_dir_recursive(&builds_src, &env.data_dir.join("soloist").join("builds"));
        }

        let truth = SpotifyGroundTruth::open(env.data_dir.join("webapi-token.json"))
            .expect("initialize SpotifyGroundTruth");

        let mut extra_env = HashMap::new();
        // Capture full WS/HTTP/sync trace in rotating logs for post-test log verification.
        extra_env.insert(
            "SMOOTHIE_LOG".to_owned(),
            "smoothie_daemon=debug,daemon=debug,daemon::ws=trace,warn".to_owned(),
        );
        if let Some(cid) = resolve_env_key(&dotenv, "SPOTIFY_CLIENT_ID") {
            extra_env.insert("SPOTIFY_CLIENT_ID".to_owned(), cid);
        }
        if let Some(uri) = resolve_env_key(&dotenv, "SPOTIFY_REDIRECT_URI") {
            extra_env.insert("SPOTIFY_REDIRECT_URI".to_owned(), uri);
        }

        let cfg = DaemonSpawnConfig {
            soloist_bin: resolve_env_key(&dotenv, "SOLOIST_BIN").map(PathBuf::from),
            soloist_key: resolve_env_key(&dotenv, "SPOTIFY_SOLOIST_KEY"),
            device_name: Some("Smoothie Live E2E".to_owned()),
            enable_soloist: true,
            auto_sync_on_start: false,
            verbose: false,
            extra_env,
        };

        let daemon = DaemonProcess::spawn(&env, cfg).await;
        let (handle, mut events) = env.connect_client("live-e2e").await.split();

        let local_device_id = if let Some(id) =
            handle.initial_snapshot().health.soloist_device_id.clone()
            && handle.initial_snapshot().health.soloist_connected
        {
            id
        } else {
            wait_for_event(&mut events, Duration::from_secs(20), |ev| match ev {
                Event::HealthChanged(h) if h.soloist_connected => h.soloist_device_id.clone(),
                _ => None,
            })
            .await
        };

        // Wait until Spotify Connect's real device list sees our Soloist instance.
        let reg_deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let devices = truth
                .get_devices()
                .await
                .expect("ground-truth GET /me/player/devices");
            if devices.iter().any(|d| d.id == local_device_id.as_str()) {
                break;
            }
            assert!(
                Instant::now() < reg_deadline,
                "Soloist device {} did not appear in Spotify Connect within 20s; log tail:\n{}",
                local_device_id,
                LogInspector::from_dir(&env.data_dir.join("logs")).tail(20, 240)
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        Self {
            env,
            daemon,
            handle,
            events,
            truth,
            local_device_id,
        }
    }

    /// Ensures local Soloist is the active Connect target (claiming playback away from any
    /// already-active remote device like a phone) before running local playback assertions.
    pub async fn ensure_local_active(&mut self) {
        let _ = self.handle.request(Command::ReconcileNow).await;
        let (_, snap_resp) = self
            .handle
            .request(Command::GetSnapshot)
            .await
            .expect("GetSnapshot failed");
        let sync_state = match snap_resp {
            ResponseData::Snapshot(s) => s.sync_state,
            other => panic!("unexpected snapshot reply: {other:?}"),
        };

        if sync_state == SyncState::RemoteActive {
            let (_, ack) = self
                .handle
                .request(Command::ClaimLocal)
                .await
                .expect("ClaimLocal failed");
            assert!(matches!(ack, ResponseData::Ack));

            // Wait until smoothied confirms LocalActive (is_active: true from Soloist).
            let deadline = Instant::now() + Duration::from_secs(12);
            loop {
                let (_, resp) = self.handle.request(Command::GetSnapshot).await.unwrap();
                if let ResponseData::Snapshot(s) = resp
                    && s.sync_state == SyncState::LocalActive
                {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for ClaimLocal -> LocalActive; log tail:\n{}",
                    self.logs().tail(20, 240)
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            let _ = self.handle.request(Command::SetVolume { pct: 0 }).await;
        }
    }

    /// Starts playback of `uris` on this session's local Soloist at volume 0 so live tests never
    /// blast audio through host speakers.
    pub async fn start_muted_playback(&mut self, uris: &[String]) {
        self.ensure_local_active().await;
        let track_uris: Vec<TrackUri> = uris.iter().cloned().map(TrackUri::from).collect();
        let (_, resp) = self
            .handle
            .request(Command::PlayTracks {
                uris: track_uris,
                offset: 0,
                position_ms: 0,
            })
            .await
            .expect("PlayTracks IPC failed");
        assert!(matches!(resp, ResponseData::Ack));

        let local_id = self.local_device_id.as_str().to_owned();
        self.truth
            .wait_playback(Duration::from_secs(12), "local soloist active", |pb| {
                pb.device_id.as_deref() == Some(local_id.as_str()) && pb.is_playing
            })
            .await;

        let _ = self.handle.request(Command::SetVolume { pct: 0 }).await;
    }

    /// Runs the real `smoothie-ctl` binary against this live daemon.
    pub async fn ctl(&self, args: &[&str]) -> CtlOutput {
        let mut full_args = vec!["--no-spawn"];
        full_args.extend_from_slice(args);
        run_ctl(&self.env, &full_args, &[]).await
    }

    /// Runs `smoothie-ctl --no-spawn --json <args>` and parses stdout JSON.
    pub async fn ctl_json(&self, args: &[&str]) -> Value {
        let mut full_args = vec!["--no-spawn", "--json"];
        full_args.extend_from_slice(args);
        let out = run_ctl(&self.env, &full_args, &[]).await;
        assert!(
            out.success,
            "smoothie-ctl {:?} failed (code {:?}): {}",
            args, out.code, out.stderr
        );
        serde_json::from_str(&out.stdout).unwrap_or_else(|e| {
            panic!(
                "invalid JSON from smoothie-ctl {:?}: {e}\n{}",
                args, out.stdout
            )
        })
    }

    /// Reads the daemon's current rotating log files.
    pub fn logs(&self) -> LogInspector {
        LogInspector::from_dir(&self.env.data_dir.join("logs"))
    }

    /// Cleanly pauses playback, shuts down `smoothied`, waits for log flush, and returns the
    /// final `LogInspector`.
    pub async fn shutdown(mut self) -> LogInspector {
        let _ = self.handle.request(Command::Pause).await;
        let _ = self.handle.request(Command::ShutdownDaemon).await;
        let status = self.daemon.wait_exit(Duration::from_secs(10)).await;
        assert!(status.success(), "smoothied exited with {status}");
        self.logs()
    }
}

fn resolve_seed_dir(dotenv: &HashMap<String, String>) -> PathBuf {
    if let Some(dir) = resolve_env_key(dotenv, E2E_SEED_DIR_ENV) {
        return PathBuf::from(dir);
    }
    default_daemon_data_dir()
}

fn resolve_env_key(dotenv: &HashMap<String, String>, key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| dotenv.get(key).cloned().filter(|v| !v.trim().is_empty()))
}

fn load_workspace_dotenv() -> HashMap<String, String> {
    let mut map = HashMap::new();
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let workspace_root = manifest_dir
        .parent()
        .and_then(Path::parent)
        .unwrap_or(manifest_dir);
    let dotenv_path = workspace_root.join(".env");
    let Ok(contents) = fs::read_to_string(&dotenv_path) else {
        return map;
    };
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim();
        let Some((key, val)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let val = unquote(val.trim());
        if !key.is_empty() && !val.is_empty() {
            map.insert(key.to_owned(), val.to_owned());
        }
    }
    map
}

fn unquote(s: &str) -> &str {
    if s.len() >= 2
        && ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')))
    {
        &s[1..s.len() - 1]
    } else {
        s
    }
}

fn default_daemon_data_dir() -> PathBuf {
    #[cfg(unix)]
    {
        if let Some(xdg) = env::var_os("XDG_DATA_HOME").filter(|v| !v.is_empty()) {
            return PathBuf::from(xdg).join("smoothie");
        }
        if let Some(home) = env::var_os("HOME").filter(|v| !v.is_empty()) {
            return PathBuf::from(home)
                .join(".local")
                .join("share")
                .join("smoothie");
        }
        env::temp_dir().join("smoothie-data")
    }

    #[cfg(windows)]
    {
        if let Some(local_app) = env::var_os("LOCALAPPDATA").filter(|v| !v.is_empty()) {
            return PathBuf::from(local_app).join("smoothie");
        }
        env::temp_dir().join("smoothie-data")
    }
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let dst_path = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &dst_path)?;
        } else if ty.is_file() {
            fs::copy(entry.path(), &dst_path)?;
        }
    }
    Ok(())
}
