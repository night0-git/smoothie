//! Live E2E harness driving real `smoothied`, real Spotify Soloist, and real Spotify Web API,
//! paired with an independent `SpotifyGroundTruth` verifier and `LogInspector`.

use std::collections::{HashMap, HashSet};
use std::env;
use std::fmt;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::Client;
use rusqlite::{Connection, OpenFlags, backup::Backup};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use smoothie_protocol::{
    ClientError, Command, DaemonHandle, DaemonSnapshot, DeviceId, Event, EventStream, IpcError,
    LibrarySyncPhase, LibrarySyncState, NoticeCode, PlaybackStatus, RepeatMode, ResponseData,
    SyncState, TrackUri,
};
use tokio::sync::Mutex;
use url::Url;

use crate::harness::{
    CtlOutput, DaemonProcess, DaemonSpawnConfig, FailureLogTarget, TestEnv, read_logs_in_dir,
    run_ctl,
};

const SPOTIFY_API_BASE: &str = "https://api.spotify.com/v1";
const SPOTIFY_TOKEN_URL: &str = "https://accounts.spotify.com/api/token";
const TOKEN_REFRESH_MARGIN_SECS: u64 = 120;

/// Minimum track duration (ms) preferred when sampling tracks for live E2E tests so seek tests
/// (`20_000..=40_000` ms) never pick short intros or interludes.
pub const MIN_SAMPLE_TRACK_DURATION_MS: u64 = 90_000;

/// Progressive backoff intervals (ms) for independent Spotify Web API ground-truth checks.
const GROUND_TRUTH_BACKOFF_MS: &[u64] = &[800, 1500, 2200, 3000];
const DEVICE_REGISTER_BACKOFF_MS: &[u64] = &[1000, 2000, 3000];

/// Local settle bounds before issuing independent Spotify ground-truth HTTP requests.
const SOLOIST_CONNECT_LOG_WAIT: Duration = Duration::from_secs(4);
const LOCAL_SETTLE_TIMEOUT: Duration = Duration::from_secs(8);
const EVENT_FALLBACK_TICK: Duration = Duration::from_millis(800);
const LIBRARY_SYNC_429_GRACE: Duration = Duration::from_secs(4);

/// Hard HTTP connection and per-request timeouts for `SpotifyGroundTruth`.
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(6);
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const CLEANUP_HTTP_TIMEOUT: Duration = Duration::from_secs(8);

/// Only auto-wait trivial `Retry-After` bursts; surface longer quota blocks immediately as
/// `RATE_LIMIT` instead of stalling tests for 30-60s.
const MAX_429_AUTO_WAIT_SECS: u64 = 3;
const MAX_429_RETRIES: usize = 1;

/// Hard timeouts for daemon startup, IPC requests, and clean shutdown.
const IPC_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const SOLOIST_ATTACH_TIMEOUT: Duration = Duration::from_secs(15);
const DEVICE_REGISTER_TIMEOUT: Duration = Duration::from_secs(15);
const SHUTDOWN_RPC_TIMEOUT: Duration = Duration::from_secs(2);
const SHUTDOWN_EXIT_TIMEOUT: Duration = Duration::from_secs(6);

/// Diagnostic context formatting bounds for compact single-block terminal failure summaries.
const MAX_TERMINAL_WARN_LINES: usize = 3;
const DIAGNOSTIC_LINE_MAX_CHARS: usize = 360;

tokio::task_local! {
    static ACTIVE_FAILURE_LOG: std::sync::Mutex<Option<FailureLogTarget>>;
}

fn register_active_failure_log(target: FailureLogTarget) {
    let _ = ACTIVE_FAILURE_LOG.try_with(|slot| {
        if let Ok(mut guard) = slot.lock() {
            *guard = Some(target);
        }
    });
}

fn active_failure_log() -> Option<FailureLogTarget> {
    ACTIVE_FAILURE_LOG
        .try_with(|slot| slot.lock().ok().and_then(|g| g.clone()))
        .ok()
        .flatten()
}

/// Default hard per-test ceiling for standard live tests.
pub const LIVE_TEST_TIMEOUT: Duration = Duration::from_secs(45);

/// Extended hard per-test ceiling for live tests that run full library syncs or remote transfers.
pub const LIVE_SYNC_TEST_TIMEOUT: Duration = Duration::from_secs(60);

/// High-level classification separating transient network/rate-limit failures from deterministic
/// functional bugs in `smoothied` or `smoothie-ctl`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveFailureKind {
    /// Spotify Web API rate limit (`HTTP 429` / `QUOTA_EXCEEDED` / `IpcError::RateLimited`).
    RateLimit,
    /// DNS, TCP/TLS transport error, or HTTP/IPC/test timeout.
    NetworkTimeout,
    /// Deterministic state/assertion mismatch or daemon error (reproducible bug).
    DeterministicBug,
}

impl fmt::Display for LiveFailureKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RateLimit => f.write_str("RATE_LIMIT"),
            Self::NetworkTimeout => f.write_str("NETWORK_TIMEOUT"),
            Self::DeterministicBug => f.write_str("DETERMINISTIC_BUG"),
        }
    }
}

/// Structured error returned by `SpotifyGroundTruth` HTTP calls with failure classification.
#[derive(Debug, Clone)]
pub enum LiveApiError {
    RateLimited {
        method: String,
        path: String,
        retry_after_secs: Option<u64>,
        body: String,
    },
    NetworkTimeout {
        method: String,
        path: String,
        detail: String,
    },
    HttpStatus {
        method: String,
        path: String,
        status: u16,
        body: String,
    },
    Other(String),
}

impl LiveApiError {
    /// Classifies this API error into rate limit, network/timeout, or deterministic failure.
    pub fn kind(&self) -> LiveFailureKind {
        match self {
            Self::RateLimited { .. } => LiveFailureKind::RateLimit,
            Self::NetworkTimeout { .. } => LiveFailureKind::NetworkTimeout,
            Self::HttpStatus { status, .. } if *status >= 500 => LiveFailureKind::NetworkTimeout,
            Self::HttpStatus { .. } | Self::Other(_) => LiveFailureKind::DeterministicBug,
        }
    }
}

fn format_error_chain(err: &dyn std::error::Error) -> String {
    let mut out = err.to_string();
    let mut cur = err.source();
    while let Some(src) = cur {
        out.push_str(": ");
        out.push_str(&src.to_string());
        cur = src.source();
    }
    out
}

fn format_retry_after(secs: Option<u64>) -> String {
    let Some(total) = secs else {
        return "unknown".to_owned();
    };
    if total < 60 {
        return format!("{total}s");
    }
    let hours = total / 3600;
    let mins = (total % 3600) / 60;
    let rem_secs = total % 60;
    let human = if hours > 0 {
        format!("{hours}h {mins}m {rem_secs}s")
    } else {
        format!("{mins}m {rem_secs}s")
    };
    format!("{human} ({total}s)")
}

impl fmt::Display for LiveApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RateLimited {
                method,
                path,
                retry_after_secs,
                body,
            } => write!(
                f,
                "{method} {path} returned HTTP 429 (retry_after={}): {body}",
                format_retry_after(*retry_after_secs)
            ),
            Self::NetworkTimeout {
                method,
                path,
                detail,
            } => write!(f, "{method} {path} transport/timeout error: {detail}"),
            Self::HttpStatus {
                method,
                path,
                status,
                body,
            } => write!(f, "{method} {path} returned HTTP {status}: {body}"),
            Self::Other(msg) => f.write_str(msg),
        }
    }
}

/// Convenience extension turning `Result<T, LiveApiError>` into a classified failure banner.
pub trait LiveResultExt<T> {
    /// Unwraps `Ok(T)` or fails with `LiveFailureKind` classification and `phase` context.
    fn unwrap_live(self, phase: &str) -> T;
}

impl<T> LiveResultExt<T> for Result<T, LiveApiError> {
    fn unwrap_live(self, phase: &str) -> T {
        match self {
            Ok(v) => v,
            Err(err) => fail_live(err.kind(), phase, &err.to_string(), ""),
        }
    }
}

/// Panics with one compact diagnostic block containing classification, detail, optional state
/// mismatch summary, top `WARN`/`ERROR` daemon lines (up to 3), and the saved daemon log path.
pub fn fail_live(kind: LiveFailureKind, phase: &str, detail: &str, state: &str) -> ! {
    let mut lines = vec![
        format!("[e2e] FAILURE | kind={kind} | phase={phase}"),
        format!("  detail: {detail}"),
    ];

    for state_line in state.lines().map(str::trim).filter(|l| !l.is_empty()) {
        lines.push(format!("  state: {state_line}"));
    }

    if let Some(target) = active_failure_log() {
        let logs = LogInspector::from_dir(&target.data_log_dir);
        for warn in logs.top_warnings(MAX_TERMINAL_WARN_LINES) {
            lines.push(format!("  warn: {warn}"));
        }
        if !logs.raw().trim().is_empty() {
            target.reported.store(true, Ordering::Relaxed);
            lines.push(format!("  log: {}", target.display_path));
        }
    }

    panic!("\n{}\n", lines.join("\n"));
}

/// Runs a live E2E test future under a hard wall-clock ceiling so no test can hang indefinitely,
/// while keeping the test's `TestEnv` alive long enough to report and flush its daemon log on
/// timeout.
pub async fn with_test_timeout<F>(label: &str, ceiling: Duration, fut: F)
where
    F: Future<Output = ()>,
{
    ACTIVE_FAILURE_LOG
        .scope(std::sync::Mutex::new(None), async move {
            tokio::pin!(fut);
            tokio::select! {
                _ = &mut fut => {}
                _ = tokio::time::sleep(ceiling) => {
                    fail_live(
                        LiveFailureKind::NetworkTimeout,
                        &format!("test ceiling ({label})"),
                        &format!(
                            "test exceeded hard wall-clock ceiling of {}s",
                            ceiling.as_secs()
                        ),
                        "",
                    );
                }
            }
        })
        .await;
}

fn looks_like_network_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("error sending request")
        || lower.contains("dns")
        || lower.contains("connection refused")
        || lower.contains("connection reset")
        || lower.contains("connect error")
        || lower.contains("broken pipe")
}

fn classify_client_error(err: &ClientError) -> LiveFailureKind {
    match err {
        ClientError::Daemon(IpcError::RateLimited { .. }) => LiveFailureKind::RateLimit,
        ClientError::Daemon(IpcError::BackendUnavailable { detail })
            if looks_like_network_error(detail) =>
        {
            LiveFailureKind::NetworkTimeout
        }
        ClientError::Io(_) | ClientError::SpawnTimeout { .. } => LiveFailureKind::NetworkTimeout,
        _ => LiveFailureKind::DeterministicBug,
    }
}

fn classify_logs_for_infra(logs: &LogInspector, http_429_count: u64) -> LiveFailureKind {
    let raw = logs.raw();
    if http_429_count > 0 || raw.contains("status=429") || raw.contains("QUOTA_EXCEEDED") {
        LiveFailureKind::RateLimit
    } else if raw.contains("spotify http transport error")
        || raw.contains("Soloist API key rejected")
        || looks_like_network_error(raw)
    {
        LiveFailureKind::NetworkTimeout
    } else {
        LiveFailureKind::DeterministicBug
    }
}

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
    pub linked_from_uri: Option<String>,
    pub isrc: Option<String>,
}

impl LivePlaybackTruth {
    /// Returns true when `uri` matches either the reported `track_uri` or Spotify's
    /// market-relinked `linked_from.uri`.
    pub fn matches_track(&self, uri: &str) -> bool {
        self.track_uri.as_deref() == Some(uri) || self.linked_from_uri.as_deref() == Some(uri)
    }

    /// Returns true when `uri` matches directly, via `linked_from.uri`, or via canonical ISO 3901
    /// `ISRC` when Soloist relinks playback to an alternate regional release without `linked_from`.
    pub fn matches_track_or_isrc(&self, uri: &str, expected_isrc: Option<&str>) -> bool {
        self.matches_track(uri)
            || expected_isrc.is_some_and(|exp| {
                self.isrc
                    .as_deref()
                    .is_some_and(|got| got.eq_ignore_ascii_case(exp))
            })
    }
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
    pub current_isrc: Option<String>,
    pub upcoming_uris: Vec<String>,
    pub upcoming_isrcs: Vec<Option<String>>,
}

impl LiveQueueTruth {
    /// Returns true when `currently_playing` matches `uri` or canonical ISO 3901 `expected_isrc`.
    pub fn matches_current(&self, uri: &str, expected_isrc: Option<&str>) -> bool {
        self.current_uri.as_deref() == Some(uri)
            || expected_isrc.is_some_and(|exp| {
                self.current_isrc
                    .as_deref()
                    .is_some_and(|got| got.eq_ignore_ascii_case(exp))
            })
    }

    /// Returns true when `upcoming[index]` matches `uri` or canonical ISO 3901 `expected_isrc`.
    pub fn matches_upcoming_at(
        &self,
        index: usize,
        uri: &str,
        expected_isrc: Option<&str>,
    ) -> bool {
        self.upcoming_uris.get(index).map(String::as_str) == Some(uri)
            || expected_isrc.is_some_and(|exp| {
                self.upcoming_isrcs
                    .get(index)
                    .and_then(Option::as_deref)
                    .is_some_and(|got| got.eq_ignore_ascii_case(exp))
            })
    }

    /// Returns true when any upcoming queue item matches `uri` or `expected_isrc`.
    pub fn contains_upcoming(&self, uri: &str, expected_isrc: Option<&str>) -> bool {
        (0..self.upcoming_uris.len()).any(|i| self.matches_upcoming_at(i, uri, expected_isrc))
    }
}

/// Real playable track metadata dynamically sampled from the signed-in test account's library.
#[derive(Debug, Clone)]
pub struct LiveTrackSample {
    pub uri: String,
    pub id: String,
    pub name: String,
    pub artist_name: String,
    pub artist_id: Option<String>,
    pub album_name: String,
    pub album_id: Option<String>,
    pub duration_ms: u64,
    pub cover_url: Option<String>,
    pub isrc: Option<String>,
}

/// Process-local in-memory cache of read-only account fixtures (playable tracks, inline ISRCs,
/// and playable playlists) scoped strictly to one test-binary invocation so repeated tests in a
/// suite do not re-query `/me/tracks`, `/me/playlists`, or `/tracks/{id}`.
#[derive(Debug, Default)]
struct AccountFixtureCache {
    tracks: Vec<LiveTrackSample>,
    isrc_by_uri: HashMap<String, String>,
    playlists: Vec<(String, Vec<String>)>,
    liked_tracks_scanned: bool,
    playlist_ids: Option<Vec<String>>,
    scanned_playlist_ids: HashSet<String>,
}

impl AccountFixtureCache {
    /// Selects up to `limit` playable track URIs with distinct canonical ISRCs (case-insensitive)
    /// and `duration_ms >= min_duration_ms`. Tracks lacking an ISRC are treated as distinct by URI.
    fn select_distinct_uris(&self, limit: usize, min_duration_ms: u64) -> Vec<String> {
        if limit == 0 {
            return Vec::new();
        }
        let mut seen_isrcs = HashSet::new();
        let mut out = Vec::with_capacity(limit);
        for track in &self.tracks {
            if track.duration_ms < min_duration_ms {
                continue;
            }
            let isrc = track
                .isrc
                .as_deref()
                .or_else(|| self.isrc_by_uri.get(&track.uri).map(String::as_str))
                .map(str::to_ascii_uppercase);
            if isrc
                .as_ref()
                .is_none_or(|code| seen_isrcs.insert(code.clone()))
            {
                out.push(track.uri.clone());
                if out.len() == limit {
                    break;
                }
            }
        }
        out
    }

    /// Selects up to `min_count` track URIs prioritizing distinct ISRCs with
    /// `duration_ms >= MIN_SAMPLE_TRACK_DURATION_MS`, falling back to shorter distinct-ISRC tracks,
    /// and only reusing duplicate ISRCs if the entire scanned library lacks enough distinct ISRCs.
    fn select_best_distinct_uris(&self, min_count: usize) -> Vec<String> {
        if min_count == 0 {
            return Vec::new();
        }
        let mut seen_uris = HashSet::new();
        let mut seen_isrcs = HashSet::new();
        let mut out = Vec::with_capacity(min_count);

        for min_dur in [MIN_SAMPLE_TRACK_DURATION_MS, 0] {
            for track in &self.tracks {
                if out.len() == min_count {
                    return out;
                }
                if track.duration_ms < min_dur || seen_uris.contains(&track.uri) {
                    continue;
                }
                let isrc = track
                    .isrc
                    .as_deref()
                    .or_else(|| self.isrc_by_uri.get(&track.uri).map(String::as_str))
                    .map(str::to_ascii_uppercase);
                if isrc
                    .as_ref()
                    .is_none_or(|code| seen_isrcs.insert(code.clone()))
                {
                    seen_uris.insert(track.uri.clone());
                    out.push(track.uri.clone());
                }
            }
        }

        // Last-resort fallback when the account has fewer than `min_count` distinct ISRCs.
        for min_dur in [MIN_SAMPLE_TRACK_DURATION_MS, 0] {
            for track in &self.tracks {
                if out.len() == min_count {
                    return out;
                }
                if track.duration_ms < min_dur || !seen_uris.insert(track.uri.clone()) {
                    continue;
                }
                out.push(track.uri.clone());
            }
        }

        out
    }
}

static ACCOUNT_FIXTURE_CACHE: OnceLock<Mutex<AccountFixtureCache>> = OnceLock::new();
static FRESH_TOKEN_CACHE: OnceLock<Mutex<Option<StoredToken>>> = OnceLock::new();

fn fixture_cache() -> &'static Mutex<AccountFixtureCache> {
    ACCOUNT_FIXTURE_CACHE.get_or_init(|| Mutex::new(AccountFixtureCache::default()))
}

fn fresh_token_cache() -> &'static Mutex<Option<StoredToken>> {
    FRESH_TOKEN_CACHE.get_or_init(|| Mutex::new(None))
}

fn backoff_duration(schedule_ms: &[u64], poll_index: usize) -> Duration {
    let idx = poll_index.min(schedule_ms.len().saturating_sub(1));
    Duration::from_millis(schedule_ms[idx])
}

fn parse_track_sample(track: &Value) -> Option<LiveTrackSample> {
    if track.get("is_playable").and_then(Value::as_bool) == Some(false)
        || track.get("is_local").and_then(Value::as_bool) == Some(true)
    {
        return None;
    }
    let uri = track.get("uri")?.as_str()?.to_owned();
    let id = uri.strip_prefix("spotify:track:")?.to_owned();
    let name = track.get("name")?.as_str()?.to_owned();
    let first_artist = track.get("artists")?.as_array()?.first()?;
    let artist_name = first_artist.get("name")?.as_str()?.to_owned();
    let artist_id = first_artist
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let album = track.get("album")?;
    let album_name = album.get("name")?.as_str()?.to_owned();
    let album_id = album.get("id").and_then(Value::as_str).map(str::to_owned);
    let duration_ms = track
        .get("duration_ms")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cover_url = album
        .get("images")
        .and_then(Value::as_array)
        .and_then(|imgs| imgs.first())
        .and_then(|img| img.get("url"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let isrc = track
        .pointer("/external_ids/isrc")
        .and_then(Value::as_str)
        .map(str::to_owned);
    Some(LiveTrackSample {
        uri,
        id,
        name,
        artist_name,
        artist_id,
        album_name,
        album_id,
        duration_ms,
        cover_url,
        isrc,
    })
}

fn record_track_fixture(cache: &mut AccountFixtureCache, track: &Value) -> Option<String> {
    if track.get("is_playable").and_then(Value::as_bool) == Some(false)
        || track.get("is_local").and_then(Value::as_bool) == Some(true)
    {
        return None;
    }
    let uri = track.get("uri")?.as_str()?;
    if !uri.starts_with("spotify:track:") {
        return None;
    }
    if let Some(isrc) = track.pointer("/external_ids/isrc").and_then(Value::as_str) {
        cache
            .isrc_by_uri
            .entry(uri.to_owned())
            .or_insert_with(|| isrc.to_owned());
    }
    if !cache.tracks.iter().any(|t| t.uri == uri)
        && let Some(sample) = parse_track_sample(track)
    {
        cache.tracks.push(sample);
    }
    Some(uri.to_owned())
}

fn parse_scannable_playlist_ids(pl_val: &Value) -> Vec<String> {
    pl_val
        .get("items")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|pl| {
                    let total = pl
                        .pointer("/items/total")
                        .or_else(|| pl.pointer("/tracks/total"))
                        .and_then(Value::as_u64);
                    if total == Some(0) {
                        return None;
                    }
                    pl.get("id").and_then(Value::as_str).map(str::to_owned)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// RAII guard ensuring a temporary private Spotify playlist created during a live E2E test is
/// always removed from the user's library (`DELETE /me/library`) even if the test panics.
pub struct TempPlaylistGuard {
    truth: SpotifyGroundTruth,
    playlist_id: String,
    cleaned: bool,
}

impl TempPlaylistGuard {
    /// Wraps an already-created playlist ID so it is cleaned up automatically on drop.
    pub fn from_existing(truth: SpotifyGroundTruth, playlist_id: impl Into<String>) -> Self {
        Self {
            truth,
            playlist_id: playlist_id.into(),
            cleaned: false,
        }
    }

    /// Returns the Spotify playlist ID.
    pub fn id(&self) -> &str {
        &self.playlist_id
    }

    /// Returns the canonical `spotify:playlist:<id>` URI.
    pub fn uri(&self) -> String {
        format!("spotify:playlist:{}", self.playlist_id)
    }

    /// Removes the temporary playlist asynchronously and disarms the drop fallback.
    pub async fn cleanup(mut self) {
        let uri = self.uri();
        let res = self.truth.remove_library_uris(&[uri]).await;
        self.cleaned = true;
        if let Err(err) = res {
            eprintln!(
                "[e2e] warning: failed to remove temp playlist {}: {err}",
                self.playlist_id
            );
        }
    }
}

impl Drop for TempPlaylistGuard {
    fn drop(&mut self) {
        if self.cleaned {
            return;
        }
        let token_path = self.truth.token_path.clone();
        let uri = self.uri();
        let id = self.playlist_id.clone();
        // Open a fresh HTTP client inside the cleanup thread's own runtime rather than reusing
        // `self.truth.http`, whose connection pool is bound to the test's Tokio reactor.
        let _ = std::thread::spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            let Ok(fresh_truth) =
                SpotifyGroundTruth::open_with_options(token_path, CLEANUP_HTTP_TIMEOUT, false)
            else {
                return;
            };
            if let Err(err) = rt.block_on(fresh_truth.remove_library_uris(&[uri])) {
                eprintln!("[e2e] warning: drop cleanup failed for temp playlist {id}: {err}");
            }
        })
        .join();
    }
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
    allow_short_429_retry: bool,
}

impl SpotifyGroundTruth {
    /// Loads OAuth credentials from `token_path` (inside the isolated temp test directory).
    pub fn open(token_path: PathBuf) -> Result<Self, LiveApiError> {
        Self::open_with_options(token_path, HTTP_REQUEST_TIMEOUT, true)
    }

    fn open_with_options(
        token_path: PathBuf,
        request_timeout: Duration,
        allow_short_429_retry: bool,
    ) -> Result<Self, LiveApiError> {
        let raw = fs::read_to_string(&token_path).map_err(|e| {
            LiveApiError::Other(format!("failed reading {}: {e}", token_path.display()))
        })?;
        let token: StoredToken = serde_json::from_str(&raw).map_err(|e| {
            LiveApiError::Other(format!("failed parsing {}: {e}", token_path.display()))
        })?;
        let http = Client::builder()
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .timeout(request_timeout)
            .build()
            .map_err(|e| {
                LiveApiError::Other(format!("failed creating ground-truth HTTP client: {e}"))
            })?;
        Ok(Self {
            http,
            token_path,
            token: Arc::new(Mutex::new(token)),
            allow_short_429_retry,
        })
    }

    async fn bearer(&self) -> Result<String, LiveApiError> {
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
            .map_err(|e| LiveApiError::NetworkTimeout {
                method: "POST".to_owned(),
                path: "/api/token".to_owned(),
                detail: format_error_chain(&e),
            })?;
        let status = resp.status().as_u16();
        let retry_after = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());
        let body = resp
            .text()
            .await
            .map_err(|e| LiveApiError::NetworkTimeout {
                method: "POST".to_owned(),
                path: "/api/token".to_owned(),
                detail: format_error_chain(&e),
            })?;
        if status == 429 {
            return Err(LiveApiError::RateLimited {
                method: "POST".to_owned(),
                path: "/api/token".to_owned(),
                retry_after_secs: retry_after,
                body,
            });
        }
        if !(200..300).contains(&status) {
            return Err(LiveApiError::HttpStatus {
                method: "POST".to_owned(),
                path: "/api/token".to_owned(),
                status,
                body,
            });
        }
        let parsed: RefreshResponse = serde_json::from_str(&body)
            .map_err(|e| LiveApiError::Other(format!("parse token refresh response: {e}")))?;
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

    async fn send_request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, String), LiveApiError> {
        let url = format!("{SPOTIFY_API_BASE}{path}");
        let max_attempts = if self.allow_short_429_retry {
            MAX_429_RETRIES
        } else {
            0
        };
        for attempt in 0..=max_attempts {
            let token = self.bearer().await?;
            let mut req = self.http.request(method.clone(), &url).bearer_auth(&token);
            if let Some(payload) = body {
                req = req.json(payload);
            } else if matches!(
                method,
                reqwest::Method::PUT | reqwest::Method::POST | reqwest::Method::PATCH
            ) {
                req = req.header(reqwest::header::CONTENT_LENGTH, "0");
            }

            let resp = req.send().await.map_err(|e| LiveApiError::NetworkTimeout {
                method: method.to_string(),
                path: path.to_owned(),
                detail: format_error_chain(&e),
            })?;
            let status = resp.status().as_u16();
            let retry_after = resp
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok());
            let text = resp
                .text()
                .await
                .map_err(|e| LiveApiError::NetworkTimeout {
                    method: method.to_string(),
                    path: path.to_owned(),
                    detail: format_error_chain(&e),
                })?;

            if status == 429 {
                if attempt < max_attempts
                    && let Some(wait_secs) = retry_after
                    && wait_secs <= MAX_429_AUTO_WAIT_SECS
                {
                    let sleep_secs = wait_secs.max(1);
                    eprintln!(
                        "[e2e] ground-truth HTTP 429 on {method} {path}; short Retry-After={sleep_secs}s"
                    );
                    tokio::time::sleep(Duration::from_secs(sleep_secs)).await;
                    continue;
                }
                return Err(LiveApiError::RateLimited {
                    method: method.to_string(),
                    path: path.to_owned(),
                    retry_after_secs: retry_after,
                    body: text,
                });
            }

            if !(200..300).contains(&status) {
                return Err(LiveApiError::HttpStatus {
                    method: method.to_string(),
                    path: path.to_owned(),
                    status,
                    body: text,
                });
            }
            return Ok((status, text));
        }
        unreachable!("retry loop always returns")
    }

    async fn get_json(&self, path: &str) -> Result<(u16, Value), LiveApiError> {
        let (status, text) = self.send_request(reqwest::Method::GET, path, None).await?;
        if status == 204 || text.trim().is_empty() {
            return Ok((status, Value::Null));
        }
        let val = serde_json::from_str(&text)
            .map_err(|e| LiveApiError::Other(format!("parse GET {path} JSON failed: {e}")))?;
        Ok((status, val))
    }

    async fn put_json(&self, path: &str, body: Option<&Value>) -> Result<u16, LiveApiError> {
        let (status, _) = self.send_request(reqwest::Method::PUT, path, body).await?;
        Ok(status)
    }

    async fn post_json(
        &self,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), LiveApiError> {
        let (status, text) = self.send_request(reqwest::Method::POST, path, body).await?;
        if status == 204 || text.trim().is_empty() {
            return Ok((status, Value::Null));
        }
        let val = serde_json::from_str(&text)
            .map_err(|e| LiveApiError::Other(format!("parse POST {path} JSON failed: {e}")))?;
        Ok((status, val))
    }

    async fn post_empty(&self, path: &str) -> Result<u16, LiveApiError> {
        let (status, _) = self.send_request(reqwest::Method::POST, path, None).await?;
        Ok(status)
    }

    async fn delete_json(&self, path: &str, body: Option<&Value>) -> Result<u16, LiveApiError> {
        let (status, _) = self
            .send_request(reqwest::Method::DELETE, path, body)
            .await?;
        Ok(status)
    }

    fn path_with_query(path: &str, params: &[(&str, &str)]) -> Result<String, LiveApiError> {
        let mut url = Url::parse(&format!("{SPOTIFY_API_BASE}{path}"))
            .map_err(|e| LiveApiError::Other(format!("invalid URL path {path}: {e}")))?;
        {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in params {
                pairs.append_pair(k, v);
            }
        }
        let mut out = url
            .path()
            .strip_prefix("/v1")
            .unwrap_or(url.path())
            .to_owned();
        if let Some(q) = url.query() {
            out.push('?');
            out.push_str(q);
        }
        Ok(out)
    }

    /// Queries `GET /me` directly and returns `(id, display_name)`.
    pub async fn get_me(&self) -> Result<(String, Option<String>), LiveApiError> {
        let (_, val) = self.get_json("/me").await?;
        let id = val
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| LiveApiError::Other("GET /me missing id".to_owned()))?
            .to_owned();
        let display_name = val
            .get("display_name")
            .and_then(Value::as_str)
            .map(str::to_owned);
        Ok((id, display_name))
    }

    /// Returns the canonical ISO 3901 `external_ids.isrc` for `track_uri`, hitting the process-local
    /// fixture cache first (0 HTTP calls for tracks already sampled) and falling back to
    /// `GET /tracks/{id}` only for uncached URIs.
    pub async fn get_track_isrc(&self, track_uri: &str) -> Option<String> {
        {
            let cache = fixture_cache().lock().await;
            if let Some(isrc) = cache.isrc_by_uri.get(track_uri) {
                return Some(isrc.clone());
            }
        }
        let id = track_uri.strip_prefix("spotify:track:")?;
        let (_, val) = self.get_json(&format!("/tracks/{id}")).await.ok()?;
        let isrc = val
            .pointer("/external_ids/isrc")
            .and_then(Value::as_str)
            .map(str::to_owned)?;
        fixture_cache()
            .lock()
            .await
            .isrc_by_uri
            .insert(track_uri.to_owned(), isrc.clone());
        Some(isrc)
    }

    /// Queries `GET /me/player?market=from_token` directly.
    pub async fn get_playback(&self) -> Result<Option<LivePlaybackTruth>, LiveApiError> {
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
            linked_from_uri: val
                .pointer("/item/linked_from/uri")
                .and_then(Value::as_str)
                .map(str::to_owned),
            isrc: val
                .pointer("/item/external_ids/isrc")
                .and_then(Value::as_str)
                .map(str::to_owned),
        }))
    }

    /// Queries `GET /me/player/devices` directly.
    pub async fn get_devices(&self) -> Result<Vec<LiveDeviceTruth>, LiveApiError> {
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
    pub async fn get_queue(&self) -> Result<LiveQueueTruth, LiveApiError> {
        let (_, val) = self.get_json("/me/player/queue").await?;
        let current_uri = val
            .get("currently_playing")
            .and_then(|i| i.get("uri"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let current_isrc = val
            .pointer("/currently_playing/external_ids/isrc")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let mut upcoming_uris = Vec::new();
        let mut upcoming_isrcs = Vec::new();
        if let Some(arr) = val.get("queue").and_then(Value::as_array) {
            for item in arr {
                if let Some(uri) = item.get("uri").and_then(Value::as_str) {
                    upcoming_uris.push(uri.to_owned());
                    upcoming_isrcs.push(
                        item.pointer("/external_ids/isrc")
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                    );
                }
            }
        }
        Ok(LiveQueueTruth {
            current_uri,
            current_isrc,
            upcoming_uris,
            upcoming_isrcs,
        })
    }

    /// Polls `GET /me/player` until `predicate` returns `true` or `timeout` elapses.
    pub async fn wait_playback(
        &self,
        timeout: Duration,
        label: &str,
        mut predicate: impl FnMut(&LivePlaybackTruth) -> bool,
    ) -> LivePlaybackTruth {
        let started = Instant::now();
        let deadline = started + timeout;
        let mut polls = 0usize;
        loop {
            let last = match self.get_playback().await {
                Ok(Some(pb)) if predicate(&pb) => return pb,
                Ok(pb) => {
                    polls += 1;
                    pb
                }
                Err(err) => fail_live(
                    err.kind(),
                    &format!("wait_playback({label})"),
                    &err.to_string(),
                    &format!(
                        "polls={polls} elapsed={:.1}s",
                        started.elapsed().as_secs_f32()
                    ),
                ),
            };
            if Instant::now() >= deadline {
                fail_live(
                    LiveFailureKind::DeterministicBug,
                    &format!("wait_playback({label})"),
                    &format!(
                        "Spotify responded cleanly ({polls} polls over {:.1}s, 0 network/429 errors) but predicate never matched",
                        started.elapsed().as_secs_f32()
                    ),
                    &format!("last_truth={last:?}"),
                );
            }
            let delay = backoff_duration(GROUND_TRUTH_BACKOFF_MS, polls.saturating_sub(1));
            let remaining = deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(delay.min(remaining)).await;
        }
    }

    /// Directly calls `PUT /me/player/shuffle` bypassing `smoothied` to seed external Spotify state.
    pub async fn set_shuffle_direct(
        &self,
        device_id: &str,
        enabled: bool,
    ) -> Result<(), LiveApiError> {
        let path = format!("/me/player/shuffle?state={enabled}&device_id={device_id}");
        self.put_json(&path, None).await?;
        Ok(())
    }

    /// Directly calls `PUT /me/player/play` bypassing `smoothied` to seed external Spotify state.
    pub async fn play_uris_direct(
        &self,
        device_id: &str,
        uris: &[String],
    ) -> Result<(), LiveApiError> {
        let path = format!("/me/player/play?device_id={device_id}");
        let body = json!({
            "uris": uris,
            "offset": { "position": 0 },
            "position_ms": 0
        });
        self.put_json(&path, Some(&body)).await?;
        Ok(())
    }

    /// Directly calls `PUT /me/player/play` with a `context_uri` bypassing `smoothied`.
    pub async fn play_context_direct(
        &self,
        device_id: &str,
        context_uri: &str,
    ) -> Result<(), LiveApiError> {
        let path = format!("/me/player/play?device_id={device_id}");
        let body = json!({
            "context_uri": context_uri,
            "position_ms": 0
        });
        self.put_json(&path, Some(&body)).await?;
        Ok(())
    }

    /// Directly enqueues `track_uri` into Spotify's server-side `source: "queue"` layer via
    /// `POST /me/player/queue`, bypassing `smoothied`.
    pub async fn add_to_queue_direct(
        &self,
        device_id: &str,
        track_uri: &str,
    ) -> Result<(), LiveApiError> {
        let path = Self::path_with_query(
            "/me/player/queue",
            &[("uri", track_uri), ("device_id", device_id)],
        )?;
        self.post_empty(&path).await?;
        Ok(())
    }

    /// Polls `GET /me/player/queue` until `predicate` returns `true` or `timeout` elapses.
    pub async fn wait_queue(
        &self,
        timeout: Duration,
        label: &str,
        mut predicate: impl FnMut(&LiveQueueTruth) -> bool,
    ) -> LiveQueueTruth {
        let started = Instant::now();
        let deadline = started + timeout;
        let mut polls = 0usize;
        loop {
            let last = match self.get_queue().await {
                Ok(q) if predicate(&q) => return q,
                Ok(q) => {
                    polls += 1;
                    q
                }
                Err(err) => fail_live(
                    err.kind(),
                    &format!("wait_queue({label})"),
                    &err.to_string(),
                    &format!(
                        "polls={polls} elapsed={:.1}s",
                        started.elapsed().as_secs_f32()
                    ),
                ),
            };
            if Instant::now() >= deadline {
                fail_live(
                    LiveFailureKind::DeterministicBug,
                    &format!("wait_queue({label})"),
                    &format!(
                        "Spotify queue responded cleanly ({polls} polls over {:.1}s, 0 network/429 errors) but predicate never matched",
                        started.elapsed().as_secs_f32()
                    ),
                    &format!("last_queue={last:?}"),
                );
            }
            let delay = backoff_duration(GROUND_TRUTH_BACKOFF_MS, polls.saturating_sub(1));
            let remaining = deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(delay.min(remaining)).await;
        }
    }

    /// Creates a disposable private playlist populated with `uris`, wrapped in a panic-safe
    /// `TempPlaylistGuard` that unfollows/deletes it via `DELETE /me/library` on cleanup.
    pub async fn create_temp_playlist(
        &self,
        name: &str,
        uris: &[String],
    ) -> Result<TempPlaylistGuard, LiveApiError> {
        let body = json!({
            "name": name,
            "description": "Disposable Smoothie E2E test playlist",
            "public": false
        });
        let (_, val) = self.post_json("/me/playlists", Some(&body)).await?;
        let playlist_id = val
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                LiveApiError::Other("POST /me/playlists response missing id".to_owned())
            })?
            .to_owned();
        let guard = TempPlaylistGuard::from_existing(self.clone(), playlist_id.clone());

        if !uris.is_empty() {
            let path = format!("/playlists/{playlist_id}/items");
            for chunk in uris.chunks(100) {
                let payload = json!({ "uris": chunk });
                self.post_json(&path, Some(&payload)).await?;
            }
        }
        Ok(guard)
    }

    /// Reads the ordered track URIs of a playlist directly from `GET /playlists/{id}/items`.
    pub async fn get_playlist_item_uris(
        &self,
        playlist_id: &str,
    ) -> Result<Vec<String>, LiveApiError> {
        let mut out = Vec::new();
        let mut offset = 0usize;
        loop {
            let path = format!(
                "/playlists/{playlist_id}/items?limit=100&offset={offset}&market=from_token"
            );
            let (_, val) = self.get_json(&path).await?;
            let items = val
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let page_len = items.len();
            for entry in &items {
                let item = entry.get("item").or_else(|| entry.get("track"));
                if let Some(uri) = item.and_then(|t| t.get("uri")).and_then(Value::as_str) {
                    out.push(uri.to_owned());
                }
            }
            if val.get("next").and_then(Value::as_str).is_none() || page_len < 100 {
                break;
            }
            offset += page_len;
        }
        Ok(out)
    }

    /// Polls `GET /playlists/{id}/items` with progressive backoff until `predicate` returns `true`
    /// or `timeout` elapses.
    pub async fn wait_playlist_items(
        &self,
        playlist_id: &str,
        timeout: Duration,
        label: &str,
        mut predicate: impl FnMut(&[String]) -> bool,
    ) -> Vec<String> {
        let started = Instant::now();
        let deadline = started + timeout;
        let mut polls = 0usize;
        loop {
            let last = match self.get_playlist_item_uris(playlist_id).await {
                Ok(uris) if predicate(&uris) => return uris,
                Ok(uris) => {
                    polls += 1;
                    uris
                }
                Err(err) => fail_live(
                    err.kind(),
                    &format!("wait_playlist_items({label})"),
                    &err.to_string(),
                    &format!(
                        "polls={polls} elapsed={:.1}s",
                        started.elapsed().as_secs_f32()
                    ),
                ),
            };
            if Instant::now() >= deadline {
                fail_live(
                    LiveFailureKind::DeterministicBug,
                    &format!("wait_playlist_items({label})"),
                    &format!(
                        "Spotify playlist items responded cleanly ({polls} polls over {:.1}s, 0 network/429 errors) but predicate never matched",
                        started.elapsed().as_secs_f32()
                    ),
                    &format!("last_items={last:?}"),
                );
            }
            let delay = backoff_duration(GROUND_TRUTH_BACKOFF_MS, polls.saturating_sub(1));
            let remaining = deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(delay.min(remaining)).await;
        }
    }

    /// Reads `(name, description)` directly from `GET /playlists/{id}`.
    pub async fn get_playlist_details(
        &self,
        playlist_id: &str,
    ) -> Result<(String, Option<String>), LiveApiError> {
        let path = format!("/playlists/{playlist_id}?fields=name,description");
        let (_, val) = self.get_json(&path).await?;
        let name = val
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let description = val
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_owned);
        Ok((name, description))
    }

    /// Polls `GET /playlists/{id}` with progressive backoff until `predicate` returns `true` or
    /// `timeout` elapses.
    pub async fn wait_playlist_details(
        &self,
        playlist_id: &str,
        timeout: Duration,
        label: &str,
        mut predicate: impl FnMut(&str, Option<&str>) -> bool,
    ) -> (String, Option<String>) {
        let started = Instant::now();
        let deadline = started + timeout;
        let mut polls = 0usize;
        loop {
            let last = match self.get_playlist_details(playlist_id).await {
                Ok((name, desc)) if predicate(&name, desc.as_deref()) => return (name, desc),
                Ok(details) => {
                    polls += 1;
                    details
                }
                Err(err) => fail_live(
                    err.kind(),
                    &format!("wait_playlist_details({label})"),
                    &err.to_string(),
                    &format!(
                        "polls={polls} elapsed={:.1}s",
                        started.elapsed().as_secs_f32()
                    ),
                ),
            };
            if Instant::now() >= deadline {
                fail_live(
                    LiveFailureKind::DeterministicBug,
                    &format!("wait_playlist_details({label})"),
                    &format!(
                        "Spotify playlist details responded cleanly ({polls} polls over {:.1}s, 0 network/429 errors) but predicate never matched",
                        started.elapsed().as_secs_f32()
                    ),
                    &format!("last_details={last:?}"),
                );
            }
            let delay = backoff_duration(GROUND_TRUTH_BACKOFF_MS, polls.saturating_sub(1));
            let remaining = deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(delay.min(remaining)).await;
        }
    }

    /// Removes one or more URIs from the user's Spotify library (`DELETE /me/library`).
    pub async fn remove_library_uris(&self, uris: &[String]) -> Result<(), LiveApiError> {
        for chunk in uris.chunks(40) {
            let joined = chunk.join(",");
            let path = Self::path_with_query("/me/library", &[("uris", joined.as_str())])?;
            self.delete_json(&path, None).await?;
        }
        Ok(())
    }

    /// Checks whether each URI is saved in the user's Spotify library (`GET /me/library/contains`).
    pub async fn check_library_contains(&self, uris: &[String]) -> Result<Vec<bool>, LiveApiError> {
        let mut out = Vec::with_capacity(uris.len());
        for chunk in uris.chunks(40) {
            let joined = chunk.join(",");
            let path = Self::path_with_query("/me/library/contains", &[("uris", joined.as_str())])?;
            let (_, val) = self.get_json(&path).await?;
            let flags = val
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .map(|v| v.as_bool().unwrap_or(false))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_else(|| vec![false; chunk.len()]);
            out.extend(flags);
        }
        Ok(out)
    }

    /// Polls `GET /me/library/contains` with progressive backoff until `predicate` returns `true` or
    /// `timeout` elapses.
    pub async fn wait_library_contains(
        &self,
        uris: &[String],
        timeout: Duration,
        label: &str,
        mut predicate: impl FnMut(&[bool]) -> bool,
    ) -> Vec<bool> {
        let started = Instant::now();
        let deadline = started + timeout;
        let mut polls = 0usize;
        loop {
            let last = match self.check_library_contains(uris).await {
                Ok(flags) if predicate(&flags) => return flags,
                Ok(flags) => {
                    polls += 1;
                    flags
                }
                Err(err) => fail_live(
                    err.kind(),
                    &format!("wait_library_contains({label})"),
                    &err.to_string(),
                    &format!(
                        "polls={polls} elapsed={:.1}s",
                        started.elapsed().as_secs_f32()
                    ),
                ),
            };
            if Instant::now() >= deadline {
                fail_live(
                    LiveFailureKind::DeterministicBug,
                    &format!("wait_library_contains({label})"),
                    &format!(
                        "Spotify library contains responded cleanly ({polls} polls over {:.1}s, 0 network/429 errors) but predicate never matched",
                        started.elapsed().as_secs_f32()
                    ),
                    &format!("last_contains={last:?}"),
                );
            }
            let delay = backoff_duration(GROUND_TRUTH_BACKOFF_MS, polls.saturating_sub(1));
            let remaining = deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(delay.min(remaining)).await;
        }
    }

    async fn ensure_liked_tracks_scanned(&self) -> Result<(), LiveApiError> {
        {
            let cache = fixture_cache().lock().await;
            if cache.liked_tracks_scanned {
                return Ok(());
            }
        }
        let (_, val) = self
            .get_json("/me/tracks?limit=50&market=from_token")
            .await?;
        let mut cache = fixture_cache().lock().await;
        if let Some(items) = val.get("items").and_then(Value::as_array) {
            for entry in items {
                if let Some(track) = entry.get("track") {
                    record_track_fixture(&mut cache, track);
                }
            }
        }
        cache.liked_tracks_scanned = true;
        Ok(())
    }

    async fn ensure_playlist_ids_loaded(&self) -> Result<Vec<String>, LiveApiError> {
        {
            let cache = fixture_cache().lock().await;
            if let Some(ids) = &cache.playlist_ids {
                return Ok(ids.clone());
            }
        }
        let (_, pl_val) = self.get_json("/me/playlists?limit=50").await?;
        let ids = parse_scannable_playlist_ids(&pl_val);
        let mut cache = fixture_cache().lock().await;
        cache.playlist_ids = Some(ids.clone());
        Ok(ids)
    }

    async fn scan_playlist_into_cache(&self, id: &str) -> Result<bool, LiveApiError> {
        {
            let cache = fixture_cache().lock().await;
            if cache.scanned_playlist_ids.contains(id) {
                return Ok(false);
            }
        }
        let path = format!("/playlists/{id}/items?limit=50&market=from_token");
        let items_val = match self.get_json(&path).await {
            Ok((_, val)) => val,
            // Under Spotify's Personal Web API, non-owned followed playlists can return 403/404;
            // skip them and continue scanning readable user playlists.
            Err(LiveApiError::HttpStatus {
                status: 403 | 404, ..
            }) => {
                fixture_cache()
                    .lock()
                    .await
                    .scanned_playlist_ids
                    .insert(id.to_owned());
                return Ok(false);
            }
            Err(err) => return Err(err),
        };
        let mut cache = fixture_cache().lock().await;
        let mut pl_uris = Vec::new();
        if let Some(items) = items_val.get("items").and_then(Value::as_array) {
            for entry in items {
                let item = entry.get("item").or_else(|| entry.get("track"));
                if let Some(track) = item
                    && let Some(uri) = record_track_fixture(&mut cache, track)
                {
                    pl_uris.push(uri);
                }
            }
        }
        let ctx_uri = format!("spotify:playlist:{id}");
        if !pl_uris.is_empty() && !cache.playlists.iter().any(|(u, _)| u == &ctx_uri) {
            cache.playlists.push((ctx_uri, pl_uris));
        }
        cache.scanned_playlist_ids.insert(id.to_owned());
        Ok(true)
    }

    /// Dynamically samples a playable track with full metadata (artist, album, cover art) from
    /// the test account's library, reusing the process-local fixture cache on subsequent tests.
    pub async fn sample_track_with_details(&self) -> Result<LiveTrackSample, LiveApiError> {
        let find_detailed = |cache: &AccountFixtureCache| {
            cache
                .tracks
                .iter()
                .find(|s| s.cover_url.is_some() && s.album_id.is_some() && s.artist_id.is_some())
                .cloned()
        };

        if let Some(sample) = find_detailed(&*fixture_cache().lock().await) {
            return Ok(sample);
        }

        self.ensure_liked_tracks_scanned().await?;
        if let Some(sample) = find_detailed(&*fixture_cache().lock().await) {
            return Ok(sample);
        }

        for id in self.ensure_playlist_ids_loaded().await? {
            if self.scan_playlist_into_cache(&id).await?
                && let Some(sample) = find_detailed(&*fixture_cache().lock().await)
            {
                return Ok(sample);
            }
        }

        Err(LiveApiError::Other(
            "no playable track with album/artist/cover metadata found in test account".to_owned(),
        ))
    }

    /// Dynamically discovers playable track URIs from the signed-in user's own Liked Songs or
    /// playlists so tests never hardcode real catalog URIs in source code. Results and inline
    /// ISRCs are cached in memory for the current test binary.
    pub async fn sample_playable_tracks(
        &self,
        min_count: usize,
    ) -> Result<Vec<String>, LiveApiError> {
        {
            let cache = fixture_cache().lock().await;
            if cache.tracks.len() >= min_count {
                return Ok(cache.tracks.iter().map(|t| t.uri.clone()).collect());
            }
        }

        self.ensure_liked_tracks_scanned().await?;
        {
            let cache = fixture_cache().lock().await;
            if cache.tracks.len() >= min_count {
                return Ok(cache.tracks.iter().map(|t| t.uri.clone()).collect());
            }
        }

        // Fallback: sample from the user's playlists if Liked Songs has fewer than `min_count`.
        for id in self.ensure_playlist_ids_loaded().await? {
            if self.scan_playlist_into_cache(&id).await? {
                let cache = fixture_cache().lock().await;
                if cache.tracks.len() >= min_count {
                    return Ok(cache.tracks.iter().map(|t| t.uri.clone()).collect());
                }
            }
        }

        let found = fixture_cache().lock().await.tracks.len();
        Err(LiveApiError::Other(format!(
            "need at least {min_count} playable tracks in the test account's library (found {found})"
        )))
    }

    /// Samples `min_count` playable track URIs with distinct ISO 3901 ISRCs and duration at least
    /// `MIN_SAMPLE_TRACK_DURATION_MS`, continuing through `/me/playlists` if `/me/tracks` lacks
    /// enough distinct long tracks, and falling back to shorter distinct tracks only if the entire
    /// scanned library lacks enough `>= 90s` recordings.
    pub async fn sample_distinct_playable_tracks(
        &self,
        min_count: usize,
    ) -> Result<Vec<String>, LiveApiError> {
        {
            let cache = fixture_cache().lock().await;
            let picked = cache.select_distinct_uris(min_count, MIN_SAMPLE_TRACK_DURATION_MS);
            if picked.len() >= min_count {
                return Ok(picked);
            }
        }

        self.ensure_liked_tracks_scanned().await?;
        {
            let cache = fixture_cache().lock().await;
            let picked = cache.select_distinct_uris(min_count, MIN_SAMPLE_TRACK_DURATION_MS);
            if picked.len() >= min_count {
                return Ok(picked);
            }
        }

        for id in self.ensure_playlist_ids_loaded().await? {
            if self.scan_playlist_into_cache(&id).await? {
                let cache = fixture_cache().lock().await;
                let picked = cache.select_distinct_uris(min_count, MIN_SAMPLE_TRACK_DURATION_MS);
                if picked.len() >= min_count {
                    return Ok(picked);
                }
            }
        }

        let cache = fixture_cache().lock().await;
        let fallback = cache.select_best_distinct_uris(min_count);
        if fallback.len() >= min_count {
            return Ok(fallback);
        }
        Err(LiveApiError::Other(format!(
            "need at least {min_count} playable tracks in the test account's library (found {})",
            fallback.len()
        )))
    }

    /// Finds a user playlist context URI (`spotify:playlist:<id>`) with at least `min_tracks`
    /// playable tracks, reusing the process-local fixture cache on subsequent tests.
    pub async fn sample_playable_playlist(
        &self,
        min_tracks: usize,
    ) -> Result<(String, Vec<String>), LiveApiError> {
        let find_playlist = |cache: &AccountFixtureCache| {
            cache
                .playlists
                .iter()
                .find(|(_, uris)| uris.len() >= min_tracks)
                .cloned()
        };

        if let Some(found) = find_playlist(&*fixture_cache().lock().await) {
            return Ok(found);
        }

        for id in self.ensure_playlist_ids_loaded().await? {
            if self.scan_playlist_into_cache(&id).await?
                && let Some(found) = find_playlist(&*fixture_cache().lock().await)
            {
                return Ok(found);
            }
        }

        Err(LiveApiError::Other(format!(
            "no playlist with at least {min_tracks} playable tracks found in test account"
        )))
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

    /// Returns up to the last `limit` `WARN`/`ERROR` lines from the daemon log, each capped at
    /// `DIAGNOSTIC_LINE_MAX_CHARS`, for compact terminal failure blocks.
    pub fn top_warnings(&self, limit: usize) -> Vec<String> {
        let warnings: Vec<&str> = self
            .content
            .lines()
            .filter(|line| line.contains(" WARN ") || line.contains(" ERROR "))
            .collect();
        let start = warnings.len().saturating_sub(limit);
        warnings[start..]
            .iter()
            .map(|line| {
                let mut chars = line.chars();
                let prefix: String = chars.by_ref().take(DIAGNOSTIC_LINE_MAX_CHARS).collect();
                if chars.next().is_some() {
                    format!("{prefix}...")
                } else {
                    prefix
                }
            })
            .collect()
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
    last_truth_non_linear: bool,
    // Declared last so `daemon` is stopped before `TestEnv::drop` saves failure logs and cleans up.
    pub env: TestEnv,
}

impl LiveSession {
    /// Boots a real `smoothied` + paired Soloist session with a clean empty SQLite library and
    /// waits until Soloist is both connected locally and visible in Spotify Connect.
    pub async fn start(label: &str) -> Self {
        Self::start_with_options(label, false).await
    }

    /// Boots a real `smoothied` + paired Soloist session seeded with a sanitized copy of the
    /// catalog cache from `seed_dir/library.db` (if present, with local-only locks/prefs/snapshots
    /// cleared) so delta library sync skips unchanged `snapshot_id` playlists.
    pub async fn start_seeded(label: &str) -> Self {
        Self::start_with_options(label, true).await
    }

    async fn start_with_options(label: &str, seed_library_db: bool) -> Self {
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
        register_active_failure_log(env.failure_log_target());
        prepare_fresh_token_file(&token_src, &env.data_dir.join("webapi-token.json"))
            .await
            .unwrap_live("prepare_fresh_token_file");
        copy_dir_recursive(&soloist_src, &env.data_dir.join("soloist-data"))
            .expect("copy seed soloist-data into isolated test dir");

        if seed_library_db {
            let db_src = seed_dir.join("library.db");
            if db_src.is_file() {
                seed_sanitized_library_db(&db_src, &env.data_dir.join("library.db"))
                    .expect("seed sanitized library.db into isolated test dir");
            }
        }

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
            let attach_res = tokio::time::timeout(SOLOIST_ATTACH_TIMEOUT, async {
                loop {
                    let Some((_, ev)) = events.next().await else {
                        fail_live(
                            LiveFailureKind::DeterministicBug,
                            "LiveSession::start(soloist_attach)",
                            "event stream closed while waiting for Soloist attach",
                            "",
                        );
                    };
                    match ev {
                        Event::HealthChanged(h) if h.soloist_connected => {
                            if let Some(id) = h.soloist_device_id {
                                return id;
                            }
                        }
                        Event::Notice {
                            code: NoticeCode::SoloistExpired,
                            message,
                            ..
                        } => fail_live(
                            LiveFailureKind::DeterministicBug,
                            "LiveSession::start(soloist_expired)",
                            &message,
                            "",
                        ),
                        _ => {}
                    }
                }
            })
            .await;
            match attach_res {
                Ok(id) => id,
                Err(_) => {
                    let logs = LogInspector::from_dir(&env.data_dir.join("logs"));
                    fail_live(
                        classify_logs_for_infra(&logs, 0),
                        "LiveSession::start(soloist_attach)",
                        &format!(
                            "Soloist did not attach locally within {}s",
                            SOLOIST_ATTACH_TIMEOUT.as_secs()
                        ),
                        "",
                    );
                }
            }
        };

        // Wait locally (0 HTTP) for Soloist to report Connect cluster registration before querying
        // Spotify's `GET /me/player/devices` endpoint so verification typically succeeds in 1 call.
        let local_reg_deadline = Instant::now() + SOLOIST_CONNECT_LOG_WAIT;
        while Instant::now() < local_reg_deadline {
            let logs = LogInspector::from_dir(&env.data_dir.join("logs"));
            if logs
                .raw()
                .contains("soloist registered with Spotify Connect cluster")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        // Verify Spotify Connect's live device list sees our Soloist instance.
        let reg_started = Instant::now();
        let reg_deadline = reg_started + DEVICE_REGISTER_TIMEOUT;
        let mut reg_polls = 0usize;
        loop {
            let devices = match truth.get_devices().await {
                Ok(devs) => {
                    reg_polls += 1;
                    devs
                }
                Err(err) => {
                    fail_live(
                        err.kind(),
                        "LiveSession::start(spotify_connect_register)",
                        &err.to_string(),
                        "",
                    );
                }
            };
            if devices.iter().any(|d| d.id == local_device_id.as_str()) {
                break;
            }
            if Instant::now() >= reg_deadline {
                let logs = LogInspector::from_dir(&env.data_dir.join("logs"));
                let kind = match classify_logs_for_infra(&logs, 0) {
                    LiveFailureKind::RateLimit => LiveFailureKind::RateLimit,
                    _ => LiveFailureKind::NetworkTimeout,
                };
                fail_live(
                    kind,
                    "LiveSession::start(spotify_connect_register)",
                    &format!(
                        "Soloist device {} did not appear in Spotify Connect within {}s ({reg_polls} polls)",
                        local_device_id,
                        DEVICE_REGISTER_TIMEOUT.as_secs()
                    ),
                    "",
                );
            }
            let delay = backoff_duration(DEVICE_REGISTER_BACKOFF_MS, reg_polls.saturating_sub(1));
            let remaining = reg_deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(delay.min(remaining)).await;
        }

        Self {
            env,
            daemon,
            handle,
            events,
            truth,
            local_device_id,
            last_truth_non_linear: false,
        }
    }

    /// Sends an IPC `Command` with a hard timeout, returning the raw `Result` so callers testing
    /// expected daemon errors (like `PlaylistLocked`) can inspect them directly.
    pub async fn req_result(&mut self, cmd: Command) -> Result<ResponseData, ClientError> {
        let label = format!("{cmd:?}");
        match tokio::time::timeout(IPC_REQUEST_TIMEOUT, self.handle.request(cmd)).await {
            Ok(Ok((_, resp))) => Ok(resp),
            Ok(Err(err)) => Err(err),
            Err(_) => {
                fail_live(
                    LiveFailureKind::NetworkTimeout,
                    &format!("IPC timeout ({label})"),
                    &format!(
                        "smoothied did not reply within {}s",
                        IPC_REQUEST_TIMEOUT.as_secs()
                    ),
                    "",
                );
            }
        }
    }

    /// Sends an IPC `Command` with a hard timeout and classifies any failure as `RATE_LIMIT`,
    /// `NETWORK_TIMEOUT`, or `DETERMINISTIC_BUG`.
    pub async fn req(&mut self, cmd: Command) -> ResponseData {
        let label = format!("{cmd:?}");
        match self.req_result(cmd).await {
            Ok(resp) => resp,
            Err(err) => {
                fail_live(
                    classify_client_error(&err),
                    &format!("IPC ({label})"),
                    &err.to_string(),
                    "",
                );
            }
        }
    }

    /// Sends an IPC `Command` expecting `ResponseData::Ack` under a hard timeout.
    pub async fn req_ack(&mut self, cmd: Command) {
        let label = format!("{cmd:?}");
        let resp = self.req(cmd).await;
        if !matches!(resp, ResponseData::Ack) {
            fail_live(
                LiveFailureKind::DeterministicBug,
                &format!("IPC Ack ({label})"),
                &format!("expected ResponseData::Ack, got {resp:?}"),
                "",
            );
        }
    }

    /// Ensures local Soloist is the active Connect target (claiming playback away from any
    /// already-active remote device like a phone) before running local playback assertions.
    pub async fn ensure_local_active(&mut self) {
        let mut sync_state = self.snapshot().await.sync_state;
        if sync_state != SyncState::LocalActive {
            let _ = self.req_result(Command::ReconcileNow).await;
            sync_state = self.snapshot().await.sync_state;
        }

        if sync_state == SyncState::RemoteActive {
            self.req_ack(Command::ClaimLocal).await;
            self.wait_snapshot(Duration::from_secs(12), "ClaimLocal -> LocalActive", |s| {
                s.sync_state == SyncState::LocalActive
            })
            .await;
            let _ = self.req_result(Command::SetVolume { pct: 0 }).await;
        }
    }

    /// Starts playback of `uris` on this session's local Soloist at volume 0 so live tests never
    /// blast audio through host speakers.
    pub async fn start_muted_playback(&mut self, uris: &[String]) {
        self.ensure_local_active().await;
        let first_uri = uris.first().cloned();
        let first_isrc = match &first_uri {
            Some(uri) => self.truth.get_track_isrc(uri).await,
            None => None,
        };
        let track_uris: Vec<TrackUri> = uris.iter().cloned().map(TrackUri::from).collect();
        self.req_ack(Command::PlayTracks {
            uris: track_uris,
            offset: 0,
            position_ms: 0,
        })
        .await;

        let local_id = self.local_device_id.as_str().to_owned();
        let truth = self
            .wait_synced_playback(
                Duration::from_secs(12),
                "local soloist active on requested track",
                |s| {
                    let track_ok = first_uri.as_deref().is_none_or(|exp| {
                        s.playback.item.as_ref().is_some_and(|item| {
                            item.uri.as_str() == exp
                                || item
                                    .linked_from_uri
                                    .as_ref()
                                    .is_some_and(|u| u.as_str() == exp)
                                || first_isrc.as_deref().is_some_and(|isrc| {
                                    item.isrc
                                        .as_deref()
                                        .is_some_and(|got| got.eq_ignore_ascii_case(isrc))
                                })
                        })
                    });
                    s.sync_state == SyncState::LocalActive
                        && s.playback.status == PlaybackStatus::Playing
                        && track_ok
                },
                |pb| {
                    let track_ok = first_uri
                        .as_deref()
                        .is_none_or(|exp| pb.matches_track_or_isrc(exp, first_isrc.as_deref()));
                    pb.device_id.as_deref() == Some(local_id.as_str()) && pb.is_playing && track_ok
                },
            )
            .await;
        self.last_truth_non_linear = truth.shuffle_state || truth.repeat_state != RepeatMode::Off;

        let _ = self.req_result(Command::SetVolume { pct: 0 }).await;
    }

    /// Normalizes pre-existing account playback modes (`shuffle = false`, `repeat = Off`) over
    /// local Soloist WS (0 Spotify HTTP calls when `LocalActive`) so ordered queue and skip tests
    /// run deterministically regardless of prior account state.
    ///
    /// When prior playback had `shuffle = true` or `repeat != Off`, also confirms settlement on
    /// Spotify Connect via `SpotifyGroundTruth` so Soloist's optimistic local flag update cannot
    /// race ahead of an immediate `Next` or queue read.
    pub async fn normalize_linear_playback(&mut self) {
        let before = self.snapshot().await;
        let was_non_linear = self.last_truth_non_linear
            || before.playback.shuffle
            || before.playback.repeat != RepeatMode::Off;

        self.req_ack(Command::SetShuffle { enabled: false }).await;
        self.req_ack(Command::SetRepeat {
            mode: RepeatMode::Off,
        })
        .await;
        self.wait_snapshot(
            Duration::from_secs(8),
            "linear playback (shuffle=false, repeat=Off)",
            |s| !s.playback.shuffle && s.playback.repeat == RepeatMode::Off,
        )
        .await;

        if was_non_linear {
            self.truth
                .wait_playback(
                    Duration::from_secs(10),
                    "linear playback settled on Spotify (shuffle=false, repeat=Off)",
                    |pb| !pb.shuffle_state && pb.repeat_state == RepeatMode::Off,
                )
                .await;
            self.last_truth_non_linear = false;
        }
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

    /// Queries `Command::GetSnapshot` and returns the daemon's current `DaemonSnapshot`.
    pub async fn snapshot(&mut self) -> DaemonSnapshot {
        match self.req(Command::GetSnapshot).await {
            ResponseData::Snapshot(snap) => *snap,
            other => fail_live(
                LiveFailureKind::DeterministicBug,
                "GetSnapshot",
                &format!("expected Snapshot, got {other:?}"),
                "",
            ),
        }
    }

    /// Queries `Command::GetHealthAndTelemetry` and returns the cumulative Spotify HTTP request count.
    pub async fn http_requests_total(&mut self) -> u64 {
        match self.req(Command::GetHealthAndTelemetry).await {
            ResponseData::Health(h) => h.http_requests_total,
            other => fail_live(
                LiveFailureKind::DeterministicBug,
                "GetHealthAndTelemetry",
                &format!("expected Health, got {other:?}"),
                "",
            ),
        }
    }

    /// Waits for `Command::GetSnapshot` to satisfy `predicate`, waking immediately on daemon IPC
    /// push events (0 Spotify HTTP calls) with a bounded fallback tick instead of tight polling.
    pub async fn wait_snapshot(
        &mut self,
        timeout: Duration,
        label: &str,
        mut predicate: impl FnMut(&DaemonSnapshot) -> bool,
    ) -> DaemonSnapshot {
        let started = Instant::now();
        let deadline = started + timeout;
        let mut checks = 0usize;
        loop {
            let snap = self.snapshot().await;
            checks += 1;
            if predicate(&snap) {
                return snap;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                let logs = self.logs();
                let kind = classify_logs_for_infra(&logs, snap.health.http_429_count);
                fail_live(
                    kind,
                    &format!("wait_snapshot({label})"),
                    &format!(
                        "predicate never matched after {checks} checks ({:.1}s); sync={:?} status={:?} track={:?} http_429={}",
                        started.elapsed().as_secs_f32(),
                        snap.sync_state,
                        snap.playback.status,
                        snap.playback.item.as_ref().map(|t| t.uri.as_str()),
                        snap.health.http_429_count,
                    ),
                    "",
                );
            }
            let _ =
                tokio::time::timeout(remaining.min(EVENT_FALLBACK_TICK), self.events.next()).await;
        }
    }

    /// Event-gated ground-truth helper for daemon-initiated playback mutations:
    /// 1. Waits locally on daemon push events until `local_pred` matches (0 Spotify HTTP calls).
    /// 2. Verifies independent Spotify Web API ground truth via `truth.wait_playback` (typically 1
    ///    HTTP call once local Soloist state has settled).
    pub async fn wait_synced_playback(
        &mut self,
        timeout: Duration,
        label: &str,
        local_pred: impl FnMut(&DaemonSnapshot) -> bool,
        truth_pred: impl FnMut(&LivePlaybackTruth) -> bool,
    ) -> LivePlaybackTruth {
        let started = Instant::now();
        let local_budget = timeout.min(LOCAL_SETTLE_TIMEOUT);
        self.wait_snapshot(local_budget, &format!("local settle: {label}"), local_pred)
            .await;

        let remaining = timeout
            .saturating_sub(started.elapsed())
            .max(Duration::from_secs(4));
        self.truth.wait_playback(remaining, label, truth_pred).await
    }

    /// Triggers `Command::TriggerLibrarySync` and drives off daemon push events until sync returns
    /// to `LibrarySyncPhase::Idle`, failing fast as `RATE_LIMIT` if Spotify returns a long 429.
    pub async fn trigger_and_wait_library_sync(
        &mut self,
        force_full: bool,
        timeout: Duration,
    ) -> LibrarySyncState {
        let prev_completed = self.snapshot().await.library_sync.last_completed_ms;
        self.req_ack(Command::TriggerLibrarySync {
            force_full,
            force_liked: false,
        })
        .await;

        let started = Instant::now();
        let deadline = started + timeout;
        loop {
            let snap = self.snapshot().await;
            let state = snap.library_sync;
            if state.phase == LibrarySyncPhase::Failed {
                let logs = self.logs();
                fail_live(
                    classify_logs_for_infra(&logs, snap.health.http_429_count),
                    "TriggerLibrarySync",
                    &format!(
                        "library sync entered Failed phase after {:.1}s (http_429={})",
                        started.elapsed().as_secs_f32(),
                        snap.health.http_429_count
                    ),
                    "",
                );
            }
            if state.phase == LibrarySyncPhase::Idle
                && state.last_completed_ms.is_some()
                && state.last_completed_ms != prev_completed
            {
                return state;
            }
            if snap.health.http_429_count > 0 && started.elapsed() >= LIBRARY_SYNC_429_GRACE {
                fail_live(
                    LiveFailureKind::RateLimit,
                    "TriggerLibrarySync",
                    &format!(
                        "library sync stalled on Spotify HTTP 429 after {:.1}s (phase={:?} {}/{} http_429={})",
                        started.elapsed().as_secs_f32(),
                        state.phase,
                        state.synced_playlists,
                        state.total_playlists,
                        snap.health.http_429_count,
                    ),
                    "",
                );
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                let logs = self.logs();
                let kind = match classify_logs_for_infra(&logs, snap.health.http_429_count) {
                    LiveFailureKind::RateLimit => LiveFailureKind::RateLimit,
                    _ => LiveFailureKind::NetworkTimeout,
                };
                fail_live(
                    kind,
                    "TriggerLibrarySync",
                    &format!(
                        "timed out after {}s waiting for library sync (phase={:?} {}/{} http_429={})",
                        timeout.as_secs(),
                        state.phase,
                        state.synced_playlists,
                        state.total_playlists,
                        snap.health.http_429_count,
                    ),
                    "",
                );
            }
            if let Ok(Some((_, ev))) =
                tokio::time::timeout(remaining.min(EVENT_FALLBACK_TICK), self.events.next()).await
                && let Event::Notice {
                    code: NoticeCode::RateLimited,
                    retry_after_secs,
                    message,
                    ..
                } = ev
                && retry_after_secs.unwrap_or(u64::MAX) > MAX_429_AUTO_WAIT_SECS
            {
                fail_live(
                    LiveFailureKind::RateLimit,
                    "TriggerLibrarySync",
                    &format!(
                        "daemon hit Spotify HTTP 429 (retry_after={}): {message}",
                        format_retry_after(retry_after_secs)
                    ),
                    "",
                );
            }
        }
    }

    /// Cleanly pauses playback, shuts down `smoothied`, waits for log flush, and returns the
    /// final `LogInspector`.
    pub async fn shutdown(mut self) -> LogInspector {
        let _ =
            tokio::time::timeout(SHUTDOWN_RPC_TIMEOUT, self.handle.request(Command::Pause)).await;
        let _ = tokio::time::timeout(
            SHUTDOWN_RPC_TIMEOUT,
            self.handle.request(Command::ShutdownDaemon),
        )
        .await;
        let status = self.daemon.wait_exit(SHUTDOWN_EXIT_TIMEOUT).await;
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

/// Writes an up-to-date OAuth token into `dst_token_path` without mutating `seed_token_path`,
/// refreshing at most once per test binary via the process-local `FRESH_TOKEN_CACHE`.
async fn prepare_fresh_token_file(
    seed_token_path: &Path,
    dst_token_path: &Path,
) -> Result<(), LiveApiError> {
    let mut guard = fresh_token_cache().lock().await;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let token = if let Some(cached) = guard.as_ref()
        && cached.expires_at_epoch > now.saturating_add(TOKEN_REFRESH_MARGIN_SECS)
    {
        cached.clone()
    } else {
        let raw = fs::read_to_string(seed_token_path).map_err(|e| {
            LiveApiError::Other(format!("failed reading {}: {e}", seed_token_path.display()))
        })?;
        let mut loaded: StoredToken = serde_json::from_str(&raw).map_err(|e| {
            LiveApiError::Other(format!("failed parsing {}: {e}", seed_token_path.display()))
        })?;

        if loaded.expires_at_epoch <= now.saturating_add(TOKEN_REFRESH_MARGIN_SECS) {
            let http = Client::builder()
                .connect_timeout(HTTP_CONNECT_TIMEOUT)
                .timeout(HTTP_REQUEST_TIMEOUT)
                .build()
                .map_err(|e| {
                    LiveApiError::Other(format!("failed creating token refresh client: {e}"))
                })?;
            let resp = http
                .post(SPOTIFY_TOKEN_URL)
                .form(&[
                    ("client_id", loaded.client_id.as_str()),
                    ("grant_type", "refresh_token"),
                    ("refresh_token", loaded.refresh_token.as_str()),
                ])
                .send()
                .await
                .map_err(|e| LiveApiError::NetworkTimeout {
                    method: "POST".to_owned(),
                    path: "/api/token".to_owned(),
                    detail: format_error_chain(&e),
                })?;
            let status = resp.status().as_u16();
            let retry_after = resp
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok());
            let body = resp
                .text()
                .await
                .map_err(|e| LiveApiError::NetworkTimeout {
                    method: "POST".to_owned(),
                    path: "/api/token".to_owned(),
                    detail: format_error_chain(&e),
                })?;
            if status == 429 {
                return Err(LiveApiError::RateLimited {
                    method: "POST".to_owned(),
                    path: "/api/token".to_owned(),
                    retry_after_secs: retry_after,
                    body,
                });
            }
            if !(200..300).contains(&status) {
                return Err(LiveApiError::HttpStatus {
                    method: "POST".to_owned(),
                    path: "/api/token".to_owned(),
                    status,
                    body,
                });
            }
            let parsed: RefreshResponse = serde_json::from_str(&body)
                .map_err(|e| LiveApiError::Other(format!("parse token refresh response: {e}")))?;
            loaded.access_token = parsed.access_token;
            if let Some(rt) = parsed.refresh_token {
                loaded.refresh_token = rt;
            }
            if let Some(sc) = parsed.scope {
                loaded.scope = Some(sc);
            }
            loaded.expires_at_epoch = now.saturating_add(parsed.expires_in);
        }

        *guard = Some(loaded.clone());
        loaded
    };

    let json_str = serde_json::to_string_pretty(&token)
        .map_err(|e| LiveApiError::Other(format!("serialize token: {e}")))?;
    fs::write(dst_token_path, json_str).map_err(|e| {
        LiveApiError::Other(format!("failed writing {}: {e}", dst_token_path.display()))
    })?;
    Ok(())
}

/// Copies `src_db` into `dst_db` via SQLite's online backup API (safe against an open WAL file in
/// `seed_dir`) and clears all desktop local-only state so only the `snapshot_id`-keyed catalog
/// cache is reused.
fn seed_sanitized_library_db(src_db: &Path, dst_db: &Path) -> Result<(), rusqlite::Error> {
    let src = Connection::open_with_flags(
        src_db,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let mut dst = Connection::open(dst_db)?;
    {
        let backup = Backup::new(&src, &mut dst)?;
        backup.run_to_completion(128, Duration::from_millis(5), None)?;
    }
    dst.execute_batch(
        "UPDATE playlists SET locked = 0;
         DELETE FROM context_prefs;
         DELETE FROM session_snapshots;
         DELETE FROM kv_state;",
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn synthetic_track(id: &str, duration_ms: u64, isrc: Option<&str>) -> LiveTrackSample {
        LiveTrackSample {
            uri: format!("spotify:track:{id}"),
            id: id.to_owned(),
            name: format!("Track {id}"),
            artist_name: "Synthetic Artist".to_owned(),
            artist_id: Some("art_syn1".to_owned()),
            album_name: "Synthetic Album".to_owned(),
            album_id: Some("alb_syn1".to_owned()),
            duration_ms,
            cover_url: Some("https://img.example/syn.jpg".to_owned()),
            isrc: isrc.map(str::to_owned),
        }
    }

    #[test]
    fn select_distinct_prefers_long_distinct_isrcs_case_insensitively() {
        let cache = AccountFixtureCache {
            tracks: vec![
                synthetic_track("short1", 30_000, Some("SYN000000001")),
                synthetic_track("long1", 120_000, Some("SYN000000002")),
                synthetic_track("long1_dup", 180_000, Some("syn000000002")),
                synthetic_track("long2", MIN_SAMPLE_TRACK_DURATION_MS, Some("SYN000000003")),
                synthetic_track("long_no_isrc", 95_000, None),
            ],
            ..Default::default()
        };

        let picked = cache.select_distinct_uris(3, MIN_SAMPLE_TRACK_DURATION_MS);
        assert_eq!(
            picked,
            vec![
                "spotify:track:long1",
                "spotify:track:long2",
                "spotify:track:long_no_isrc",
            ]
        );
    }

    #[test]
    fn select_best_distinct_falls_back_to_short_distinct_before_duplicate_isrcs() {
        let cache = AccountFixtureCache {
            tracks: vec![
                synthetic_track("long1", 150_000, Some("SYN000000010")),
                synthetic_track("long1_relink", 150_000, Some("SYN000000010")),
                synthetic_track("short2", 45_000, Some("SYN000000011")),
                synthetic_track("short3", 50_000, Some("SYN000000012")),
            ],
            ..Default::default()
        };

        let picked = cache.select_best_distinct_uris(3);
        assert_eq!(
            picked,
            vec![
                "spotify:track:long1",
                "spotify:track:short2",
                "spotify:track:short3",
            ]
        );

        // Requesting 4 forces last-resort fallback to the duplicate ISRC track.
        let picked_all = cache.select_best_distinct_uris(4);
        assert_eq!(
            picked_all,
            vec![
                "spotify:track:long1",
                "spotify:track:short2",
                "spotify:track:short3",
                "spotify:track:long1_relink",
            ]
        );
    }

    #[test]
    fn select_distinct_handles_zero_and_empty_cache() {
        let cache = AccountFixtureCache::default();
        assert!(
            cache
                .select_distinct_uris(0, MIN_SAMPLE_TRACK_DURATION_MS)
                .is_empty()
        );
        assert!(cache.select_best_distinct_uris(0).is_empty());
        assert!(cache.select_best_distinct_uris(3).is_empty());
    }

    #[test]
    fn parse_scannable_playlist_ids_skips_empty_playlists() {
        let payload = json!({
            "items": [
                { "id": "pl_empty_items", "items": { "total": 0 } },
                { "id": "pl_empty_tracks", "tracks": { "total": 0 } },
                { "id": "pl_nonempty_items", "items": { "total": 4 } },
                { "id": "pl_nonempty_tracks", "tracks": { "total": 2 } },
                { "id": "pl_unknown_total" }
            ]
        });
        assert_eq!(
            parse_scannable_playlist_ids(&payload),
            vec![
                "pl_nonempty_items",
                "pl_nonempty_tracks",
                "pl_unknown_total"
            ]
        );
    }
}
