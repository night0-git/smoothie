//! Concrete single-egress Spotify Web API HTTP/2 client implementing `NetClient`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use reqwest::{Client, Method, header};
use serde_json::{Value, json};
use smoothie_protocol::{
    AlbumDetail, AlbumId, AlbumRef, AlbumSummary, ArtistDetail, ArtistId, ArtistSummary,
    CatalogSearchResults, ContextUri, DeviceId, DeviceInfo, FollowedArtistsPage, Offset,
    PlaylistDetail, PlaylistId, PlaylistSummary, RepeatMode, TrackSummary, TrackUri, UserProfile,
};
use url::Url;

use crate::builder::{PlaylistWriteOp, WritePlan};
use crate::net::NetError;
use crate::net::api::{
    NetClient, PLAYLIST_ITEMS_FIELDS, RemotePlayback, RemotePlaylistMeta, RemoteQueue,
    parse_album_summary, parse_artist_summary, parse_device_value, parse_playlist_item_entry,
    parse_playlist_meta_value, parse_remote_playback, parse_remote_queue, parse_track_value,
    parse_track_with_album_fallback, parse_user_profile,
};
use crate::net::auth::AuthManager;
use crate::net::scheduler::{
    BACKGROUND_MAX_CONCURRENCY, InflightCoalescer, NetTelemetrySnapshot, PriorityLane, Scheduler,
};
use crate::store::{PlaylistWriteMeta, StoredPlaylistTrack};

const DEFAULT_SPOTIFY_API_BASE: &str = "https://api.spotify.com/v1";
const PLAYLIST_PAGE_LIMIT: usize = 50;
const PLAYLIST_ITEMS_PAGE_LIMIT: usize = 100;
const LIKED_TRACKS_PAGE_LIMIT: usize = 50;
const ALBUM_TRACKS_PAGE_LIMIT: usize = 50;
/// Maximum albums per page accepted by Spotify's 2026 Personal tier `GET /artists/{id}/albums`
/// (`limit` range `1..=10`, default `5`; `limit > 10` returns HTTP 400 `Invalid limit`).
/// Ref: <https://developer.spotify.com/documentation/web-api/reference/get-an-artists-albums>.
const ARTIST_ALBUMS_PAGE_LIMIT: usize = 10;
const LIBRARY_URIS_BATCH_LIMIT: usize = 40;
const RECENTLY_PLAYED_MAX_LIMIT: usize = 50;
/// Maximum results per type accepted by Spotify's 2026 Personal tier `GET /search` (`limit > 10`
/// returns HTTP 400 `Invalid limit`).
#[cfg_attr(not(feature = "extras-catalog"), allow(dead_code))]
pub(crate) const SEARCH_MAX_LIMIT: usize = 10;
const BACKGROUND_429_MAX_RETRIES: usize = 3;
const BACKGROUND_5XX_MAX_RETRIES: usize = 1;
const BACKGROUND_5XX_RETRY_DELAY: Duration = Duration::from_millis(500);

/// Single HTTP/2 egress pool for all Spotify Web API traffic.
#[derive(Clone)]
pub struct SpotifyNetClient {
    http: Client,
    api_base: String,
    auth: AuthManager,
    scheduler: Scheduler,
    coalescer: InflightCoalescer,
    saw_transport_error: Arc<AtomicBool>,
    on_transport_recovered: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl SpotifyNetClient {
    /// Builds a production client backed by `auth` and a persistent HTTP/2 connection pool.
    pub fn new(auth: AuthManager) -> Result<Self, NetError> {
        Self::with_base_and_concurrency(auth, DEFAULT_SPOTIFY_API_BASE, BACKGROUND_MAX_CONCURRENCY)
    }

    /// Builds a client targeting a custom API base URL and background concurrency cap
    /// (used in offline mock-server tests).
    pub fn with_base_and_concurrency(
        auth: AuthManager,
        api_base: impl Into<String>,
        background_concurrency: usize,
    ) -> Result<Self, NetError> {
        let http = Client::builder()
            .http2_adaptive_window(true)
            .pool_idle_timeout(Duration::from_secs(90))
            .timeout(Duration::from_secs(20))
            .build()?;
        Ok(Self {
            http,
            api_base: api_base.into().trim_end_matches('/').to_owned(),
            auth,
            scheduler: Scheduler::new(background_concurrency),
            coalescer: InflightCoalescer::default(),
            saw_transport_error: Arc::new(AtomicBool::new(false)),
            on_transport_recovered: None,
        })
    }

    /// Registers a callback invoked once whenever a Spotify HTTP call succeeds after one or more
    /// transport-level failures (used to wake the local playback supervisor on network return).
    pub fn with_transport_recovery_hook<F>(mut self, hook: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_transport_recovered = Some(Arc::new(hook));
        self
    }

    fn note_transport_error(&self) {
        self.saw_transport_error.store(true, Ordering::Release);
    }

    fn note_transport_ok(&self) {
        // Transitioning from an HTTP transport error back to a live Spotify response proves
        // network connectivity returned; notify the local playback supervisor.
        if self.saw_transport_error.swap(false, Ordering::AcqRel)
            && let Some(hook) = &self.on_transport_recovered
        {
            hook();
        }
    }

    /// Returns a reference to the shared OAuth manager.
    pub fn auth(&self) -> &AuthManager {
        &self.auth
    }

    /// Starts an interactive PKCE login using the shared HTTP client.
    pub async fn begin_pkce_login(
        &self,
        client_id: String,
        redirect_uri: String,
    ) -> Result<(String, tokio::task::JoinHandle<Result<(), NetError>>), NetError> {
        self.auth
            .begin_pkce_login(self.http.clone(), client_id, redirect_uri)
            .await
    }

    /// Returns a point-in-time snapshot of HTTP egress telemetry counters.
    pub fn telemetry_snapshot(&self) -> NetTelemetrySnapshot {
        self.scheduler.telemetry_snapshot()
    }

    /// Executes an authenticated HTTP request through the priority scheduler, updating transport
    /// recovery state once at the request boundary.
    async fn send_once(
        &self,
        lane: PriorityLane,
        method: Method,
        path_or_url: &str,
        body: Option<&Value>,
        attempt: usize,
    ) -> Result<(u16, String), NetError> {
        let res = self
            .send_once_inner(lane, method, path_or_url, body, attempt)
            .await;
        match &res {
            Err(NetError::Http(_)) => self.note_transport_error(),
            Ok(_)
            | Err(NetError::Api { .. } | NetError::RateLimited { .. } | NetError::AuthFailed(_)) => {
                self.note_transport_ok()
            }
            Err(_) => {}
        }
        res
    }

    async fn send_once_inner(
        &self,
        lane: PriorityLane,
        method: Method,
        path_or_url: &str,
        body: Option<&Value>,
        attempt: usize,
    ) -> Result<(u16, String), NetError> {
        let _permit = self.scheduler.acquire(lane).await?;
        let mut token = self.auth.valid_access_token(&self.http).await?;
        let url = self.resolve_url(path_or_url);
        let log_target = crate::log::format_http_target(&url);
        let mut auth_retried = false;

        loop {
            let started = Instant::now();
            let mut req = self.http.request(method.clone(), &url).bearer_auth(&token);
            if let Some(payload) = body {
                req = req.json(payload);
            } else if matches!(method, Method::PUT | Method::POST | Method::PATCH) {
                // Spotify's edge proxy rejects bodyless write calls with HTTP 411 without an explicit length.
                req = req.header(header::CONTENT_LENGTH, "0");
            }

            let resp = match req.send().await {
                Ok(resp) => resp,
                Err(err) => {
                    tracing::warn!(
                        target: "daemon::http",
                        lane = ?lane,
                        method = %method,
                        path = %log_target,
                        attempt,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        error = %err,
                        "spotify http transport error"
                    );
                    return Err(err.into());
                }
            };
            let status = resp.status().as_u16();
            let retry_after = resp
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok());
            let text = resp.text().await?;
            let elapsed_ms = started.elapsed().as_millis() as u64;
            self.scheduler.record_response(status, text.len());

            if status == 429 {
                let secs = self
                    .scheduler
                    .note_rate_limited(retry_after.unwrap_or(2))
                    .await;
                tracing::warn!(
                    target: "daemon::http",
                    lane = ?lane,
                    method = %method,
                    path = %log_target,
                    status,
                    retry_after_secs = secs,
                    attempt,
                    elapsed_ms,
                    "spotify http rate limited"
                );
                return Err(NetError::RateLimited {
                    retry_after_secs: secs,
                });
            }
            if status == 401 {
                if !auth_retried {
                    tracing::info!(
                        target: "daemon::http",
                        lane = ?lane,
                        method = %method,
                        path = %log_target,
                        status,
                        elapsed_ms,
                        "spotify http unauthorized; refreshing token and retrying once"
                    );
                    token = self.auth.refresh_if_stale(&self.http, &token).await?;
                    auth_retried = true;
                    continue;
                }
                tracing::warn!(
                    target: "daemon::http",
                    lane = ?lane,
                    method = %method,
                    path = %log_target,
                    status,
                    elapsed_ms,
                    "spotify http unauthorized"
                );
                return Err(NetError::NotAuthenticated);
            }
            if !(200..300).contains(&status) {
                let truncated = truncate_error(&text);
                tracing::warn!(
                    target: "daemon::http",
                    lane = ?lane,
                    method = %method,
                    path = %log_target,
                    status,
                    elapsed_ms,
                    bytes_rx = text.len(),
                    body = %truncated,
                    "spotify http error"
                );
                return Err(NetError::Api {
                    status,
                    message: truncated,
                });
            }

            tracing::debug!(
                target: "daemon::http",
                lane = ?lane,
                method = %method,
                path = %log_target,
                status,
                elapsed_ms,
                bytes_rx = text.len(),
                "spotify http ok"
            );

            return Ok((status, text));
        }
    }

    /// Executes a request, retrying automatically on HTTP 429 (and once on transient 502/503/504
    /// for idempotent `GET`s) on `Background` work while surfacing errors immediately on
    /// `Interactive` and `Reconcile` lanes.
    async fn send_with_policy(
        &self,
        lane: PriorityLane,
        method: Method,
        path_or_url: &str,
        body: Option<&Value>,
    ) -> Result<(u16, String), NetError> {
        let max_429_retries = match lane {
            PriorityLane::Background => BACKGROUND_429_MAX_RETRIES,
            PriorityLane::Interactive | PriorityLane::Reconcile => 0,
        };
        let max_5xx_retries = if lane == PriorityLane::Background && method == Method::GET {
            BACKGROUND_5XX_MAX_RETRIES
        } else {
            0
        };
        let mut attempt = 0usize;
        let mut retries_429 = 0usize;
        let mut retries_5xx = 0usize;
        loop {
            match self
                .send_once(lane, method.clone(), path_or_url, body, attempt)
                .await
            {
                Ok(res) => return Ok(res),
                Err(NetError::RateLimited { retry_after_secs })
                    if retries_429 < max_429_retries =>
                {
                    retries_429 += 1;
                    attempt += 1;
                    tracing::debug!(
                        target: "daemon::http",
                        lane = ?lane,
                        method = %method,
                        retry_after_secs,
                        next_attempt = attempt,
                        "retrying rate-limited background request"
                    );
                    continue;
                }
                Err(NetError::Api { status, .. })
                    if matches!(status, 502..=504) && retries_5xx < max_5xx_retries =>
                {
                    retries_5xx += 1;
                    attempt += 1;
                    tracing::debug!(
                        target: "daemon::http",
                        lane = ?lane,
                        method = %method,
                        status,
                        next_attempt = attempt,
                        delay_ms = BACKGROUND_5XX_RETRY_DELAY.as_millis() as u64,
                        "retrying transient 5xx background GET"
                    );
                    tokio::time::sleep(BACKGROUND_5XX_RETRY_DELAY).await;
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Executes a coalesced `GET` returning parsed JSON (or `Value::Null` on HTTP 204).
    async fn get_json_coalesced(
        &self,
        lane: PriorityLane,
        path_or_url: &str,
    ) -> Result<(u16, Value), NetError> {
        let url = self.resolve_url(path_or_url);
        let tier = match lane {
            PriorityLane::Background => "bg",
            PriorityLane::Interactive | PriorityLane::Reconcile => "urgent",
        };
        let coalesce_key = format!("{tier}:{url}");
        let client = self.clone();
        let req_url = url.clone();
        let raw = self
            .coalescer
            .run_or_join(coalesce_key, &url, move || async move {
                let (status, text) = client
                    .send_with_policy(lane, Method::GET, &req_url, None)
                    .await?;
                if status == 204 || text.trim().is_empty() {
                    Ok(String::new())
                } else {
                    Ok(text)
                }
            })
            .await?;

        if raw.is_empty() {
            Ok((204, Value::Null))
        } else {
            Ok((200, serde_json::from_str(&raw)?))
        }
    }

    fn resolve_url(&self, path_or_url: &str) -> String {
        if path_or_url.starts_with("http://") || path_or_url.starts_with("https://") {
            path_or_url.to_owned()
        } else {
            format!("{}{}", self.api_base, path_or_url)
        }
    }

    fn build_url_with_query(
        &self,
        path: &str,
        params: &[(&str, &str)],
    ) -> Result<String, NetError> {
        let mut url = Url::parse(&self.resolve_url(path))
            .map_err(|e| NetError::InvalidConfig(format!("invalid API URL: {e}")))?;
        {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in params {
                pairs.append_pair(k, v);
            }
        }
        Ok(url.into())
    }
}

impl NetClient for SpotifyNetClient {
    async fn list_devices(&self) -> Result<Vec<DeviceInfo>, NetError> {
        let (_, val) = self
            .get_json_coalesced(PriorityLane::Interactive, "/me/player/devices")
            .await?;
        let devices = val
            .get("devices")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(parse_device_value).collect())
            .unwrap_or_default();
        Ok(devices)
    }

    async fn get_current_user_profile(&self, lane: PriorityLane) -> Result<UserProfile, NetError> {
        let (_, val) = self.get_json_coalesced(lane, "/me").await?;
        parse_user_profile(&val)
    }

    async fn get_playback_state(
        &self,
        lane: PriorityLane,
    ) -> Result<Option<RemotePlayback>, NetError> {
        let url = self.build_url_with_query(
            "/me/player",
            &[
                ("market", "from_token"),
                ("additional_types", "track,episode"),
            ],
        )?;
        let (status, val) = self.get_json_coalesced(lane, &url).await?;
        if status == 204 || val.is_null() {
            return Ok(None);
        }
        Ok(Some(parse_remote_playback(&val)))
    }

    async fn get_player_queue(&self, lane: PriorityLane) -> Result<RemoteQueue, NetError> {
        let (_, val) = self.get_json_coalesced(lane, "/me/player/queue").await?;
        Ok(parse_remote_queue(&val))
    }

    async fn transfer_playback(&self, device_id: &DeviceId, play: bool) -> Result<(), NetError> {
        let body = json!({
            "device_ids": [device_id.as_str()],
            "play": play,
        });
        self.send_with_policy(
            PriorityLane::Interactive,
            Method::PUT,
            "/me/player",
            Some(&body),
        )
        .await?;
        Ok(())
    }

    async fn play_uris(
        &self,
        device_id: Option<&DeviceId>,
        uris: &[TrackUri],
        offset: usize,
        position_ms: u64,
    ) -> Result<(), NetError> {
        let url = match device_id {
            Some(id) => {
                self.build_url_with_query("/me/player/play", &[("device_id", id.as_str())])?
            }
            None => self.resolve_url("/me/player/play"),
        };
        let uri_strs: Vec<&str> = uris.iter().map(TrackUri::as_str).collect();
        // Always include `offset` alongside `position_ms` so Spotify honors the seek offset.
        let body = json!({
            "uris": uri_strs,
            "offset": { "position": offset },
            "position_ms": position_ms,
        });
        self.send_with_policy(PriorityLane::Interactive, Method::PUT, &url, Some(&body))
            .await?;
        Ok(())
    }

    async fn play_context(
        &self,
        device_id: Option<&DeviceId>,
        context_uri: &ContextUri,
        offset: Option<&Offset>,
        position_ms: u64,
    ) -> Result<(), NetError> {
        let url = match device_id {
            Some(id) => {
                self.build_url_with_query("/me/player/play", &[("device_id", id.as_str())])?
            }
            None => self.resolve_url("/me/player/play"),
        };
        let mut body = json!({
            "context_uri": context_uri.as_str(),
            "position_ms": position_ms,
        });
        match offset {
            Some(Offset::Uri(uri)) => body["offset"] = json!({ "uri": uri.as_str() }),
            Some(Offset::Position(pos)) => body["offset"] = json!({ "position": pos }),
            None => {}
        }
        self.send_with_policy(PriorityLane::Interactive, Method::PUT, &url, Some(&body))
            .await?;
        Ok(())
    }

    async fn pause(&self, device_id: Option<&DeviceId>) -> Result<(), NetError> {
        let url = match device_id {
            Some(id) => {
                self.build_url_with_query("/me/player/pause", &[("device_id", id.as_str())])?
            }
            None => self.resolve_url("/me/player/pause"),
        };
        self.send_with_policy(PriorityLane::Interactive, Method::PUT, &url, None)
            .await?;
        Ok(())
    }

    async fn resume(&self, device_id: Option<&DeviceId>) -> Result<(), NetError> {
        let url = match device_id {
            Some(id) => {
                self.build_url_with_query("/me/player/play", &[("device_id", id.as_str())])?
            }
            None => self.resolve_url("/me/player/play"),
        };
        self.send_with_policy(PriorityLane::Interactive, Method::PUT, &url, None)
            .await?;
        Ok(())
    }

    async fn next_track(&self, device_id: Option<&DeviceId>) -> Result<(), NetError> {
        let url = match device_id {
            Some(id) => {
                self.build_url_with_query("/me/player/next", &[("device_id", id.as_str())])?
            }
            None => self.resolve_url("/me/player/next"),
        };
        self.send_with_policy(PriorityLane::Interactive, Method::POST, &url, None)
            .await?;
        Ok(())
    }

    async fn prev_track(&self, device_id: Option<&DeviceId>) -> Result<(), NetError> {
        let url = match device_id {
            Some(id) => {
                self.build_url_with_query("/me/player/previous", &[("device_id", id.as_str())])?
            }
            None => self.resolve_url("/me/player/previous"),
        };
        self.send_with_policy(PriorityLane::Interactive, Method::POST, &url, None)
            .await?;
        Ok(())
    }

    async fn seek(&self, device_id: Option<&DeviceId>, position_ms: u64) -> Result<(), NetError> {
        let pos = position_ms.to_string();
        let url = match device_id {
            Some(id) => self.build_url_with_query(
                "/me/player/seek",
                &[("position_ms", pos.as_str()), ("device_id", id.as_str())],
            )?,
            None => {
                self.build_url_with_query("/me/player/seek", &[("position_ms", pos.as_str())])?
            }
        };
        self.send_with_policy(PriorityLane::Interactive, Method::PUT, &url, None)
            .await?;
        Ok(())
    }

    async fn set_volume(&self, device_id: Option<&DeviceId>, pct: u8) -> Result<(), NetError> {
        let vol = pct.min(100).to_string();
        let url = match device_id {
            Some(id) => self.build_url_with_query(
                "/me/player/volume",
                &[("volume_percent", vol.as_str()), ("device_id", id.as_str())],
            )?,
            None => {
                self.build_url_with_query("/me/player/volume", &[("volume_percent", vol.as_str())])?
            }
        };
        self.send_with_policy(PriorityLane::Interactive, Method::PUT, &url, None)
            .await?;
        Ok(())
    }

    async fn set_shuffle(
        &self,
        device_id: Option<&DeviceId>,
        enabled: bool,
    ) -> Result<(), NetError> {
        let state = if enabled { "true" } else { "false" };
        let url = match device_id {
            Some(id) => self.build_url_with_query(
                "/me/player/shuffle",
                &[("state", state), ("device_id", id.as_str())],
            )?,
            None => self.build_url_with_query("/me/player/shuffle", &[("state", state)])?,
        };
        self.send_with_policy(PriorityLane::Interactive, Method::PUT, &url, None)
            .await?;
        Ok(())
    }

    async fn set_repeat(
        &self,
        device_id: Option<&DeviceId>,
        mode: RepeatMode,
    ) -> Result<(), NetError> {
        let state = mode.as_str();
        let url = match device_id {
            Some(id) => self.build_url_with_query(
                "/me/player/repeat",
                &[("state", state), ("device_id", id.as_str())],
            )?,
            None => self.build_url_with_query("/me/player/repeat", &[("state", state)])?,
        };
        self.send_with_policy(PriorityLane::Interactive, Method::PUT, &url, None)
            .await?;
        Ok(())
    }

    async fn get_recently_played(&self, limit: usize) -> Result<Vec<TrackSummary>, NetError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let capped = limit.min(RECENTLY_PLAYED_MAX_LIMIT).to_string();
        let url =
            self.build_url_with_query("/me/player/recently-played", &[("limit", capped.as_str())])?;
        let (_, val) = self
            .get_json_coalesced(PriorityLane::Reconcile, &url)
            .await?;
        let tracks = val
            .get("items")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|row| row.get("track").and_then(parse_track_value))
                    .collect()
            })
            .unwrap_or_default();
        Ok(tracks)
    }

    async fn get_top_tracks(
        &self,
        time_range: &str,
        limit: usize,
        lane: PriorityLane,
    ) -> Result<Vec<TrackSummary>, NetError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let capped = limit.min(50).to_string();
        let url = self.build_url_with_query(
            "/me/top/tracks",
            &[("time_range", time_range), ("limit", capped.as_str())],
        )?;
        let (_, val) = self.get_json_coalesced(lane, &url).await?;
        let tracks = val
            .get("items")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(parse_track_value).collect())
            .unwrap_or_default();
        Ok(tracks)
    }

    async fn get_top_artists(
        &self,
        time_range: &str,
        limit: usize,
        lane: PriorityLane,
    ) -> Result<Vec<ArtistSummary>, NetError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let capped = limit.min(50).to_string();
        let url = self.build_url_with_query(
            "/me/top/artists",
            &[("time_range", time_range), ("limit", capped.as_str())],
        )?;
        let (_, val) = self.get_json_coalesced(lane, &url).await?;
        let artists = val
            .get("items")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(parse_artist_summary).collect())
            .unwrap_or_default();
        Ok(artists)
    }

    async fn get_saved_albums(
        &self,
        limit: usize,
        offset: usize,
        lane: PriorityLane,
    ) -> Result<Vec<AlbumSummary>, NetError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let capped = limit.min(50).to_string();
        let offset_s = offset.to_string();
        let url = self.build_url_with_query(
            "/me/albums",
            &[("limit", capped.as_str()), ("offset", offset_s.as_str())],
        )?;
        let (_, val) = self.get_json_coalesced(lane, &url).await?;
        let albums = val
            .get("items")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|row| row.get("album").and_then(parse_album_summary))
                    .collect()
            })
            .unwrap_or_default();
        Ok(albums)
    }

    async fn get_followed_artists(
        &self,
        limit: usize,
        after: Option<&str>,
        lane: PriorityLane,
    ) -> Result<FollowedArtistsPage, NetError> {
        if limit == 0 {
            return Ok(FollowedArtistsPage {
                artists: Vec::new(),
                next_cursor: None,
            });
        }
        let capped = limit.min(50).to_string();
        let mut params = vec![("type", "artist"), ("limit", capped.as_str())];
        if let Some(cursor) = after.filter(|s| !s.is_empty()) {
            params.push(("after", cursor));
        }
        let url = self.build_url_with_query("/me/following", &params)?;
        let (_, val) = self.get_json_coalesced(lane, &url).await?;
        let artists = val
            .pointer("/artists/items")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(parse_artist_summary).collect())
            .unwrap_or_default();
        let next_cursor = val
            .pointer("/artists/cursors/after")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        Ok(FollowedArtistsPage {
            artists,
            next_cursor,
        })
    }

    async fn get_track(
        &self,
        track_id: &str,
        lane: PriorityLane,
    ) -> Result<TrackSummary, NetError> {
        let path = format!("/tracks/{track_id}");
        let url = self.build_url_with_query(&path, &[("market", "from_token")])?;
        let (_, val) = self.get_json_coalesced(lane, &url).await?;
        parse_track_value(&val).ok_or_else(|| NetError::Api {
            status: 200,
            message: format!("track {track_id} response missing canonical track fields"),
        })
    }

    async fn fetch_album_tracks(
        &self,
        album_id: &AlbumId,
        lane: PriorityLane,
    ) -> Result<Vec<TrackSummary>, NetError> {
        Ok(self.get_album_detail(album_id, lane).await?.tracks)
    }

    async fn get_album_detail(
        &self,
        album_id: &AlbumId,
        lane: PriorityLane,
    ) -> Result<AlbumDetail, NetError> {
        let path = format!("/albums/{}", album_id.as_str());
        let url = self.build_url_with_query(&path, &[("market", "from_token")])?;
        let (_, val) = self.get_json_coalesced(lane, &url).await?;

        let album = parse_album_summary(&val).ok_or_else(|| NetError::Api {
            status: 502,
            message: format!("album {} response missing id", album_id.as_str()),
        })?;
        let album_type = val
            .get("album_type")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let label = val
            .get("label")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        let album_ref = AlbumRef {
            id: Some(album.id.clone()),
            name: album.name.clone(),
        };
        let release_year = album.release_year;
        let cover_url = album.cover_url.clone();

        let mut out = Vec::new();
        let first_items = val
            .pointer("/tracks/items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let first_len = first_items.len();
        for item in &first_items {
            if let Some(tr) = parse_track_with_album_fallback(
                item,
                Some(&album_ref),
                release_year,
                cover_url.as_deref(),
            ) {
                out.push(tr);
            }
        }

        let mut has_next = val
            .pointer("/tracks/next")
            .and_then(Value::as_str)
            .is_some();
        let mut offset = first_len;
        let tracks_path = format!("/albums/{}/tracks", album_id.as_str());
        while has_next {
            let limit_s = ALBUM_TRACKS_PAGE_LIMIT.to_string();
            let offset_s = offset.to_string();
            let page_url = self.build_url_with_query(
                &tracks_path,
                &[
                    ("limit", limit_s.as_str()),
                    ("offset", offset_s.as_str()),
                    ("market", "from_token"),
                ],
            )?;
            let (_, page_val) = self.get_json_coalesced(lane, &page_url).await?;
            let items = page_val
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let page_len = items.len();
            for item in &items {
                if let Some(tr) = parse_track_with_album_fallback(
                    item,
                    Some(&album_ref),
                    release_year,
                    cover_url.as_deref(),
                ) {
                    out.push(tr);
                }
            }
            has_next = page_val.get("next").and_then(Value::as_str).is_some()
                && page_len >= ALBUM_TRACKS_PAGE_LIMIT;
            offset += page_len;
        }

        Ok(AlbumDetail {
            album,
            album_type,
            label,
            tracks: out,
        })
    }

    async fn get_artist_detail(
        &self,
        artist_id: &ArtistId,
        lane: PriorityLane,
    ) -> Result<ArtistDetail, NetError> {
        let artist_path = format!("/artists/{}", artist_id.as_str());
        let albums_path = format!("/artists/{}/albums", artist_id.as_str());
        let limit_s = ARTIST_ALBUMS_PAGE_LIMIT.to_string();
        let albums_url = self.build_url_with_query(
            &albums_path,
            &[
                ("include_groups", "album,single"),
                ("limit", limit_s.as_str()),
            ],
        )?;

        let (artist_res, albums_res) = tokio::join!(
            self.get_json_coalesced(lane, &artist_path),
            self.get_json_coalesced(lane, &albums_url),
        );
        let (_, artist_val) = artist_res?;
        let (_, albums_val) = albums_res?;

        let artist = parse_artist_summary(&artist_val).ok_or_else(|| NetError::Api {
            status: 502,
            message: format!("artist {} response missing id", artist_id.as_str()),
        })?;
        let albums = albums_val
            .get("items")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(parse_album_summary).collect())
            .unwrap_or_default();

        Ok(ArtistDetail { artist, albums })
    }

    async fn get_playlist_detail(
        &self,
        playlist_id: &PlaylistId,
        lane: PriorityLane,
    ) -> Result<PlaylistDetail, NetError> {
        let path = format!("/playlists/{}", playlist_id.as_str());
        let meta_url = self.build_url_with_query(
            &path,
            &[(
                "fields",
                "id,name,description,owner(display_name,id),snapshot_id,public,collaborative,images(url),items(total)",
            )],
        )?;
        let (meta_res, items_res) = tokio::join!(
            self.get_json_coalesced(lane, &meta_url),
            self.fetch_playlist_items(playlist_id, lane),
        );
        let (_, meta_val) = meta_res?;
        let stored_tracks = items_res?;

        let remote_meta = parse_playlist_meta_value(&meta_val).ok_or_else(|| NetError::Api {
            status: 502,
            message: format!(
                "playlist {} response missing metadata",
                playlist_id.as_str()
            ),
        })?;
        let description = meta_val
            .get("description")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let tracks: Vec<TrackSummary> = stored_tracks.into_iter().map(|t| t.track).collect();

        Ok(PlaylistDetail {
            playlist: PlaylistSummary {
                id: remote_meta.meta.id,
                name: remote_meta.meta.name,
                owner_name: remote_meta.meta.owner_name,
                snapshot_id: remote_meta.meta.snapshot_id,
                track_count: tracks.len() as u32,
                public: remote_meta.meta.public,
                collaborative: remote_meta.meta.collaborative,
                locked: false,
                playback_prefs: None,
                cover_url: remote_meta.meta.cover_url,
            },
            description,
            tracks,
        })
    }

    async fn search_catalog(
        &self,
        query: &str,
        limit: usize,
        lane: PriorityLane,
    ) -> Result<CatalogSearchResults, NetError> {
        let trimmed = query.trim();
        if trimmed.is_empty() || limit == 0 {
            return Ok(CatalogSearchResults {
                query: trimmed.to_owned(),
                tracks: Vec::new(),
                albums: Vec::new(),
                artists: Vec::new(),
                playlists: Vec::new(),
            });
        }
        let capped = limit.min(SEARCH_MAX_LIMIT).to_string();
        let url = self.build_url_with_query(
            "/search",
            &[
                ("q", trimmed),
                ("type", "track,album,artist,playlist"),
                ("limit", capped.as_str()),
                ("market", "from_token"),
            ],
        )?;
        let (_, val) = self.get_json_coalesced(lane, &url).await?;

        let tracks = val
            .pointer("/tracks/items")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(parse_track_value).collect())
            .unwrap_or_default();
        let albums = val
            .pointer("/albums/items")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(parse_album_summary).collect())
            .unwrap_or_default();
        let artists = val
            .pointer("/artists/items")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(parse_artist_summary).collect())
            .unwrap_or_default();
        let playlists = val
            .pointer("/playlists/items")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(parse_playlist_meta_value)
                    .map(|p| PlaylistSummary {
                        id: p.meta.id,
                        name: p.meta.name,
                        owner_name: p.meta.owner_name,
                        snapshot_id: p.meta.snapshot_id,
                        track_count: p.track_count,
                        public: p.meta.public,
                        collaborative: p.meta.collaborative,
                        locked: false,
                        playback_prefs: None,
                        cover_url: p.meta.cover_url,
                    })
                    .collect()
            })
            .unwrap_or_default();

        Ok(CatalogSearchResults {
            query: trimmed.to_owned(),
            tracks,
            albums,
            artists,
            playlists,
        })
    }

    async fn list_user_playlists(
        &self,
        lane: PriorityLane,
    ) -> Result<Vec<RemotePlaylistMeta>, NetError> {
        let mut out = Vec::new();
        let mut offset = 0usize;
        loop {
            let limit_s = PLAYLIST_PAGE_LIMIT.to_string();
            let offset_s = offset.to_string();
            let url = self.build_url_with_query(
                "/me/playlists",
                &[("limit", limit_s.as_str()), ("offset", offset_s.as_str())],
            )?;
            let (_, val) = self.get_json_coalesced(lane, &url).await?;
            let items = val
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let page_len = items.len();
            for item in &items {
                if let Some(meta) = parse_playlist_meta_value(item) {
                    out.push(meta);
                }
            }
            let has_next = val.get("next").and_then(Value::as_str).is_some();
            if !has_next || page_len < PLAYLIST_PAGE_LIMIT {
                break;
            }
            offset += page_len;
        }
        Ok(out)
    }

    async fn fetch_playlist_items(
        &self,
        playlist_id: &PlaylistId,
        lane: PriorityLane,
    ) -> Result<Vec<StoredPlaylistTrack>, NetError> {
        let mut out = Vec::new();
        let mut offset = 0usize;
        let path = format!("/playlists/{}/items", playlist_id.as_str());
        loop {
            let limit_s = PLAYLIST_ITEMS_PAGE_LIMIT.to_string();
            let offset_s = offset.to_string();
            let url = self.build_url_with_query(
                &path,
                &[
                    ("limit", limit_s.as_str()),
                    ("offset", offset_s.as_str()),
                    ("market", "from_token"),
                    ("fields", PLAYLIST_ITEMS_FIELDS),
                ],
            )?;
            let (_, val) = self.get_json_coalesced(lane, &url).await?;
            let items = val
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let page_len = items.len();
            for entry in &items {
                if let Some(track) = parse_playlist_item_entry(entry) {
                    out.push(track);
                }
            }
            let has_next = val.get("next").and_then(Value::as_str).is_some();
            if !has_next || page_len < PLAYLIST_ITEMS_PAGE_LIMIT {
                break;
            }
            offset += page_len;
        }
        Ok(out)
    }

    async fn fetch_liked_tracks(
        &self,
        lane: PriorityLane,
    ) -> Result<Vec<StoredPlaylistTrack>, NetError> {
        let mut out = Vec::new();
        let mut offset = 0usize;
        loop {
            let limit_s = LIKED_TRACKS_PAGE_LIMIT.to_string();
            let offset_s = offset.to_string();
            let url = self.build_url_with_query(
                "/me/tracks",
                &[
                    ("limit", limit_s.as_str()),
                    ("offset", offset_s.as_str()),
                    ("market", "from_token"),
                ],
            )?;
            let (_, val) = self.get_json_coalesced(lane, &url).await?;
            let items = val
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let page_len = items.len();
            for entry in &items {
                if let Some(track) = parse_playlist_item_entry(entry) {
                    out.push(track);
                }
            }
            let has_next = val.get("next").and_then(Value::as_str).is_some();
            if !has_next || page_len < LIKED_TRACKS_PAGE_LIMIT {
                break;
            }
            offset += page_len;
        }
        Ok(out)
    }

    async fn create_playlist(
        &self,
        name: &str,
        description: &str,
        public: bool,
    ) -> Result<PlaylistWriteMeta, NetError> {
        let body = json!({
            "name": name,
            "description": description,
            "public": public,
        });
        let (_, text) = self
            .send_with_policy(
                PriorityLane::Interactive,
                Method::POST,
                "/me/playlists",
                Some(&body),
            )
            .await?;
        let val: Value = serde_json::from_str(&text)?;
        parse_playlist_meta_value(&val)
            .map(|r| r.meta)
            .ok_or_else(|| NetError::Api {
                status: 200,
                message: "create_playlist response missing playlist id".to_owned(),
            })
    }

    async fn apply_playlist_write_plan(
        &self,
        playlist_id: &PlaylistId,
        initial_snapshot_id: Option<&str>,
        plan: &WritePlan,
    ) -> Result<String, NetError> {
        let mut current_snapshot = initial_snapshot_id.map(str::to_owned);
        if plan.ops.is_empty() {
            return Ok(current_snapshot.unwrap_or_default());
        }

        let path = format!("/playlists/{}/items", playlist_id.as_str());
        let mut completed_ops: usize = 0;
        for op in &plan.ops {
            let (method, body) = match op {
                PlaylistWriteOp::Remove { uris } => {
                    let items: Vec<Value> =
                        uris.iter().map(|u| json!({ "uri": u.as_str() })).collect();
                    let mut payload = json!({ "items": items });
                    if let Some(snap) = &current_snapshot {
                        payload["snapshot_id"] = json!(snap);
                    }
                    (Method::DELETE, payload)
                }
                PlaylistWriteOp::Reorder {
                    range_start,
                    insert_before,
                    range_length,
                } => {
                    let mut payload = json!({
                        "range_start": range_start,
                        "insert_before": insert_before,
                        "range_length": range_length,
                    });
                    if let Some(snap) = &current_snapshot {
                        payload["snapshot_id"] = json!(snap);
                    }
                    (Method::PUT, payload)
                }
                PlaylistWriteOp::Add { uris, position } => {
                    let uri_strs: Vec<&str> = uris.iter().map(TrackUri::as_str).collect();
                    (
                        Method::POST,
                        json!({
                            "uris": uri_strs,
                            "position": position,
                        }),
                    )
                }
                PlaylistWriteOp::Replace { uris } => {
                    let uri_strs: Vec<&str> = uris.iter().map(TrackUri::as_str).collect();
                    (Method::PUT, json!({ "uris": uri_strs }))
                }
            };

            let op_result: Result<(), NetError> = async {
                let (_, text) = self
                    .send_with_policy(PriorityLane::Interactive, method, &path, Some(&body))
                    .await?;
                if !text.trim().is_empty() {
                    let val: Value = serde_json::from_str(&text)?;
                    if let Some(next_snap) = val.get("snapshot_id").and_then(Value::as_str)
                        && !next_snap.is_empty()
                    {
                        current_snapshot = Some(next_snap.to_owned());
                    }
                }
                Ok(())
            }
            .await;

            match op_result {
                Ok(()) => completed_ops += 1,
                Err(err) if completed_ops > 0 => {
                    return Err(NetError::PartialWritePlan {
                        completed_ops,
                        last_snapshot_id: current_snapshot,
                        cause: Box::new(err),
                    });
                }
                Err(err) => return Err(err),
            }
        }

        Ok(current_snapshot.unwrap_or_default())
    }

    async fn update_playlist_details(
        &self,
        playlist_id: &PlaylistId,
        name: Option<&str>,
        description: Option<&str>,
        public: Option<bool>,
    ) -> Result<(), NetError> {
        let mut body = serde_json::Map::new();
        if let Some(n) = name {
            body.insert("name".to_owned(), json!(n));
        }
        if let Some(d) = description {
            body.insert("description".to_owned(), json!(d));
        }
        if let Some(p) = public {
            body.insert("public".to_owned(), json!(p));
        }
        if body.is_empty() {
            return Ok(());
        }
        let path = format!("/playlists/{}", playlist_id.as_str());
        let payload = Value::Object(body);
        self.send_with_policy(
            PriorityLane::Interactive,
            Method::PUT,
            &path,
            Some(&payload),
        )
        .await?;
        Ok(())
    }

    async fn save_to_library(&self, uris: &[String]) -> Result<(), NetError> {
        for chunk in uris.chunks(LIBRARY_URIS_BATCH_LIMIT) {
            let joined = chunk.join(",");
            let url = self.build_url_with_query("/me/library", &[("uris", joined.as_str())])?;
            self.send_with_policy(PriorityLane::Interactive, Method::PUT, &url, None)
                .await?;
        }
        Ok(())
    }

    async fn remove_from_library(&self, uris: &[String]) -> Result<(), NetError> {
        for chunk in uris.chunks(LIBRARY_URIS_BATCH_LIMIT) {
            let joined = chunk.join(",");
            let url = self.build_url_with_query("/me/library", &[("uris", joined.as_str())])?;
            self.send_with_policy(PriorityLane::Interactive, Method::DELETE, &url, None)
                .await?;
        }
        Ok(())
    }

    async fn check_library_contains(&self, uris: &[String]) -> Result<Vec<bool>, NetError> {
        let mut out = Vec::with_capacity(uris.len());
        for chunk in uris.chunks(LIBRARY_URIS_BATCH_LIMIT) {
            let joined = chunk.join(",");
            let url =
                self.build_url_with_query("/me/library/contains", &[("uris", joined.as_str())])?;
            let (_, val) = self
                .get_json_coalesced(PriorityLane::Interactive, &url)
                .await?;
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

    async fn search_tracks(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<TrackSummary>, NetError> {
        let trimmed = query.trim();
        if trimmed.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let capped = limit.min(SEARCH_MAX_LIMIT).to_string();
        let url = self.build_url_with_query(
            "/search",
            &[
                ("q", trimmed),
                ("type", "track"),
                ("market", "from_token"),
                ("limit", capped.as_str()),
            ],
        )?;
        let (_, val) = self
            .get_json_coalesced(PriorityLane::Interactive, &url)
            .await?;
        let tracks = val
            .pointer("/tracks/items")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(parse_track_value).collect())
            .unwrap_or_default();
        Ok(tracks)
    }
}

fn truncate_error(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() <= 240 {
        trimmed.to_owned()
    } else {
        format!("{}...", trimmed.chars().take(240).collect::<String>())
    }
}
