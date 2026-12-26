//! Spotify OAuth 2.0 PKCE authentication, secure token persistence, and single-flight refresh.
//!
//! Reference: <https://developer.spotify.com/documentation/web-api/concepts/authorization-code-pkce-flow>.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use url::Url;

use crate::net::NetError;

const SPOTIFY_AUTH_URL: &str = "https://accounts.spotify.com/authorize";
const SPOTIFY_TOKEN_URL: &str = "https://accounts.spotify.com/api/token";

/// Minimum remaining access-token lifetime before triggering a proactive refresh.
const TOKEN_REFRESH_MARGIN_SECS: u64 = 120;

/// Full OAuth scope set required by playback control, history, library sync, and playlist editing.
pub const WEBAPI_SCOPES: &str = concat!(
    "user-read-playback-state ",
    "user-modify-playback-state ",
    "user-read-currently-playing ",
    "user-read-recently-played ",
    "user-top-read ",
    "playlist-read-private ",
    "playlist-read-collaborative ",
    "playlist-modify-private ",
    "playlist-modify-public ",
    "user-library-read ",
    "user-library-modify ",
    "user-follow-read ",
    "user-follow-modify"
);

/// Persisted OAuth 2.0 PKCE token set.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredToken {
    pub client_id: String,
    pub access_token: String,
    pub refresh_token: String,
    pub expires_at_epoch: u64,
    #[serde(default)]
    pub scope: Option<String>,
}

#[derive(Deserialize)]
struct TokenApiResponse {
    access_token: String,
    refresh_token: Option<String>,
    expires_in: u64,
    #[serde(default)]
    scope: Option<String>,
}

/// Thread-safe OAuth token store supporting optional unauthenticated cold start, single-flight
/// refresh, and non-blocking loopback PKCE login.
#[derive(Clone)]
pub struct AuthManager {
    token_path: Option<PathBuf>,
    token_url: String,
    token: Arc<Mutex<Option<StoredToken>>>,
}

impl AuthManager {
    /// Creates an auth manager backed by `token_path`, loading any existing saved token.
    ///
    /// Missing token files are treated as an unauthenticated cold start rather than an error.
    pub fn open(token_path: impl Into<PathBuf>) -> Result<Self, NetError> {
        let path = token_path.into();
        let loaded = if path.is_file() {
            let raw = fs::read_to_string(&path)?;
            Some(serde_json::from_str::<StoredToken>(&raw)?)
        } else {
            None
        };
        tracing::debug!(
            target: "daemon::auth",
            path = %path.display(),
            has_token = loaded.is_some(),
            "loaded OAuth token state"
        );
        Ok(Self {
            token_path: Some(path),
            token_url: SPOTIFY_TOKEN_URL.to_owned(),
            token: Arc::new(Mutex::new(loaded)),
        })
    }

    /// Overrides the OAuth token refresh endpoint URL (used by black-box E2E tests).
    pub fn with_token_url(mut self, token_url: impl Into<String>) -> Self {
        self.token_url = token_url.into();
        self
    }

    /// Creates an in-memory auth manager with a pre-seeded token and custom token endpoint (used in
    /// unit tests).
    pub fn in_memory(token: Option<StoredToken>, token_url: Option<String>) -> Self {
        Self {
            token_path: None,
            token_url: token_url.unwrap_or_else(|| SPOTIFY_TOKEN_URL.to_owned()),
            token: Arc::new(Mutex::new(token)),
        }
    }

    /// Returns true when a token set is currently loaded in memory.
    pub async fn is_authenticated(&self) -> bool {
        self.token.lock().await.is_some()
    }

    /// Returns the saved `client_id`, if a token has been loaded.
    pub async fn client_id(&self) -> Option<String> {
        self.token
            .lock()
            .await
            .as_ref()
            .map(|t| t.client_id.clone())
    }

    /// Returns a valid bearer access token, refreshing under a single-flight lock when expired.
    pub async fn valid_access_token(&self, http: &Client) -> Result<String, NetError> {
        let mut guard = self.token.lock().await;
        let Some(stored) = guard.as_ref() else {
            return Err(NetError::NotAuthenticated);
        };

        if !token_needs_refresh(stored) {
            return Ok(stored.access_token.clone());
        }

        tracing::info!(
            target: "daemon::auth",
            "access token near expiry; starting single-flight refresh"
        );
        self.refresh_locked(http, &mut guard).await
    }

    /// Refreshes the bearer access token under a single-flight lock after an HTTP 401 response.
    ///
    /// If another concurrent caller already rotated past `rejected_token` and the replacement
    /// token is not nearing expiry, returns the replacement token without calling `/api/token`
    /// again.
    pub async fn refresh_if_stale(
        &self,
        http: &Client,
        rejected_token: &str,
    ) -> Result<String, NetError> {
        let mut guard = self.token.lock().await;
        let Some(stored) = guard.as_ref() else {
            return Err(NetError::NotAuthenticated);
        };

        if stored.access_token != rejected_token && !token_needs_refresh(stored) {
            return Ok(stored.access_token.clone());
        }

        tracing::info!(
            target: "daemon::auth",
            "access token rejected with HTTP 401; starting single-flight refresh"
        );
        self.refresh_locked(http, &mut guard).await
    }

    async fn refresh_locked(
        &self,
        http: &Client,
        guard: &mut Option<StoredToken>,
    ) -> Result<String, NetError> {
        let Some(stored) = guard.as_mut() else {
            return Err(NetError::NotAuthenticated);
        };
        if stored.refresh_token.trim().is_empty() {
            self.clear_token_locked(guard);
            return Err(NetError::NotAuthenticated);
        }

        let resp = http
            .post(&self.token_url)
            .form(&[
                ("client_id", stored.client_id.as_str()),
                ("grant_type", "refresh_token"),
                ("refresh_token", stored.refresh_token.as_str()),
            ])
            .send()
            .await?;

        let status = resp.status();
        let body = resp.text().await?;
        if matches!(status.as_u16(), 400 | 401) {
            tracing::warn!(
                target: "daemon::auth",
                status = status.as_u16(),
                "OAuth token refresh permanently rejected; clearing stored credentials"
            );
            self.clear_token_locked(guard);
            return Err(NetError::NotAuthenticated);
        }
        if !status.is_success() {
            tracing::warn!(
                target: "daemon::auth",
                status = status.as_u16(),
                "OAuth token refresh failed"
            );
            return Err(NetError::AuthFailed(format!(
                "token refresh failed ({status}): {body}"
            )));
        }

        let parsed: TokenApiResponse = serde_json::from_str(&body)?;
        stored.access_token = parsed.access_token;
        if let Some(rt) = parsed.refresh_token {
            stored.refresh_token = rt;
        }
        if let Some(sc) = parsed.scope {
            stored.scope = Some(sc);
        }
        stored.expires_at_epoch = now_epoch_secs().saturating_add(parsed.expires_in);

        if let Some(path) = &self.token_path {
            save_token_atomic(path, stored)?;
        }
        tracing::info!(
            target: "daemon::auth",
            expires_in_secs = parsed.expires_in,
            "OAuth access token refreshed"
        );
        Ok(stored.access_token.clone())
    }

    fn clear_token_locked(&self, guard: &mut Option<StoredToken>) {
        *guard = None;
        if let Some(path) = &self.token_path
            && let Err(err) = fs::remove_file(path)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(
                target: "daemon::auth",
                path = %path.display(),
                error = %err,
                "failed to remove revoked OAuth token file"
            );
        }
    }

    /// Starts an interactive OAuth 2.0 PKCE login flow.
    ///
    /// Binds the loopback redirect listener before returning the authorization URL so the callback
    /// port is ready immediately, then completes token exchange in the returned task.
    pub async fn begin_pkce_login(
        &self,
        http: Client,
        client_id: String,
        redirect_uri: String,
    ) -> Result<(String, tokio::task::JoinHandle<Result<(), NetError>>), NetError> {
        let parsed_redirect = Url::parse(&redirect_uri)
            .map_err(|e| NetError::InvalidConfig(format!("invalid redirect_uri: {e}")))?;
        let host = parsed_redirect.host_str().unwrap_or("127.0.0.1").to_owned();
        let port = parsed_redirect.port().ok_or_else(|| {
            NetError::InvalidConfig("redirect_uri must include a port".to_owned())
        })?;

        let listener = TcpListener::bind((host.as_str(), port)).await?;

        let verifier = random_pkce_verifier();
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let state = random_pkce_verifier()[..24].to_owned();

        let mut auth_url = Url::parse(SPOTIFY_AUTH_URL)
            .map_err(|e| NetError::InvalidConfig(format!("invalid auth url: {e}")))?;
        auth_url
            .query_pairs_mut()
            .append_pair("client_id", &client_id)
            .append_pair("response_type", "code")
            .append_pair("redirect_uri", &redirect_uri)
            .append_pair("code_challenge_method", "S256")
            .append_pair("code_challenge", &challenge)
            .append_pair("scope", WEBAPI_SCOPES)
            .append_pair("state", &state);

        let manager = self.clone();
        tracing::info!(
            target: "daemon::auth",
            callback_host = %host,
            callback_port = port,
            "started PKCE OAuth login listener"
        );
        let task = tokio::spawn(async move {
            let code = accept_oauth_callback(listener, &host, port, &state).await?;
            let resp = http
                .post(&manager.token_url)
                .form(&[
                    ("client_id", client_id.as_str()),
                    ("grant_type", "authorization_code"),
                    ("code", code.as_str()),
                    ("redirect_uri", redirect_uri.as_str()),
                    ("code_verifier", verifier.as_str()),
                ])
                .send()
                .await?;

            let status = resp.status();
            let body = resp.text().await?;
            if !status.is_success() {
                tracing::warn!(
                    target: "daemon::auth",
                    status = status.as_u16(),
                    "PKCE token exchange failed"
                );
                return Err(NetError::AuthFailed(format!(
                    "token exchange failed ({status}): {body}"
                )));
            }

            let parsed: TokenApiResponse = serde_json::from_str(&body)?;
            let refresh_token = parsed.refresh_token.ok_or_else(|| {
                NetError::AuthFailed("spotify did not return a refresh_token".to_owned())
            })?;
            let stored = StoredToken {
                client_id,
                access_token: parsed.access_token,
                refresh_token,
                expires_at_epoch: now_epoch_secs().saturating_add(parsed.expires_in),
                scope: parsed.scope.or_else(|| Some(WEBAPI_SCOPES.to_owned())),
            };

            if let Some(path) = &manager.token_path {
                save_token_atomic(path, &stored)?;
            }
            *manager.token.lock().await = Some(stored);
            tracing::info!(
                target: "daemon::auth",
                expires_in_secs = parsed.expires_in,
                "PKCE OAuth login completed"
            );
            Ok(())
        });

        Ok((auth_url.into(), task))
    }
}

async fn accept_oauth_callback(
    listener: TcpListener,
    host: &str,
    port: u16,
    expected_state: &str,
) -> Result<String, NetError> {
    let (mut stream, _) = listener.accept().await?;
    let mut reader = BufReader::new(&mut stream);
    let mut request_line = String::new();
    reader.read_line(&mut request_line).await?;

    let target = request_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| NetError::AuthFailed("malformed OAuth callback request".to_owned()))?;
    let full = Url::parse(&format!("http://{host}:{port}{target}"))
        .map_err(|e| NetError::AuthFailed(format!("invalid OAuth callback URL: {e}")))?;

    let mut code = None;
    let mut got_state = None;
    let mut err = None;
    for (k, v) in full.query_pairs() {
        match k.as_ref() {
            "code" => code = Some(v.into_owned()),
            "state" => got_state = Some(v.into_owned()),
            "error" => err = Some(v.into_owned()),
            _ => {}
        }
    }

    let html = if err.is_some() {
        "<html><body><h3>Authorization failed. You may close this tab.</h3></body></html>"
    } else {
        "<html><body><h3>Authorization complete. You may return to Smoothie.</h3></body></html>"
    };
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        html.len(),
        html
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.flush().await;

    if let Some(error) = err {
        return Err(NetError::AuthFailed(format!(
            "spotify authorization rejected: {error}"
        )));
    }
    if got_state.as_deref() != Some(expected_state) {
        return Err(NetError::AuthFailed("OAuth state mismatch".to_owned()));
    }
    code.ok_or_else(|| NetError::AuthFailed("missing authorization code in callback".to_owned()))
}

fn save_token_atomic(path: &Path, token: &StoredToken) -> Result<(), NetError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    let serialized = serde_json::to_string_pretty(token)?;
    fs::write(&tmp, serialized)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
    }
    fs::rename(&tmp, path)?;
    Ok(())
}

fn random_pkce_verifier() -> String {
    let mut bytes = [0u8; 48];
    rand::thread_rng().fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

pub(crate) fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn token_needs_refresh(stored: &StoredToken) -> bool {
    stored.expires_at_epoch <= now_epoch_secs().saturating_add(TOKEN_REFRESH_MARGIN_SECS)
}
