//! Sync configuration, error types, and pure helper functions.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use smoothie_protocol::{ContextUri, PositionAnchor};
use thiserror::Error;

use crate::builder::BuilderError;
use crate::net::NetError;
use crate::playback::PlaybackError;

/// Default minimum cooldown between consecutive Connect transfers so Spotify does not silently drop
/// overlapping requests.
pub const DEFAULT_TRANSFER_COOLDOWN: Duration = Duration::from_millis(1_200);

/// Default timeout waiting for a local track change or active confirmation during sync flows.
pub const DEFAULT_CONFIRM_TIMEOUT: Duration = Duration::from_secs(4);

/// Reusable private playlist name created on demand when handing off oversized queues.
pub const SCRATCH_PLAYLIST_NAME: &str = "Smoothie Queue Handoff";

/// Runtime tuning parameters for `SyncEngine`.
#[derive(Debug, Clone)]
pub struct SyncConfig {
    pub transfer_cooldown: Duration,
    pub confirm_timeout: Duration,
    pub scratch_playlist_name: String,
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            transfer_cooldown: DEFAULT_TRANSFER_COOLDOWN,
            confirm_timeout: DEFAULT_CONFIRM_TIMEOUT,
            scratch_playlist_name: SCRATCH_PLAYLIST_NAME.to_owned(),
        }
    }
}

/// Errors returned by `SyncEngine` state transitions and transport operations.
#[derive(Debug, Error)]
pub enum SyncError {
    #[error("a device transfer is already in flight or cooling down")]
    TransferInFlight,

    #[error("local playback backend has not reported a Connect device id yet")]
    LocalDeviceUnavailable,

    #[error("this operation requires the local playback backend to be active")]
    NotLocalActive,

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("playback backend error: {0}")]
    Playback(#[from] PlaybackError),

    #[error("network error: {0}")]
    Net(#[from] NetError),

    #[error("builder error: {0}")]
    Builder(#[from] BuilderError),
}

/// Returns true for synthetic `spotify:webapi:...` contexts created by `PUT /me/player/play { uris }`.
///
/// Soloist cannot activate or transfer these contexts natively, so claiming them requires
/// re-materializing the track list directly via `PUT /me/player/play`.
pub fn is_synthetic_webapi_context(uri: Option<&ContextUri>) -> bool {
    uri.is_some_and(|u| u.as_str().starts_with("spotify:webapi:"))
}

/// Extrapolates a `PositionAnchor` forward to `now_epoch_ms` using its playback speed.
pub fn project_anchor_ms(anchor: PositionAnchor, now_epoch_ms: i64) -> u64 {
    if anchor.timestamp_ms <= 0 || anchor.speed <= 0.0 {
        return anchor.position_ms;
    }
    let elapsed_ms = now_epoch_ms.saturating_sub(anchor.timestamp_ms).max(0) as u64;
    let delta = (elapsed_ms as f64 * f64::from(anchor.speed)) as u64;
    anchor.position_ms.saturating_add(delta)
}

/// Current Unix epoch timestamp in milliseconds.
pub fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}
