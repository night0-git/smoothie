//! Narrow backend-agnostic playback transport trait and event models.
//!
//! Keeps `sync` and `ipc` decoupled from any specific audio daemon so Soloist remains the primary
//! backend while alternative implementations (such as `librespot`) stay swappable and unit tests
//! can drive `sync` with an in-memory mock backend.

use std::future::Future;

use smoothie_protocol::{
    ContextUri, DeviceId, PlaybackStatus, PositionAnchor, RepeatMode, TrackSummary,
};
use tokio::sync::broadcast;

use crate::playback::PlaybackError;

/// Origin bucket reported by Spotify Connect for a queue entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendQueueSource {
    /// Pre-existing Spotify `source: "queue"` entry ahead of `source: "context"`.
    ExternalQueue,
    /// Track belonging to the active context (`source: "context"`).
    Context,
    /// Spotify Autoplay recommendation (`source: "autoplay"`).
    Autoplay,
    /// Any unrecognized source string.
    Unknown,
}

impl BackendQueueSource {
    /// Parses a Soloist queue `source` string.
    pub fn parse(raw: &str) -> Self {
        match raw {
            "queue" => Self::ExternalQueue,
            "context" => Self::Context,
            "autoplay" => Self::Autoplay,
            _ => Self::Unknown,
        }
    }
}

/// One track entry inside a backend queue snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendQueueItem {
    pub uid: String,
    pub source: BackendQueueSource,
    pub track: TrackSummary,
}

/// Snapshot returned by `PlaybackBackend::fetch_queue` or pushed in `BackendEvent::QueueChanged`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackendQueueSnapshot {
    pub previous: Vec<BackendQueueItem>,
    pub upcoming: Vec<BackendQueueItem>,
}

/// Complete playback state snapshot pushed by the backend.
#[derive(Debug, Clone, PartialEq)]
pub struct BackendPlaybackSnapshot {
    pub status: PlaybackStatus,
    pub is_active: bool,
    pub context_uri: Option<ContextUri>,
    pub item: Option<TrackSummary>,
    pub position: Option<PositionAnchor>,
    pub volume_pct: u8,
    pub shuffle: bool,
    pub repeat: RepeatMode,
}

/// Asynchronous events emitted by a `PlaybackBackend` to `sync`.
#[derive(Debug, Clone, PartialEq)]
pub enum BackendEvent {
    /// Backend process finished startup and exposed its Connect identity and build expiry.
    Ready {
        device_id: Option<DeviceId>,
        expires_in_days: Option<i32>,
    },
    /// Authentication state update from the backend.
    AuthState { logged_in: bool, is_active: bool },
    /// Spotify Connect cluster registration state changed while the local transport is connected.
    RegistrationChanged { registered: bool },
    /// Connect active-device ownership changed (`is_active == true` means local playback owns it).
    DeviceChanged { is_active: bool },
    /// Full playback state snapshot (pushed both while local and while mirroring remote playback).
    PlaybackState(BackendPlaybackSnapshot),
    /// Incremental playback status transition (`idle`, `buffering`, `playing`, `paused`).
    PlaybackStatusChanged(PlaybackStatus),
    /// Current track changed.
    TrackChanged(Option<TrackSummary>),
    /// Active playback context URI changed.
    ContextChanged(Option<ContextUri>),
    /// Time-anchored position sync update.
    PositionSync(PositionAnchor),
    /// Shuffle or repeat mode changed.
    OptionsChanged { shuffle: bool, repeat: RepeatMode },
    /// Volume percentage changed (`0..=100`).
    VolumeChanged(u8),
    /// Upcoming/previous queue snapshot pushed or returned in response to `fetch_queue`.
    QueueChanged(BackendQueueSnapshot),
    /// Backend rejected a local command.
    CommandFailed { command: String, message: String },
    /// Local backend build has expired (Soloist exit code 10) and must be updated.
    Expired,
    /// Backend transport closed or child process exited.
    Disconnected { reason: String },
}

/// Recovery trigger delivered to the local playback supervisor.
///
/// Web API-derived drift triggers are distinct variants from generic retry nudges so upstream
/// Soloist workarounds remain explicit in the type contract and easy to revise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoverySignal {
    /// Spotify Web API returned HTTP 404 (`Device not found`) for the local Soloist device ID,
    /// proving Spotify evicted the device even when Soloist still reports `is_active: true`.
    WebApiDeviceNotFound,
    /// Spotify Web API `GET /me/player/devices` succeeded while omitting the local Soloist device
    /// ID, indicating silent Spotify Connect registration drift.
    WebApiMissingFromDevices,
    /// Network connectivity returned or a client requested sync/claim while the local backend is
    /// disconnected or unregistered.
    RetryIfUnregistered { source: &'static str },
}

impl RecoverySignal {
    /// Returns a stable log label identifying the trigger.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WebApiDeviceNotFound => "web_api_device_not_found",
            Self::WebApiMissingFromDevices => "web_api_missing_from_devices",
            Self::RetryIfUnregistered { source } => source,
        }
    }
}

/// Narrow async contract implemented by local playback transports (`SoloistBackend` or test mocks).
pub trait PlaybackBackend: Send + Sync {
    /// Returns the backend's Spotify Connect device ID once discovered.
    fn device_id(&self) -> Option<DeviceId>;

    /// Returns remaining lifetime in days for time-limited builds (such as Soloist), if known.
    fn expires_in_days(&self) -> Option<i32>;

    /// Returns true while the local control transport is connected.
    fn is_connected(&self) -> bool;

    /// Returns true once the local device has registered on Spotify Connect and can be targeted
    /// by Web API playback commands.
    fn is_registered(&self) -> bool {
        self.is_connected()
    }

    /// Returns true when the backend reports an active authenticated Spotify session.
    fn is_logged_in(&self) -> bool {
        self.is_registered()
    }

    /// Returns true when the backend already has persisted pairing/login credentials on disk.
    ///
    /// Used to distinguish an in-progress cold-start login from a genuinely unpaired backend.
    fn has_saved_credentials(&self) -> bool {
        false
    }

    /// Clears cached Connect registration when external evidence proves the device was evicted.
    fn mark_unregistered(&self) {}

    /// Signals the backend supervisor that recovery or an immediate retry may be needed.
    fn report_recovery_signal(&self, _signal: RecoverySignal) {}

    /// Projects persisted `PlaybackSettings` onto any backend-specific runtime or prefs files.
    fn apply_settings(&self, _settings: &smoothie_protocol::PlaybackSettings) {}

    /// Subscribes to the broadcast stream of backend events.
    fn subscribe(&self) -> broadcast::Receiver<BackendEvent>;

    /// Claims active Spotify Connect playback locally over the backend's control channel.
    fn activate(&self) -> impl Future<Output = Result<(), PlaybackError>> + Send;

    /// Releases active Spotify Connect ownership from the local backend.
    fn deactivate(&self) -> impl Future<Output = Result<(), PlaybackError>> + Send;

    /// Resumes local playback.
    fn resume(&self) -> impl Future<Output = Result<(), PlaybackError>> + Send;

    /// Pauses local playback.
    fn pause(&self) -> impl Future<Output = Result<(), PlaybackError>> + Send;

    /// Advances to the next track.
    fn skip_next(&self) -> impl Future<Output = Result<(), PlaybackError>> + Send;

    /// Steps back to the previous track.
    fn skip_prev(&self) -> impl Future<Output = Result<(), PlaybackError>> + Send;

    /// Seeks to `position_ms` within the active track.
    fn seek(&self, position_ms: u64) -> impl Future<Output = Result<(), PlaybackError>> + Send;

    /// Sets local playback volume (`0..=100`).
    fn set_volume(&self, pct: u8) -> impl Future<Output = Result<(), PlaybackError>> + Send;

    /// Toggles shuffle on the active session.
    fn set_shuffle(&self, enabled: bool) -> impl Future<Output = Result<(), PlaybackError>> + Send;

    /// Sets repeat mode (`Off`, `Context`, `Track`).
    fn set_repeat(
        &self,
        mode: RepeatMode,
    ) -> impl Future<Output = Result<(), PlaybackError>> + Send;

    /// Requests a fresh `PlaybackState` push over the control stream.
    fn request_state(&self) -> impl Future<Output = Result<(), PlaybackError>> + Send;

    /// Requests and awaits a `BackendQueueSnapshot` (`limit = 0` requests all available items).
    fn fetch_queue(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<BackendQueueSnapshot, PlaybackError>> + Send;

    /// Gracefully closes the control transport and stops any managed child process.
    fn shutdown(&self) -> impl Future<Output = ()> + Send;
}
