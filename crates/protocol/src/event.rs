//! Asynchronous broadcast events pushed from the daemon to connected clients.

use serde::{Deserialize, Serialize};

use crate::ids::{ContextUri, DeviceId, PlaylistId};
use crate::types::{
    HealthTelemetry, LibrarySyncState, PlaybackState, PositionAnchor, QueueSummary, SyncState,
    UserProfile,
};

/// Severity level for non-fatal operational notices emitted by the daemon.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NoticeLevel {
    Info,
    Warning,
    Error,
}

/// Machine-readable notice category for UI banners, status indicators, or client resyncs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NoticeCode {
    SoloistExpiringSoon,
    SoloistExpired,
    RateLimited,
    TransferRejected,
    AuthRequired,
    LibrarySyncFailed,
    /// Emitted when a slow IPC client lags behind the daemon's bounded broadcast buffer and must call `GetSnapshot`.
    ClientResyncRequired,
}

/// Incremental state updates fanned out to all subscribed IPC clients.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Event {
    SyncStateChanged {
        state: SyncState,
        #[serde(default)]
        active_device_id: Option<DeviceId>,
        #[serde(default)]
        active_context_uri: Option<ContextUri>,
    },
    PlaybackChanged(Box<PlaybackState>),
    PositionCorrected(PositionAnchor),
    QueueChanged(QueueSummary),
    LibrarySyncProgress(LibrarySyncState),
    PlaylistsUpdated {
        changed_ids: Vec<PlaylistId>,
    },
    HealthChanged(HealthTelemetry),
    UserProfileUpdated(UserProfile),
    Notice {
        level: NoticeLevel,
        code: NoticeCode,
        message: String,
        #[serde(default)]
        retry_after_secs: Option<u64>,
    },
}
