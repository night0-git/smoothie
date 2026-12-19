//! Wire-serializable error types returned in `ServerFrame::Response`.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::ids::PlaylistId;

/// Structured IPC and domain errors surfaced to clients.
#[derive(Debug, Clone, PartialEq, Eq, Error, Serialize, Deserialize)]
pub enum IpcError {
    #[error("protocol version mismatch: client={client}, daemon={daemon}")]
    ProtocolVersionMismatch { client: u32, daemon: u32 },

    #[error("spotify authentication is required before running this command")]
    NotAuthenticated,

    #[error("playlist {playlist_id} is locked; unlock it before committing changes")]
    PlaylistLocked { playlist_id: PlaylistId },

    #[error("external spotify queue items cannot be edited or reordered")]
    ExternalQueueImmutable,

    #[error("a device transfer is already in flight")]
    TransferInFlight,

    #[error("soloist build has expired (exit code 10) and must be updated")]
    SoloistExpired,

    #[error("spotify rate limit active; retry after {retry_after_secs}s")]
    RateLimited { retry_after_secs: u64 },

    #[error("resource not found: {detail}")]
    NotFound { detail: String },

    #[error("invalid argument: {detail}")]
    InvalidArgument { detail: String },

    #[error("backend unavailable: {detail}")]
    BackendUnavailable { detail: String },

    #[error("internal daemon error: {detail}")]
    Internal { detail: String },
}
