//! Shared IPC protocol, domain data models, framing, and transport contract.
//!
//! Clients (`ctl` and any future GUI) depend only on this crate so backend
//! dependencies stay isolated inside `daemon`.

#[cfg(feature = "client")]
pub mod client;
pub mod codec;
pub mod command;
pub mod error;
pub mod event;
pub mod frame;
pub mod ids;
pub mod transport;
pub mod types;

/// Current wire protocol version verified during the `Hello` / `Welcome` handshake.
pub const PROTOCOL_VERSION: u32 = 1;

/// Upper bound for a single length-prefixed IPC frame payload (4 MiB).
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

#[cfg(feature = "client")]
pub use client::{
    ClientError, ConnectOptions, DAEMON_BIN_ENV, DaemonClient, DaemonHandle, EventStream,
};
pub use codec::{
    CodecError, FRAME_HEADER_BYTES, decode_payload, encode_frame, read_frame, write_frame,
};
pub use command::{Command, CommandEgress, ResponseData};
pub use error::IpcError;
pub use event::{Event, NoticeCode, NoticeLevel};
pub use frame::{ClientFrame, ServerFrame};
pub use ids::{AlbumId, ArtistId, ContextUri, DeviceId, PlaylistId, SnapshotId, StageId, TrackUri};
pub use transport::{Endpoint, IpcListener, IpcStream, default_endpoint, default_lockfile};
pub use types::*;
