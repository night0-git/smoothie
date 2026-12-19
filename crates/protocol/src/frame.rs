//! Top-level wire envelopes exchanged over the length-prefixed MessagePack stream.

use serde::{Deserialize, Serialize};

use crate::command::{Command, ResponseData};
use crate::error::IpcError;
use crate::event::Event;
use crate::types::DaemonSnapshot;

/// Frames sent from a client (`ctl` or GUI) to the daemon.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ClientFrame {
    /// First frame sent on every connection to negotiate protocol version and attach.
    Hello {
        protocol_version: u32,
        client_name: String,
    },
    /// Directed RPC command correlated by a client-chosen monotonic `id`.
    Request { id: u64, cmd: Command },
}

/// Frames sent from the daemon to a connected client.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ServerFrame {
    /// Handshake reply carrying the full initial snapshot and starting event sequence number.
    Welcome {
        protocol_version: u32,
        daemon_pid: u32,
        seq: u64,
        snapshot: Box<DaemonSnapshot>,
    },
    /// Directed reply matching a prior `ClientFrame::Request { id, .. }`.
    ///
    /// Carries the daemon's event sequence watermark `seq` at reply time so clients
    /// can correlate `GetSnapshot` and mutation replies against concurrent `Event`s.
    Response {
        id: u64,
        seq: u64,
        result: Result<ResponseData, IpcError>,
    },
    /// Broadcast event; clients apply only frames with `seq > welcome.seq`.
    Event { seq: u64, event: Event },
}
