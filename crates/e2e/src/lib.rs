//! Shared black-box E2E harness for `smoothied` and `smoothie-ctl`.
//!
//! Depends strictly on `crates/protocol` (never `crates/daemon`) so every integration test
//! exercises the real compiled daemon and CLI binaries over local IPC and local HTTP/WS mocks.

pub mod harness;
pub mod mock_external;
pub mod mock_spotify;
