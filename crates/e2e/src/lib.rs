//! Black-box integration and live E2E harness for `smoothied` and `smoothie-ctl`.
//!
//! Depends strictly on `smoothie-protocol` (never `smoothie-daemon`) so every test exercises the
//! real compiled daemon and CLI binaries over local IPC.

pub mod coverage;
pub mod harness;
pub mod live;
