//! Core headless `smoothied` daemon engine.
//!
//! Subsystems (`store`, `builder`, `net`, `playback`, `sync`, `ipc`) live as
//! internal modules inside this crate while clients stay isolated behind `protocol`.

pub mod builder;
#[cfg(feature = "extras")]
pub mod extras;
pub mod ipc;
pub mod log;
pub mod net;
pub mod playback;
pub mod store;
pub mod sync;
