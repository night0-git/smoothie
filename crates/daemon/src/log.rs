//! Minimal timestamped stderr logger for `smoothied` diagnostics.

use std::fmt::Display;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static VERBOSE: AtomicBool = AtomicBool::new(false);

/// Enables or disables verbose diagnostic logging (`--verbose` or `SMOOTHIE_LOG=debug|verbose|1`).
pub fn set_verbose(enabled: bool) {
    VERBOSE.store(enabled, Ordering::Release);
}

/// Initializes verbosity from the `SMOOTHIE_LOG` environment variable when `--verbose` is not set.
pub fn init_from_env(cli_verbose: bool) {
    let env_verbose = std::env::var("SMOOTHIE_LOG")
        .ok()
        .map(|v| v.trim().to_ascii_lowercase())
        .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "debug" | "verbose" | "trace"));
    set_verbose(cli_verbose || env_verbose);
}

/// Returns true when verbose diagnostic logging is enabled.
pub fn is_verbose() -> bool {
    VERBOSE.load(Ordering::Acquire)
}

fn utc_hms_ms() -> (u64, u64, u64, u32) {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let day_secs = dur.as_secs() % 86_400;
    let h = day_secs / 3600;
    let m = (day_secs % 3600) / 60;
    let s = day_secs % 60;
    let ms = dur.subsec_millis();
    (h, m, s, ms)
}

/// Emits an operational log line to stderr.
pub fn info(component: &str, msg: impl Display) {
    let (h, m, s, ms) = utc_hms_ms();
    eprintln!("[{h:02}:{m:02}:{s:02}.{ms:03}Z] [{component}] {msg}");
}

/// Emits a verbose diagnostic log line to stderr when verbose mode is active.
pub fn debug(component: &str, msg: impl Display) {
    if is_verbose() {
        let (h, m, s, ms) = utc_hms_ms();
        eprintln!("[{h:02}:{m:02}:{s:02}.{ms:03}Z] [{component}] {msg}");
    }
}
