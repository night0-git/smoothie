//! Structured `tracing` logging setup and dedicated-thread rotating file writer for `smoothied`.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{SystemTime, UNIX_EPOCH};

use tracing_subscriber::filter::EnvFilter;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::prelude::*;
use url::Url;

/// Environment variable overriding daemon log filter directives.
pub const LOG_ENV_VAR: &str = "SMOOTHIE_LOG";

/// Environment variable overriding the rotating log directory.
pub const LOG_DIR_ENV_VAR: &str = "SMOOTHIE_LOG_DIR";

/// Environment variable disabling verbose payload truncation when set to `1` or `true`.
pub const LOG_FULL_ENV_VAR: &str = "SMOOTHIE_LOG_FULL";

/// File name prefix for rotating daemon log files (`smoothied.YYYY-MM-DD[.N].log`).
pub const LOG_FILE_PREFIX: &str = "smoothied";

/// Default maximum size per log file before rolling over (10 MiB).
pub const DEFAULT_MAX_FILE_BYTES: u64 = 10 * 1024 * 1024;

/// Default maximum number of rotated log files retained on disk.
pub const DEFAULT_MAX_FILES: usize = 7;

/// Bounded queue capacity between callers and the background log writer thread.
const WRITER_CHANNEL_CAPACITY: usize = 2048;

/// Default character ceiling for verbose payload fields formatted into tracing events.
pub(crate) const MAX_LOG_FIELD_CHARS: usize = 512;

static TRUNCATE_FIELDS: AtomicBool = AtomicBool::new(true);

const DEFAULT_STDERR_FILTER: &str = "smoothie_daemon=info,daemon=info,warn";
const DEFAULT_VERBOSE_FILTER: &str = "smoothie_daemon=debug,daemon=debug,warn";
const DEFAULT_FILE_FILTER: &str = "smoothie_daemon=debug,daemon=debug,warn";

/// Configuration for initializing `smoothied` logging.
#[derive(Debug, Clone)]
pub struct LogConfig {
    /// Elevates stderr output from `info` to `debug` when `SMOOTHIE_LOG` is unset.
    pub verbose: bool,
    /// Truncates unbounded payload fields (such as raw WS frames) unless disabled.
    pub truncate_fields: bool,
    /// Directory for rotating log files, or `None` to disable file logging.
    pub log_dir: Option<PathBuf>,
    /// Maximum size of a single log file before size-based rollover.
    pub max_file_bytes: u64,
    /// Maximum number of rotated log files retained in `log_dir`.
    pub max_files: usize,
}

impl LogConfig {
    /// Creates a standard configuration with default rotation and retention limits.
    pub fn new(verbose: bool, truncate_fields: bool, log_dir: Option<PathBuf>) -> Self {
        Self {
            verbose,
            truncate_fields,
            log_dir,
            max_file_bytes: DEFAULT_MAX_FILE_BYTES,
            max_files: DEFAULT_MAX_FILES,
        }
    }
}

/// Lifetime guard owning the background rotating log writer thread.
///
/// Dropping this guard signals the writer thread to drain all queued events, flush the active
/// file, and exit cleanly.
pub struct LogGuard {
    writer: Option<BackgroundWriterHandle>,
    log_dir: Option<PathBuf>,
}

impl LogGuard {
    /// Returns the active rotating log directory when file logging is enabled.
    pub fn log_dir(&self) -> Option<&Path> {
        self.log_dir.as_deref()
    }
}

impl Drop for LogGuard {
    fn drop(&mut self) {
        if let Some(mut handle) = self.writer.take() {
            handle.shutdown();
        }
    }
}

/// Initializes the global `tracing` subscriber with stderr and optional rotating file output.
pub fn init(cfg: LogConfig) -> LogGuard {
    let env_full = std::env::var(LOG_FULL_ENV_VAR)
        .ok()
        .map(|v| v.trim().to_ascii_lowercase())
        .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "yes"));
    TRUNCATE_FIELDS.store(cfg.truncate_fields && !env_full, Ordering::Release);

    let env_spec = std::env::var(LOG_ENV_VAR)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty());

    let stderr_filter = match &env_spec {
        Some(spec) => parse_env_filter(spec, DEFAULT_STDERR_FILTER),
        None if cfg.verbose => parse_env_filter(DEFAULT_VERBOSE_FILTER, DEFAULT_VERBOSE_FILTER),
        None => parse_env_filter(DEFAULT_STDERR_FILTER, DEFAULT_STDERR_FILTER),
    };

    let stderr_layer = tracing_subscriber::fmt::layer()
        .with_writer(io::stderr)
        .with_target(true)
        .with_thread_names(false)
        .with_filter(stderr_filter);

    let (file_layer, writer_handle, active_log_dir) = match cfg.log_dir {
        Some(dir) => match spawn_rotating_writer(dir.clone(), cfg.max_file_bytes, cfg.max_files) {
            Ok((make_writer, handle)) => {
                let file_filter = match &env_spec {
                    Some(spec) => parse_env_filter(spec, DEFAULT_FILE_FILTER),
                    None => parse_env_filter(DEFAULT_FILE_FILTER, DEFAULT_FILE_FILTER),
                };
                let layer = tracing_subscriber::fmt::layer()
                    .with_writer(make_writer)
                    .with_ansi(false)
                    .with_target(true)
                    .with_thread_names(false)
                    .with_filter(file_filter);
                (Some(layer), Some(handle), Some(dir))
            }
            Err(err) => {
                eprintln!(
                    "smoothied: failed to initialize rotating log writer at {}: {err}; continuing with stderr only",
                    dir.display()
                );
                (None, None, None)
            }
        },
        None => (None, None, None),
    };

    let _ = tracing_subscriber::registry()
        .with(stderr_layer)
        .with(file_layer)
        .try_init();

    LogGuard {
        writer: writer_handle,
        log_dir: active_log_dir,
    }
}

/// Parses a `SMOOTHIE_LOG` specification into an `EnvFilter`.
///
/// Accepts either full `EnvFilter` directive syntax (containing `=` or `,`) or shorthand values
/// (`1`, `true`, `verbose`, `debug`, `trace`, `info`, `warn`, `error`) scoped to `daemon` so
/// third-party HTTP/TLS crates do not flood logs.
pub(crate) fn parse_filter_directive(spec: &str) -> String {
    let trimmed = spec.trim();
    if trimmed.contains('=') || trimmed.contains(',') {
        return trimmed.to_owned();
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "1" | "true" | "verbose" | "debug" => "smoothie_daemon=debug,daemon=debug,warn".to_owned(),
        "trace" => "smoothie_daemon=trace,daemon=trace,warn".to_owned(),
        "info" => "smoothie_daemon=info,daemon=info,warn".to_owned(),
        "warn" | "warning" => "smoothie_daemon=warn,daemon=warn,warn".to_owned(),
        "error" | "0" | "false" | "off" => "smoothie_daemon=error,daemon=error,error".to_owned(),
        _ => trimmed.to_owned(),
    }
}

fn parse_env_filter(spec: &str, fallback: &str) -> EnvFilter {
    let directive = parse_filter_directive(spec);
    EnvFilter::try_new(&directive)
        .unwrap_or_else(|_| EnvFilter::try_new(fallback).expect("valid fallback filter"))
}

/// Truncates a string to `MAX_LOG_FIELD_CHARS` Unicode scalar values for compact log fields,
/// unless field truncation was disabled via `--log-full` or `SMOOTHIE_LOG_FULL=1`.
pub(crate) fn truncate_for_log(s: &str) -> String {
    if !TRUNCATE_FIELDS.load(Ordering::Acquire) {
        return s.to_owned();
    }
    truncate_chars(s, MAX_LOG_FIELD_CHARS)
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    let mut chars = s.chars();
    let prefix: String = chars.by_ref().take(max_chars).collect();
    let remaining = chars.count();
    if remaining == 0 {
        prefix
    } else {
        format!("{prefix}... (+{remaining} chars)")
    }
}

/// Redacts sensitive query parameter values from a URL before logging.
pub(crate) fn sanitize_url(raw: &str) -> String {
    const SENSITIVE_KEYS: [&str; 6] = [
        "access_token",
        "refresh_token",
        "code",
        "code_verifier",
        "api_key",
        "client_secret",
    ];
    let Ok(mut url) = Url::parse(raw) else {
        return raw.to_owned();
    };
    let has_sensitive = url.query_pairs().any(|(k, _)| {
        let lower = k.to_ascii_lowercase();
        SENSITIVE_KEYS.contains(&lower.as_str())
    });
    if !has_sensitive {
        return raw.to_owned();
    }
    let rewritten: Vec<(String, String)> = url
        .query_pairs()
        .map(|(k, v)| {
            let lower = k.to_ascii_lowercase();
            if SENSITIVE_KEYS.contains(&lower.as_str()) {
                (k.into_owned(), "[REDACTED]".to_owned())
            } else {
                (k.into_owned(), v.into_owned())
            }
        })
        .collect();
    {
        let mut pairs = url.query_pairs_mut();
        pairs.clear();
        for (k, v) in rewritten {
            pairs.append_pair(&k, &v);
        }
    }
    url.into()
}

/// Formats a URL down to its path and sanitized query string for compact HTTP logs.
pub(crate) fn format_http_target(raw: &str) -> String {
    let sanitized = sanitize_url(raw);
    let Ok(url) = Url::parse(&sanitized) else {
        return sanitized;
    };
    match url.query() {
        Some(q) if !q.is_empty() => format!("{}?{q}", url.path()),
        _ => url.path().to_owned(),
    }
}

enum WriterMsg {
    Write(Vec<u8>),
    Shutdown,
}

#[derive(Clone)]
struct NonBlockingMakeWriter {
    tx: SyncSender<WriterMsg>,
    dropped: Arc<AtomicU64>,
}

impl<'a> MakeWriter<'a> for NonBlockingMakeWriter {
    type Writer = BufferedEventWriter;

    fn make_writer(&'a self) -> Self::Writer {
        BufferedEventWriter {
            buf: Vec::with_capacity(256),
            tx: self.tx.clone(),
            dropped: Arc::clone(&self.dropped),
        }
    }
}

struct BufferedEventWriter {
    buf: Vec<u8>,
    tx: SyncSender<WriterMsg>,
    dropped: Arc<AtomicU64>,
}

impl Write for BufferedEventWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for BufferedEventWriter {
    fn drop(&mut self) {
        if self.buf.is_empty() {
            return;
        }
        let payload = std::mem::take(&mut self.buf);
        match self.tx.try_send(WriterMsg::Write(payload)) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
            Err(TrySendError::Disconnected(_)) => {}
        }
    }
}

struct BackgroundWriterHandle {
    tx: Option<SyncSender<WriterMsg>>,
    thread: Option<JoinHandle<()>>,
}

impl BackgroundWriterHandle {
    fn shutdown(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(WriterMsg::Shutdown);
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

fn spawn_rotating_writer(
    log_dir: PathBuf,
    max_file_bytes: u64,
    max_files: usize,
) -> io::Result<(NonBlockingMakeWriter, BackgroundWriterHandle)> {
    let mut sink = RotatingFileSink::new(log_dir, max_file_bytes, max_files)?;
    let (tx, rx) = mpsc::sync_channel::<WriterMsg>(WRITER_CHANNEL_CAPACITY);
    let dropped = Arc::new(AtomicU64::new(0));
    let dropped_worker = Arc::clone(&dropped);

    let thread = thread::Builder::new()
        .name("smoothied-log-writer".to_owned())
        .spawn(move || {
            let write_with_drop_notice = |sink: &mut RotatingFileSink, bytes: &[u8]| {
                let missed = dropped_worker.swap(0, Ordering::AcqRel);
                if missed > 0 {
                    let notice = format!(
                        "[smoothied-log-writer] dropped {missed} log events due to backpressure\n"
                    );
                    let _ = sink.write_bytes(notice.as_bytes(), now_utc_date());
                }
                let _ = sink.write_bytes(bytes, now_utc_date());
            };

            while let Ok(msg) = rx.recv() {
                match msg {
                    WriterMsg::Write(bytes) => {
                        write_with_drop_notice(&mut sink, &bytes);
                        // Drain any immediately queued messages before flushing once.
                        let mut should_exit = false;
                        while let Ok(next) = rx.try_recv() {
                            match next {
                                WriterMsg::Write(more) => {
                                    write_with_drop_notice(&mut sink, &more);
                                }
                                WriterMsg::Shutdown => {
                                    should_exit = true;
                                    break;
                                }
                            }
                        }
                        let _ = sink.flush();
                        if should_exit {
                            break;
                        }
                    }
                    WriterMsg::Shutdown => {
                        let _ = sink.flush();
                        break;
                    }
                }
            }
            let _ = sink.flush();
        })?;

    Ok((
        NonBlockingMakeWriter {
            tx: tx.clone(),
            dropped,
        },
        BackgroundWriterHandle {
            tx: Some(tx),
            thread: Some(thread),
        },
    ))
}

struct RotatingFileSink {
    dir: PathBuf,
    max_file_bytes: u64,
    max_files: usize,
    current_date: String,
    current_index: u32,
    current_bytes: u64,
    writer: Option<BufWriter<File>>,
}

impl RotatingFileSink {
    fn new(dir: PathBuf, max_file_bytes: u64, max_files: usize) -> io::Result<Self> {
        Self::with_initial_date(dir, max_file_bytes, max_files, &now_utc_date())
    }

    fn with_initial_date(
        dir: PathBuf,
        max_file_bytes: u64,
        max_files: usize,
        initial_date: &str,
    ) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        let mut sink = Self {
            dir,
            max_file_bytes: max_file_bytes.max(1024),
            max_files: max_files.max(1),
            current_date: String::new(),
            current_index: 0,
            current_bytes: 0,
            writer: None,
        };
        sink.open_for_date(initial_date)?;
        Ok(sink)
    }

    fn write_bytes(&mut self, data: &[u8], today: String) -> io::Result<()> {
        if self.writer.is_none() || self.current_date != today {
            self.open_for_date(&today)?;
        } else if self.current_bytes > 0
            && self.current_bytes.saturating_add(data.len() as u64) > self.max_file_bytes
        {
            self.rotate_size()?;
        }

        if let Some(w) = self.writer.as_mut() {
            w.write_all(data)?;
            self.current_bytes = self.current_bytes.saturating_add(data.len() as u64);
        }
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        if let Some(w) = self.writer.as_mut() {
            w.flush()?;
        }
        Ok(())
    }

    fn open_for_date(&mut self, date: &str) -> io::Result<()> {
        self.flush()?;
        self.writer = None;

        // Resume the latest file for `date` if it still has capacity, otherwise roll to the next index.
        let latest_for_date = list_log_files(&self.dir)
            .into_iter()
            .filter(|entry| entry.date == date)
            .max_by_key(|entry| entry.index);

        let (index, existing_len) = match latest_for_date {
            Some(entry) => {
                let len = fs::metadata(&entry.path).map(|m| m.len()).unwrap_or(0);
                if len >= self.max_file_bytes {
                    (entry.index.saturating_add(1), 0)
                } else {
                    (entry.index, len)
                }
            }
            None => (0, 0),
        };

        self.open_file(date, index, existing_len)
    }

    fn rotate_size(&mut self) -> io::Result<()> {
        self.flush()?;
        self.writer = None;
        let date = self.current_date.clone();
        let next_index = self.current_index.saturating_add(1);
        self.open_file(&date, next_index, 0)
    }

    fn open_file(&mut self, date: &str, index: u32, existing_len: u64) -> io::Result<()> {
        let path = log_file_path(&self.dir, date, index);
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let actual_len = file.metadata().map(|m| m.len()).unwrap_or(existing_len);
        self.current_date = date.to_owned();
        self.current_index = index;
        self.current_bytes = actual_len;
        self.writer = Some(BufWriter::new(file));
        self.prune_old_files();
        Ok(())
    }

    fn prune_old_files(&self) {
        let mut files = list_log_files(&self.dir);
        if files.len() <= self.max_files {
            return;
        }
        files.sort_by(|a, b| a.date.cmp(&b.date).then_with(|| a.index.cmp(&b.index)));
        let to_remove = files.len().saturating_sub(self.max_files);
        for entry in files.into_iter().take(to_remove) {
            let _ = fs::remove_file(entry.path);
        }
    }
}

struct LogFileEntry {
    date: String,
    index: u32,
    path: PathBuf,
}

fn log_file_path(dir: &Path, date: &str, index: u32) -> PathBuf {
    if index == 0 {
        dir.join(format!("{LOG_FILE_PREFIX}.{date}.log"))
    } else {
        dir.join(format!("{LOG_FILE_PREFIX}.{date}.{index}.log"))
    }
}

fn parse_log_filename(name: &str) -> Option<(String, u32)> {
    let rest = name
        .strip_prefix(LOG_FILE_PREFIX)?
        .strip_prefix('.')?
        .strip_suffix(".log")?;
    let (date, index) = match rest.split_once('.') {
        Some((d, idx_str)) => (d, idx_str.parse::<u32>().ok()?),
        None => (rest, 0),
    };
    if is_iso_date(date) {
        Some((date.to_owned(), index))
    } else {
        None
    }
}

fn is_iso_date(s: &str) -> bool {
    let bytes = s.as_bytes();
    bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes
            .iter()
            .enumerate()
            .all(|(i, b)| i == 4 || i == 7 || b.is_ascii_digit())
}

fn list_log_files(dir: &Path) -> Vec<LogFileEntry> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            if !path.is_file() {
                return None;
            }
            let name = entry.file_name();
            let (date, index) = parse_log_filename(name.to_str()?)?;
            Some(LogFileEntry { date, index, path })
        })
        .collect()
}

fn now_utc_date() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    civil_date_utc(secs)
}

/// Converts Unix epoch seconds into a `YYYY-MM-DD` UTC calendar date.
pub(crate) fn civil_date_utc(epoch_secs: u64) -> String {
    // Howard Hinnant's civil-from-days algorithm avoids external date-time crate dependencies.
    let z = (epoch_secs / 86_400) as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_log_dir(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "smoothie-log-test-{label}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn parse_filter_directive_maps_shorthands_and_passes_directives_through() {
        assert_eq!(
            parse_filter_directive("debug"),
            "smoothie_daemon=debug,daemon=debug,warn"
        );
        assert_eq!(
            parse_filter_directive("VERBOSE"),
            "smoothie_daemon=debug,daemon=debug,warn"
        );
        assert_eq!(
            parse_filter_directive("1"),
            "smoothie_daemon=debug,daemon=debug,warn"
        );
        assert_eq!(
            parse_filter_directive("trace"),
            "smoothie_daemon=trace,daemon=trace,warn"
        );
        assert_eq!(
            parse_filter_directive("info"),
            "smoothie_daemon=info,daemon=info,warn"
        );
        assert_eq!(
            parse_filter_directive("daemon::ws=trace,daemon::http=debug"),
            "daemon::ws=trace,daemon::http=debug"
        );
    }

    #[test]
    fn civil_date_utc_handles_epoch_and_leap_days() {
        assert_eq!(civil_date_utc(0), "1970-01-01");
        assert_eq!(civil_date_utc(1_709_164_800), "2024-02-29");
        assert_eq!(civil_date_utc(1_709_251_200), "2024-03-01");
    }

    #[test]
    fn sanitize_url_redacts_secrets_and_preserves_harmless_params() {
        let safe = "https://api.spotify.com/v1/me/player/play?device_id=dev-1&market=from_token";
        assert_eq!(sanitize_url(safe), safe);
        assert_eq!(
            format_http_target(safe),
            "/v1/me/player/play?device_id=dev-1&market=from_token"
        );

        let secret = "https://accounts.spotify.com/callback?code=secret-code&state=abc&api_key=xyz";
        let sanitized = sanitize_url(secret);
        assert!(!sanitized.contains("secret-code"));
        assert!(!sanitized.contains("xyz"));
        assert!(sanitized.contains("state=abc"));
        assert!(sanitized.contains("REDACTED"));
    }

    #[test]
    fn truncate_for_log_clips_utf8_and_respects_disable_flag() {
        assert_eq!(truncate_chars("short", 10), "short");
        assert_eq!(truncate_chars("abcdef", 3), "abc... (+3 chars)");
        assert_eq!(truncate_chars("ééééé", 2), "éé... (+3 chars)");

        let oversized = "x".repeat(MAX_LOG_FIELD_CHARS + 10);
        TRUNCATE_FIELDS.store(false, Ordering::Release);
        assert_eq!(truncate_for_log(&oversized), oversized);
        TRUNCATE_FIELDS.store(true, Ordering::Release);
        assert_eq!(
            truncate_for_log(&oversized),
            format!("{}... (+10 chars)", "x".repeat(MAX_LOG_FIELD_CHARS))
        );
    }

    #[test]
    fn rotating_sink_rolls_by_size_date_and_prunes_oldest() {
        let dir = temp_log_dir("rotate");
        let mut sink =
            RotatingFileSink::with_initial_date(dir.clone(), 1024, 3, "2026-01-01").unwrap();

        // Write 3 payloads on day 1 so size rotation triggers twice.
        let chunk = vec![b'a'; 700];
        sink.write_bytes(&chunk, "2026-01-01".to_owned()).unwrap();
        sink.write_bytes(&chunk, "2026-01-01".to_owned()).unwrap();
        sink.write_bytes(&chunk, "2026-01-01".to_owned()).unwrap();

        // Advance to day 2 and day 3 to exercise date rollover and max_files=3 pruning.
        sink.write_bytes(b"day-two\n", "2026-01-02".to_owned())
            .unwrap();
        sink.write_bytes(b"day-three\n", "2026-01-03".to_owned())
            .unwrap();
        sink.flush().unwrap();

        let mut names: Vec<String> = list_log_files(&dir)
            .into_iter()
            .map(|e| e.path.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        names.sort();

        assert_eq!(names.len(), 3);
        assert_eq!(
            names,
            vec![
                "smoothied.2026-01-01.2.log",
                "smoothied.2026-01-02.log",
                "smoothied.2026-01-03.log",
            ]
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn background_writer_flushes_all_messages_on_guard_drop() {
        let dir = temp_log_dir("bg");
        let (make_writer, handle) = spawn_rotating_writer(dir.clone(), 1024 * 64, 3).unwrap();
        let guard = LogGuard {
            writer: Some(handle),
            log_dir: Some(dir.clone()),
        };

        for i in 0..25 {
            let mut w = make_writer.make_writer();
            writeln!(w, "line-{i}").unwrap();
        }
        drop(guard);

        let files = list_log_files(&dir);
        assert_eq!(files.len(), 1);
        let content = fs::read_to_string(&files[0].path).unwrap();
        for i in 0..25 {
            assert!(content.contains(&format!("line-{i}")));
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
