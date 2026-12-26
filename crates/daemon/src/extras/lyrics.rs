//! Synced lyrics service backed by LRCLIB and a disposable SQLite cache.
//!
//! Fetches timed (LRC) and plain lyrics from LRCLIB (`GET /api/get`, reference:
//! <https://lrclib.net/docs>) over a dedicated non-Spotify HTTP client, parses LRC timestamps
//! into `SyncedLyricLine` entries, coalesces duplicate concurrent lookups, and caches both
//! positive and negative (`404`) results under `cache_dir/lyrics.db`.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use smoothie_protocol::{Command, IpcError, LyricsResult, ResponseData, SyncedLyricLine, TrackUri};
use tokio::sync::Semaphore;
use url::Url;

use crate::extras::{ExtrasContext, ExtrasReply, ExtrasService};
use crate::net::NetClient;
use crate::net::scheduler::InflightCoalescer;

const LRCLIB_DEFAULT_BASE_URL: &str = "https://lrclib.net";
const LRCLIB_SOURCE_NAME: &str = "lrclib";
const LYRICS_USER_AGENT: &str = concat!("Smoothie/", env!("CARGO_PKG_VERSION"));
const LYRICS_HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_LYRICS_MAX_CONCURRENCY: usize = 2;
/// Cache TTL for HTTP 404 misses (7 days) to avoid re-querying unindexed tracks on every replay.
const NEGATIVE_CACHE_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;

const LYRICS_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS lyrics_cache (
    track_uri     TEXT PRIMARY KEY,
    found         INTEGER NOT NULL,
    instrumental  INTEGER NOT NULL DEFAULT 0,
    synced_json   TEXT NOT NULL DEFAULT '[]',
    plain_lyrics  TEXT,
    source        TEXT NOT NULL DEFAULT '',
    fetched_at_ms INTEGER NOT NULL
);
";

/// Lookup metadata needed to query the external lyrics provider.
#[derive(Debug, Clone)]
pub struct LyricsQuery {
    pub track_uri: TrackUri,
    pub title: String,
    pub artist: String,
    pub album: Option<String>,
    pub duration_ms: Option<u64>,
    pub force_refresh: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LrcLibResponse {
    #[serde(default)]
    instrumental: bool,
    #[serde(default)]
    plain_lyrics: Option<String>,
    #[serde(default)]
    synced_lyrics: Option<String>,
}

enum CacheLookup {
    Hit(Option<LyricsResult>),
    Miss,
}

/// Coalescing, SQLite-cached timed lyrics service owned by `ExtrasHub`.
#[derive(Clone)]
pub struct LyricsService {
    cache_path: PathBuf,
    enabled: bool,
    base_url: String,
    http: reqwest::Client,
    semaphore: Arc<Semaphore>,
    coalescer: InflightCoalescer<Option<LyricsResult>, IpcError>,
}

impl LyricsService {
    /// Creates an idle `LyricsService` configured with its disposable SQLite cache path.
    ///
    /// Does not open SQLite or touch the network during construction so cold-start IPC bind
    /// stays non-blocking.
    pub fn new(cache_path: PathBuf, enabled: bool) -> Self {
        Self::with_base_url(cache_path, enabled, LRCLIB_DEFAULT_BASE_URL)
    }

    /// Creates a `LyricsService` pointing at a custom provider base URL (used in offline tests).
    pub fn with_base_url(cache_path: PathBuf, enabled: bool, base_url: impl Into<String>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(LYRICS_HTTP_TIMEOUT)
            .user_agent(LYRICS_USER_AGENT)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            cache_path,
            enabled,
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            http,
            semaphore: Arc::new(Semaphore::new(DEFAULT_LYRICS_MAX_CONCURRENCY)),
            coalescer: InflightCoalescer::default(),
        }
    }

    /// Resolves lyrics asynchronously off the `DaemonCore` actor loop and replies with
    /// `ResponseData::Lyrics`.
    pub fn dispatch_get(&self, query: LyricsQuery, seq: u64, reply: ExtrasReply) {
        let svc = self.clone();
        tokio::spawn(async move {
            let result = svc.resolve(query).await.map(ResponseData::Lyrics);
            let _ = reply.send((seq, result));
        });
    }

    /// Resolves timed or plain lyrics for `query`, serving from `lyrics.db` when cached.
    pub async fn resolve(&self, query: LyricsQuery) -> Result<Option<LyricsResult>, IpcError> {
        if !self.enabled {
            return Err(IpcError::BackendUnavailable {
                detail: "lyrics service is disabled".to_owned(),
            });
        }

        let title = query.title.trim().to_owned();
        let artist = query.artist.trim().to_owned();
        if title.is_empty() || artist.is_empty() {
            return Err(IpcError::InvalidArgument {
                detail: "lyrics lookup requires non-empty title and artist".to_owned(),
            });
        }
        let album = query
            .album
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        let now_ms = now_epoch_ms();
        if !query.force_refresh {
            let cached =
                read_cache_entry(self.cache_path.clone(), query.track_uri.clone(), now_ms).await?;
            if let CacheLookup::Hit(result) = cached {
                return Ok(result);
            }
        }

        let coalesced_key = query.track_uri.as_str().to_owned();
        let track_uri = query.track_uri.clone();
        let force_refresh = query.force_refresh;
        self.coalescer
            .run_or_join_result(
                coalesced_key,
                || {
                    self.fetch_and_cache(
                        track_uri,
                        title,
                        artist,
                        album,
                        query.duration_ms,
                        force_refresh,
                    )
                },
                || IpcError::BackendUnavailable {
                    detail: "lyrics lookup cancelled".to_owned(),
                },
            )
            .await
    }

    async fn fetch_and_cache(
        &self,
        track_uri: TrackUri,
        title: String,
        artist: String,
        album: Option<String>,
        duration_ms: Option<u64>,
        force_refresh: bool,
    ) -> Result<Option<LyricsResult>, IpcError> {
        let _permit = self
            .semaphore
            .acquire()
            .await
            .map_err(|_| IpcError::BackendUnavailable {
                detail: "lyrics concurrency limiter closed".to_owned(),
            })?;

        // Re-check cache after waiting for a concurrency permit unless a refresh was forced.
        let now_ms = now_epoch_ms();
        if !force_refresh {
            let cached =
                read_cache_entry(self.cache_path.clone(), track_uri.clone(), now_ms).await?;
            if let CacheLookup::Hit(result) = cached {
                return Ok(result);
            }
        }

        let mut url = Url::parse(&format!("{}/api/get", self.base_url)).map_err(|err| {
            IpcError::Internal {
                detail: format!("invalid lyrics provider base URL: {err}"),
            }
        })?;
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("track_name", &title);
            pairs.append_pair("artist_name", &artist);
            if let Some(ref album_name) = album {
                pairs.append_pair("album_name", album_name);
            }
            if let Some(ms) = duration_ms
                && ms > 0
            {
                let secs = ms.div_ceil(1000);
                pairs.append_pair("duration", &secs.to_string());
            }
        }

        let started = Instant::now();
        let resp = self.http.get(url).send().await.map_err(|err| {
            tracing::warn!(
                target: "daemon::extras",
                track_uri = %track_uri,
                elapsed_ms = started.elapsed().as_millis() as u64,
                error = %err,
                "lyrics fetch failed"
            );
            IpcError::BackendUnavailable {
                detail: format!("lyrics fetch failed: {err}"),
            }
        })?;

        let status = resp.status();
        let elapsed_ms = started.elapsed().as_millis() as u64;
        if status.as_u16() == 404 {
            tracing::debug!(
                target: "daemon::extras",
                track_uri = %track_uri,
                status = 404,
                elapsed_ms,
                "lyrics not found; caching negative hit"
            );
            write_cache_entry(self.cache_path.clone(), track_uri, None, now_epoch_ms()).await?;
            return Ok(None);
        }
        if !status.is_success() {
            tracing::warn!(
                target: "daemon::extras",
                track_uri = %track_uri,
                status = status.as_u16(),
                elapsed_ms,
                "lyrics provider returned error"
            );
            return Err(IpcError::BackendUnavailable {
                detail: format!("lyrics provider returned HTTP {}", status.as_u16()),
            });
        }
        tracing::debug!(
            target: "daemon::extras",
            track_uri = %track_uri,
            status = status.as_u16(),
            elapsed_ms,
            "lyrics fetched"
        );

        let body: LrcLibResponse = resp.json().await.map_err(|err| IpcError::Internal {
            detail: format!("invalid lyrics provider response: {err}"),
        })?;

        let synced = body
            .synced_lyrics
            .as_deref()
            .map(parse_lrc)
            .unwrap_or_default();
        let plain = body
            .plain_lyrics
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());

        let result = LyricsResult {
            track_uri: track_uri.clone(),
            instrumental: body.instrumental,
            synced,
            plain,
            source: LRCLIB_SOURCE_NAME.to_owned(),
        };

        write_cache_entry(
            self.cache_path.clone(),
            track_uri,
            Some(result.clone()),
            now_epoch_ms(),
        )
        .await?;

        Ok(Some(result))
    }
}

impl<N: NetClient + Clone + Send + Sync + 'static> ExtrasService<N> for LyricsService {
    fn try_dispatch(
        &self,
        _ctx: &ExtrasContext<N>,
        cmd: Command,
        seq: u64,
        reply: ExtrasReply,
    ) -> Option<(Command, ExtrasReply)> {
        match cmd {
            Command::GetLyrics {
                track_uri,
                title,
                artist,
                album,
                duration_ms,
                force_refresh,
            } => {
                self.dispatch_get(
                    LyricsQuery {
                        track_uri,
                        title,
                        artist,
                        album,
                        duration_ms,
                        force_refresh,
                    },
                    seq,
                    reply,
                );
                None
            }
            other => Some((other, reply)),
        }
    }
}

/// Parses standard LRC text into `SyncedLyricLine` entries sorted by `start_ms`.
///
/// Supports `[mm:ss.xx]`, `[mm:ss.xxx]`, `[mm:ss]`, multiple timestamps on a single line,
/// and global `[offset:±ms]` adjustments while ignoring metadata tags (`[ar:...]`, `[ti:...]`,
/// etc.).
pub fn parse_lrc(raw: &str) -> Vec<SyncedLyricLine> {
    let mut offset_ms: i64 = 0;
    let mut lines = Vec::new();

    for raw_line in raw.lines() {
        let mut rest = raw_line.trim();
        if rest.is_empty() {
            continue;
        }

        let mut timestamps = Vec::new();
        while rest.starts_with('[') {
            let Some(close) = rest.find(']') else {
                break;
            };
            let tag = &rest[1..close];
            if let Some(ts) = parse_lrc_timestamp(tag) {
                timestamps.push(ts);
                rest = &rest[close + 1..];
            } else if let Some(val) = tag
                .strip_prefix("offset:")
                .or_else(|| tag.strip_prefix("OFFSET:"))
            {
                if let Ok(parsed) = val.trim().parse::<i64>() {
                    offset_ms = parsed;
                }
                rest = &rest[close + 1..];
            } else {
                // Metadata tag (`[ar:...]`, `[ti:...]`, etc.) or non-timestamp bracket text.
                if timestamps.is_empty() && tag.contains(':') {
                    rest = &rest[close + 1..];
                } else {
                    break;
                }
            }
        }

        if timestamps.is_empty() {
            continue;
        }

        let text = rest.trim().to_owned();
        for start_ms in timestamps {
            lines.push(SyncedLyricLine {
                start_ms,
                text: text.clone(),
            });
        }
    }

    if offset_ms != 0 {
        for line in &mut lines {
            // Standard LRC offset: positive offset shifts timestamps earlier, negative later.
            let adjusted = (line.start_ms as i64).saturating_sub(offset_ms);
            line.start_ms = adjusted.max(0) as u64;
        }
    }

    lines.sort_by_key(|l| l.start_ms);
    lines
}

fn parse_lrc_timestamp(tag: &str) -> Option<u64> {
    let (mins_str, sec_part) = tag.split_once(':')?;
    if mins_str.is_empty() || !mins_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mins: u64 = mins_str.parse().ok()?;

    let (secs_str, frac_ms) = if let Some((s, frac)) = sec_part.split_once('.') {
        (s, parse_fraction_ms(frac)?)
    } else if let Some((s, frac)) = sec_part.split_once(':') {
        (s, parse_fraction_ms(frac)?)
    } else {
        (sec_part, 0)
    };

    if secs_str.is_empty() || !secs_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let secs: u64 = secs_str.parse().ok()?;
    if secs >= 60 {
        return None;
    }

    Some(mins.saturating_mul(60_000) + secs * 1_000 + frac_ms)
}

fn parse_fraction_ms(frac: &str) -> Option<u64> {
    if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let ms = match frac.len() {
        1 => frac.parse::<u64>().ok()? * 100,
        2 => frac.parse::<u64>().ok()? * 10,
        _ => frac[..3].parse::<u64>().ok()?,
    };
    Some(ms)
}

fn open_lyrics_db(path: &Path) -> Result<Connection, IpcError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|err| IpcError::Internal {
            detail: format!("failed to create lyrics cache dir: {err}"),
        })?;
    }
    let conn = Connection::open(path).map_err(|err| IpcError::Internal {
        detail: format!("failed to open lyrics cache db: {err}"),
    })?;
    conn.execute_batch("PRAGMA busy_timeout = 5000;")
        .map_err(|err| IpcError::Internal {
            detail: format!("failed to set lyrics cache busy_timeout: {err}"),
        })?;
    conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;")
        .map_err(|err| IpcError::Internal {
            detail: format!("failed to configure lyrics cache db: {err}"),
        })?;
    conn.execute_batch(LYRICS_SCHEMA)
        .map_err(|err| IpcError::Internal {
            detail: format!("failed to initialize lyrics cache schema: {err}"),
        })?;
    Ok(conn)
}

async fn read_cache_entry(
    cache_path: PathBuf,
    track_uri: TrackUri,
    now_ms: i64,
) -> Result<CacheLookup, IpcError> {
    tokio::task::spawn_blocking(move || -> Result<CacheLookup, IpcError> {
        if !cache_path.is_file() {
            return Ok(CacheLookup::Miss);
        }
        let conn = open_lyrics_db(&cache_path)?;
        let row = conn
            .query_row(
                "SELECT found, instrumental, synced_json, plain_lyrics, source, fetched_at_ms
                 FROM lyrics_cache WHERE track_uri = ?1",
                params![track_uri.as_str()],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, Option<String>>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, i64>(5)?,
                    ))
                },
            )
            .optional()
            .map_err(|err| IpcError::Internal {
                detail: format!("failed to query lyrics cache: {err}"),
            })?;

        let Some((found, instrumental, synced_json, plain, source, fetched_at_ms)) = row else {
            return Ok(CacheLookup::Miss);
        };

        if found == 0 {
            if now_ms.saturating_sub(fetched_at_ms) < NEGATIVE_CACHE_TTL_MS {
                return Ok(CacheLookup::Hit(None));
            }
            return Ok(CacheLookup::Miss);
        }

        let synced: Vec<SyncedLyricLine> = serde_json::from_str(&synced_json).unwrap_or_default();
        Ok(CacheLookup::Hit(Some(LyricsResult {
            track_uri,
            instrumental: instrumental != 0,
            synced,
            plain,
            source,
        })))
    })
    .await
    .map_err(|err| IpcError::Internal {
        detail: format!("lyrics cache read task failed: {err}"),
    })?
}

async fn write_cache_entry(
    cache_path: PathBuf,
    track_uri: TrackUri,
    result: Option<LyricsResult>,
    fetched_at_ms: i64,
) -> Result<(), IpcError> {
    tokio::task::spawn_blocking(move || -> Result<(), IpcError> {
        let conn = open_lyrics_db(&cache_path)?;
        match result {
            Some(lyrics) => {
                let synced_json =
                    serde_json::to_string(&lyrics.synced).map_err(|err| IpcError::Internal {
                        detail: format!("failed to serialize synced lyrics: {err}"),
                    })?;
                conn.execute(
                    "INSERT INTO lyrics_cache
                        (track_uri, found, instrumental, synced_json, plain_lyrics, source, fetched_at_ms)
                     VALUES (?1, 1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(track_uri) DO UPDATE SET
                        found = excluded.found,
                        instrumental = excluded.instrumental,
                        synced_json = excluded.synced_json,
                        plain_lyrics = excluded.plain_lyrics,
                        source = excluded.source,
                        fetched_at_ms = excluded.fetched_at_ms",
                    params![
                        track_uri.as_str(),
                        i64::from(lyrics.instrumental),
                        synced_json,
                        lyrics.plain,
                        lyrics.source,
                        fetched_at_ms,
                    ],
                )
                .map_err(|err| IpcError::Internal {
                    detail: format!("failed to persist lyrics cache entry: {err}"),
                })?;
            }
            None => {
                conn.execute(
                    "INSERT INTO lyrics_cache
                        (track_uri, found, instrumental, synced_json, plain_lyrics, source, fetched_at_ms)
                     VALUES (?1, 0, 0, '[]', NULL, '', ?2)
                     ON CONFLICT(track_uri) DO UPDATE SET
                        found = 0,
                        instrumental = 0,
                        synced_json = '[]',
                        plain_lyrics = NULL,
                        source = '',
                        fetched_at_ms = excluded.fetched_at_ms",
                    params![track_uri.as_str(), fetched_at_ms],
                )
                .map_err(|err| IpcError::Internal {
                    detail: format!("failed to persist negative lyrics cache entry: {err}"),
                })?;
            }
        }
        Ok(())
    })
    .await
    .map_err(|err| IpcError::Internal {
        detail: format!("lyrics cache write task failed: {err}"),
    })?
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn parse_lrc_handles_centiseconds_milliseconds_multi_tags_and_offset() {
        let raw = "\
[ar:Synthetic Artist]
[ti:Synthetic Track]
[offset:500]
[00:01.00] First line
[00:12.345][01:02.50] Chorus line
[00:05] Whole second line
";
        let lines = parse_lrc(raw);
        assert_eq!(
            lines,
            vec![
                SyncedLyricLine {
                    start_ms: 500,
                    text: "First line".to_owned(),
                },
                SyncedLyricLine {
                    start_ms: 4_500,
                    text: "Whole second line".to_owned(),
                },
                SyncedLyricLine {
                    start_ms: 11_845,
                    text: "Chorus line".to_owned(),
                },
                SyncedLyricLine {
                    start_ms: 62_000,
                    text: "Chorus line".to_owned(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn lyrics_service_caches_positive_and_negative_hits_and_coalesces_inflight() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let hits_req = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    hits_req.fetch_add(1, Ordering::SeqCst);

                    // Hold slightly so concurrent requests overlap and coalesce.
                    tokio::time::sleep(Duration::from_millis(40)).await;

                    let (status, body) = if first_line.contains("track_name=Missing") {
                        ("404 Not Found", r#"{"message":"Track not found"}"#)
                    } else {
                        (
                            "200 OK",
                            r#"{"instrumental":false,"plainLyrics":"Synthetic line one\nSynthetic line two","syncedLyrics":"[00:01.20] Synthetic line one\n[00:05.50] Synthetic line two"}"#,
                        )
                    };

                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });

        let cache_dir = std::env::temp_dir().join(format!(
            "smoothie-lyrics-test-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let cache_path = cache_dir.join("lyrics.db");
        let svc = LyricsService::with_base_url(cache_path.clone(), true, format!("http://{addr}"));

        let query = LyricsQuery {
            track_uri: TrackUri::from("spotify:track:synthetic_1"),
            title: "Synthetic Track".to_owned(),
            artist: "Synthetic Artist".to_owned(),
            album: Some("Synthetic Album".to_owned()),
            duration_ms: Some(180_000),
            force_refresh: false,
        };

        // 1. Two concurrent identical lookups coalesce into one HTTP request.
        let (r1, r2) = tokio::join!(svc.resolve(query.clone()), svc.resolve(query.clone()));
        let l1 = r1.unwrap().expect("should return lyrics");
        let l2 = r2.unwrap().expect("should return lyrics");
        assert_eq!(l1, l2);
        assert_eq!(l1.synced.len(), 2);
        assert_eq!(l1.synced[0].start_ms, 1_200);
        assert_eq!(l1.source, "lrclib");
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // 2. Subsequent lookup hits SQLite cache with zero HTTP calls.
        let l3 = svc.resolve(query.clone()).await.unwrap().expect("cached");
        assert_eq!(l3, l1);
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // 3. `force_refresh: true` bypasses SQLite cache and issues one fresh HTTP call.
        let mut forced = query.clone();
        forced.force_refresh = true;
        let l4 = svc.resolve(forced).await.unwrap().expect("refreshed");
        assert_eq!(l4, l1);
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        // 4. HTTP 404 caches a negative hit so repeating it makes zero extra HTTP calls.
        let missing = LyricsQuery {
            track_uri: TrackUri::from("spotify:track:synthetic_missing"),
            title: "Missing".to_owned(),
            artist: "Synthetic Artist".to_owned(),
            album: None,
            duration_ms: None,
            force_refresh: false,
        };
        assert_eq!(svc.resolve(missing.clone()).await.unwrap(), None);
        assert_eq!(hits.load(Ordering::SeqCst), 3);
        assert_eq!(svc.resolve(missing).await.unwrap(), None);
        assert_eq!(hits.load(Ordering::SeqCst), 3);

        // 5. Disabled service rejects cleanly without hitting network.
        let disabled = LyricsService::with_base_url(cache_path, false, format!("http://{addr}"));
        assert!(matches!(
            disabled.resolve(query).await,
            Err(IpcError::BackendUnavailable { .. })
        ));

        server.abort();
        let _ = fs::remove_dir_all(&cache_dir);
    }

    #[test]
    fn open_lyrics_db_sets_busy_timeout_and_allows_concurrent_opens() {
        let dir = std::env::temp_dir().join(format!(
            "smoothie-lyrics-busy-test-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let db_path = dir.join("lyrics.db");
        let _ = fs::remove_dir_all(&dir);

        let conn = open_lyrics_db(&db_path).unwrap();
        let timeout: i64 = conn
            .query_row("PRAGMA busy_timeout;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(timeout, 5000);
        drop(conn);

        std::thread::scope(|s| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    let path = db_path.clone();
                    s.spawn(move || {
                        let c = open_lyrics_db(&path).unwrap();
                        let t: i64 = c
                            .query_row("PRAGMA busy_timeout;", [], |r| r.get(0))
                            .unwrap();
                        assert_eq!(t, 5000);
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }
        });

        let _ = fs::remove_dir_all(&dir);
    }
}
