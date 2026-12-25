//! Daemon-owned cover art cache service.
//!
//! Fetches Spotify CDN artwork behind a concurrency-capped external HTTP client (independent of
//! `daemon::net`'s Spotify Web API quota), coalesces duplicate in-flight URL requests, maintains a
//! bounded LRU disk cache under `cache_dir/art/`, and returns local file paths over IPC so all
//! opt-in frontends and MPRIS/SMTC integrations stay HTTP/TLS-free.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use sha2::{Digest, Sha256};
use smoothie_protocol::{Command, IpcError, ResponseData};
use tokio::sync::Semaphore;
use url::Url;

use crate::extras::{ExtrasContext, ExtrasReply, ExtrasService};
use crate::net::NetClient;
use crate::net::scheduler::InflightCoalescer;

/// Maximum accepted cover art payload size (8 MiB).
const MAX_ART_BYTES: usize = 8 * 1024 * 1024;
const ART_HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const ART_FILE_EXT: &str = "img";
const ART_TMP_EXT: &str = "tmp";

/// Concurrency-capped, coalescing, bounded-LRU cover art cache owned by `ExtrasHub`.
#[derive(Clone)]
pub struct ArtCacheService {
    cache_dir: PathBuf,
    max_bytes: u64,
    http: reqwest::Client,
    semaphore: Arc<Semaphore>,
    coalescer: InflightCoalescer<PathBuf, IpcError>,
}

impl ArtCacheService {
    /// Creates an idle `ArtCacheService` configured with its cache directory and bounds.
    pub fn new(cache_dir: PathBuf, max_bytes: u64, max_concurrency: usize) -> Self {
        let http = reqwest::Client::builder()
            .timeout(ART_HTTP_TIMEOUT)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            cache_dir,
            max_bytes,
            http,
            semaphore: Arc::new(Semaphore::new(max_concurrency.max(1))),
            coalescer: InflightCoalescer::default(),
        }
    }

    /// Resolves `url` asynchronously off the `DaemonCore` actor loop and replies with
    /// `ResponseData::CoverArtPath`.
    pub fn dispatch_get(&self, url: String, seq: u64, reply: ExtrasReply) {
        let svc = self.clone();
        tokio::spawn(async move {
            let result = svc
                .resolve(&url)
                .await
                .map(|path| ResponseData::CoverArtPath { url, path });
            let _ = reply.send((seq, result));
        });
    }

    /// Resolves `url` to a local cached file path, downloading and evicting LRU entries as needed.
    pub async fn resolve(&self, raw_url: &str) -> Result<PathBuf, IpcError> {
        let parsed = Url::parse(raw_url.trim()).map_err(|err| IpcError::InvalidArgument {
            detail: format!("invalid cover art URL: {err}"),
        })?;
        if !matches!(parsed.scheme(), "https" | "http") {
            return Err(IpcError::InvalidArgument {
                detail: format!("unsupported cover art URL scheme: {}", parsed.scheme()),
            });
        }
        let canonical = parsed.as_str().to_owned();
        let target_path = cache_path_for(&self.cache_dir, &canonical);

        // Fast path: already cached on disk. Touch mtime to keep LRU recency accurate.
        if target_path.is_file() {
            touch_mtime(&target_path);
            tracing::debug!(
                target: "daemon::extras",
                url = %canonical,
                "cover art cache hit"
            );
            return Ok(target_path);
        }

        self.coalescer
            .run_or_join_result(
                canonical.clone(),
                || self.download_and_store(&canonical, &target_path),
                || IpcError::BackendUnavailable {
                    detail: "cover art download cancelled".to_owned(),
                },
            )
            .await
    }

    async fn download_and_store(&self, url: &str, target_path: &Path) -> Result<PathBuf, IpcError> {
        let _permit = self
            .semaphore
            .acquire()
            .await
            .map_err(|_| IpcError::BackendUnavailable {
                detail: "cover art concurrency limiter closed".to_owned(),
            })?;

        // Re-check disk cache after waiting for a semaphore permit.
        if target_path.is_file() {
            touch_mtime(target_path);
            return Ok(target_path.to_path_buf());
        }

        let started = Instant::now();
        let resp = self.http.get(url).send().await.map_err(|err| {
            tracing::warn!(
                target: "daemon::extras",
                url = %url,
                elapsed_ms = started.elapsed().as_millis() as u64,
                error = %err,
                "cover art fetch failed"
            );
            IpcError::BackendUnavailable {
                detail: format!("cover art fetch failed: {err}"),
            }
        })?;
        let status = resp.status().as_u16();
        if !resp.status().is_success() {
            tracing::warn!(
                target: "daemon::extras",
                url = %url,
                status,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "cover art fetch returned non-success status"
            );
            return Err(IpcError::BackendUnavailable {
                detail: format!("cover art fetch returned HTTP {status}"),
            });
        }
        if let Some(len) = resp.content_length()
            && len > MAX_ART_BYTES as u64
        {
            return Err(IpcError::InvalidArgument {
                detail: format!("cover art payload exceeds {MAX_ART_BYTES} bytes"),
            });
        }

        let bytes = resp
            .bytes()
            .await
            .map_err(|err| IpcError::BackendUnavailable {
                detail: format!("cover art read failed: {err}"),
            })?;
        if bytes.is_empty() || bytes.len() > MAX_ART_BYTES {
            return Err(IpcError::InvalidArgument {
                detail: format!("invalid cover art size: {} bytes", bytes.len()),
            });
        }
        tracing::debug!(
            target: "daemon::extras",
            url = %url,
            status,
            bytes = bytes.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "cover art fetched"
        );

        let cache_dir = self.cache_dir.clone();
        let target = target_path.to_path_buf();
        let max_bytes = self.max_bytes;
        tokio::task::spawn_blocking(move || -> Result<PathBuf, IpcError> {
            fs::create_dir_all(&cache_dir).map_err(|err| IpcError::Internal {
                detail: format!("failed to create art cache dir: {err}"),
            })?;
            let tmp = target.with_extension(ART_TMP_EXT);
            fs::write(&tmp, &bytes).map_err(|err| IpcError::Internal {
                detail: format!("failed to write art cache file: {err}"),
            })?;
            fs::rename(&tmp, &target).map_err(|err| {
                let _ = fs::remove_file(&tmp);
                IpcError::Internal {
                    detail: format!("failed to commit art cache file: {err}"),
                }
            })?;
            evict_lru(&cache_dir, max_bytes, &target);
            Ok(target)
        })
        .await
        .map_err(|err| IpcError::BackendUnavailable {
            detail: format!("art cache write task panicked: {err}"),
        })?
    }
}

impl<N: NetClient + Clone + Send + Sync + 'static> ExtrasService<N> for ArtCacheService {
    fn try_dispatch(
        &self,
        _ctx: &ExtrasContext<N>,
        cmd: Command,
        seq: u64,
        reply: ExtrasReply,
    ) -> Option<(Command, ExtrasReply)> {
        match cmd {
            Command::GetCoverArt { url } => {
                self.dispatch_get(url, seq, reply);
                None
            }
            other => Some((other, reply)),
        }
    }
}

fn cache_path_for(cache_dir: &Path, url: &str) -> PathBuf {
    let digest = Sha256::digest(url.as_bytes());
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    cache_dir.join(format!("{hex}.{ART_FILE_EXT}"))
}

fn touch_mtime(path: &Path) {
    if let Ok(file) = fs::OpenOptions::new().write(true).open(path) {
        let _ = file.set_modified(SystemTime::now());
    }
}

fn evict_lru(cache_dir: &Path, max_bytes: u64, keep: &Path) {
    if max_bytes == 0 {
        return;
    }
    let Ok(entries) = fs::read_dir(cache_dir) else {
        return;
    };
    let mut files: Vec<(PathBuf, u64, SystemTime)> = Vec::new();
    let mut total_bytes: u64 = 0;

    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some(ART_FILE_EXT) {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let len = meta.len();
        let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        total_bytes = total_bytes.saturating_add(len);
        files.push((path, len, mtime));
    }

    if total_bytes <= max_bytes {
        return;
    }

    files.sort_by_key(|(_, _, mtime)| *mtime);
    for (path, len, _) in files {
        if total_bytes <= max_bytes {
            break;
        }
        if path == keep {
            continue;
        }
        if fs::remove_file(&path).is_ok() {
            total_bytes = total_bytes.saturating_sub(len);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    async fn spawn_mock_cdn(
        body: Vec<u8>,
    ) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);

        let handle = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let body = body.clone();
                let hits_c = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let mut req_buf = [0u8; 1024];
                    let _ = sock.read(&mut req_buf).await;
                    hits_c.fetch_add(1, Ordering::Relaxed);
                    // Brief pause so concurrent identical requests coalesce reliably.
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(header.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                });
            }
        });

        (format!("http://{addr}"), hits, handle)
    }

    #[tokio::test]
    async fn art_cache_coalesces_fetches_serves_hits_and_evicts_lru() {
        let dir = std::env::temp_dir().join(format!(
            "smoothie-art-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);

        // Each mock image is 128 bytes; cap cache at 200 bytes so 2 images force 1 eviction.
        let payload = vec![0xABu8; 128];
        let (base_url, hits, server) = spawn_mock_cdn(payload.clone()).await;
        let svc = ArtCacheService::new(dir.clone(), 200, 4);

        // Reject non-HTTP(S) URLs.
        let err = svc.resolve("file:///etc/passwd").await.unwrap_err();
        assert!(matches!(err, IpcError::InvalidArgument { .. }));

        // Concurrent identical requests coalesce into a single HTTP fetch.
        let url_a = format!("{base_url}/cover_a.jpg");
        let (p1, p2, p3) = tokio::join!(
            svc.resolve(&url_a),
            svc.resolve(&url_a),
            svc.resolve(&url_a)
        );
        let path_a = p1.unwrap();
        assert_eq!(path_a, p2.unwrap());
        assert_eq!(path_a, p3.unwrap());
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        assert_eq!(fs::read(&path_a).unwrap(), payload);

        // Subsequent resolve hits disk with 0 extra HTTP calls.
        assert_eq!(svc.resolve(&url_a).await.unwrap(), path_a);
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        // Fetching a second 128-byte cover exceeds 200-byte cap and evicts cover_a.
        tokio::time::sleep(Duration::from_millis(15)).await;
        let url_b = format!("{base_url}/cover_b.jpg");
        let path_b = svc.resolve(&url_b).await.unwrap();
        assert!(path_b.is_file());
        assert!(!path_a.exists(), "oldest LRU entry should be evicted");
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        server.abort();
        let _ = fs::remove_dir_all(&dir);
    }
}
