//! Local mock external HTTP servers for cover art CDN and LRCLIB lyrics E2E tests.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// Mock cover art CDN + LRCLIB servers with configurable latency and request counters.
pub struct MockExternalServers {
    cdn_addr: SocketAddr,
    lrclib_addr: SocketAddr,
    cdn_hits: Arc<AtomicUsize>,
    lrclib_hits: Arc<AtomicUsize>,
    cdn_delay: Arc<Mutex<Option<Duration>>>,
    lrclib_delay: Arc<Mutex<Option<Duration>>>,
    cdn_task: JoinHandle<()>,
    lrclib_task: JoinHandle<()>,
}

impl MockExternalServers {
    /// Starts both mock CDN and mock LRCLIB servers on ephemeral loopback ports.
    pub async fn start() -> Self {
        let cdn_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock cdn");
        let cdn_addr = cdn_listener.local_addr().expect("cdn addr");
        let cdn_hits = Arc::new(AtomicUsize::new(0));
        let cdn_delay: Arc<Mutex<Option<Duration>>> = Arc::new(Mutex::new(None));

        let cdn_hits_c = Arc::clone(&cdn_hits);
        let cdn_delay_c = Arc::clone(&cdn_delay);
        let cdn_task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = cdn_listener.accept().await else {
                    break;
                };
                let hits = Arc::clone(&cdn_hits_c);
                let delay_slot = Arc::clone(&cdn_delay_c);
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let _ = stream.read(&mut buf).await;
                    hits.fetch_add(1, Ordering::SeqCst);
                    let delay = *delay_slot.lock().unwrap();
                    if let Some(d) = delay {
                        tokio::time::sleep(d).await;
                    }
                    let payload =
                        vec![0x89u8, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3, 4];
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        payload.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&payload).await;
                });
            }
        });

        let lrc_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock lrclib");
        let lrclib_addr = lrc_listener.local_addr().expect("lrclib addr");
        let lrclib_hits = Arc::new(AtomicUsize::new(0));
        let lrclib_delay: Arc<Mutex<Option<Duration>>> = Arc::new(Mutex::new(None));

        let lrc_hits_c = Arc::clone(&lrclib_hits);
        let lrc_delay_c = Arc::clone(&lrclib_delay);
        let lrclib_task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = lrc_listener.accept().await else {
                    break;
                };
                let hits = Arc::clone(&lrc_hits_c);
                let delay_slot = Arc::clone(&lrc_delay_c);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    hits.fetch_add(1, Ordering::SeqCst);

                    let delay = *delay_slot.lock().unwrap();
                    if let Some(d) = delay {
                        tokio::time::sleep(d).await;
                    }

                    let (status, body) = if first_line.contains("track_name=Missing") {
                        ("404 Not Found", r#"{"message":"Track not found"}"#)
                    } else {
                        (
                            "200 OK",
                            r#"{"instrumental":false,"plainLyrics":"Line one\nLine two","syncedLyrics":"[00:01.00] Line one\n[00:04.50] Line two"}"#,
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

        Self {
            cdn_addr,
            lrclib_addr,
            cdn_hits,
            lrclib_hits,
            cdn_delay,
            lrclib_delay,
            cdn_task,
            lrclib_task,
        }
    }

    /// URL for fetching a synthetic cover image from the mock CDN.
    pub fn art_url(&self, name: &str) -> String {
        format!("http://{}/{name}.png", self.cdn_addr)
    }

    /// Base URL for `SMOOTHIE_LYRICS_API_BASE`.
    pub fn lyrics_base_url(&self) -> String {
        format!("http://{}", self.lrclib_addr)
    }

    /// Returns total HTTP requests received by the mock CDN.
    pub fn cdn_hits(&self) -> usize {
        self.cdn_hits.load(Ordering::SeqCst)
    }

    /// Returns total HTTP requests received by the mock LRCLIB server.
    pub fn lrclib_hits(&self) -> usize {
        self.lrclib_hits.load(Ordering::SeqCst)
    }

    /// Configures an artificial response delay on the mock CDN (for isolation tests).
    pub fn set_cdn_delay(&self, delay: Option<Duration>) {
        *self.cdn_delay.lock().unwrap() = delay;
    }

    /// Configures an artificial response delay on the mock LRCLIB server (for isolation tests).
    pub fn set_lrclib_delay(&self, delay: Option<Duration>) {
        *self.lrclib_delay.lock().unwrap() = delay;
    }
}

impl Drop for MockExternalServers {
    fn drop(&mut self) {
        self.cdn_task.abort();
        self.lrclib_task.abort();
    }
}
