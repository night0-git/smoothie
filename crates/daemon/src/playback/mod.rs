//! Pluggable local playback backend behind the narrow `PlaybackBackend` trait.
//!
//! `SoloistBackend` is the primary implementation managing a Soloist child process over one
//! persistent multiplexed WebSocket while exposing remote and local playback pushes.

pub mod backend;
pub mod deferred;
pub mod soloist;

use thiserror::Error;

pub use backend::{
    BackendEvent, BackendPlaybackSnapshot, BackendQueueItem, BackendQueueSnapshot,
    BackendQueueSource, PlaybackBackend,
};
pub use deferred::DeferredBackend;
pub use soloist::{
    SOLOIST_EXPIRED_EXIT_CODE, SoloistBackend, SoloistConfig, download_soloist, pair_soloist,
    resolve_soloist_bin,
};

/// Errors produced when starting, controlling, or communicating with a playback backend.
#[derive(Debug, Error)]
pub enum PlaybackError {
    #[error("soloist binary not found: {0}")]
    BinaryNotFound(String),

    #[error("failed to download soloist binary: {0}")]
    DownloadFailed(String),

    #[error("failed to spawn playback backend: {0}")]
    SpawnFailed(String),

    #[error("soloist build has expired and must be updated")]
    Expired,

    #[error("soloist API key was rejected by Spotify; verify SPOTIFY_SOLOIST_KEY and re-pair")]
    InvalidApiKey,

    #[error("playback backend exited unexpectedly: {0}")]
    ExitedEarly(String),

    #[error("playback backend websocket error: {0}")]
    WebSocket(String),

    #[error("playback backend is disconnected")]
    Disconnected,

    #[error("playback backend timed out: {0}")]
    Timeout(String),

    #[error("filesystem I/O error: {0}")]
    Io(#[from] std::io::Error),
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use smoothie_protocol::{DeviceId, PlaybackStatus, RepeatMode};
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;
    use tokio_tungstenite::accept_async;
    use tokio_tungstenite::tungstenite::Message;

    use super::*;
    use crate::playback::soloist::{
        is_connect_registered_line, is_invalid_api_key_line, parse_expires_in_days,
        parse_ready_device_id,
    };

    #[test]
    fn parses_soloist_stderr_device_id_and_expiry_days() {
        let ready = "05:20:46.235 I [main] ready, device_name=Smoothie device_id=a7fb138c-c8de-421a-a984-eba7c1e01568";
        assert_eq!(
            parse_ready_device_id(ready).as_ref().map(DeviceId::as_str),
            Some("a7fb138c-c8de-421a-a984-eba7c1e01568")
        );
        let ready_ansi = "\x1b[32m05:20:46.235 I [main] ready, device_name=Smoothie device_id=00000000-0000-0000-0000-000000000001\x1b[0m";
        assert_eq!(
            parse_ready_device_id(ready_ansi)
                .as_ref()
                .map(DeviceId::as_str),
            Some("00000000-0000-0000-0000-000000000001")
        );
        assert!(parse_ready_device_id("starting up without ready marker").is_none());

        let expiry = "05:20:46.184 I [f:128] client expires in 75 days";
        assert_eq!(parse_expires_in_days(expiry), Some(75));
        let expiry_ansi = "\x1b[33m05:20:46.184 I [f:128] client expires in 74 days\x1b[0m";
        assert_eq!(parse_expires_in_days(expiry_ansi), Some(74));
        assert_eq!(parse_expires_in_days("unrelated log line"), None);

        assert!(is_invalid_api_key_line(
            "\x1b[31m2026-12-20 18:09:22.171: login failed: make sure the API key is valid\x1b[0m"
        ));
        assert!(!is_invalid_api_key_line(
            "pairing complete, credentials stored"
        ));
        assert!(is_connect_registered_line(
            "websocket: received message with ident: hm://connect-state/v1/cluster"
        ));
        assert!(is_connect_registered_line(
            "ConnectConnectivityListener: received new_connection_id synthetic-conn - starting"
        ));
        assert!(!is_connect_registered_line("unrelated log line"));
    }

    #[tokio::test]
    async fn soloist_ws_commands_repeat_order_push_events_and_fetch_queue() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let received = Arc::new(Mutex::new(Vec::<Value>::new()));
        let received_srv = Arc::clone(&received);

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(tcp).await.unwrap();
            while let Some(Ok(msg)) = ws.next().await {
                if let Message::Text(text) = msg {
                    let cmd: Value = serde_json::from_str(&text).unwrap();
                    let name = cmd["command"].as_str().unwrap_or_default().to_owned();
                    received_srv.lock().await.push(cmd);

                    match name.as_str() {
                        "get_auth_state" => {
                            let auth = json!({
                                "type": "auth_state",
                                "logged_in": true,
                                "is_active": false
                            });
                            ws.send(Message::Text(auth.to_string().into()))
                                .await
                                .unwrap();
                        }
                        "get_state" => {
                            let state = json!({
                                "type": "playback_state",
                                "is_active": false,
                                "status": "playing",
                                "volume": 64,
                                "context": { "uri": "spotify:playlist:pl_remote" },
                                "options": { "shuffle": true, "repeat": "context" },
                                "position": {
                                    "position_ms": 12000,
                                    "timestamp_ms": 1700000000000i64,
                                    "speed": 1.0
                                },
                                "item": {
                                    "uri": "spotify:track:t1",
                                    "decorations": {
                                        "identity": { "name": "Track One" },
                                        "creators": [{
                                            "entity": {
                                                "uri": "spotify:artist:art_1",
                                                "decorations": { "identity": { "name": "Artist One" } }
                                            }
                                        }],
                                        "parent": {
                                            "entity": {
                                                "uri": "spotify:album:alb_1",
                                                "decorations": { "identity": { "name": "Album One" } }
                                            }
                                        },
                                        "playback": {
                                            "duration_ms": 200000,
                                            "content_ratings": ["explicit"]
                                        },
                                        "visual_identity": {
                                            "cover": [
                                                { "size": "small", "url": "https://example.invalid/sm.jpg" },
                                                { "size": "default", "url": "https://example.invalid/def.jpg" }
                                            ]
                                        }
                                    }
                                }
                            });
                            ws.send(Message::Text(state.to_string().into()))
                                .await
                                .unwrap();
                        }
                        "get_queue" => {
                            let q = json!({
                                "type": "queue_changed",
                                "previous": [],
                                "upcoming": [
                                    {
                                        "uid": "u1",
                                        "source": "queue",
                                        "item": {
                                            "uri": "spotify:track:ext_1",
                                            "decorations": {
                                                "identity": { "name": "External Track" },
                                                "playback": { "duration_ms": 150000 }
                                            }
                                        }
                                    },
                                    {
                                        "uid": "u2",
                                        "source": "context",
                                        "item": {
                                            "uri": "spotify:track:ctx_1",
                                            "decorations": {
                                                "identity": { "name": "Context Track" },
                                                "playback": { "duration_ms": 180000 }
                                            }
                                        }
                                    }
                                ]
                            });
                            ws.send(Message::Text(q.to_string().into())).await.unwrap();
                        }
                        "activate" => {
                            let dev = json!({
                                "type": "device_changed",
                                "is_active": true
                            });
                            ws.send(Message::Text(dev.to_string().into()))
                                .await
                                .unwrap();
                        }
                        _ => {}
                    }
                }
            }
        });

        let backend = SoloistBackend::connect_existing_ws(
            &format!("ws://{addr}"),
            Some(DeviceId::from("soloist-dev-1")),
            Some(45),
        )
        .await
        .unwrap();
        let mut events = backend.subscribe();

        assert!(backend.is_connected());
        assert_eq!(
            backend.device_id().as_ref().map(DeviceId::as_str),
            Some("soloist-dev-1")
        );
        assert_eq!(backend.expires_in_days(), Some(45));

        // Request full state and verify Soloist decoration parsing.
        backend.request_state().await.unwrap();
        let snap = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(BackendEvent::PlaybackState(s)) = events.recv().await {
                    return s;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(snap.status, PlaybackStatus::Playing);
        assert!(!snap.is_active);
        assert!(snap.shuffle);
        assert_eq!(snap.repeat, RepeatMode::Context);
        assert_eq!(snap.volume_pct, 64);
        let item = snap.item.unwrap();
        assert_eq!(item.uri.as_str(), "spotify:track:t1");
        assert!(item.explicit);
        assert_eq!(item.artists[0].id.as_ref().unwrap().as_str(), "art_1");
        assert_eq!(item.album.id.as_ref().unwrap().as_str(), "alb_1");
        assert_eq!(
            item.cover_url.as_deref(),
            Some("https://example.invalid/def.jpg")
        );

        // Fetch full queue via `get_queue { limit: 0 }`.
        let queue = backend.fetch_queue(0).await.unwrap();
        assert_eq!(queue.upcoming.len(), 2);
        assert_eq!(queue.upcoming[0].source, BackendQueueSource::ExternalQueue);
        assert_eq!(queue.upcoming[1].source, BackendQueueSource::Context);

        // Exercise transport commands and verify exact Soloist WS payload shapes.
        backend.activate().await.unwrap();
        backend.skip_prev().await.unwrap();
        backend.set_volume(80).await.unwrap();
        backend.set_repeat(RepeatMode::Context).await.unwrap();
        backend.set_repeat(RepeatMode::Track).await.unwrap();
        backend.set_repeat(RepeatMode::Off).await.unwrap();

        // Wait briefly for server to observe commands.
        let active_ev = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(BackendEvent::DeviceChanged { is_active: true }) = events.recv().await {
                    return true;
                }
            }
        })
        .await
        .unwrap();
        assert!(active_ev);
        tokio::time::sleep(Duration::from_millis(40)).await;

        let cmds = received.lock().await;
        let cmd_names: Vec<&str> = cmds.iter().filter_map(|c| c["command"].as_str()).collect();
        assert!(cmd_names.contains(&"get_auth_state"));
        assert!(cmd_names.contains(&"skip_prev"));
        assert!(cmd_names.contains(&"set_volume"));

        // Verify repeat commands follow Soloist's required two-step disable-before-enable ordering.
        let repeat_seq: Vec<(&str, bool)> = cmds
            .iter()
            .filter_map(|c| {
                let name = c["command"].as_str()?;
                if name == "set_repeat_track" || name == "set_repeat_context" {
                    Some((name, c["enabled"].as_bool()?))
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(
            repeat_seq,
            vec![
                ("set_repeat_track", false),
                ("set_repeat_context", true),
                ("set_repeat_context", false),
                ("set_repeat_track", true),
                ("set_repeat_track", false),
                ("set_repeat_context", false),
            ]
        );

        backend.shutdown().await;
        assert!(!backend.is_connected());
        server.abort();
    }

    #[test]
    fn apply_soloist_prefs_preserves_other_keys_and_updates_quality_and_normalize() {
        let dir =
            std::env::temp_dir().join(format!("smoothie-soloist-prefs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let settings_dir = dir.join("settings");
        let user_dir = settings_dir.join("Users").join("synthetic_user");
        std::fs::create_dir_all(&user_dir).unwrap();
        std::fs::write(
            settings_dir.join("prefs"),
            "app.keep_me=1\naudio.play_bitrate_enumeration=2\n",
        )
        .unwrap();
        std::fs::write(
            user_dir.join("prefs"),
            "user.keep_me=true\naudio.normalize_v2=true\n",
        )
        .unwrap();

        soloist::apply_soloist_prefs(&dir, smoothie_protocol::AudioQuality::Lossless, false);
        let root_prefs = std::fs::read_to_string(settings_dir.join("prefs")).unwrap();
        assert!(root_prefs.contains("app.keep_me=1"));
        assert!(root_prefs.contains("audio.play_bitrate_enumeration=5"));
        assert!(root_prefs.contains("audio.play_bitrate_non_metered_enumeration=5"));
        assert!(root_prefs.contains("audio.normalize_v2=false"));

        let user_prefs = std::fs::read_to_string(user_dir.join("prefs")).unwrap();
        assert!(user_prefs.contains("user.keep_me=true"));
        assert!(user_prefs.contains("audio.play_bitrate_enumeration=5"));
        assert!(user_prefs.contains("audio.normalize_v2=false"));

        // Auto removes explicit bitrate pins while keeping normalization.
        soloist::apply_soloist_prefs(&dir, smoothie_protocol::AudioQuality::Auto, true);
        let root_auto = std::fs::read_to_string(settings_dir.join("prefs")).unwrap();
        assert!(root_auto.contains("app.keep_me=1"));
        assert!(!root_auto.contains("audio.play_bitrate_enumeration="));
        assert!(root_auto.contains("audio.normalize_v2=true"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    fn build_test_tar_gz(entries: &[(&str, &[u8])]) -> Vec<u8> {
        use flate2::Compression;
        use flate2::write::GzEncoder;

        let encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut builder = tar::Builder::new(encoder);
        for (name, data) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_mode(0o755);
            header.set_cksum();
            builder.append_data(&mut header, *name, *data).unwrap();
        }
        builder.into_inner().unwrap().finish().unwrap()
    }

    fn build_test_zip(entries: &[(&str, &[u8], bool)]) -> Vec<u8> {
        use flate2::Compression;
        use flate2::write::DeflateEncoder;
        use std::io::Write;

        let mut out = Vec::new();
        let mut cd = Vec::new();
        for (name, raw, deflate) in entries {
            let local_offset = out.len() as u32;
            let crc = crc32fast::hash(raw);
            let (method, payload): (u16, Vec<u8>) = if *deflate {
                let mut enc = DeflateEncoder::new(Vec::new(), Compression::default());
                enc.write_all(raw).unwrap();
                (8, enc.finish().unwrap())
            } else {
                (0, raw.to_vec())
            };
            let name_bytes = name.as_bytes();

            // Local file header.
            out.extend_from_slice(b"PK\x03\x04");
            out.extend_from_slice(&20u16.to_le_bytes());
            out.extend_from_slice(&0u16.to_le_bytes());
            out.extend_from_slice(&method.to_le_bytes());
            out.extend_from_slice(&0u16.to_le_bytes());
            out.extend_from_slice(&0u16.to_le_bytes());
            out.extend_from_slice(&crc.to_le_bytes());
            out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
            out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
            out.extend_from_slice(&0u16.to_le_bytes());
            out.extend_from_slice(name_bytes);
            out.extend_from_slice(&payload);

            // Central directory header.
            cd.extend_from_slice(b"PK\x01\x02");
            cd.extend_from_slice(&20u16.to_le_bytes());
            cd.extend_from_slice(&20u16.to_le_bytes());
            cd.extend_from_slice(&0u16.to_le_bytes());
            cd.extend_from_slice(&method.to_le_bytes());
            cd.extend_from_slice(&0u16.to_le_bytes());
            cd.extend_from_slice(&0u16.to_le_bytes());
            cd.extend_from_slice(&crc.to_le_bytes());
            cd.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            cd.extend_from_slice(&(raw.len() as u32).to_le_bytes());
            cd.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
            cd.extend_from_slice(&0u16.to_le_bytes());
            cd.extend_from_slice(&0u16.to_le_bytes());
            cd.extend_from_slice(&0u16.to_le_bytes());
            cd.extend_from_slice(&0u16.to_le_bytes());
            cd.extend_from_slice(&0u32.to_le_bytes());
            cd.extend_from_slice(&local_offset.to_le_bytes());
            cd.extend_from_slice(name_bytes);
        }

        let cd_offset = out.len() as u32;
        let cd_size = cd.len() as u32;
        out.extend_from_slice(&cd);

        // End of central directory.
        out.extend_from_slice(b"PK\x05\x06");
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
        out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
        out.extend_from_slice(&cd_size.to_le_bytes());
        out.extend_from_slice(&cd_offset.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out
    }

    #[test]
    fn extract_soloist_binary_handles_tar_gz_and_zip_while_ignoring_extra_files() {
        let tar_gz = build_test_tar_gz(&[
            ("CHANGELOG.md", b"release notes"),
            ("THIRD_PARTY_LICENSES.txt", b"licenses"),
            ("nested/soloist", b"synthetic-elf-binary"),
        ]);
        let extracted = soloist::extract_soloist_binary(&tar_gz, "soloist").unwrap();
        assert_eq!(extracted, b"synthetic-elf-binary");

        let zip_deflated = build_test_zip(&[
            ("CHANGELOG.md", b"notes", false),
            ("win/soloist.exe", b"synthetic-pe-binary-deflated", true),
        ]);
        let extracted_zip = soloist::extract_soloist_binary(&zip_deflated, "soloist.exe").unwrap();
        assert_eq!(extracted_zip, b"synthetic-pe-binary-deflated");

        let zip_stored = build_test_zip(&[("soloist.exe", b"synthetic-pe-stored", false)]);
        let extracted_stored = soloist::extract_soloist_binary(&zip_stored, "soloist.exe").unwrap();
        assert_eq!(extracted_stored, b"synthetic-pe-stored");

        assert!(soloist::extract_soloist_binary(b"not-an-archive", "soloist").is_err());
    }

    #[tokio::test]
    async fn download_soloist_installs_atomically_reuses_304_and_prunes_old_builds() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let exe_name = if cfg!(windows) {
            "soloist.exe"
        } else {
            "soloist"
        };
        let archive_v1 = Arc::new(build_test_tar_gz(&[
            ("CHANGELOG.md", b"v1"),
            (exe_name, b"synthetic-soloist-v1"),
        ]));
        let archive_v2 = Arc::new(build_test_tar_gz(&[(exe_name, b"synthetic-soloist-v2")]));
        let archive_v3 = Arc::new(build_test_tar_gz(&[(exe_name, b"synthetic-soloist-v3")]));

        let stage = Arc::new(AtomicUsize::new(1));
        let hits = Arc::new(AtomicUsize::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let stage_srv = Arc::clone(&stage);
        let hits_srv = Arc::clone(&hits);
        let a1 = Arc::clone(&archive_v1);
        let a2 = Arc::clone(&archive_v2);
        let a3 = Arc::clone(&archive_v3);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut req_buf = vec![0u8; 4096];
                let n = stream.read(&mut req_buf).await.unwrap_or(0);
                let req_text = String::from_utf8_lossy(&req_buf[..n]);
                hits_srv.fetch_add(1, Ordering::Relaxed);

                let cur_stage = stage_srv.load(Ordering::Relaxed);
                let (etag, body): (&str, &[u8]) = match cur_stage {
                    1 => ("\"etag-v1\"", &a1),
                    2 => ("\"etag-v2\"", &a2),
                    _ => ("\"etag-v3\"", &a3),
                };

                if req_text.contains(&format!("if-none-match: {etag}"))
                    || req_text.contains(&format!("If-None-Match: {etag}"))
                {
                    let resp = "HTTP/1.1 304 Not Modified\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else {
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nETag: {etag}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(body).await;
                }
            }
        });

        let builds_dir =
            std::env::temp_dir().join(format!("smoothie-soloist-dl-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&builds_dir);
        let url = format!("http://{addr}/soloist_release_x86_64.tar.gz");

        // 1. Fresh download installs v1 and resolves locally with zero network I/O afterward.
        let p1 = soloist::download_soloist_from_url(&builds_dir, &url, false)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&p1).unwrap(), b"synthetic-soloist-v1");
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        let resolved = resolve_soloist_bin(None, Some(&builds_dir)).unwrap();
        assert_eq!(resolved, p1);
        assert_eq!(
            hits.load(Ordering::Relaxed),
            1,
            "resolving an already-installed build must not touch the network"
        );

        // 2. Conditional refresh receives HTTP 304 and leaves the existing build untouched.
        let p1_again = soloist::download_soloist_from_url(&builds_dir, &url, false)
            .await
            .unwrap();
        assert_eq!(p1_again, p1);
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        // 3. Updating through v2 and v3 prunes the oldest build directory (retaining latest 2).
        stage.store(2, Ordering::Relaxed);
        let p2 = soloist::download_soloist_from_url(&builds_dir, &url, false)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&p2).unwrap(), b"synthetic-soloist-v2");

        // Ensure distinct directory mtimes on coarse filesystems before pruning.
        tokio::time::sleep(Duration::from_millis(20)).await;
        stage.store(3, Ordering::Relaxed);
        let p3 = soloist::download_soloist_from_url(&builds_dir, &url, false)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&p3).unwrap(), b"synthetic-soloist-v3");
        assert_eq!(resolve_soloist_bin(None, Some(&builds_dir)).unwrap(), p3);

        let dir_count = std::fs::read_dir(&builds_dir)
            .unwrap()
            .flatten()
            .filter(|e| e.path().is_dir())
            .count();
        assert_eq!(dir_count, 2, "must retain only the latest 2 builds");

        server.abort();
        let _ = std::fs::remove_dir_all(&builds_dir);
    }
}
