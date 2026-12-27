//! Pluggable local playback backend behind the narrow `PlaybackBackend` trait.
//!
//! `SoloistBackend` is the primary implementation managing a Soloist child process over one
//! persistent multiplexed WebSocket while exposing remote and local playback pushes.

pub mod backend;
pub mod soloist;
pub mod supervisor;

use thiserror::Error;

pub use backend::{
    BackendEvent, BackendPlaybackSnapshot, BackendQueueItem, BackendQueueSnapshot,
    BackendQueueSource, PlaybackBackend, RecoverySignal,
};
pub use soloist::{
    SOLOIST_EXPIRED_EXIT_CODE, SoloistBackend, SoloistConfig, download_soloist, pair_soloist,
    resolve_soloist_bin,
};
pub use supervisor::{StartAttempt, Supervisor, SupervisorPolicy};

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

    #[error("playback backend protocol error: {0}")]
    Protocol(String),

    #[error("filesystem I/O error: {0}")]
    Io(#[from] std::io::Error),
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use smoothie_protocol::{DeviceId, MediaType, PlaybackStatus, RepeatMode};
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;
    use tokio_tungstenite::accept_async;
    use tokio_tungstenite::tungstenite::Message;

    use super::*;
    use crate::playback::soloist::{
        is_connect_disconnected_line, is_connect_registered_line, is_invalid_api_key_line,
        is_logged_out_line, parse_expires_in_days, parse_ready_device_id,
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

        assert!(is_connect_disconnected_line(
            "10:04:40.950 I [f:383] SpeakerAuth: Login state changed: LOGGING_IN -> LOGGED_OUT"
        ));
        assert!(is_logged_out_line(
            "10:04:40.950 I [f:383] SpeakerAuth: Login state changed: LOGGING_IN -> LOGGED_OUT"
        ));
        assert!(is_connect_disconnected_line(
            "10:04:40.950 W [f:628] login failed while API key is configured (action_id=1)"
        ));
        assert!(is_logged_out_line(
            "10:04:40.950 W [f:628] login failed while API key is configured (action_id=1)"
        ));
        assert!(is_connect_disconnected_line(
            "ConnectConnectivityListener: received empty connection_id"
        ));
        assert!(is_connect_disconnected_line("websocket: disconnecting"));
        assert!(is_connect_disconnected_line(
            "websocket: failed to receive access token due to error: timeout"
        ));
        assert!(!is_connect_disconnected_line(
            "SpeakerAuth: Login state changed: LOGGED_OUT -> LOGGING_IN"
        ));
        assert!(!is_logged_out_line("websocket: disconnecting"));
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

    #[tokio::test]
    async fn soloist_startup_emits_single_ready_event() {
        use std::collections::VecDeque;
        use std::sync::RwLock;
        use std::sync::atomic::AtomicBool;
        use tokio::io::AsyncWriteExt;
        use tokio::sync::{Notify, mpsc};

        let supervisor: Supervisor<SoloistBackend> = Supervisor::new();
        let mut events = supervisor.subscribe();
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let rt = Arc::new(soloist::SoloistRuntime {
            data_dir: None,
            device_id: RwLock::new(None),
            expires_in_days: RwLock::new(None),
            connected: AtomicBool::new(false),
            registered: AtomicBool::new(false),
            logged_in: AtomicBool::new(false),
            shutting_down: AtomicBool::new(false),
            cmd_tx,
            event_tx: supervisor.event_sender(),
            child: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        });

        let (mut writer, reader) = tokio::io::duplex(1024);
        writer
            .write_all(
                b"05:20:46.184 I [f:128] client expires in 74 days\n\
                  05:20:46.235 I [main] ready, device_name=Smoothie device_id=syn-dev-1\n",
            )
            .await
            .unwrap();
        drop(writer);

        soloist::drain_stdio(
            reader,
            Arc::clone(&rt),
            Arc::new(Notify::new()),
            Arc::new(std::sync::Mutex::new(VecDeque::new())),
        )
        .await;

        supervisor.attach(SoloistBackend { rt }).await;

        let mut ready_events = Vec::new();
        while let Ok(ev) = events.try_recv() {
            if matches!(ev, BackendEvent::Ready { .. }) {
                ready_events.push(ev);
            }
        }

        assert_eq!(
            ready_events,
            vec![BackendEvent::Ready {
                device_id: Some(DeviceId::from("syn-dev-1")),
                expires_in_days: Some(74),
            }],
            "startup should emit a single Ready event carrying both device_id and expires_in_days"
        );
    }

    #[tokio::test]
    async fn fetch_queue_fails_fast_on_command_failed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(tcp).await.unwrap();
            while let Some(Ok(msg)) = ws.next().await {
                if let Message::Text(text) = msg {
                    let cmd: Value = serde_json::from_str(&text).unwrap();
                    if cmd["command"].as_str() == Some("get_queue") {
                        let unrelated = json!({
                            "type": "command_result",
                            "command": "seek",
                            "error": "ignored"
                        });
                        ws.send(Message::Text(unrelated.to_string().into()))
                            .await
                            .unwrap();

                        let failed = json!({
                            "type": "command_result",
                            "command": "get_queue",
                            "error": "not logged in"
                        });
                        ws.send(Message::Text(failed.to_string().into()))
                            .await
                            .unwrap();
                    }
                }
            }
        });

        let backend = SoloistBackend::connect_existing_ws(
            &format!("ws://{addr}"),
            Some(DeviceId::from("syn-dev-1")),
            Some(30),
        )
        .await
        .unwrap();

        let res = tokio::time::timeout(Duration::from_millis(600), backend.fetch_queue(0))
            .await
            .expect("fetch_queue should fail fast on command_result error");
        let err = res.expect_err("fetch_queue must return Err when get_queue fails");
        let msg = err.to_string();
        assert!(
            msg.contains("not logged in"),
            "expected error mentioning \"not logged in\", got: {msg}"
        );

        backend.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn ws_close_captures_delayed_soloist_expired_exit_code_10() {
        use std::process::Stdio;
        use std::sync::RwLock;
        use std::sync::atomic::AtomicBool;
        use tokio::process::Command;
        use tokio::sync::{Notify, broadcast, mpsc};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let close_ws = Arc::new(Notify::new());
        let close_ws_srv = Arc::clone(&close_ws);

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(tcp).await.unwrap();
            close_ws_srv.notified().await;
            let _ = ws.close(None).await;
        });

        let (event_tx, mut events) = broadcast::channel(16);
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let rt = Arc::new(soloist::SoloistRuntime {
            data_dir: None,
            device_id: RwLock::new(Some(DeviceId::from("syn-dev-1"))),
            expires_in_days: RwLock::new(Some(0)),
            connected: AtomicBool::new(false),
            registered: AtomicBool::new(false),
            logged_in: AtomicBool::new(false),
            shutting_down: AtomicBool::new(false),
            cmd_tx,
            event_tx,
            child: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        });

        let ws_task = soloist::spawn_ws_loop(&format!("ws://{addr}"), Arc::clone(&rt), cmd_rx)
            .await
            .unwrap();

        // Spawn a short-lived child that exits with code 10 shortly after the WS socket closes.
        #[cfg(unix)]
        let child = Command::new("sh")
            .args(["-c", "sleep 0.05; exit 10"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        #[cfg(windows)]
        let child = Command::new("cmd")
            .args(["/C", "ping -n 2 127.0.0.1 >NUL & exit /B 10"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();

        *rt.child.lock().await = Some(child);
        close_ws.notify_one();

        let event = tokio::time::timeout(Duration::from_secs(3), events.recv())
            .await
            .expect("timed out waiting for disconnect or expiry event")
            .expect("event channel closed unexpectedly");

        let _ = ws_task.await;
        if let Some(mut c) = rt.child.lock().await.take() {
            let _ = c.wait().await;
        }
        server.abort();

        assert_eq!(
            event,
            BackendEvent::Expired,
            "expected BackendEvent::Expired when Soloist exits with code 10 shortly after WS close"
        );
    }

    #[test]
    fn parse_ws_event_handles_or_preserves_episode_uris() {
        let episode_item = json!({
            "uri": "spotify:episode:ep_syn1",
            "entity_type": "episode",
            "decorations": {
                "identity": { "name": "Synthetic Episode" },
                "playback": { "duration_ms": 1800000 }
            },
            "show": {
                "name": "Synthetic Podcast",
                "publisher": "Synthetic Studio",
                "images": [{ "url": "https://example.invalid/show.jpg" }]
            }
        });
        let local_item = json!({
            "uri": "spotify:local:Artist:Album:Local+Demo:145",
            "name": "Local Demo",
            "duration_ms": 145000,
            "decorations": {
                "identity": { "subtitle": "Local Performer" }
            }
        });
        let audiobook_item = json!({
            "uri": "spotify:audiobook:ab_syn1",
            "entity_type": "audiobook",
            "decorations": {
                "identity": {
                    "name": "Synthetic Chapter One",
                    "subtitle": "Synthetic Narrator"
                },
                "parent": {
                    "entity": {
                        "uri": "spotify:audiobook:ab_parent",
                        "decorations": { "identity": { "name": "Synthetic Book" } }
                    }
                },
                "playback": { "duration_ms": 2400000 }
            },
            "images": [{ "url": "https://example.invalid/book.jpg" }]
        });
        let future_item = json!({
            "uri": "spotify:future:1",
            "entity_type": "future_entity",
            "decorations": {
                "identity": {
                    "name": "Synthetic Future Media",
                    "subtitle": "Future Host"
                },
                "playback": { "duration_ms": 320000 }
            }
        });
        let track_item = json!({
            "uri": "spotify:track:tr_syn1",
            "decorations": {
                "identity": { "name": "Synthetic Track" },
                "playback": { "duration_ms": 200000 }
            }
        });

        // Verify playback_state preserves episode, local, audiobook, and unknown future items.
        for (item_json, expected_uri, expected_type, expected_name) in [
            (
                &episode_item,
                "spotify:episode:ep_syn1",
                MediaType::Episode,
                "Synthetic Episode",
            ),
            (
                &local_item,
                "spotify:local:Artist:Album:Local+Demo:145",
                MediaType::Local,
                "Local Demo",
            ),
            (
                &audiobook_item,
                "spotify:audiobook:ab_syn1",
                MediaType::Audiobook,
                "Synthetic Chapter One",
            ),
            (
                &future_item,
                "spotify:future:1",
                MediaType::Unknown,
                "Synthetic Future Media",
            ),
        ] {
            let state_frame = json!({
                "type": "playback_state",
                "is_active": true,
                "status": "playing",
                "volume": 50,
                "item": item_json,
            });
            let Some(BackendEvent::PlaybackState(snap)) = soloist::parse_ws_event(&state_frame)
            else {
                panic!("expected BackendEvent::PlaybackState");
            };
            let parsed = snap
                .item
                .expect("playback_state must preserve non-track Spotify media URIs");
            assert_eq!(parsed.uri.as_str(), expected_uri);
            assert_eq!(parsed.media_type, expected_type);
            assert_eq!(parsed.name, expected_name);

            let track_frame = json!({
                "type": "track_changed",
                "item": item_json,
            });
            let Some(BackendEvent::TrackChanged(changed)) = soloist::parse_ws_event(&track_frame)
            else {
                panic!("expected BackendEvent::TrackChanged");
            };
            let changed = changed.expect("track_changed must preserve non-track Spotify URIs");
            assert_eq!(changed.uri.as_str(), expected_uri);
            assert_eq!(changed.media_type, expected_type);
            assert_eq!(changed.name, expected_name);
        }

        // Verify episode, local, and audiobook fallback metadata extraction.
        let Some(BackendEvent::TrackChanged(Some(ep))) = soloist::parse_ws_event(&json!({
            "type": "track_changed",
            "item": episode_item,
        })) else {
            panic!("expected episode TrackChanged");
        };
        assert_eq!(ep.media_type, MediaType::Episode);
        assert_eq!(ep.artists.len(), 1);
        assert_eq!(ep.artists[0].name, "Synthetic Studio");
        assert_eq!(ep.album.name, "Synthetic Podcast");
        assert_eq!(
            ep.cover_url.as_deref(),
            Some("https://example.invalid/show.jpg")
        );
        assert_eq!(ep.duration_ms, 1_800_000);

        let Some(BackendEvent::TrackChanged(Some(local))) = soloist::parse_ws_event(&json!({
            "type": "track_changed",
            "item": local_item,
        })) else {
            panic!("expected local TrackChanged");
        };
        assert_eq!(local.media_type, MediaType::Local);
        assert_eq!(local.artists[0].name, "Local Performer");
        assert_eq!(local.duration_ms, 145_000);

        let Some(BackendEvent::TrackChanged(Some(book))) = soloist::parse_ws_event(&json!({
            "type": "track_changed",
            "item": audiobook_item,
        })) else {
            panic!("expected audiobook TrackChanged");
        };
        assert_eq!(book.media_type, MediaType::Audiobook);
        assert_eq!(book.artists[0].name, "Synthetic Narrator");
        assert_eq!(book.album.name, "Synthetic Book");
        assert_eq!(
            book.cover_url.as_deref(),
            Some("https://example.invalid/book.jpg")
        );

        // Verify mixed media types inside queue_changed are preserved in order.
        let queue_frame = json!({
            "type": "queue_changed",
            "previous": [],
            "upcoming": [
                { "uid": "q1", "source": "queue", "item": track_item },
                { "uid": "q2", "source": "context", "item": episode_item },
                { "uid": "q3", "source": "context", "item": local_item },
                { "uid": "q4", "source": "context", "item": audiobook_item },
                { "uid": "q5", "source": "context", "item": future_item }
            ]
        });
        let Some(BackendEvent::QueueChanged(queue)) = soloist::parse_ws_event(&queue_frame) else {
            panic!("expected BackendEvent::QueueChanged");
        };
        let types: Vec<MediaType> = queue.upcoming.iter().map(|e| e.track.media_type).collect();
        assert_eq!(
            types,
            vec![
                MediaType::Track,
                MediaType::Episode,
                MediaType::Local,
                MediaType::Audiobook,
                MediaType::Unknown,
            ]
        );

        // Empty and non-spotify URIs must return None.
        for ignored_uri in ["", "https://example.invalid/not-spotify"] {
            let Some(BackendEvent::TrackChanged(none_item)) = soloist::parse_ws_event(&json!({
                "type": "track_changed",
                "item": { "uri": ignored_uri }
            })) else {
                panic!("expected BackendEvent::TrackChanged");
            };
            assert!(
                none_item.is_none(),
                "expected None for non-spotify/empty URI {ignored_uri:?}"
            );
        }
    }

    #[test]
    fn parse_ws_event_parses_soloist_error_frames_as_command_failed() {
        let ev = soloist::parse_ws_event(&json!({
            "type": "error",
            "message": "command requires authentication"
        }));
        assert!(matches!(
            ev,
            Some(BackendEvent::CommandFailed { command, message })
                if command == "unknown" && message == "command requires authentication"
        ));
    }

    #[tokio::test]
    async fn drain_stdio_tracks_registration_transitions_and_paired_api_key_downgrade() {
        use std::collections::VecDeque;
        use std::sync::RwLock;
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::io::AsyncWriteExt;
        use tokio::sync::{Notify, broadcast, mpsc};

        let paired_dir = std::env::temp_dir().join(format!(
            "smoothie-soloist-paired-stdio-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&paired_dir);
        std::fs::create_dir_all(paired_dir.join("settings").join("Users").join("syn_user"))
            .unwrap();

        let (event_tx, mut events) = broadcast::channel(16);
        let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
        let rt = Arc::new(soloist::SoloistRuntime {
            data_dir: Some(paired_dir.clone()),
            device_id: RwLock::new(Some(DeviceId::from("syn-dev-paired"))),
            expires_in_days: RwLock::new(Some(60)),
            connected: AtomicBool::new(true),
            registered: AtomicBool::new(false),
            logged_in: AtomicBool::new(true),
            shutting_down: AtomicBool::new(false),
            cmd_tx,
            event_tx,
            child: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        });

        let (mut writer, reader) = tokio::io::duplex(2048);
        writer
            .write_all(
                b"ConnectConnectivityListener: received new_connection_id syn-conn - starting\n\
                  websocket: disconnecting\n\
                  hm://connect-state/v1/cluster\n\
                  SpeakerAuth: Login state changed: LOGGING_IN -> LOGGED_OUT\n\
                  login failed: make sure the API key is valid\n",
            )
            .await
            .unwrap();
        drop(writer);

        soloist::drain_stdio(
            reader,
            Arc::clone(&rt),
            Arc::new(Notify::new()),
            Arc::new(std::sync::Mutex::new(VecDeque::new())),
        )
        .await;

        let mut observed = Vec::new();
        while let Ok(ev) = events.try_recv() {
            observed.push(ev);
        }

        assert_eq!(
            observed,
            vec![
                BackendEvent::RegistrationChanged { registered: true },
                BackendEvent::RegistrationChanged { registered: false },
                BackendEvent::RegistrationChanged { registered: true },
                BackendEvent::RegistrationChanged { registered: false },
            ],
            "paired Soloist must emit registration flips and downgrade offline API-key warnings without CommandFailed"
        );
        assert!(!rt.registered.load(Ordering::Acquire));
        assert!(!rt.logged_in.load(Ordering::Acquire));
        let _ = std::fs::remove_dir_all(&paired_dir);

        // Unpaired Soloist must still surface `make sure the API key is valid` as CommandFailed.
        let (unpaired_tx, mut unpaired_events) = broadcast::channel(8);
        let (unpaired_cmd_tx, _unpaired_cmd_rx) = mpsc::unbounded_channel();
        let unpaired_rt = Arc::new(soloist::SoloistRuntime {
            data_dir: None,
            device_id: RwLock::new(Some(DeviceId::from("syn-dev-unpaired"))),
            expires_in_days: RwLock::new(Some(60)),
            connected: AtomicBool::new(true),
            registered: AtomicBool::new(false),
            logged_in: AtomicBool::new(false),
            shutting_down: AtomicBool::new(false),
            cmd_tx: unpaired_cmd_tx,
            event_tx: unpaired_tx,
            child: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        });
        let (mut w2, r2) = tokio::io::duplex(512);
        w2.write_all(b"login failed: make sure the API key is valid\n")
            .await
            .unwrap();
        drop(w2);
        soloist::drain_stdio(
            r2,
            Arc::clone(&unpaired_rt),
            Arc::new(Notify::new()),
            Arc::new(std::sync::Mutex::new(VecDeque::new())),
        )
        .await;
        let ev = unpaired_events
            .try_recv()
            .expect("unpaired API key rejection must emit CommandFailed");
        assert!(matches!(
            ev,
            BackendEvent::CommandFailed { command, .. } if command == "auth"
        ));
    }
}
