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
    SOLOIST_EXPIRED_EXIT_CODE, SoloistBackend, SoloistConfig, pair_soloist, resolve_soloist_bin,
};

/// Errors produced when starting, controlling, or communicating with a playback backend.
#[derive(Debug, Error)]
pub enum PlaybackError {
    #[error("soloist binary not found: {0}")]
    BinaryNotFound(String),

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
}
