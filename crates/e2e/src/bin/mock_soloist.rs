//! Standalone mock Soloist binary speaking Soloist 2.0.0.5's CLI, stderr, and local WS contract.
//!
//! Configured via environment variables so black-box E2E tests can deterministically exercise
//! ANSI-escaped stderr `device_id`s, delayed cluster registration, exit code 10 expiry, early
//! startup crashes, standard vs `spotify:webapi:` `activate` handling, and external queue drains.

use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

struct Args {
    device_name: String,
    data_dir: PathBuf,
}

impl Args {
    fn parse() -> Self {
        let mut device_name = "Smoothie".to_owned();
        let mut data_dir = env::temp_dir();
        let mut args = env::args().skip(1);
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--device-name" => {
                    if let Some(v) = args.next() {
                        device_name = v;
                    }
                }
                "--data-dir" => {
                    if let Some(v) = args.next() {
                        data_dir = PathBuf::from(v);
                    }
                }
                _ => {}
            }
        }
        Self {
            device_name,
            data_dir,
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let mode = env::var("MOCK_SOLOIST_MODE").unwrap_or_else(|_| "normal".to_owned());

    match mode.as_str() {
        "expire" => {
            eprintln!("soloist build has expired");
            return ExitCode::from(10);
        }
        "crash" => {
            eprintln!("fatal: mock soloist startup failure");
            return ExitCode::from(1);
        }
        "invalid_key" => {
            eprintln!("login failed: make sure the API key is valid");
            return ExitCode::from(1);
        }
        _ => {}
    }

    let start_gate = env::var("MOCK_SOLOIST_START_GATE").ok().map(PathBuf::from);
    if let Some(gate) = &start_gate {
        wait_for_gate(gate).await;
    }

    let delay_ms: u64 = env::var("MOCK_SOLOIST_DELAY_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }

    let device_id =
        env::var("MOCK_SOLOIST_DEVICE_ID").unwrap_or_else(|_| "mock-soloist-dev-1".to_owned());
    let ansi = env::var("MOCK_SOLOIST_ANSI").ok().as_deref() == Some("1");

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock soloist ws");
    let port = listener.local_addr().expect("ws addr").port();

    let _ = fs::create_dir_all(&args.data_dir);
    let _ = fs::write(args.data_dir.join("ws.port"), port.to_string());

    eprintln!("client expires in 74 days");
    if ansi {
        eprintln!(
            "ready, device_name={} \x1b[32mdevice_id={device_id}\x1b[0m",
            args.device_name
        );
    } else {
        eprintln!(
            "ready, device_name={} device_id={device_id}",
            args.device_name
        );
    }
    eprintln!("websocket server listening on 127.0.0.1:{port}");
    let unpaired = env::var("MOCK_SOLOIST_UNPAIRED").ok().as_deref() == Some("1");
    let login_gate = env::var("MOCK_SOLOIST_LOGIN_GATE").ok().map(PathBuf::from);
    let mut logged_in = !unpaired && login_gate.is_none();
    if logged_in {
        eprintln!("hm://connect-state/v1/cluster registered");
    }

    let initial_active = env::var("MOCK_SOLOIST_INITIAL_ACTIVE").ok().as_deref() == Some("1");
    let initial_status =
        env::var("MOCK_SOLOIST_INITIAL_STATUS").unwrap_or_else(|_| "playing".to_owned());
    let initial_context = env::var("MOCK_SOLOIST_INITIAL_CONTEXT")
        .unwrap_or_else(|_| "spotify:playlist:pl_alpha".to_owned());
    let mut external_queue: Vec<String> = env::var("MOCK_SOLOIST_EXTERNAL_QUEUE")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();

    let mut is_active = initial_active;
    let mut status = initial_status;
    let mut context_uri = initial_context;
    let mut volume: u64 = 75;
    let mut shuffle = false;
    let mut repeat = "off".to_owned();
    let mut position_ms: u64 = 12_000;

    while let Ok((stream, _)) = listener.accept().await {
        let Ok(mut ws) = accept_async(stream).await else {
            continue;
        };

        let mut login_pending = !unpaired && login_gate.is_some() && !logged_in;
        let login_gate_ref = login_gate.clone();

        loop {
            let msg = tokio::select! {
                _ = async {
                    if let Some(gate) = &login_gate_ref {
                        wait_for_gate(gate).await;
                    }
                }, if login_pending => {
                    login_pending = false;
                    logged_in = true;
                    eprintln!("ConnectConnectivityListener: received new_connection_id synthetic-conn - starting");
                    let _ = send_json(
                        &mut ws,
                        json!({
                            "type": "auth_state",
                            "logged_in": true,
                            "is_active": is_active
                        }),
                    )
                    .await;
                    continue;
                }
                next = ws.next() => match next {
                    Some(Ok(msg)) => msg,
                    _ => break,
                }
            };
            let Message::Text(text) = msg else {
                continue;
            };
            let Ok(val) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            let cmd = val.get("command").and_then(Value::as_str).unwrap_or("");
            match cmd {
                "get_auth_state" => {
                    let _ = send_json(
                        &mut ws,
                        json!({
                            "type": "auth_state",
                            "logged_in": logged_in,
                            "is_active": is_active
                        }),
                    )
                    .await;
                }
                "get_state" => {
                    let reported_status = if logged_in { status.as_str() } else { "idle" };
                    let _ = send_json(
                        &mut ws,
                        playback_state_json(
                            reported_status,
                            is_active,
                            &context_uri,
                            position_ms,
                            volume,
                            shuffle,
                            &repeat,
                        ),
                    )
                    .await;
                }
                "get_queue" => {
                    let mut items: Vec<Value> = external_queue
                        .iter()
                        .enumerate()
                        .map(|(i, uri)| {
                            json!({
                                "uid": format!("ext_{i}"),
                                "uri": uri,
                                "name": format!("External Track {i}"),
                                "duration_ms": 180_000,
                                "source": "queue"
                            })
                        })
                        .collect();
                    items.push(json!({
                        "uid": "ctx_0",
                        "uri": "spotify:track:trk_002",
                        "name": "Synthetic Track trk_002",
                        "duration_ms": 180_000,
                        "source": "context"
                    }));
                    let _ = send_json(
                        &mut ws,
                        json!({
                            "type": "queue_changed",
                            "items": items
                        }),
                    )
                    .await;
                }
                "activate" => {
                    // Reproduce real Soloist 2.0.0.5 rejection of synthetic `spotify:webapi:` URIs.
                    if context_uri.starts_with("spotify:webapi:") {
                        let _ = send_json(
                            &mut ws,
                            json!({
                                "type": "command_result",
                                "command": "activate",
                                "error": "LoadLastTransferBlob failed with result 2"
                            }),
                        )
                        .await;
                    } else {
                        is_active = true;
                        status = "playing".to_owned();
                        let _ = send_json(
                            &mut ws,
                            json!({ "type": "device_changed", "is_active": true }),
                        )
                        .await;
                        let _ = send_json(
                            &mut ws,
                            playback_state_json(
                                &status,
                                is_active,
                                &context_uri,
                                position_ms,
                                volume,
                                shuffle,
                                &repeat,
                            ),
                        )
                        .await;
                    }
                }
                "pause" => {
                    status = "paused".to_owned();
                    let _ = send_json(
                        &mut ws,
                        json!({ "type": "playback_changed", "status": "paused" }),
                    )
                    .await;
                }
                "resume" => {
                    status = "playing".to_owned();
                    let _ = send_json(
                        &mut ws,
                        json!({ "type": "playback_changed", "status": "playing" }),
                    )
                    .await;
                }
                "skip_next" => {
                    if !external_queue.is_empty() {
                        external_queue.remove(0);
                    }
                    // Real Soloist auto-resumes on skip_next even from paused.
                    status = "playing".to_owned();
                    let _ = send_json(
                        &mut ws,
                        json!({ "type": "playback_changed", "status": "playing" }),
                    )
                    .await;
                }
                "seek" => {
                    position_ms = val.get("position_ms").and_then(Value::as_u64).unwrap_or(0);
                    let _ = send_json(
                        &mut ws,
                        json!({
                            "type": "position_sync",
                            "position": {
                                "position_ms": position_ms,
                                "timestamp_ms": now_epoch_ms(),
                                "speed": if status == "playing" { 1.0 } else { 0.0 }
                            }
                        }),
                    )
                    .await;
                }
                "set_volume" => {
                    volume = val.get("volume").and_then(Value::as_u64).unwrap_or(volume);
                    let _ = send_json(
                        &mut ws,
                        json!({ "type": "volume_changed", "volume": volume }),
                    )
                    .await;
                }
                "set_shuffle" => {
                    shuffle = val
                        .get("enabled")
                        .and_then(Value::as_bool)
                        .unwrap_or(shuffle);
                    let _ = send_json(
                        &mut ws,
                        json!({
                            "type": "options_changed",
                            "options": { "shuffle": shuffle, "repeat": repeat }
                        }),
                    )
                    .await;
                }
                "set_repeat_context" => {
                    let enabled = val.get("enabled").and_then(Value::as_bool).unwrap_or(false);
                    repeat = if enabled { "context" } else { "off" }.to_owned();
                    let _ = send_json(
                        &mut ws,
                        json!({
                            "type": "options_changed",
                            "options": { "shuffle": shuffle, "repeat": repeat }
                        }),
                    )
                    .await;
                }
                "set_repeat_track" => {
                    let enabled = val.get("enabled").and_then(Value::as_bool).unwrap_or(false);
                    repeat = if enabled { "track" } else { "off" }.to_owned();
                    let _ = send_json(
                        &mut ws,
                        json!({
                            "type": "options_changed",
                            "options": { "shuffle": shuffle, "repeat": repeat }
                        }),
                    )
                    .await;
                }
                _ => {
                    let _ = &mut context_uri;
                }
            }
        }
    }

    ExitCode::SUCCESS
}

fn now_epoch_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn playback_state_json(
    status: &str,
    is_active: bool,
    context_uri: &str,
    position_ms: u64,
    volume: u64,
    shuffle: bool,
    repeat: &str,
) -> Value {
    // Match real Soloist idle frames (`context`/`item`/`position` are null) so `SyncEngine`
    // enters `SyncState::Detached` rather than `SyncState::RemoteActive`.
    let (context, item, position) = if status == "idle" {
        (Value::Null, Value::Null, Value::Null)
    } else {
        (
            json!({ "uri": context_uri }),
            json!({
                "uri": "spotify:track:trk_001",
                "name": "Synthetic Track trk_001",
                "duration_ms": 180_000,
                "artists": [{ "id": "art_001", "name": "Synthetic Artist" }],
                "album": { "id": "alb_001", "name": "Synthetic Album" }
            }),
            json!({
                "position_ms": position_ms,
                "timestamp_ms": now_epoch_ms(),
                "speed": if status == "playing" { 1.0 } else { 0.0 }
            }),
        )
    };
    json!({
        "type": "playback_state",
        "status": status,
        "is_active": is_active,
        "context": context,
        "item": item,
        "position": position,
        "volume": volume,
        "options": {
            "shuffle": shuffle,
            "repeat": repeat
        }
    })
}

const GATE_POLL_INTERVAL: Duration = Duration::from_millis(10);

async fn wait_for_gate(path: &std::path::Path) {
    while !path.exists() {
        tokio::time::sleep(GATE_POLL_INTERVAL).await;
    }
}

async fn send_json(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    payload: Value,
) -> Result<(), tokio_tungstenite::tungstenite::Error> {
    ws.send(Message::Text(payload.to_string().into())).await
}
