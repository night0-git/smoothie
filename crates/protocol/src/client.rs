//! Local IPC client and lockfile-coordinated on-demand `smoothied` spawner.

use std::collections::{HashMap, VecDeque};
use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use thiserror::Error;
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::{
    ClientFrame, CodecError, Command, DaemonSnapshot, Endpoint, Event, IpcError, IpcStream,
    PROTOCOL_VERSION, ResponseData, ServerFrame, default_lockfile, read_frame, write_frame,
};

/// Environment variable overriding the `smoothied` executable path for on-demand spawning.
pub const DAEMON_BIN_ENV: &str = "SMOOTHIE_DAEMON_BIN";

const DEFAULT_SPAWN_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_RETRY_INITIAL: Duration = Duration::from_millis(20);
const CONNECT_RETRY_MAX: Duration = Duration::from_millis(100);

/// Errors returned by `DaemonClient` connection, spawning, framing, or daemon RPC execution.
#[derive(Debug, Error)]
pub enum ClientError {
    #[error("IPC transport error: {0}")]
    Io(#[from] io::Error),

    #[error("IPC wire codec error: {0}")]
    Codec(#[from] CodecError),

    #[error("daemon returned error: {0}")]
    Daemon(#[from] IpcError),

    #[error("unexpected protocol frame: {0}")]
    Protocol(String),

    #[error("failed to spawn smoothied: {0}")]
    SpawnFailed(String),

    #[error("timed out waiting for smoothied to accept connections at {endpoint}")]
    SpawnTimeout { endpoint: String },
}

/// Configuration for connecting to or auto-spawning `smoothied`.
#[derive(Debug, Clone)]
pub struct ConnectOptions {
    pub endpoint: Endpoint,
    pub auto_spawn: bool,
    pub daemon_bin: Option<PathBuf>,
    pub lockfile: PathBuf,
    pub connect_timeout: Duration,
    pub client_name: String,
    pub custom_endpoint: bool,
}

impl ConnectOptions {
    /// Creates default connection options targeting `endpoint` for the named client.
    pub fn new(
        endpoint: Endpoint,
        custom_endpoint: bool,
        auto_spawn: bool,
        client_name: impl Into<String>,
    ) -> Self {
        Self {
            endpoint,
            auto_spawn,
            daemon_bin: None,
            lockfile: default_lockfile(),
            connect_timeout: DEFAULT_SPAWN_TIMEOUT,
            client_name: client_name.into(),
            custom_endpoint,
        }
    }
}

type PendingReplies =
    Arc<Mutex<HashMap<u64, oneshot::Sender<Result<(u64, ResponseData), ClientError>>>>>;

struct OutgoingRequest {
    id: u64,
    cmd: Command,
    reply: oneshot::Sender<Result<(u64, ResponseData), ClientError>>,
}

/// Cloneable full-duplex request handle returned by `DaemonClient::split`.
///
/// Safe to share across concurrent UI and background tasks without blocking or cancelling the
/// incoming broadcast event stream.
#[derive(Clone)]
pub struct DaemonHandle {
    write_tx: mpsc::UnboundedSender<OutgoingRequest>,
    next_id: Arc<AtomicU64>,
    daemon_pid: u32,
    welcome_seq: u64,
    initial_snapshot: Arc<DaemonSnapshot>,
}

impl DaemonHandle {
    /// Returns the PID reported by the daemon in `Welcome`.
    pub fn daemon_pid(&self) -> u32 {
        self.daemon_pid
    }

    /// Returns the event sequence watermark received in `Welcome`.
    pub fn welcome_seq(&self) -> u64 {
        self.welcome_seq
    }

    /// Returns the initial snapshot captured at connection attach time.
    pub fn initial_snapshot(&self) -> &DaemonSnapshot {
        &self.initial_snapshot
    }

    /// Sends one typed `Command` and awaits its matching `Response` without blocking concurrent
    /// requests or incoming broadcast events.
    pub async fn request(&self, cmd: Command) -> Result<(u64, ResponseData), ClientError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.write_tx
            .send(OutgoingRequest { id, cmd, reply: tx })
            .map_err(|_| ClientError::Protocol("daemon writer task stopped".to_owned()))?;
        rx.await.map_err(|_| {
            ClientError::Protocol("daemon closed connection before replying".to_owned())
        })?
    }
}

/// Incoming broadcast event stream returned by `DaemonClient::split`.
pub struct EventStream {
    rx: mpsc::UnboundedReceiver<(u64, Event)>,
}

impl EventStream {
    /// Returns the next broadcast `(seq, Event)` frame, or `None` when the daemon disconnects.
    pub async fn next(&mut self) -> Option<(u64, Event)> {
        self.rx.recv().await
    }
}

/// Stateful client connection attached to `smoothied` over local IPC.
pub struct DaemonClient {
    stream: IpcStream,
    next_id: u64,
    daemon_pid: u32,
    welcome_seq: u64,
    initial_snapshot: DaemonSnapshot,
    buffered_events: VecDeque<(u64, Event)>,
}

impl DaemonClient {
    /// Connects to a running `smoothied`, or spawns one under an exclusive lockfile when
    /// `opts.auto_spawn` is enabled.
    pub async fn connect_or_spawn(opts: &ConnectOptions) -> Result<Self, ClientError> {
        let stream = match IpcStream::connect(&opts.endpoint).await {
            Ok(s) => s,
            Err(err) if opts.auto_spawn => spawn_and_connect(opts, err).await?,
            Err(err) => return Err(ClientError::Io(err)),
        };
        Self::handshake(stream, &opts.client_name).await
    }

    /// Performs the `Hello` / `Welcome` protocol handshake on an established `IpcStream`.
    pub async fn handshake(mut stream: IpcStream, client_name: &str) -> Result<Self, ClientError> {
        write_frame(
            &mut stream,
            &ClientFrame::Hello {
                protocol_version: PROTOCOL_VERSION,
                client_name: client_name.to_owned(),
            },
        )
        .await?;

        let Some(first) = read_frame::<_, ServerFrame>(&mut stream).await? else {
            return Err(ClientError::Protocol(
                "daemon closed connection before sending Welcome".to_owned(),
            ));
        };

        match first {
            ServerFrame::Welcome {
                protocol_version,
                daemon_pid,
                seq,
                snapshot,
            } => {
                if protocol_version != PROTOCOL_VERSION {
                    return Err(ClientError::Daemon(IpcError::ProtocolVersionMismatch {
                        client: PROTOCOL_VERSION,
                        daemon: protocol_version,
                    }));
                }
                Ok(Self {
                    stream,
                    next_id: 1,
                    daemon_pid,
                    welcome_seq: seq,
                    initial_snapshot: *snapshot,
                    buffered_events: VecDeque::new(),
                })
            }
            ServerFrame::Response {
                result: Err(err), ..
            } => Err(ClientError::Daemon(err)),
            other => Err(ClientError::Protocol(format!(
                "expected Welcome frame, got {other:?}"
            ))),
        }
    }

    /// Returns the PID reported by the daemon in `Welcome`.
    pub fn daemon_pid(&self) -> u32 {
        self.daemon_pid
    }

    /// Returns the event sequence watermark received in `Welcome`.
    pub fn welcome_seq(&self) -> u64 {
        self.welcome_seq
    }

    /// Returns the initial snapshot captured at connection attach time.
    pub fn initial_snapshot(&self) -> &DaemonSnapshot {
        &self.initial_snapshot
    }

    /// Splits this connection into a cloneable `DaemonHandle` for concurrent RPCs and an
    /// `EventStream` for cancel-safe broadcast consumption.
    pub fn split(self) -> (DaemonHandle, EventStream) {
        let (mut reader, mut writer) = tokio::io::split(self.stream);
        let pending: PendingReplies = Arc::new(Mutex::new(HashMap::new()));
        let (write_tx, mut write_rx) = mpsc::unbounded_channel::<OutgoingRequest>();
        let (event_tx, event_rx) = mpsc::unbounded_channel::<(u64, Event)>();

        for ev in self.buffered_events {
            let _ = event_tx.send(ev);
        }

        let writer_pending = Arc::clone(&pending);
        tokio::spawn(async move {
            while let Some(req) = write_rx.recv().await {
                {
                    writer_pending.lock().await.insert(req.id, req.reply);
                }
                let frame = ClientFrame::Request {
                    id: req.id,
                    cmd: req.cmd,
                };
                if let Err(err) = write_frame(&mut writer, &frame).await {
                    if let Some(tx) = writer_pending.lock().await.remove(&req.id) {
                        let _ = tx.send(Err(ClientError::Codec(err)));
                    }
                    break;
                }
            }
        });

        let reader_pending = Arc::clone(&pending);
        tokio::spawn(async move {
            loop {
                match read_frame::<_, ServerFrame>(&mut reader).await {
                    Ok(Some(ServerFrame::Response { id, seq, result })) => {
                        if let Some(tx) = reader_pending.lock().await.remove(&id) {
                            let mapped =
                                result.map(|data| (seq, data)).map_err(ClientError::Daemon);
                            let _ = tx.send(mapped);
                        }
                    }
                    Ok(Some(ServerFrame::Event { seq, event })) => {
                        let _ = event_tx.send((seq, event));
                    }
                    Ok(Some(ServerFrame::Welcome { .. })) => {}
                    Ok(None) | Err(_) => {
                        let mut map = reader_pending.lock().await;
                        for (_, tx) in map.drain() {
                            let _ = tx.send(Err(ClientError::Protocol(
                                "daemon closed connection while awaiting command reply".to_owned(),
                            )));
                        }
                        break;
                    }
                }
            }
        });

        let handle = DaemonHandle {
            write_tx,
            next_id: Arc::new(AtomicU64::new(self.next_id.max(1))),
            daemon_pid: self.daemon_pid,
            welcome_seq: self.welcome_seq,
            initial_snapshot: Arc::new(self.initial_snapshot),
        };
        (handle, EventStream { rx: event_rx })
    }

    /// Sends one typed `Command` and awaits its matching `Response`, buffering any
    /// interleaved broadcast `Event` frames for later consumption.
    pub async fn request(&mut self, cmd: Command) -> Result<(u64, ResponseData), ClientError> {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);

        write_frame(&mut self.stream, &ClientFrame::Request { id, cmd }).await?;

        loop {
            let Some(frame) = read_frame::<_, ServerFrame>(&mut self.stream).await? else {
                return Err(ClientError::Protocol(
                    "daemon closed connection while awaiting command reply".to_owned(),
                ));
            };
            match frame {
                ServerFrame::Response {
                    id: resp_id,
                    seq,
                    result,
                } if resp_id == id => {
                    let data = result?;
                    return Ok((seq, data));
                }
                ServerFrame::Response { id: other_id, .. } => {
                    return Err(ClientError::Protocol(format!(
                        "mismatched response id: expected {id}, got {other_id}"
                    )));
                }
                ServerFrame::Event { seq, event } => {
                    self.buffered_events.push_back((seq, event));
                }
                ServerFrame::Welcome { .. } => {
                    return Err(ClientError::Protocol(
                        "received unexpected duplicate Welcome frame".to_owned(),
                    ));
                }
            }
        }
    }

    /// Returns the next broadcast `(seq, Event)` frame, or `Ok(None)` when the daemon disconnects.
    pub async fn next_event(&mut self) -> Result<Option<(u64, Event)>, ClientError> {
        if let Some(ev) = self.buffered_events.pop_front() {
            return Ok(Some(ev));
        }

        loop {
            let Some(frame) = read_frame::<_, ServerFrame>(&mut self.stream).await? else {
                return Ok(None);
            };
            match frame {
                ServerFrame::Event { seq, event } => return Ok(Some((seq, event))),
                ServerFrame::Response {
                    result: Err(err), ..
                } => return Err(ClientError::Daemon(err)),
                ServerFrame::Response { .. } | ServerFrame::Welcome { .. } => {}
            }
        }
    }
}

async fn spawn_and_connect(
    opts: &ConnectOptions,
    initial_err: io::Error,
) -> Result<IpcStream, ClientError> {
    if !is_not_running_error(&initial_err) {
        return Err(ClientError::Io(initial_err));
    }

    let lockfile = opts.lockfile.clone();
    let _lock_guard = tokio::task::spawn_blocking(move || acquire_spawn_lock(&lockfile))
        .await
        .map_err(|e| ClientError::SpawnFailed(format!("lock task panicked: {e}")))??;

    // Another client may have started smoothied while we waited on the spawn lockfile.
    if let Ok(stream) = IpcStream::connect(&opts.endpoint).await {
        return Ok(stream);
    }

    let daemon_bin = resolve_daemon_bin(opts.daemon_bin.as_deref());
    let mut cmd = ProcessCommand::new(&daemon_bin);
    if opts.custom_endpoint {
        match &opts.endpoint {
            Endpoint::UnixSocket(path) => {
                cmd.arg("--socket").arg(path);
            }
            Endpoint::NamedPipe(name) => {
                cmd.arg("--pipe").arg(name);
            }
        }
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    let mut child = cmd.spawn().map_err(|e| {
        ClientError::SpawnFailed(format!("could not launch {}: {e}", daemon_bin.display()))
    })?;

    let deadline = Instant::now() + opts.connect_timeout;
    let mut delay = CONNECT_RETRY_INITIAL;
    loop {
        match IpcStream::connect(&opts.endpoint).await {
            Ok(stream) => return Ok(stream),
            Err(err) if Instant::now() < deadline && is_not_running_error(&err) => {
                if let Ok(Some(status)) = child.try_wait() {
                    return Err(ClientError::SpawnFailed(format!(
                        "{} exited before accepting connections: {status}",
                        daemon_bin.display()
                    )));
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(CONNECT_RETRY_MAX);
            }
            Err(_) if Instant::now() >= deadline => {
                if let Ok(Some(status)) = child.try_wait() {
                    return Err(ClientError::SpawnFailed(format!(
                        "{} exited before accepting connections: {status}",
                        daemon_bin.display()
                    )));
                }
                return Err(ClientError::SpawnTimeout {
                    endpoint: format!("{:?}", opts.endpoint),
                });
            }
            Err(err) => return Err(ClientError::Io(err)),
        }
    }
}

fn acquire_spawn_lock(path: &Path) -> Result<fs::File, ClientError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)?;
    file.lock()?;
    Ok(file)
}

/// Resolves the `smoothied` executable path from explicit override, `SMOOTHIE_DAEMON_BIN`,
/// sibling binary next to the current executable, or `PATH`.
pub fn resolve_daemon_bin(explicit: Option<&Path>) -> PathBuf {
    let env_bin = std::env::var_os(DAEMON_BIN_ENV).map(PathBuf::from);
    let current_exe = std::env::current_exe().ok();
    resolve_daemon_bin_from(explicit, env_bin.as_deref(), current_exe.as_deref())
}

fn resolve_daemon_bin_from(
    explicit: Option<&Path>,
    env_bin: Option<&Path>,
    current_exe: Option<&Path>,
) -> PathBuf {
    if let Some(path) = explicit {
        return path.to_path_buf();
    }

    // Allows opt-in frontends built in separate target directories to locate a freshly built daemon.
    if let Some(path) = env_bin.filter(|p| !p.as_os_str().is_empty()) {
        return path.to_path_buf();
    }

    let bin_name = daemon_bin_name();
    if let Some(dir) = current_exe.and_then(Path::parent) {
        let sibling = dir.join(bin_name);
        if sibling.is_file() {
            return sibling;
        }
    }

    PathBuf::from(bin_name)
}

const fn daemon_bin_name() -> &'static str {
    if cfg!(windows) {
        "smoothied.exe"
    } else {
        "smoothied"
    }
}

fn is_not_running_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_daemon_bin_prefers_explicit_then_env_then_fallback() {
        let explicit = Path::new("/custom/bin/smoothied");
        let env_path = Path::new("/dev/target/debug/smoothied");

        assert_eq!(
            resolve_daemon_bin_from(Some(explicit), Some(env_path), None),
            explicit
        );
        assert_eq!(
            resolve_daemon_bin_from(None, Some(env_path), None),
            env_path
        );
        assert_eq!(
            resolve_daemon_bin_from(None, Some(Path::new("")), None),
            PathBuf::from(daemon_bin_name())
        );
        assert_eq!(
            resolve_daemon_bin_from(None, None, None),
            PathBuf::from(daemon_bin_name())
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn daemon_client_buffers_interleaved_events_and_surfaces_daemon_errors() {
        use std::sync::atomic::{AtomicU64, Ordering};

        use crate::{
            HealthTelemetry, IpcListener, LibrarySyncPhase, LibrarySyncState, NoticeCode,
            NoticeLevel, PlaybackState, PlaybackStatus, QueueSummary, RepeatMode, SyncState,
        };

        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "smoothie-protocol-client-test-{}-{n}",
            std::process::id()
        ));
        let endpoint = Endpoint::UnixSocket(dir.join("smoothied.sock"));
        let mut listener = IpcListener::bind(&endpoint).unwrap();

        let empty_snapshot = DaemonSnapshot {
            sync_state: SyncState::Detached,
            playback: PlaybackState {
                status: PlaybackStatus::Idle,
                is_local_active: false,
                active_device: None,
                context_uri: None,
                item: None,
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            },
            queue: QueueSummary {
                revision: 0,
                current: None,
                external_len: 0,
                manual_len: 0,
                context_len: 0,
                manual_cursor: None,
                loop_manual_only: false,
                dirty: false,
                can_undo: false,
                can_redo: false,
            },
            playlist_count: 0,
            track_count: 0,
            library_sync: LibrarySyncState {
                phase: LibrarySyncPhase::Idle,
                synced_playlists: 0,
                total_playlists: 0,
                last_completed_ms: None,
            },
            health: HealthTelemetry {
                soloist_connected: false,
                soloist_registered: false,
                soloist_device_id: None,
                soloist_expires_in_days: None,
                oauth_authenticated: false,
                http_requests_total: 0,
                http_bytes_rx: 0,
                http_429_count: 0,
                background_in_flight: 0,
            },
            user_profile: None,
        };

        let server = tokio::spawn(async move {
            let mut conn = listener.accept().await.unwrap();
            let hello: ClientFrame = read_frame(&mut conn).await.unwrap().unwrap();
            assert_eq!(
                hello,
                ClientFrame::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    client_name: "test-client".to_owned(),
                }
            );
            write_frame(
                &mut conn,
                &ServerFrame::Welcome {
                    protocol_version: PROTOCOL_VERSION,
                    daemon_pid: 4242,
                    seq: 5,
                    snapshot: Box::new(empty_snapshot),
                },
            )
            .await
            .unwrap();

            // Request 1: send an interleaved Event before the Response.
            let req1: ClientFrame = read_frame(&mut conn).await.unwrap().unwrap();
            assert_eq!(
                req1,
                ClientFrame::Request {
                    id: 1,
                    cmd: Command::Pause,
                }
            );
            write_frame(
                &mut conn,
                &ServerFrame::Event {
                    seq: 6,
                    event: Event::Notice {
                        level: NoticeLevel::Info,
                        code: NoticeCode::AuthRequired,
                        message: "interleaved".to_owned(),
                        retry_after_secs: None,
                    },
                },
            )
            .await
            .unwrap();
            write_frame(
                &mut conn,
                &ServerFrame::Response {
                    id: 1,
                    seq: 6,
                    result: Ok(ResponseData::Ack),
                },
            )
            .await
            .unwrap();

            // Request 2: return structured IpcError.
            let req2: ClientFrame = read_frame(&mut conn).await.unwrap().unwrap();
            assert!(matches!(req2, ClientFrame::Request { id: 2, .. }));
            write_frame(
                &mut conn,
                &ServerFrame::Response {
                    id: 2,
                    seq: 6,
                    result: Err(IpcError::ExternalQueueImmutable),
                },
            )
            .await
            .unwrap();
        });

        let opts = ConnectOptions::new(endpoint, true, false, "test-client");
        let mut client = DaemonClient::connect_or_spawn(&opts).await.unwrap();
        assert_eq!(client.daemon_pid(), 4242);
        assert_eq!(client.welcome_seq(), 5);

        let (seq, data) = client.request(Command::Pause).await.unwrap();
        assert_eq!(seq, 6);
        assert_eq!(data, ResponseData::Ack);

        // Interleaved event was preserved for `next_event()`.
        let (ev_seq, ev) = client.next_event().await.unwrap().unwrap();
        assert_eq!(ev_seq, 6);
        assert!(matches!(
            ev,
            Event::Notice {
                code: NoticeCode::AuthRequired,
                ..
            }
        ));

        let err = client
            .request(Command::QueueRemove { indices: vec![0] })
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            ClientError::Daemon(IpcError::ExternalQueueImmutable)
        ));

        server.await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn daemon_client_split_handles_concurrent_requests_and_events() {
        use std::sync::atomic::{AtomicU64, Ordering};

        use crate::{
            HealthTelemetry, IpcListener, LibrarySyncPhase, LibrarySyncState, NoticeCode,
            NoticeLevel, PlaybackState, PlaybackStatus, QueueSummary, RepeatMode, SyncState,
        };

        static SEQ: AtomicU64 = AtomicU64::new(100);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "smoothie-protocol-split-test-{}-{n}",
            std::process::id()
        ));
        let endpoint = Endpoint::UnixSocket(dir.join("smoothied.sock"));
        let mut listener = IpcListener::bind(&endpoint).unwrap();

        let empty_snapshot = DaemonSnapshot {
            sync_state: SyncState::Detached,
            playback: PlaybackState {
                status: PlaybackStatus::Idle,
                is_local_active: false,
                active_device: None,
                context_uri: None,
                item: None,
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            },
            queue: QueueSummary {
                revision: 0,
                current: None,
                external_len: 0,
                manual_len: 0,
                context_len: 0,
                manual_cursor: None,
                loop_manual_only: false,
                dirty: false,
                can_undo: false,
                can_redo: false,
            },
            playlist_count: 0,
            track_count: 0,
            library_sync: LibrarySyncState {
                phase: LibrarySyncPhase::Idle,
                synced_playlists: 0,
                total_playlists: 0,
                last_completed_ms: None,
            },
            health: HealthTelemetry {
                soloist_connected: false,
                soloist_registered: false,
                soloist_device_id: None,
                soloist_expires_in_days: None,
                oauth_authenticated: false,
                http_requests_total: 0,
                http_bytes_rx: 0,
                http_429_count: 0,
                background_in_flight: 0,
            },
            user_profile: None,
        };

        let server = tokio::spawn(async move {
            let mut conn = listener.accept().await.unwrap();
            let _: ClientFrame = read_frame(&mut conn).await.unwrap().unwrap();
            write_frame(
                &mut conn,
                &ServerFrame::Welcome {
                    protocol_version: PROTOCOL_VERSION,
                    daemon_pid: 9001,
                    seq: 2,
                    snapshot: Box::new(empty_snapshot),
                },
            )
            .await
            .unwrap();

            // Push an unsolicited event followed by a response to the client's request.
            write_frame(
                &mut conn,
                &ServerFrame::Event {
                    seq: 3,
                    event: Event::Notice {
                        level: NoticeLevel::Info,
                        code: NoticeCode::AuthRequired,
                        message: "pushed".to_owned(),
                        retry_after_secs: None,
                    },
                },
            )
            .await
            .unwrap();

            let req: ClientFrame = read_frame(&mut conn).await.unwrap().unwrap();
            let ClientFrame::Request { id, cmd } = req else {
                panic!("expected Request");
            };
            assert_eq!(cmd, Command::Pause);
            write_frame(
                &mut conn,
                &ServerFrame::Response {
                    id,
                    seq: 3,
                    result: Ok(ResponseData::Ack),
                },
            )
            .await
            .unwrap();
        });

        let opts = ConnectOptions::new(endpoint, true, false, "split-client");
        let (handle, mut events) = DaemonClient::connect_or_spawn(&opts).await.unwrap().split();
        assert_eq!(handle.daemon_pid(), 9001);
        assert_eq!(handle.welcome_seq(), 2);

        let (ev_seq, ev) = events.next().await.unwrap();
        assert_eq!(ev_seq, 3);
        assert!(matches!(
            ev,
            Event::Notice {
                code: NoticeCode::AuthRequired,
                ..
            }
        ));

        let (seq, data) = handle.request(Command::Pause).await.unwrap();
        assert_eq!(seq, 3);
        assert_eq!(data, ResponseData::Ack);

        drop(handle);
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn auto_spawn_fails_fast_on_missing_or_exiting_binary_and_releases_lock() {
        let dir =
            std::env::temp_dir().join(format!("smoothie-client-spawn-fail-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let endpoint = Endpoint::UnixSocket(dir.join("missing.sock"));
        let lockfile = dir.join("spawn.lock");

        // 1. Missing binary returns SpawnFailed immediately.
        let mut opts = ConnectOptions::new(endpoint.clone(), true, true, "spawn-fail-client");
        opts.lockfile = lockfile.clone();
        opts.daemon_bin = Some(dir.join("does-not-exist-smoothied"));
        opts.connect_timeout = Duration::from_secs(5);
        let err = DaemonClient::connect_or_spawn(&opts).await.err().unwrap();
        assert!(matches!(err, ClientError::SpawnFailed(_)));

        // 2. Binary that exits immediately fails fast with SpawnFailed instead of waiting 5s.
        #[cfg(unix)]
        {
            opts.daemon_bin = Some(PathBuf::from("/bin/false"));
            let t0 = Instant::now();
            let err = DaemonClient::connect_or_spawn(&opts).await.err().unwrap();
            assert!(
                matches!(err, ClientError::SpawnFailed(ref msg) if msg.contains("exited before accepting connections")),
                "expected fast SpawnFailed, got {err:?}"
            );
            assert!(
                t0.elapsed() < Duration::from_secs(2),
                "expected fail-fast (<2s), took {:?}",
                t0.elapsed()
            );
        }

        // 3. Spawn lockfile was released cleanly and can be re-acquired immediately.
        let lock_handle = acquire_spawn_lock(&lockfile).unwrap();
        drop(lock_handle);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn test_snapshot() -> DaemonSnapshot {
        use crate::{
            HealthTelemetry, LibrarySyncPhase, LibrarySyncState, PlaybackState, PlaybackStatus,
            QueueSummary, RepeatMode, SyncState,
        };
        DaemonSnapshot {
            sync_state: SyncState::Detached,
            playback: PlaybackState {
                status: PlaybackStatus::Idle,
                is_local_active: false,
                active_device: None,
                context_uri: None,
                item: None,
                position: None,
                volume_pct: 50,
                shuffle: false,
                repeat: RepeatMode::Off,
            },
            queue: QueueSummary {
                revision: 0,
                current: None,
                external_len: 0,
                manual_len: 0,
                context_len: 0,
                manual_cursor: None,
                loop_manual_only: false,
                dirty: false,
                can_undo: false,
                can_redo: false,
            },
            playlist_count: 0,
            track_count: 0,
            library_sync: LibrarySyncState {
                phase: LibrarySyncPhase::Idle,
                synced_playlists: 0,
                total_playlists: 0,
                last_completed_ms: None,
            },
            health: HealthTelemetry {
                soloist_connected: false,
                soloist_registered: false,
                soloist_device_id: None,
                soloist_expires_in_days: None,
                oauth_authenticated: false,
                http_requests_total: 0,
                http_bytes_rx: 0,
                http_429_count: 0,
                background_in_flight: 0,
            },
            user_profile: None,
        }
    }

    #[tokio::test]
    async fn auto_spawn_lockfile_serializes_racing_clients_onto_existing_daemon() {
        let dir =
            std::env::temp_dir().join(format!("smoothie-client-spawn-race-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let endpoint = Endpoint::UnixSocket(dir.join("race.sock"));
        let lockfile = dir.join("race.lock");

        // Hold the spawn lock as if an initial spawner is starting smoothied, bind the socket,
        // then release the lock. Both racing clients should attach without attempting to spawn
        // the deliberately non-existent daemon_bin.
        let held_lock = acquire_spawn_lock(&lockfile).unwrap();
        let mut listener = crate::IpcListener::bind(&endpoint).unwrap();

        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let mut conn = listener.accept().await.unwrap();
                let hello: ClientFrame = read_frame(&mut conn).await.unwrap().unwrap();
                assert!(matches!(hello, ClientFrame::Hello { .. }));
                write_frame(
                    &mut conn,
                    &ServerFrame::Welcome {
                        protocol_version: PROTOCOL_VERSION,
                        daemon_pid: 7777,
                        seq: 1,
                        snapshot: Box::new(test_snapshot()),
                    },
                )
                .await
                .unwrap();
            }
        });

        let mut opts = ConnectOptions::new(endpoint, true, true, "racing-client");
        opts.lockfile = lockfile;
        opts.daemon_bin = Some(dir.join("must-not-be-spawned"));

        let opts_a = opts.clone();
        let opts_b = opts;
        let client_a = tokio::spawn(async move { DaemonClient::connect_or_spawn(&opts_a).await });
        let client_b = tokio::spawn(async move { DaemonClient::connect_or_spawn(&opts_b).await });

        // Brief delay so both tasks contend on the lockfile, then release.
        tokio::time::sleep(Duration::from_millis(40)).await;
        drop(held_lock);

        let a = client_a.await.unwrap().unwrap();
        let b = client_b.await.unwrap().unwrap();
        assert_eq!(a.daemon_pid(), 7777);
        assert_eq!(b.daemon_pid(), 7777);

        drop(a);
        drop(b);
        server.await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
