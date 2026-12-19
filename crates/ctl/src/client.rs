//! Local IPC client and lockfile-coordinated on-demand `smoothied` spawner.

use std::collections::VecDeque;
use std::fs::{self, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};
use std::time::{Duration, Instant};

use protocol::{
    ClientFrame, CodecError, Command, DaemonSnapshot, Endpoint, Event, IpcError, IpcStream,
    PROTOCOL_VERSION, ResponseData, ServerFrame, default_lockfile, read_frame, write_frame,
};
use thiserror::Error;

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
    /// Creates default connection options targeting `endpoint`.
    pub fn new(endpoint: Endpoint, custom_endpoint: bool) -> Self {
        Self {
            endpoint,
            auto_spawn: true,
            daemon_bin: None,
            lockfile: default_lockfile(),
            connect_timeout: DEFAULT_SPAWN_TIMEOUT,
            client_name: "smoothie-ctl".to_owned(),
            custom_endpoint,
        }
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

    let daemon_bin = resolve_daemon_bin(opts.daemon_bin.as_deref())?;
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

    cmd.spawn().map_err(|e| {
        ClientError::SpawnFailed(format!("could not launch {}: {e}", daemon_bin.display()))
    })?;

    let deadline = Instant::now() + opts.connect_timeout;
    let mut delay = CONNECT_RETRY_INITIAL;
    loop {
        match IpcStream::connect(&opts.endpoint).await {
            Ok(stream) => return Ok(stream),
            Err(err) if Instant::now() < deadline && is_not_running_error(&err) => {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(CONNECT_RETRY_MAX);
            }
            Err(_) if Instant::now() >= deadline => {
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

fn resolve_daemon_bin(explicit: Option<&Path>) -> Result<PathBuf, ClientError> {
    if let Some(path) = explicit {
        return Ok(path.to_path_buf());
    }

    let bin_name = if cfg!(windows) {
        "smoothied.exe"
    } else {
        "smoothied"
    };

    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join(bin_name);
        if sibling.is_file() {
            return Ok(sibling);
        }
    }

    Ok(PathBuf::from(bin_name))
}

fn is_not_running_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
    )
}
