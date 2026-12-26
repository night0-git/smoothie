//! Cross-platform local IPC transport (Unix domain socket on Linux, Named Pipe on Windows).

use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Platform-specific local IPC endpoint address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Endpoint {
    /// Unix domain socket path on Linux and other Unix targets.
    UnixSocket(PathBuf),
    /// Named Pipe path (`\\.\pipe\...`) on Windows.
    NamedPipe(String),
}

/// Returns the default per-user IPC endpoint for the current operating system.
pub fn default_endpoint() -> Endpoint {
    #[cfg(unix)]
    {
        let base = std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        Endpoint::UnixSocket(base.join("smoothie").join("smoothied.sock"))
    }

    #[cfg(windows)]
    {
        let user = std::env::var("USERNAME").unwrap_or_else(|_| "default".to_owned());
        Endpoint::NamedPipe(format!(r"\\.\pipe\smoothied-{user}"))
    }
}

/// Returns the lockfile path used to coordinate single-instance on-demand daemon spawning.
pub fn default_lockfile() -> PathBuf {
    #[cfg(unix)]
    {
        let base = std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        base.join("smoothie").join("smoothied.lock")
    }

    #[cfg(windows)]
    {
        std::env::temp_dir().join("smoothied.lock")
    }
}

/// Bidirectional async IPC stream wrapping either a Unix domain socket or a Windows Named Pipe.
pub struct IpcStream {
    inner: StreamInner,
}

#[cfg(unix)]
enum StreamInner {
    Unix(tokio::net::UnixStream),
}

#[cfg(windows)]
enum StreamInner {
    PipeServer(tokio::net::windows::named_pipe::NamedPipeServer),
    PipeClient(tokio::net::windows::named_pipe::NamedPipeClient),
}

impl IpcStream {
    /// Connects to an already-running daemon at `endpoint`.
    pub async fn connect(endpoint: &Endpoint) -> io::Result<Self> {
        #[cfg(unix)]
        match endpoint {
            Endpoint::UnixSocket(path) => {
                let stream = tokio::net::UnixStream::connect(path).await?;
                Ok(Self {
                    inner: StreamInner::Unix(stream),
                })
            }
            Endpoint::NamedPipe(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "named pipe endpoints are only supported on Windows",
            )),
        }

        #[cfg(windows)]
        match endpoint {
            Endpoint::NamedPipe(name) => {
                use tokio::net::windows::named_pipe::ClientOptions;

                const ERROR_PIPE_BUSY: i32 = 231;
                for _ in 0..20 {
                    match ClientOptions::new().open(name) {
                        Ok(client) => {
                            return Ok(Self {
                                inner: StreamInner::PipeClient(client),
                            });
                        }
                        Err(err) if err.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                        }
                        Err(err) => return Err(err),
                    }
                }
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "named pipe remained busy",
                ))
            }
            Endpoint::UnixSocket(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unix socket endpoints are not used on Windows",
            )),
        }
    }
}

impl AsyncRead for IpcStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut self.inner {
            #[cfg(unix)]
            StreamInner::Unix(stream) => Pin::new(stream).poll_read(cx, buf),
            #[cfg(windows)]
            StreamInner::PipeServer(pipe) => Pin::new(pipe).poll_read(cx, buf),
            #[cfg(windows)]
            StreamInner::PipeClient(pipe) => Pin::new(pipe).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for IpcStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut self.inner {
            #[cfg(unix)]
            StreamInner::Unix(stream) => Pin::new(stream).poll_write(cx, buf),
            #[cfg(windows)]
            StreamInner::PipeServer(pipe) => Pin::new(pipe).poll_write(cx, buf),
            #[cfg(windows)]
            StreamInner::PipeClient(pipe) => Pin::new(pipe).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.inner {
            #[cfg(unix)]
            StreamInner::Unix(stream) => Pin::new(stream).poll_flush(cx),
            #[cfg(windows)]
            StreamInner::PipeServer(pipe) => Pin::new(pipe).poll_flush(cx),
            #[cfg(windows)]
            StreamInner::PipeClient(pipe) => Pin::new(pipe).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.inner {
            #[cfg(unix)]
            StreamInner::Unix(stream) => Pin::new(stream).poll_shutdown(cx),
            #[cfg(windows)]
            StreamInner::PipeServer(pipe) => Pin::new(pipe).poll_shutdown(cx),
            #[cfg(windows)]
            StreamInner::PipeClient(pipe) => Pin::new(pipe).poll_shutdown(cx),
        }
    }
}

/// Multi-client local IPC listener owned by the daemon process.
pub struct IpcListener {
    inner: ListenerInner,
}

#[cfg(unix)]
struct ListenerInner {
    listener: tokio::net::UnixListener,
    socket_path: PathBuf,
}

#[cfg(windows)]
struct ListenerInner {
    pipe_name: String,
    next_instance: tokio::net::windows::named_pipe::NamedPipeServer,
}

impl IpcListener {
    /// Binds a new daemon IPC listener at `endpoint`.
    ///
    /// On Unix, stale socket files left behind by a crashed daemon are detected
    /// via a zero-byte connect probe and unlinked, while an active live daemon
    /// causes `ErrorKind::AddrInUse`. Daemon accept loops should therefore treat
    /// immediate EOF (`read_frame` returning `Ok(None)`) as a benign disconnect.
    pub fn bind(endpoint: &Endpoint) -> io::Result<Self> {
        #[cfg(unix)]
        match endpoint {
            Endpoint::UnixSocket(path) => bind_unix(path),
            Endpoint::NamedPipe(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "named pipe endpoints are only supported on Windows",
            )),
        }

        #[cfg(windows)]
        match endpoint {
            Endpoint::NamedPipe(name) => {
                use tokio::net::windows::named_pipe::ServerOptions;

                let first = ServerOptions::new()
                    .first_pipe_instance(true)
                    .reject_remote_clients(true)
                    .create(name)?;
                Ok(Self {
                    inner: ListenerInner {
                        pipe_name: name.clone(),
                        next_instance: first,
                    },
                })
            }
            Endpoint::UnixSocket(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unix socket endpoints are not used on Windows",
            )),
        }
    }

    /// Waits for and accepts the next client connection.
    pub async fn accept(&mut self) -> io::Result<IpcStream> {
        #[cfg(unix)]
        {
            let (stream, _addr) = self.inner.listener.accept().await?;
            Ok(IpcStream {
                inner: StreamInner::Unix(stream),
            })
        }

        #[cfg(windows)]
        {
            use tokio::net::windows::named_pipe::ServerOptions;

            self.inner.next_instance.connect().await?;
            let replacement = ServerOptions::new()
                .reject_remote_clients(true)
                .create(&self.inner.pipe_name)?;
            let connected = std::mem::replace(&mut self.inner.next_instance, replacement);
            Ok(IpcStream {
                inner: StreamInner::PipeServer(connected),
            })
        }
    }
}

#[cfg(unix)]
fn ensure_socket_parent(path: &std::path::Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let created = !parent.exists();
        std::fs::create_dir_all(parent)?;
        if created {
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn bind_unix(path: &PathBuf) -> io::Result<IpcListener> {
    use std::os::unix::fs::PermissionsExt;

    ensure_socket_parent(path)?;

    if path.exists() {
        // Probe before unlinking so a second launch cannot steal a live daemon's socket.
        match std::os::unix::net::UnixStream::connect(path) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("daemon already listening at {}", path.display()),
                ));
            }
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
                ) =>
            {
                std::fs::remove_file(path)?;
            }
            Err(err) => return Err(err),
        }
    }

    let listener = tokio::net::UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;

    Ok(IpcListener {
        inner: ListenerInner {
            listener,
            socket_path: path.clone(),
        },
    })
}

#[cfg(unix)]
impl Drop for IpcListener {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.inner.socket_path);
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::codec::{read_frame, write_frame};
    use crate::{ClientFrame, Command, PROTOCOL_VERSION, ResponseData, ServerFrame};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_endpoint(tag: &str) -> Endpoint {
        let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let dir = std::env::temp_dir().join(format!("smoothie-proto-test-{pid}-{n}-{tag}"));
        Endpoint::UnixSocket(dir.join("smoothied.sock"))
    }

    #[tokio::test]
    async fn unix_listener_accepts_multiple_clients_and_enforces_0600() {
        let endpoint = temp_endpoint("multi");
        let sock_path = match &endpoint {
            Endpoint::UnixSocket(p) => p.clone(),
            Endpoint::NamedPipe(_) => unreachable!(),
        };

        let mut listener = IpcListener::bind(&endpoint).unwrap();
        let mode = std::fs::metadata(&sock_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        // Second bind while live must fail with AddrInUse.
        let dup_err = IpcListener::bind(&endpoint).err().unwrap();
        assert_eq!(dup_err.kind(), io::ErrorKind::AddrInUse);

        let server = tokio::spawn(async move {
            let mut handled = 0u64;
            while handled < 2 {
                let mut conn = listener.accept().await.unwrap();
                // Ignore immediate zero-byte disconnects (such as the duplicate-bind liveness
                // probe).
                let Some(frame) = read_frame::<_, ClientFrame>(&mut conn).await.unwrap() else {
                    continue;
                };
                handled += 1;
                assert_eq!(
                    frame,
                    ClientFrame::Request {
                        id: handled,
                        cmd: Command::Pause,
                    }
                );
                write_frame(
                    &mut conn,
                    &ServerFrame::Response {
                        id: handled,
                        seq: handled * 10,
                        result: Ok(ResponseData::Ack),
                    },
                )
                .await
                .unwrap();
            }
        });

        for id in 1..=2u64 {
            let mut client = IpcStream::connect(&endpoint).await.unwrap();
            write_frame(
                &mut client,
                &ClientFrame::Request {
                    id,
                    cmd: Command::Pause,
                },
            )
            .await
            .unwrap();
            let reply: ServerFrame = read_frame(&mut client).await.unwrap().unwrap();
            assert_eq!(
                reply,
                ServerFrame::Response {
                    id,
                    seq: id * 10,
                    result: Ok(ResponseData::Ack),
                }
            );
        }

        server.await.unwrap();
        // Listener dropped -> socket file cleaned up.
        assert!(!sock_path.exists());
        let _ = std::fs::remove_dir(sock_path.parent().unwrap());
    }

    #[tokio::test]
    async fn unix_listener_replaces_stale_socket_file() {
        let endpoint = temp_endpoint("stale");
        let sock_path = match &endpoint {
            Endpoint::UnixSocket(p) => p.clone(),
            Endpoint::NamedPipe(_) => unreachable!(),
        };

        // Create a bound Unix socket and drop it without unlinking to mimic SIGKILL.
        std::fs::create_dir_all(sock_path.parent().unwrap()).unwrap();
        {
            let _stale = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
        }
        assert!(sock_path.exists());

        let mut listener = IpcListener::bind(&endpoint).unwrap();
        let server = tokio::spawn(async move {
            let mut conn = listener.accept().await.unwrap();
            let frame: ClientFrame = read_frame(&mut conn).await.unwrap().unwrap();
            assert!(matches!(
                frame,
                ClientFrame::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    ..
                }
            ));
        });

        let mut client = IpcStream::connect(&endpoint).await.unwrap();
        write_frame(
            &mut client,
            &ClientFrame::Hello {
                protocol_version: PROTOCOL_VERSION,
                client_name: "stale-recovery".to_owned(),
            },
        )
        .await
        .unwrap();

        server.await.unwrap();
        let _ = std::fs::remove_dir(sock_path.parent().unwrap());
    }

    #[test]
    fn ensure_socket_parent_preserves_existing_mode_and_handles_empty_parent() {
        // Bare relative paths yield an empty parent; must be a clean no-op without ENOENT.
        ensure_socket_parent(std::path::Path::new("smoothied.sock")).unwrap();

        let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let base = std::env::temp_dir().join(format!("smoothie-proto-perm-{pid}-{n}"));
        let _ = std::fs::remove_dir_all(&base);

        // Newly created parent directory receives 0o700.
        ensure_socket_parent(&base.join("smoothied.sock")).unwrap();
        let created_mode = std::fs::metadata(&base).unwrap().permissions().mode() & 0o777;
        assert_eq!(created_mode, 0o700);

        // Pre-existing parent directory keeps its original permissions unchanged.
        std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o755)).unwrap();
        ensure_socket_parent(&base.join("smoothied.sock")).unwrap();
        let preserved_mode = std::fs::metadata(&base).unwrap().permissions().mode() & 0o777;
        assert_eq!(preserved_mode, 0o755);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn bind_unix_preserves_existing_parent_permissions() {
        let endpoint = temp_endpoint("existing-parent");
        let sock_path = match &endpoint {
            Endpoint::UnixSocket(p) => p.clone(),
            Endpoint::NamedPipe(_) => unreachable!(),
        };
        let parent = sock_path.parent().unwrap();
        std::fs::create_dir_all(parent).unwrap();
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o755)).unwrap();

        let listener = IpcListener::bind(&endpoint).unwrap();
        let parent_mode = std::fs::metadata(parent).unwrap().permissions().mode() & 0o777;
        assert_eq!(parent_mode, 0o755);
        let sock_mode = std::fs::metadata(&sock_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(sock_mode, 0o600);

        drop(listener);
        let _ = std::fs::remove_dir(parent);
    }
}
