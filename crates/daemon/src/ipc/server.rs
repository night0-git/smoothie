//! Multi-client local IPC server, handshake/sequencing loop, and single-owner actor runner.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use smoothie_protocol::{
    ClientFrame, Command, DaemonSnapshot, Event, IpcError, IpcListener, IpcStream, NoticeCode,
    NoticeLevel, PROTOCOL_VERSION, ResponseData, ServerFrame, read_frame, write_frame,
};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tracing::Instrument;

use crate::ipc::handler::{DaemonCore, InternalMsg};
use crate::ipc::{DaemonConfig, NetRuntime};
use crate::playback::PlaybackBackend;
use crate::store::Store;

/// Grace period waiting for client tasks to finish draining replies during daemon shutdown.
const CLIENT_SHUTDOWN_GRACE: Duration = Duration::from_millis(400);

/// Maximum time a client connection waits to flush in-flight responses when shutdown triggers.
const CLIENT_FLUSH_TIMEOUT: Duration = Duration::from_millis(250);

/// Backoff after a transient IPC accept error to avoid a tight spin loop.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(25);

/// Internal RPC message sent from per-client IPC tasks to the single-owner `DaemonCore` actor.
enum ActorReq {
    /// Captures a consistent `(seq, DaemonSnapshot)` pair for `ServerFrame::Welcome`.
    Snapshot {
        reply: oneshot::Sender<(u64, DaemonSnapshot)>,
    },
    /// Executes one client `Command` and returns `(reply_seq, Result<ResponseData, IpcError>)`.
    Command {
        cmd: Command,
        reply: oneshot::Sender<(u64, Result<ResponseData, IpcError>)>,
    },
}

/// Runs the headless daemon server until `shutdown_rx` becomes `true` or `Command::ShutdownDaemon`
/// is received over IPC.
///
/// Restores cold-start queue state from SQLite, starts accepting clients immediately on `listener`,
/// runs optional background delta library sync, and persists queue/context checkpoints before exit.
pub async fn run_daemon_server<B, N>(
    mut listener: IpcListener,
    store: Store,
    backend: B,
    net: N,
    cfg: DaemonConfig,
    shutdown_tx: watch::Sender<bool>,
) where
    B: PlaybackBackend + 'static,
    N: NetRuntime,
{
    let seq = Arc::new(AtomicU64::new(0));
    let (broadcast_tx, _) = broadcast::channel::<(u64, Event)>(cfg.broadcast_capacity.max(1));
    let (internal_tx, mut internal_rx) = mpsc::unbounded_channel::<InternalMsg>();
    let (extras_tx, mut extras_rx) = mpsc::unbounded_channel::<crate::extras::ExtrasMsg>();
    let (actor_tx, mut actor_rx) = mpsc::unbounded_channel::<ActorReq>();

    let mut backend_rx = backend.subscribe();
    let mut core = DaemonCore::new(
        store,
        backend,
        net,
        cfg,
        Arc::clone(&seq),
        broadcast_tx.clone(),
        internal_tx,
        extras_tx,
        shutdown_tx.clone(),
    );
    core.restore_cold_start_state();
    core.maybe_start_auto_sync().await;
    core.maybe_start_initial_reconcile().await;

    let mut accept_shutdown = shutdown_tx.subscribe();
    let accept_actor_tx = actor_tx.clone();
    let accept_broadcast_tx = broadcast_tx.clone();
    let accept_seq = Arc::clone(&seq);

    let accept_task = tokio::spawn(async move {
        let mut clients = JoinSet::new();
        loop {
            tokio::select! {
                _ = wait_for_shutdown(&mut accept_shutdown) => break,
                accepted = listener.accept() => {
                    match accepted {
                        Ok(stream) => {
                            let c_actor = accept_actor_tx.clone();
                            let c_bcast = accept_broadcast_tx.clone();
                            let c_seq = Arc::clone(&accept_seq);
                            let c_shut = accept_shutdown.clone();
                            clients.spawn(async move {
                                handle_client_connection(stream, c_actor, c_bcast, c_seq, c_shut).await;
                            });
                        }
                        Err(_) => {
                            if *accept_shutdown.borrow() {
                                break;
                            }
                            tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                        }
                    }
                }
            }
            // Reap finished client tasks so long-lived daemons never accumulate completed handles.
            while clients.try_join_next().is_some() {}
        }

        // Allow in-flight `ShutdownDaemon` replies to flush before dropping client connections.
        let _ = tokio::time::timeout(CLIENT_SHUTDOWN_GRACE, async {
            while clients.join_next().await.is_some() {}
        })
        .await;
        clients.abort_all();
    });

    let mut actor_shutdown = shutdown_tx.subscribe();
    let mut backend_open = true;

    loop {
        tokio::select! {
            _ = wait_for_shutdown(&mut actor_shutdown) => break,
            Some(req) = actor_rx.recv() => {
                match req {
                    ActorReq::Snapshot { reply } => {
                        let pair = core.snapshot_with_seq().await;
                        let _ = reply.send(pair);
                    }
                    ActorReq::Command { cmd, reply } => {
                        let should_shutdown = core
                            .dispatch_command(cmd, reply, &mut backend_rx, &mut backend_open)
                            .await;
                        if should_shutdown {
                            core.trigger_shutdown();
                            break;
                        }
                    }
                }
            }
            Some(msg) = internal_rx.recv() => {
                core.handle_internal(msg);
            }
            Some(msg) = extras_rx.recv() => {
                core.handle_extras_msg(msg);
            }
            ev = backend_rx.recv(), if backend_open => {
                match ev {
                    Ok(backend_ev) => core.on_backend_event(backend_ev).await,
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        tracing::warn!(
                            target: "daemon::ipc",
                            skipped,
                            "backend event channel lagged; requesting state resync"
                        );
                        core.request_backend_state().await;
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        tracing::warn!(target: "daemon::ipc", "backend event channel closed");
                        backend_open = false;
                    }
                }
            }
        }
    }

    let _ = accept_task.await;
    core.shutdown().await;
}

async fn handle_client_connection(
    stream: IpcStream,
    actor_tx: mpsc::UnboundedSender<ActorReq>,
    broadcast_tx: broadcast::Sender<(u64, Event)>,
    seq: Arc<AtomicU64>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let (mut reader, mut writer) = tokio::io::split(stream);

    // Step 1: perform the Hello / Welcome handshake. Immediate clean EOF is a benign Unix bind
    // liveness probe and returns silently.
    let first_frame = match read_frame::<_, ClientFrame>(&mut reader).await {
        Ok(Some(frame)) => frame,
        Ok(None) | Err(_) => return,
    };

    match first_frame {
        ClientFrame::Hello {
            protocol_version,
            client_name,
        } => {
            tracing::info!(
                target: "daemon::ipc",
                client = %client_name,
                protocol_version,
                "client connected"
            );
            if protocol_version != PROTOCOL_VERSION {
                tracing::warn!(
                    target: "daemon::ipc",
                    client = %client_name,
                    client_version = protocol_version,
                    daemon_version = PROTOCOL_VERSION,
                    "rejecting client due to protocol version mismatch"
                );
                let err_frame = ServerFrame::Response {
                    id: 0,
                    seq: seq.load(Ordering::SeqCst),
                    result: Err(IpcError::ProtocolVersionMismatch {
                        client: protocol_version,
                        daemon: PROTOCOL_VERSION,
                    }),
                };
                let _ = write_frame(&mut writer, &err_frame).await;
                return;
            }

            // Subscribe before requesting the snapshot so no event emitted concurrently can be lost.
            let mut broadcast_rx = broadcast_tx.subscribe();
            let (reply_tx, reply_rx) = oneshot::channel();
            if actor_tx
                .send(ActorReq::Snapshot { reply: reply_tx })
                .is_err()
            {
                return;
            }
            let Ok((welcome_seq, snapshot)) = reply_rx.await else {
                return;
            };

            let welcome = ServerFrame::Welcome {
                protocol_version: PROTOCOL_VERSION,
                daemon_pid: std::process::id(),
                seq: welcome_seq,
                snapshot: Box::new(snapshot),
            };
            if write_frame(&mut writer, &welcome).await.is_err() {
                return;
            }

            let client_span =
                tracing::info_span!(target: "daemon::ipc", "client", name = %client_name);
            run_authenticated_client(
                &mut reader,
                &mut writer,
                actor_tx,
                &mut broadcast_rx,
                seq,
                welcome_seq,
                &mut shutdown_rx,
            )
            .instrument(client_span)
            .await;
            tracing::info!(target: "daemon::ipc", client = %client_name, "client disconnected");
        }
        ClientFrame::Request { id, .. } => {
            let err_frame = ServerFrame::Response {
                id,
                seq: seq.load(Ordering::SeqCst),
                result: Err(IpcError::InvalidArgument {
                    detail: "expected Hello frame before Request".to_owned(),
                }),
            };
            let _ = write_frame(&mut writer, &err_frame).await;
        }
    }
}

async fn run_authenticated_client<R, W>(
    reader: &mut R,
    writer: &mut W,
    actor_tx: mpsc::UnboundedSender<ActorReq>,
    broadcast_rx: &mut broadcast::Receiver<(u64, Event)>,
    seq: Arc<AtomicU64>,
    welcome_seq: u64,
    shutdown_rx: &mut watch::Receiver<bool>,
) where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let (resp_tx, mut resp_rx) = mpsc::unbounded_channel::<ServerFrame>();
    let mut in_flight = 0usize;
    let mut min_seq = welcome_seq;

    loop {
        tokio::select! {
            _ = wait_for_shutdown(shutdown_rx) => {
                // Flush any in-flight responses (such as ShutdownDaemon Ack) before closing.
                let _ = tokio::time::timeout(CLIENT_FLUSH_TIMEOUT, async {
                    while in_flight > 0 {
                        let Some(frame) = resp_rx.recv().await else {
                            break;
                        };
                        in_flight = in_flight.saturating_sub(1);
                        if write_frame(writer, &frame).await.is_err() {
                            break;
                        }
                    }
                })
                .await;
                break;
            }
            frame_res = read_frame::<_, ClientFrame>(reader) => {
                match frame_res {
                    Ok(Some(ClientFrame::Request { id, cmd })) => {
                        let (reply_tx, reply_rx) = oneshot::channel();
                        if actor_tx.send(ActorReq::Command { cmd, reply: reply_tx }).is_err() {
                            let closed = ServerFrame::Response {
                                id,
                                seq: seq.load(Ordering::SeqCst),
                                result: Err(IpcError::BackendUnavailable {
                                    detail: "daemon is shutting down".to_owned(),
                                }),
                            };
                            let _ = write_frame(writer, &closed).await;
                            break;
                        }
                        in_flight += 1;
                        let tx = resp_tx.clone();
                        let seq_c = Arc::clone(&seq);
                        tokio::spawn(async move {
                            let frame = match reply_rx.await {
                                Ok((reply_seq, result)) => ServerFrame::Response {
                                    id,
                                    seq: reply_seq,
                                    result,
                                },
                                Err(_) => ServerFrame::Response {
                                    id,
                                    seq: seq_c.load(Ordering::SeqCst),
                                    result: Err(IpcError::BackendUnavailable {
                                        detail: "daemon actor closed".to_owned(),
                                    }),
                                },
                            };
                            let _ = tx.send(frame);
                        });
                    }
                    Ok(Some(ClientFrame::Hello { .. })) => {
                        let err = ServerFrame::Response {
                            id: 0,
                            seq: seq.load(Ordering::SeqCst),
                            result: Err(IpcError::InvalidArgument {
                                detail: "duplicate Hello frame on an already attached session"
                                    .to_owned(),
                            }),
                        };
                        if write_frame(writer, &err).await.is_err() {
                            break;
                        }
                    }
                    Ok(None) | Err(_) => break,
                }
            }
            Some(resp_frame) = resp_rx.recv() => {
                in_flight = in_flight.saturating_sub(1);
                if write_frame(writer, &resp_frame).await.is_err() {
                    break;
                }
            }
            ev = broadcast_rx.recv() => {
                match ev {
                    Ok((ev_seq, event)) => {
                        if ev_seq <= min_seq {
                            continue;
                        }
                        let frame = ServerFrame::Event { seq: ev_seq, event };
                        if write_frame(writer, &frame).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        let lag_seq = seq.load(Ordering::SeqCst);
                        min_seq = min_seq.max(lag_seq);
                        tracing::warn!(
                            target: "daemon::ipc",
                            skipped,
                            lag_seq,
                            "client broadcast stream lagged; requesting resync"
                        );
                        let notice = ServerFrame::Event {
                            seq: lag_seq,
                            event: Event::Notice {
                                level: NoticeLevel::Warning,
                                code: NoticeCode::ClientResyncRequired,
                                message: format!(
                                    "client lagged behind by {skipped} events; call GetSnapshot to resync"
                                ),
                                retry_after_secs: None,
                            },
                        };
                        if write_frame(writer, &notice).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use smoothie_protocol::QueueSummary;

    #[tokio::test]
    async fn lagged_broadcast_emits_client_resync_required_and_allows_recovery() {
        let (client_io, server_io) = tokio::io::duplex(4096);
        let (mut s_read, mut s_write) = tokio::io::split(server_io);
        let (mut c_read, mut c_write) = tokio::io::split(client_io);

        let (actor_tx, mut actor_rx) = mpsc::unbounded_channel::<ActorReq>();
        let (broadcast_tx, mut broadcast_rx) = broadcast::channel::<(u64, Event)>(2);
        let seq = Arc::new(AtomicU64::new(0));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        // Overflow the bounded broadcast buffer before the client loop begins draining.
        for i in 1..=6u64 {
            seq.store(i, Ordering::SeqCst);
            let _ = broadcast_tx.send((
                i,
                Event::QueueChanged(QueueSummary {
                    revision: i,
                    current: None,
                    external_len: 0,
                    manual_len: i as usize,
                    context_len: 0,
                    manual_cursor: None,
                    loop_manual_only: false,
                    dirty: true,
                    can_undo: false,
                    can_redo: false,
                }),
            ));
        }

        let seq_for_loop = Arc::clone(&seq);
        let client_loop = tokio::spawn(async move {
            run_authenticated_client(
                &mut s_read,
                &mut s_write,
                actor_tx,
                &mut broadcast_rx,
                seq_for_loop,
                0,
                &mut shutdown_rx,
            )
            .await;
        });

        let first: ServerFrame = tokio::time::timeout(Duration::from_secs(2), async {
            read_frame(&mut c_read).await.unwrap().unwrap()
        })
        .await
        .unwrap();
        let lag_seq = match first {
            ServerFrame::Event {
                seq,
                event:
                    Event::Notice {
                        code: NoticeCode::ClientResyncRequired,
                        ..
                    },
            } => seq,
            other => panic!("expected ClientResyncRequired notice, got {other:?}"),
        };
        assert_eq!(lag_seq, 6);

        // Emit a post-lag event and verify pre-lag buffered events (5, 6) are suppressed while
        // only strictly newer events (seq > lag_seq) are forwarded.
        seq.store(7, Ordering::SeqCst);
        let _ = broadcast_tx.send((
            7,
            Event::QueueChanged(QueueSummary {
                revision: 7,
                current: None,
                external_len: 0,
                manual_len: 7,
                context_len: 0,
                manual_cursor: None,
                loop_manual_only: false,
                dirty: true,
                can_undo: false,
                can_redo: false,
            }),
        ));

        // Verify the client can immediately send a recovery command on the same stream.
        write_frame(
            &mut c_write,
            &ClientFrame::Request {
                id: 77,
                cmd: Command::GetQueueSlice {
                    offset: 0,
                    limit: 5,
                },
            },
        )
        .await
        .unwrap();

        let req = tokio::time::timeout(Duration::from_secs(2), actor_rx.recv())
            .await
            .unwrap()
            .unwrap();
        match req {
            ActorReq::Command { cmd, reply } => {
                assert_eq!(
                    cmd,
                    Command::GetQueueSlice {
                        offset: 0,
                        limit: 5
                    }
                );
                let _ = reply.send((
                    7,
                    Ok(ResponseData::QueueSlice(smoothie_protocol::QueueSlice {
                        revision: 7,
                        offset: 0,
                        total_len: 0,
                        active_index: None,
                        entries: Vec::new(),
                    })),
                ));
            }
            ActorReq::Snapshot { .. } => panic!("unexpected Snapshot request"),
        }

        let mut saw_post_lag_event = false;
        let mut saw_recovery_resp = false;
        let mut prev_ev_seq = lag_seq;
        tokio::time::timeout(Duration::from_secs(2), async {
            while !saw_post_lag_event || !saw_recovery_resp {
                let frame: ServerFrame = read_frame(&mut c_read).await.unwrap().unwrap();
                match frame {
                    ServerFrame::Event { seq: ev_seq, event } => {
                        assert!(
                            ev_seq > lag_seq,
                            "post-lag event seq must be strictly greater than lag_seq ({lag_seq}), got {ev_seq}: {event:?}"
                        );
                        assert!(
                            ev_seq > prev_ev_seq,
                            "event seq moved backwards: {ev_seq} <= {prev_ev_seq}"
                        );
                        prev_ev_seq = ev_seq;
                        if matches!(event, Event::QueueChanged(q) if q.revision == 7) {
                            saw_post_lag_event = true;
                        }
                    }
                    ServerFrame::Response {
                        id: 77,
                        seq: 7,
                        result: Ok(ResponseData::QueueSlice(_)),
                    } => {
                        saw_recovery_resp = true;
                    }
                    other => panic!("unexpected frame during lag recovery: {other:?}"),
                }
            }
        })
        .await
        .unwrap();
        assert!(saw_post_lag_event && saw_recovery_resp);

        let _ = shutdown_tx.send(true);
        client_loop.await.unwrap();
    }
}
