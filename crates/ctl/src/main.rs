//! Entrypoint for the thin `smoothie-ctl` CLI client.
//!
//! Depends strictly on `crates/protocol`, communicating with `smoothied` over length-prefixed
//! MessagePack local IPC and spawning the daemon on demand when not already running.

mod cli;
mod client;
mod format;

use std::process::ExitCode;

use clap::Parser;
use protocol::{
    Command, ContextPlaybackPrefs, ContextUri, DeviceId, Event, NoticeCode, PlaylistId,
    ResponseData, SnapshotId, StageId, TrackUri,
};

use crate::cli::{
    Cli, CliCommand, LibrarySubcommand, QueueSubcommand, SnapshotSubcommand, StageSubcommand,
};
use crate::client::{ClientError, ConnectOptions, DaemonClient};
use crate::format::{print_event, print_response, print_welcome_snapshot};

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("smoothie-ctl: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<(), String> {
    let (endpoint, custom_endpoint) = cli.resolve_endpoint();
    let mut opts = ConnectOptions::new(endpoint, custom_endpoint);
    // Never auto-spawn a brand-new daemon just to shut it down immediately.
    opts.auto_spawn = !cli.no_spawn && !matches!(cli.command, CliCommand::Shutdown);
    opts.daemon_bin = cli.daemon_bin.clone();

    let mut client = DaemonClient::connect_or_spawn(&opts)
        .await
        .map_err(|e| e.to_string())?;

    match cli.command {
        CliCommand::Status => {
            print_welcome_snapshot(
                client.daemon_pid(),
                client.welcome_seq(),
                client.initial_snapshot(),
                cli.json,
            );
            Ok(())
        }
        CliCommand::Watch => run_watch(&mut client, cli.json)
            .await
            .map_err(|e| e.to_string()),
        other => {
            let cmd = build_command(other)?;
            let (seq, data) = client.request(cmd).await.map_err(|e| e.to_string())?;
            print_response(seq, &data, cli.json);
            Ok(())
        }
    }
}

async fn run_watch(client: &mut DaemonClient, as_json: bool) -> Result<(), ClientError> {
    print_welcome_snapshot(
        client.daemon_pid(),
        client.welcome_seq(),
        client.initial_snapshot(),
        as_json,
    );

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        tokio::select! {
            _ = &mut ctrl_c => break,
            ev = client.next_event() => {
                match ev? {
                    Some((seq, event)) => {
                        let needs_resync = matches!(
                            event,
                            Event::Notice {
                                code: NoticeCode::ClientResyncRequired,
                                ..
                            }
                        );
                        print_event(seq, &event, as_json);
                        if needs_resync {
                            let (snap_seq, data) = client.request(Command::GetSnapshot).await?;
                            if let ResponseData::Snapshot(snap) = data {
                                print_welcome_snapshot(client.daemon_pid(), snap_seq, &snap, as_json);
                            }
                        }
                    }
                    None => break,
                }
            }
        }
    }
    Ok(())
}

fn build_command(cmd: CliCommand) -> Result<Command, String> {
    match cmd {
        CliCommand::Status | CliCommand::Watch => unreachable!(),
        CliCommand::Health => Ok(Command::GetHealthAndTelemetry),
        CliCommand::Auth => Ok(Command::StartOAuthLogin),
        CliCommand::Shutdown => Ok(Command::ShutdownDaemon),
        CliCommand::Play {
            context,
            uris,
            offset,
            position_ms,
            resume_saved,
            no_saved_prefs,
        } => {
            if let Some(ctx) = context {
                Ok(Command::PlayContext {
                    context_uri: ContextUri::from(ctx),
                    offset,
                    position_ms,
                    resume_saved,
                    apply_saved_prefs: !no_saved_prefs,
                })
            } else if !uris.is_empty() {
                Ok(Command::PlayTracks {
                    uris: uris.into_iter().map(TrackUri::from).collect(),
                    offset: offset.unwrap_or(0),
                    position_ms,
                })
            } else {
                Err("play requires either --context <URI> or one or more track URIs".to_owned())
            }
        }
        CliCommand::Pause => Ok(Command::Pause),
        CliCommand::Resume => Ok(Command::Resume),
        CliCommand::Toggle => Ok(Command::TogglePlay),
        CliCommand::Next => Ok(Command::Next),
        CliCommand::Prev => Ok(Command::Prev),
        CliCommand::Seek { position_ms } => Ok(Command::Seek { position_ms }),
        CliCommand::Volume { pct } => Ok(Command::SetVolume { pct }),
        CliCommand::Shuffle { state } => Ok(Command::SetShuffle {
            enabled: state.as_bool(),
        }),
        CliCommand::Repeat { mode } => Ok(Command::SetRepeat { mode: mode.into() }),
        CliCommand::Devices => Ok(Command::ListDevices),
        CliCommand::Claim => Ok(Command::ClaimLocal),
        CliCommand::Transfer {
            device_id,
            no_handoff,
        } => Ok(Command::TransferTo {
            device_id: DeviceId::from(device_id),
            handoff_queue: !no_handoff,
        }),
        CliCommand::Reconcile => Ok(Command::ReconcileNow),
        CliCommand::Snapshots { action } => match action {
            SnapshotSubcommand::List => Ok(Command::ListSessionSnapshots),
            SnapshotSubcommand::Resume { id } => {
                Ok(Command::ResumeSessionSnapshot { id: SnapshotId(id) })
            }
        },
        CliCommand::Queue { action } => match action {
            QueueSubcommand::List { offset, limit } => Ok(Command::GetQueueSlice { offset, limit }),
            QueueSubcommand::Next { uris } => Ok(Command::QueueInsertNext {
                uris: uris.into_iter().map(TrackUri::from).collect(),
            }),
            QueueSubcommand::Append { uris } => Ok(Command::QueueAppend {
                uris: uris.into_iter().map(TrackUri::from).collect(),
            }),
            QueueSubcommand::Remove { indices } => Ok(Command::QueueRemove { indices }),
            QueueSubcommand::Move { from, to } => Ok(Command::QueueMove { from, to }),
            QueueSubcommand::Transform(args) => Ok(Command::QueueTransform {
                ops: args.to_ops()?,
            }),
            QueueSubcommand::LoopManual { state } => Ok(Command::QueueSetLoopManual {
                enabled: state.as_bool(),
            }),
            QueueSubcommand::ClearExternal => Ok(Command::QueueClearExternal),
            QueueSubcommand::Undo => Ok(Command::QueueUndo),
            QueueSubcommand::Redo => Ok(Command::QueueRedo),
            QueueSubcommand::Save { name, public } => {
                Ok(Command::QueueSaveAsPlaylist { name, public })
            }
        },
        CliCommand::Library { action } => match action {
            LibrarySubcommand::Search { query, limit } => {
                Ok(Command::SearchLibrary { query, limit })
            }
            LibrarySubcommand::Playlists => Ok(Command::ListPlaylists),
            LibrarySubcommand::Tracks { playlist_id } => Ok(Command::GetPlaylistTracks {
                playlist_id: PlaylistId::from(playlist_id),
            }),
            LibrarySubcommand::Sync { full } => {
                Ok(Command::TriggerLibrarySync { force_full: full })
            }
            LibrarySubcommand::Lock { playlist_id } => Ok(Command::SetPlaylistLocked {
                playlist_id: PlaylistId::from(playlist_id),
                locked: true,
            }),
            LibrarySubcommand::Unlock { playlist_id } => Ok(Command::SetPlaylistLocked {
                playlist_id: PlaylistId::from(playlist_id),
                locked: false,
            }),
            LibrarySubcommand::Prefs { context_uri } => Ok(Command::GetContextPrefs {
                context_uri: ContextUri::from(context_uri),
            }),
            LibrarySubcommand::SetPrefs {
                context_uri,
                shuffle,
                repeat,
            } => Ok(Command::SetContextPrefs {
                context_uri: ContextUri::from(context_uri),
                prefs: ContextPlaybackPrefs {
                    shuffle: shuffle.as_bool(),
                    repeat: repeat.into(),
                    last_track_uri: None,
                    last_position_ms: 0,
                    has_saved_queue: false,
                },
            }),
        },
        CliCommand::Stage { action } => match action {
            StageSubcommand::Open { playlist_id } => Ok(Command::StageOpen {
                playlist_id: PlaylistId::from(playlist_id),
            }),
            StageSubcommand::Tracks {
                stage_id,
                offset,
                limit,
            } => Ok(Command::StageGetTracks {
                stage_id: StageId(stage_id),
                offset,
                limit,
            }),
            StageSubcommand::Transform { stage_id, ops } => Ok(Command::StageTransform {
                stage_id: StageId(stage_id),
                ops: ops.to_ops()?,
            }),
            StageSubcommand::SetOp {
                stage_id,
                op,
                other_playlist_id,
            } => Ok(Command::StageSetOp {
                stage_id: StageId(stage_id),
                op: op.into(),
                other_playlist_id: PlaylistId::from(other_playlist_id),
            }),
            StageSubcommand::Undo { stage_id } => Ok(Command::StageUndo {
                stage_id: StageId(stage_id),
            }),
            StageSubcommand::Redo { stage_id } => Ok(Command::StageRedo {
                stage_id: StageId(stage_id),
            }),
            StageSubcommand::Diff { stage_id } => Ok(Command::StagePreviewDiff {
                stage_id: StageId(stage_id),
            }),
            StageSubcommand::Commit { stage_id } => Ok(Command::StageCommit {
                stage_id: StageId(stage_id),
            }),
            StageSubcommand::Discard { stage_id } => Ok(Command::StageDiscard {
                stage_id: StageId(stage_id),
            }),
        },
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use protocol::{
        ArtistId, ArtistRef, BuilderOp, ClientFrame, DaemonSnapshot, Endpoint, Event,
        HealthTelemetry, IpcError, IpcListener, LibrarySyncPhase, LibrarySyncState, NoticeCode,
        NoticeLevel, PROTOCOL_VERSION, PlaybackState, PlaybackStatus, QueueSummary, RepeatMode,
        ResponseData, ServerFrame, SortField, SyncState, read_frame, write_frame,
    };

    use super::*;

    static CTL_TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_endpoint(tag: &str) -> Endpoint {
        let n = CTL_TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "smoothie-ctl-test-{}-{n}-{tag}",
            std::process::id()
        ));
        Endpoint::UnixSocket(dir.join("smoothied.sock"))
    }

    fn empty_snapshot() -> DaemonSnapshot {
        DaemonSnapshot {
            sync_state: SyncState::Detached,
            playback: PlaybackState {
                status: PlaybackStatus::Idle,
                is_local_active: false,
                active_device_id: None,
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
                soloist_device_id: None,
                soloist_expires_in_days: None,
                oauth_authenticated: false,
                http_requests_total: 0,
                http_bytes_rx: 0,
                http_429_count: 0,
                background_in_flight: 0,
            },
        }
    }

    #[test]
    fn cli_transform_flags_parse_to_builder_ops() {
        let parsed = Cli::try_parse_from([
            "smoothie-ctl",
            "queue",
            "transform",
            "--keep-artist",
            "art_1:Artist One",
            "--dedupe-smart",
            "--sort",
            "duration",
            "--desc",
            "--shuffle",
            "--preserve-prefix",
            "2",
            "--seed",
            "42",
        ])
        .unwrap();

        let cmd = build_command(parsed.command).unwrap();
        assert_eq!(
            cmd,
            Command::QueueTransform {
                ops: vec![
                    BuilderOp::KeepArtist {
                        artist: ArtistRef {
                            id: Some(ArtistId::from("art_1")),
                            name: "Artist One".to_owned(),
                        },
                    },
                    BuilderOp::DedupeSmart,
                    BuilderOp::Sort {
                        by: SortField::Duration,
                        descending: true,
                    },
                    BuilderOp::Shuffle {
                        preserve_prefix: 2,
                        seed: Some(42),
                    },
                ],
            }
        );
    }

    #[tokio::test]
    async fn daemon_client_buffers_interleaved_events_and_surfaces_daemon_errors() {
        let endpoint = temp_endpoint("client-rpc");
        let mut listener = IpcListener::bind(&endpoint).unwrap();

        let server = tokio::spawn(async move {
            let mut conn = listener.accept().await.unwrap();
            let hello: ClientFrame = read_frame(&mut conn).await.unwrap().unwrap();
            assert!(matches!(
                hello,
                ClientFrame::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    ..
                }
            ));
            write_frame(
                &mut conn,
                &ServerFrame::Welcome {
                    protocol_version: PROTOCOL_VERSION,
                    daemon_pid: 4242,
                    seq: 5,
                    snapshot: Box::new(empty_snapshot()),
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

        let mut opts = ConnectOptions::new(endpoint.clone(), true);
        opts.auto_spawn = false;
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
        if let Endpoint::UnixSocket(path) = endpoint
            && let Some(dir) = path.parent()
        {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}
