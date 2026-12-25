//! Entrypoint for the thin `smoothie-ctl` CLI client.
//!
//! Depends strictly on `crates/protocol`, communicating with `smoothied` over length-prefixed
//! MessagePack local IPC and spawning the daemon on demand when not already running.

mod cli;
mod doctor;
mod format;

use std::process::ExitCode;

use clap::Parser;
use smoothie_protocol::{
    ClientError, Command, ConnectOptions, ContextPlaybackPrefs, ContextUri, DaemonClient, DeviceId,
    Event, NoticeCode, PlaylistId, ResponseData, SnapshotId, StageId, TrackUri,
};

use crate::cli::{
    Cli, CliCommand, LibrarySubcommand, QueueSubcommand, SnapshotSubcommand, StageSubcommand,
};
use crate::doctor::{DoctorOptions, DoctorStage, run_doctor};
use crate::format::{print_event, print_response, print_welcome_snapshot};

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(err) = preload_from_env_arg() {
        eprintln!("smoothie-ctl: {err}");
        return ExitCode::FAILURE;
    }
    let cli = Cli::parse();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("smoothie-ctl: {err}");
            ExitCode::FAILURE
        }
    }
}

/// Loads `--from-env [PATH]` before `Cli::parse()` so clap `env = ...` defaults and spawned
/// `smoothied` child processes see values from the file.
fn preload_from_env_arg() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "-h" || a == "--help") {
        return Ok(());
    }
    let Some(path) = extract_from_env_path(&args) else {
        return Ok(());
    };
    load_env_file(&path)
}

fn extract_from_env_path(args: &[String]) -> Option<std::path::PathBuf> {
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--" {
            break;
        }
        if arg == "--env-file" {
            return args.get(i + 1).map(std::path::PathBuf::from);
        }
        if let Some(val) = arg.strip_prefix("--env-file=") {
            return Some(std::path::PathBuf::from(val));
        }
        if arg == "--from-env" {
            return Some(std::path::PathBuf::from(".env"));
        }
        i += 1;
    }
    None
}

fn load_env_file(path: &std::path::Path) -> Result<(), String> {
    let contents = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read env file {}: {e}", path.display()))?;
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim();
        let Some((key, val)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let val = unquote_env_value(val.trim());
        if key.is_empty() || val.is_empty() {
            continue;
        }
        // SAFETY: Called once at process startup before Cli::parse() or spawning tasks.
        unsafe {
            std::env::set_var(key, val);
        }
    }
    Ok(())
}

fn unquote_env_value(s: &str) -> &str {
    if s.len() >= 2
        && ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')))
    {
        &s[1..s.len() - 1]
    } else {
        s
    }
}

async fn run(cli: Cli) -> Result<(), String> {
    let (endpoint, custom_endpoint) = cli.resolve_endpoint();
    // Never auto-spawn a brand-new daemon just to shut it down immediately.
    let auto_spawn = !cli.no_spawn && !matches!(cli.command, CliCommand::Shutdown);
    let mut opts = ConnectOptions::new(endpoint, custom_endpoint, auto_spawn, "smoothie-ctl");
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
        CliCommand::Settings {
            quality,
            normalize,
            audio_device,
            initial_volume,
            cache_size_mb,
        } => {
            let has_update = quality.is_some()
                || normalize.is_some()
                || audio_device.is_some()
                || initial_volume.is_some()
                || cache_size_mb.is_some();
            let (seq, current) = client
                .request(Command::GetPlaybackSettings)
                .await
                .map_err(|e| e.to_string())?;
            if !has_update {
                print_response(seq, &current, cli.json);
                return Ok(());
            }
            let mut next = match current {
                smoothie_protocol::ResponseData::PlaybackSettings(s) => s,
                _ => smoothie_protocol::PlaybackSettings::default(),
            };
            if let Some(q) = quality {
                next.quality = q.parse()?;
            }
            if let Some(n) = normalize {
                next.normalize = n;
            }
            if let Some(dev) = audio_device {
                let trimmed = dev.trim();
                next.audio_device = if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("default")
                {
                    None
                } else {
                    Some(trimmed.to_owned())
                };
            }
            if let Some(v) = initial_volume {
                next.initial_volume = v;
            }
            if let Some(mb) = cache_size_mb {
                next.cache_size_mb = mb;
            }
            let (reply_seq, data) = client
                .request(Command::SetPlaybackSettings { settings: next })
                .await
                .map_err(|e| e.to_string())?;
            print_response(reply_seq, &data, cli.json);
            Ok(())
        }
        CliCommand::Watch => run_watch(&mut client, cli.json)
            .await
            .map_err(|e| e.to_string()),
        CliCommand::Auth {
            client_id,
            redirect_uri,
            no_wait,
            force,
        } => {
            run_auth(
                &mut client,
                client_id,
                redirect_uri,
                no_wait,
                force,
                cli.json,
            )
            .await
        }
        CliCommand::Doctor {
            stage,
            live_playback,
            remote_device,
            no_fail_exit,
        } => {
            let stages = match stage {
                Some(raw) => DoctorStage::parse_list(&raw)?,
                None if live_playback => DoctorStage::ALL.to_vec(),
                None => DoctorStage::SAFE_DEFAULT.to_vec(),
            };
            run_doctor(
                client,
                DoctorOptions {
                    stages,
                    remote_device,
                    as_json: cli.json,
                    no_fail_exit,
                },
            )
            .await
        }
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

async fn run_auth(
    client: &mut DaemonClient,
    client_id: Option<String>,
    redirect_uri: Option<String>,
    no_wait: bool,
    force: bool,
    as_json: bool,
) -> Result<(), String> {
    if !force && client.initial_snapshot().health.oauth_authenticated {
        if as_json {
            println!(
                "{}",
                serde_json::json!({
                    "authenticated": true,
                    "message": "Already authenticated with Spotify OAuth"
                })
            );
        } else {
            println!("Already authenticated with Spotify OAuth (pass --force to re-authenticate).");
        }
        return Ok(());
    }

    let (seq, data) = client
        .request(Command::StartOAuthLogin {
            client_id,
            redirect_uri,
        })
        .await
        .map_err(|e| e.to_string())?;
    print_response(seq, &data, as_json);

    if no_wait {
        return Ok(());
    }

    if !as_json {
        eprintln!("Waiting for Spotify browser callback (Ctrl+C to cancel)...");
    }

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        tokio::select! {
            _ = &mut ctrl_c => {
                return Err("authentication cancelled".to_owned());
            }
            ev = client.next_event() => {
                match ev.map_err(|e| e.to_string())? {
                    Some((ev_seq, Event::Notice {
                        level: smoothie_protocol::NoticeLevel::Info,
                        code: NoticeCode::AuthRequired,
                        message,
                        ..
                    })) => {
                        if as_json {
                            print_event(
                                ev_seq,
                                &Event::Notice {
                                    level: smoothie_protocol::NoticeLevel::Info,
                                    code: NoticeCode::AuthRequired,
                                    message,
                                    retry_after_secs: None,
                                },
                                true,
                            );
                        } else {
                            println!("{message}");
                        }
                        return Ok(());
                    }
                    Some((ev_seq, Event::Notice {
                        level: smoothie_protocol::NoticeLevel::Error,
                        code: NoticeCode::AuthRequired,
                        message,
                        ..
                    })) => {
                        if as_json {
                            print_event(
                                ev_seq,
                                &Event::Notice {
                                    level: smoothie_protocol::NoticeLevel::Error,
                                    code: NoticeCode::AuthRequired,
                                    message: message.clone(),
                                    retry_after_secs: None,
                                },
                                true,
                            );
                        }
                        return Err(message);
                    }
                    Some(_) => {}
                    None => {
                        return Err("daemon disconnected before authentication finished".to_owned());
                    }
                }
            }
        }
    }
}

fn build_command(cmd: CliCommand) -> Result<Command, String> {
    match cmd {
        CliCommand::Status
        | CliCommand::Settings { .. }
        | CliCommand::Watch
        | CliCommand::Auth { .. }
        | CliCommand::Doctor { .. } => unreachable!(),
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
                    offset: offset.map(smoothie_protocol::Offset::Position),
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
            LibrarySubcommand::Liked => Ok(Command::GetLikedTracks),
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

#[cfg(test)]
mod tests {
    use smoothie_protocol::{ArtistId, ArtistRef, BuilderOp, SortField};

    use super::*;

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

    #[test]
    fn from_env_and_env_file_flags_parse_before_or_after_subcommand() {
        let before = Cli::try_parse_from(["smoothie-ctl", "--from-env", "auth"]).unwrap();
        assert!(before.from_env);
        assert!(matches!(before.command, CliCommand::Auth { .. }));

        let after = Cli::try_parse_from(["smoothie-ctl", "auth", "--from-env"]).unwrap();
        assert!(after.from_env);

        assert_eq!(
            extract_from_env_path(&["--from-env".to_owned(), "auth".to_owned()]),
            Some(std::path::PathBuf::from(".env"))
        );
        assert_eq!(
            extract_from_env_path(&[
                "auth".to_owned(),
                "--env-file".to_owned(),
                "custom.env".to_owned(),
            ]),
            Some(std::path::PathBuf::from("custom.env"))
        );

        // Mutually exclusive / dependent option guards.
        assert!(
            Cli::try_parse_from(["smoothie-ctl", "--from-env", "--env-file", "a", "status"])
                .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "smoothie-ctl",
                "doctor",
                "--stage",
                "all",
                "--live-playback"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "smoothie-ctl",
                "play",
                "--context",
                "spotify:playlist:1",
                "spotify:track:1"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from(["smoothie-ctl", "play", "--resume-saved", "spotify:track:1"])
                .is_err()
        );
        assert!(Cli::try_parse_from(["smoothie-ctl", "volume", "101"]).is_err());
        assert!(Cli::try_parse_from(["smoothie-ctl", "queue", "transform", "--desc"]).is_err());
        assert!(
            Cli::try_parse_from(["smoothie-ctl", "queue", "transform", "--seed", "1"]).is_err()
        );
        assert!(
            Cli::try_parse_from(["smoothie-ctl", "queue", "transform", "--slice-len", "5"])
                .is_err()
        );
    }
}
