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
    AlbumId, ArtistId, ClientError, Command, ConnectOptions, ContextPlaybackPrefs, ContextUri,
    DaemonClient, DeviceId, Event, NoticeCode, Offset, PlaylistId, ResponseData, SnapshotId,
    StageId, TrackUri,
};

use crate::cli::{
    CatalogSubcommand, Cli, CliCommand, HistorySubcommand, LibrarySubcommand, QueueSubcommand,
    SnapshotSubcommand, StageSubcommand,
};
use crate::doctor::{DoctorOptions, DoctorStage, run_doctor};
use crate::format::{print_event, print_response, print_welcome_snapshot};

fn main() -> ExitCode {
    if let Err(err) = preload_from_env_arg() {
        eprintln!("smoothie-ctl: {err}");
        return ExitCode::FAILURE;
    }
    let cli = Cli::parse();
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("smoothie-ctl: failed to start async runtime: {err}");
            return ExitCode::FAILURE;
        }
    };
    match rt.block_on(run(cli)) {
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
        // SAFETY: Called once at process startup before Cli::parse(), constructing the Tokio
        // runtime, or spawning any background threads.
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
        CliCommand::Lyrics {
            track_uri,
            title,
            artist,
            album,
            duration_ms,
            refresh,
        } => {
            let current = client.initial_snapshot().playback.item.as_ref();
            let resolved_uri = track_uri
                .map(TrackUri::from)
                .or_else(|| current.map(|t| t.uri.clone()))
                .ok_or_else(|| {
                    "lyrics requires --track-uri (or an active playing track)".to_owned()
                })?;
            let resolved_title = title
                .or_else(|| current.map(|t| t.name.clone()).filter(|s| !s.is_empty()))
                .ok_or_else(|| "lyrics requires --title (or an active playing track)".to_owned())?;
            let resolved_artist = artist
                .or_else(|| {
                    current
                        .and_then(|t| t.artists.first())
                        .map(|a| a.name.clone())
                        .filter(|s| !s.is_empty())
                })
                .ok_or_else(|| {
                    "lyrics requires --artist (or an active playing track)".to_owned()
                })?;
            let resolved_album = album.or_else(|| {
                current
                    .map(|t| t.album.name.clone())
                    .filter(|s| !s.is_empty())
            });
            let resolved_duration =
                duration_ms.or_else(|| current.map(|t| t.duration_ms).filter(|&d| d > 0));
            let cmd = Command::GetLyrics {
                track_uri: resolved_uri,
                title: resolved_title,
                artist: resolved_artist,
                album: resolved_album,
                duration_ms: resolved_duration,
                force_refresh: refresh,
            };
            let (seq, data) = client.request(cmd).await.map_err(|e| e.to_string())?;
            print_response(seq, &data, cli.json);
            Ok(())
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
        | CliCommand::Doctor { .. }
        | CliCommand::Lyrics { .. } => unreachable!(),
        CliCommand::Health => Ok(Command::GetHealthAndTelemetry),
        CliCommand::Shutdown => Ok(Command::ShutdownDaemon),
        CliCommand::Play {
            context,
            uris,
            offset,
            offset_uri,
            position_ms,
            resume_saved,
            no_saved_prefs,
        } => {
            if let Some(ctx) = context {
                let parsed_offset = match (offset, offset_uri) {
                    (Some(pos), None) => Some(Offset::Position(pos)),
                    (None, Some(uri)) => Some(Offset::Uri(TrackUri::from(uri))),
                    (None, None) => None,
                    (Some(_), Some(_)) => {
                        return Err("cannot specify both --offset and --offset-uri".to_owned());
                    }
                };
                Ok(Command::PlayContext {
                    context_uri: ContextUri::from(ctx),
                    offset: parsed_offset,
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
            LibrarySubcommand::Sync { full, liked } => Ok(Command::TriggerLibrarySync {
                force_full: full,
                force_liked: liked,
            }),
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
            LibrarySubcommand::SavedAlbums { limit, offset } => {
                Ok(Command::GetSavedAlbums { limit, offset })
            }
            LibrarySubcommand::FollowedArtists { limit, after } => {
                Ok(Command::GetFollowedArtists { limit, after })
            }
            LibrarySubcommand::Save { uris } => Ok(Command::SaveToLibrary { uris }),
            LibrarySubcommand::Remove { uris } => Ok(Command::RemoveFromLibrary { uris }),
            LibrarySubcommand::Contains { uris } => Ok(Command::CheckLibraryContains { uris }),
            LibrarySubcommand::UpdatePlaylist {
                playlist_id,
                name,
                description,
                public,
            } => {
                if name.is_none() && description.is_none() && public.is_none() {
                    return Err(
                        "update-playlist requires at least one of --name, --description, or --public"
                            .to_owned(),
                    );
                }
                Ok(Command::UpdatePlaylistDetails {
                    playlist_id: PlaylistId::from(playlist_id),
                    name,
                    description,
                    public,
                })
            }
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
        CliCommand::Profile { refresh } => Ok(Command::GetUserProfile {
            force_refresh: refresh,
        }),
        CliCommand::Art { url } => Ok(Command::GetCoverArt { url }),
        CliCommand::Browse { refresh } => Ok(Command::GetBrowseHome {
            force_refresh: refresh,
        }),
        CliCommand::Catalog { action } => match action {
            CatalogSubcommand::Album { album_id } => Ok(Command::GetAlbum {
                album_id: AlbumId::from(album_id),
            }),
            CatalogSubcommand::Artist { artist_id } => Ok(Command::GetArtist {
                artist_id: ArtistId::from(artist_id),
            }),
            CatalogSubcommand::Playlist { playlist_id } => Ok(Command::GetExternalPlaylist {
                playlist_id: PlaylistId::from(playlist_id),
            }),
            CatalogSubcommand::Track { track_id } => Ok(Command::GetTrack { track_id }),
            CatalogSubcommand::Search { query, limit } => {
                Ok(Command::SearchCatalog { query, limit })
            }
        },
        CliCommand::History { action } => match action {
            HistorySubcommand::Recent { limit } => Ok(Command::GetRecentlyPlayed { limit }),
            HistorySubcommand::TopTracks { range, limit } => Ok(Command::GetTopTracks {
                time_range: range.into(),
                limit,
            }),
            HistorySubcommand::TopArtists { range, limit } => Ok(Command::GetTopArtists {
                time_range: range.into(),
                limit,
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
        assert!(
            Cli::try_parse_from([
                "smoothie-ctl",
                "play",
                "--context",
                "spotify:playlist:1",
                "--offset",
                "0",
                "--offset-uri",
                "spotify:track:1"
            ])
            .is_err()
        );
    }

    #[test]
    fn cli_parses_health_extras_and_play_offset_uri_commands() {
        let cases: &[(&[&str], Command)] = &[
            (&["smoothie-ctl", "health"], Command::GetHealthAndTelemetry),
            (
                &[
                    "smoothie-ctl",
                    "play",
                    "--context",
                    "spotify:playlist:p1",
                    "--offset-uri",
                    "spotify:track:t1",
                ],
                Command::PlayContext {
                    context_uri: ContextUri::from("spotify:playlist:p1"),
                    offset: Some(Offset::Uri(TrackUri::from("spotify:track:t1"))),
                    position_ms: 0,
                    resume_saved: false,
                    apply_saved_prefs: true,
                },
            ),
            (
                &["smoothie-ctl", "profile", "--refresh"],
                Command::GetUserProfile {
                    force_refresh: true,
                },
            ),
            (
                &["smoothie-ctl", "art", "https://img.example/cover.jpg"],
                Command::GetCoverArt {
                    url: "https://img.example/cover.jpg".to_owned(),
                },
            ),
            (
                &["smoothie-ctl", "browse", "--refresh"],
                Command::GetBrowseHome {
                    force_refresh: true,
                },
            ),
            (
                &["smoothie-ctl", "catalog", "album", "alb_1"],
                Command::GetAlbum {
                    album_id: AlbumId::from("alb_1"),
                },
            ),
            (
                &["smoothie-ctl", "catalog", "artist", "art_1"],
                Command::GetArtist {
                    artist_id: ArtistId::from("art_1"),
                },
            ),
            (
                &["smoothie-ctl", "catalog", "playlist", "pl_1"],
                Command::GetExternalPlaylist {
                    playlist_id: PlaylistId::from("pl_1"),
                },
            ),
            (
                &["smoothie-ctl", "catalog", "track", "trk_1"],
                Command::GetTrack {
                    track_id: "trk_1".to_owned(),
                },
            ),
            (
                &["smoothie-ctl", "catalog", "search", "synth", "--limit", "5"],
                Command::SearchCatalog {
                    query: "synth".to_owned(),
                    limit: 5,
                },
            ),
            (
                &["smoothie-ctl", "history", "recent", "--limit", "15"],
                Command::GetRecentlyPlayed { limit: 15 },
            ),
            (
                &[
                    "smoothie-ctl",
                    "history",
                    "top-tracks",
                    "--range",
                    "short",
                    "--limit",
                    "8",
                ],
                Command::GetTopTracks {
                    time_range: smoothie_protocol::TopTimeRange::ShortTerm,
                    limit: 8,
                },
            ),
            (
                &[
                    "smoothie-ctl",
                    "history",
                    "top-artists",
                    "--range",
                    "long",
                    "--limit",
                    "12",
                ],
                Command::GetTopArtists {
                    time_range: smoothie_protocol::TopTimeRange::LongTerm,
                    limit: 12,
                },
            ),
            (
                &[
                    "smoothie-ctl",
                    "library",
                    "saved-albums",
                    "--limit",
                    "10",
                    "--offset",
                    "5",
                ],
                Command::GetSavedAlbums {
                    limit: 10,
                    offset: 5,
                },
            ),
            (
                &[
                    "smoothie-ctl",
                    "library",
                    "followed-artists",
                    "--limit",
                    "10",
                    "--after",
                    "art_9",
                ],
                Command::GetFollowedArtists {
                    limit: 10,
                    after: Some("art_9".to_owned()),
                },
            ),
            (
                &["smoothie-ctl", "library", "save", "spotify:track:t1"],
                Command::SaveToLibrary {
                    uris: vec!["spotify:track:t1".to_owned()],
                },
            ),
            (
                &["smoothie-ctl", "library", "remove", "spotify:track:t1"],
                Command::RemoveFromLibrary {
                    uris: vec!["spotify:track:t1".to_owned()],
                },
            ),
            (
                &[
                    "smoothie-ctl",
                    "library",
                    "contains",
                    "spotify:track:t1",
                    "spotify:track:t2",
                ],
                Command::CheckLibraryContains {
                    uris: vec!["spotify:track:t1".to_owned(), "spotify:track:t2".to_owned()],
                },
            ),
            (
                &[
                    "smoothie-ctl",
                    "library",
                    "update-playlist",
                    "pl_1",
                    "--name",
                    "New Name",
                    "--public",
                    "false",
                ],
                Command::UpdatePlaylistDetails {
                    playlist_id: PlaylistId::from("pl_1"),
                    name: Some("New Name".to_owned()),
                    description: None,
                    public: Some(false),
                },
            ),
        ];

        for (args, expected) in cases {
            let parsed = Cli::try_parse_from(*args).unwrap();
            assert_eq!(build_command(parsed.command).unwrap(), *expected);
        }

        // `update-playlist` must reject empty metadata edits.
        let empty_update =
            Cli::try_parse_from(["smoothie-ctl", "library", "update-playlist", "pl_1"]).unwrap();
        assert!(build_command(empty_update.command).is_err());

        // `lyrics` accepts explicit metadata or zero args (resolved from snapshot at runtime).
        assert!(Cli::try_parse_from(["smoothie-ctl", "lyrics"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "smoothie-ctl",
                "lyrics",
                "--track-uri",
                "spotify:track:t1",
                "--title",
                "Track One",
                "--artist",
                "Artist One",
                "--refresh"
            ])
            .is_ok()
        );
    }

    #[test]
    fn cli_parses_transport_sync_queue_library_and_stage_commands() {
        use smoothie_protocol::{PlaylistSetOp, RepeatMode};

        let cases: &[(&[&str], Command)] = &[
            (&["smoothie-ctl", "shutdown"], Command::ShutdownDaemon),
            (
                &[
                    "smoothie-ctl",
                    "play",
                    "spotify:track:t1",
                    "spotify:track:t2",
                    "--offset",
                    "1",
                    "--position-ms",
                    "5000",
                ],
                Command::PlayTracks {
                    uris: vec![
                        TrackUri::from("spotify:track:t1"),
                        TrackUri::from("spotify:track:t2"),
                    ],
                    offset: 1,
                    position_ms: 5000,
                },
            ),
            (
                &[
                    "smoothie-ctl",
                    "play",
                    "--context",
                    "spotify:playlist:p1",
                    "--offset",
                    "2",
                    "--position-ms",
                    "1500",
                    "--resume-saved",
                    "--no-saved-prefs",
                ],
                Command::PlayContext {
                    context_uri: ContextUri::from("spotify:playlist:p1"),
                    offset: Some(Offset::Position(2)),
                    position_ms: 1500,
                    resume_saved: true,
                    apply_saved_prefs: false,
                },
            ),
            (&["smoothie-ctl", "pause"], Command::Pause),
            (&["smoothie-ctl", "resume"], Command::Resume),
            (&["smoothie-ctl", "toggle"], Command::TogglePlay),
            (&["smoothie-ctl", "next"], Command::Next),
            (&["smoothie-ctl", "prev"], Command::Prev),
            (
                &["smoothie-ctl", "seek", "42000"],
                Command::Seek { position_ms: 42000 },
            ),
            (
                &["smoothie-ctl", "volume", "60"],
                Command::SetVolume { pct: 60 },
            ),
            (
                &["smoothie-ctl", "shuffle", "on"],
                Command::SetShuffle { enabled: true },
            ),
            (
                &["smoothie-ctl", "shuffle", "off"],
                Command::SetShuffle { enabled: false },
            ),
            (
                &["smoothie-ctl", "repeat", "context"],
                Command::SetRepeat {
                    mode: RepeatMode::Context,
                },
            ),
            (
                &["smoothie-ctl", "repeat", "track"],
                Command::SetRepeat {
                    mode: RepeatMode::Track,
                },
            ),
            (
                &["smoothie-ctl", "repeat", "off"],
                Command::SetRepeat {
                    mode: RepeatMode::Off,
                },
            ),
            (&["smoothie-ctl", "devices"], Command::ListDevices),
            (&["smoothie-ctl", "claim"], Command::ClaimLocal),
            (
                &["smoothie-ctl", "transfer", "dev_1"],
                Command::TransferTo {
                    device_id: DeviceId::from("dev_1"),
                    handoff_queue: true,
                },
            ),
            (
                &["smoothie-ctl", "transfer", "dev_1", "--no-handoff"],
                Command::TransferTo {
                    device_id: DeviceId::from("dev_1"),
                    handoff_queue: false,
                },
            ),
            (&["smoothie-ctl", "reconcile"], Command::ReconcileNow),
            (
                &["smoothie-ctl", "snapshots", "list"],
                Command::ListSessionSnapshots,
            ),
            (
                &["smoothie-ctl", "snapshots", "resume", "9"],
                Command::ResumeSessionSnapshot { id: SnapshotId(9) },
            ),
            (
                &[
                    "smoothie-ctl",
                    "queue",
                    "list",
                    "--offset",
                    "4",
                    "--limit",
                    "12",
                ],
                Command::GetQueueSlice {
                    offset: 4,
                    limit: 12,
                },
            ),
            (
                &["smoothie-ctl", "queue", "next", "spotify:track:t1"],
                Command::QueueInsertNext {
                    uris: vec![TrackUri::from("spotify:track:t1")],
                },
            ),
            (
                &["smoothie-ctl", "queue", "append", "spotify:track:t2"],
                Command::QueueAppend {
                    uris: vec![TrackUri::from("spotify:track:t2")],
                },
            ),
            (
                &["smoothie-ctl", "queue", "remove", "0", "3"],
                Command::QueueRemove {
                    indices: vec![0, 3],
                },
            ),
            (
                &["smoothie-ctl", "queue", "move", "2", "0"],
                Command::QueueMove { from: 2, to: 0 },
            ),
            (
                &["smoothie-ctl", "queue", "loop-manual", "on"],
                Command::QueueSetLoopManual { enabled: true },
            ),
            (
                &["smoothie-ctl", "queue", "clear-external"],
                Command::QueueClearExternal,
            ),
            (&["smoothie-ctl", "queue", "undo"], Command::QueueUndo),
            (&["smoothie-ctl", "queue", "redo"], Command::QueueRedo),
            (
                &["smoothie-ctl", "queue", "save", "Synthetic Mix", "--public"],
                Command::QueueSaveAsPlaylist {
                    name: "Synthetic Mix".to_owned(),
                    public: true,
                },
            ),
            (
                &[
                    "smoothie-ctl",
                    "library",
                    "search",
                    "synth",
                    "--limit",
                    "15",
                ],
                Command::SearchLibrary {
                    query: "synth".to_owned(),
                    limit: 15,
                },
            ),
            (
                &["smoothie-ctl", "library", "playlists"],
                Command::ListPlaylists,
            ),
            (
                &["smoothie-ctl", "library", "tracks", "pl_1"],
                Command::GetPlaylistTracks {
                    playlist_id: PlaylistId::from("pl_1"),
                },
            ),
            (
                &["smoothie-ctl", "library", "liked"],
                Command::GetLikedTracks,
            ),
            (
                &["smoothie-ctl", "library", "sync"],
                Command::TriggerLibrarySync {
                    force_full: false,
                    force_liked: false,
                },
            ),
            (
                &["smoothie-ctl", "library", "sync", "--liked"],
                Command::TriggerLibrarySync {
                    force_full: false,
                    force_liked: true,
                },
            ),
            (
                &["smoothie-ctl", "library", "sync", "--full"],
                Command::TriggerLibrarySync {
                    force_full: true,
                    force_liked: false,
                },
            ),
            (
                &["smoothie-ctl", "library", "lock", "pl_1"],
                Command::SetPlaylistLocked {
                    playlist_id: PlaylistId::from("pl_1"),
                    locked: true,
                },
            ),
            (
                &["smoothie-ctl", "library", "unlock", "pl_1"],
                Command::SetPlaylistLocked {
                    playlist_id: PlaylistId::from("pl_1"),
                    locked: false,
                },
            ),
            (
                &["smoothie-ctl", "library", "prefs", "spotify:playlist:p1"],
                Command::GetContextPrefs {
                    context_uri: ContextUri::from("spotify:playlist:p1"),
                },
            ),
            (
                &[
                    "smoothie-ctl",
                    "library",
                    "set-prefs",
                    "spotify:playlist:p1",
                    "--shuffle",
                    "on",
                    "--repeat",
                    "context",
                ],
                Command::SetContextPrefs {
                    context_uri: ContextUri::from("spotify:playlist:p1"),
                    prefs: ContextPlaybackPrefs {
                        shuffle: true,
                        repeat: RepeatMode::Context,
                        last_track_uri: None,
                        last_position_ms: 0,
                        has_saved_queue: false,
                    },
                },
            ),
            (
                &["smoothie-ctl", "stage", "open", "pl_1"],
                Command::StageOpen {
                    playlist_id: PlaylistId::from("pl_1"),
                },
            ),
            (
                &[
                    "smoothie-ctl",
                    "stage",
                    "tracks",
                    "7",
                    "--offset",
                    "5",
                    "--limit",
                    "25",
                ],
                Command::StageGetTracks {
                    stage_id: StageId(7),
                    offset: 5,
                    limit: 25,
                },
            ),
            (
                &["smoothie-ctl", "stage", "transform", "7", "--reverse"],
                Command::StageTransform {
                    stage_id: StageId(7),
                    ops: vec![BuilderOp::Reverse],
                },
            ),
            (
                &["smoothie-ctl", "stage", "set-op", "7", "merge", "pl_2"],
                Command::StageSetOp {
                    stage_id: StageId(7),
                    op: PlaylistSetOp::Merge,
                    other_playlist_id: PlaylistId::from("pl_2"),
                },
            ),
            (
                &["smoothie-ctl", "stage", "set-op", "7", "intersect", "pl_2"],
                Command::StageSetOp {
                    stage_id: StageId(7),
                    op: PlaylistSetOp::Intersect,
                    other_playlist_id: PlaylistId::from("pl_2"),
                },
            ),
            (
                &["smoothie-ctl", "stage", "set-op", "7", "subtract", "pl_2"],
                Command::StageSetOp {
                    stage_id: StageId(7),
                    op: PlaylistSetOp::Subtract,
                    other_playlist_id: PlaylistId::from("pl_2"),
                },
            ),
            (
                &["smoothie-ctl", "stage", "undo", "7"],
                Command::StageUndo {
                    stage_id: StageId(7),
                },
            ),
            (
                &["smoothie-ctl", "stage", "redo", "7"],
                Command::StageRedo {
                    stage_id: StageId(7),
                },
            ),
            (
                &["smoothie-ctl", "stage", "diff", "7"],
                Command::StagePreviewDiff {
                    stage_id: StageId(7),
                },
            ),
            (
                &["smoothie-ctl", "stage", "commit", "7"],
                Command::StageCommit {
                    stage_id: StageId(7),
                },
            ),
            (
                &["smoothie-ctl", "stage", "discard", "7"],
                Command::StageDiscard {
                    stage_id: StageId(7),
                },
            ),
        ];

        for (args, expected) in cases {
            let parsed = Cli::try_parse_from(*args).unwrap();
            assert_eq!(build_command(parsed.command).unwrap(), *expected);
        }

        // Validation errors inside `build_command`.
        let empty_play = Cli::try_parse_from(["smoothie-ctl", "play"]).unwrap();
        assert!(build_command(empty_play.command).is_err());

        let empty_queue_transform =
            Cli::try_parse_from(["smoothie-ctl", "queue", "transform"]).unwrap();
        assert!(build_command(empty_queue_transform.command).is_err());

        let empty_stage_transform =
            Cli::try_parse_from(["smoothie-ctl", "stage", "transform", "1"]).unwrap();
        assert!(build_command(empty_stage_transform.command).is_err());
    }

    #[test]
    fn cli_endpoint_settings_and_remaining_transform_flags() {
        use smoothie_protocol::{AlbumRef, Endpoint};

        let sock =
            Cli::try_parse_from(["smoothie-ctl", "--socket", "/tmp/test.sock", "status"]).unwrap();
        assert_eq!(
            sock.resolve_endpoint(),
            (
                Endpoint::UnixSocket(std::path::PathBuf::from("/tmp/test.sock")),
                true
            )
        );

        let pipe =
            Cli::try_parse_from(["smoothie-ctl", "--pipe", r"\\.\pipe\test", "status"]).unwrap();
        assert_eq!(
            pipe.resolve_endpoint(),
            (Endpoint::NamedPipe(r"\\.\pipe\test".to_owned()), true)
        );

        let def = Cli::try_parse_from(["smoothie-ctl", "status"]).unwrap();
        assert!(!def.resolve_endpoint().1);

        assert!(
            Cli::try_parse_from([
                "smoothie-ctl",
                "--socket",
                "/tmp/a.sock",
                "--pipe",
                "pipe_a",
                "status"
            ])
            .is_err()
        );

        assert!(
            Cli::try_parse_from([
                "smoothie-ctl",
                "settings",
                "--quality",
                "very_high",
                "--normalize",
                "false",
                "--audio-device",
                "default",
                "--initial-volume",
                "75",
                "--cache-size-mb",
                "256",
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from(["smoothie-ctl", "settings", "--initial-volume", "101"]).is_err()
        );

        let parsed = Cli::try_parse_from([
            "smoothie-ctl",
            "queue",
            "transform",
            "--drop-artist",
            "Artist Plain",
            "--keep-album",
            "alb_1:Album One",
            "--drop-album",
            "Album Two",
            "--filter-text",
            "keep token",
            "--drop-text",
            "drop token",
            "--min-ms",
            "60000",
            "--max-ms",
            "300000",
            "--no-explicit",
            "--dedupe-exact",
            "--reverse",
            "--interleave",
            "--slice-start",
            "1",
            "--slice-len",
            "5",
        ])
        .unwrap();
        assert_eq!(
            build_command(parsed.command).unwrap(),
            Command::QueueTransform {
                ops: vec![
                    BuilderOp::DropArtist {
                        artist: ArtistRef {
                            id: None,
                            name: "Artist Plain".to_owned(),
                        },
                    },
                    BuilderOp::KeepAlbum {
                        album: AlbumRef {
                            id: Some(AlbumId::from("alb_1")),
                            name: "Album One".to_owned(),
                        },
                    },
                    BuilderOp::DropAlbum {
                        album: AlbumRef {
                            id: None,
                            name: "Album Two".to_owned(),
                        },
                    },
                    BuilderOp::FilterText {
                        query: "keep token".to_owned(),
                        keep: true,
                    },
                    BuilderOp::FilterText {
                        query: "drop token".to_owned(),
                        keep: false,
                    },
                    BuilderOp::FilterDuration {
                        min_ms: Some(60_000),
                        max_ms: Some(300_000),
                    },
                    BuilderOp::FilterExplicit {
                        allow_explicit: false,
                    },
                    BuilderOp::DedupeExact,
                    BuilderOp::Reverse,
                    BuilderOp::InterleaveByArtist,
                    BuilderOp::Slice {
                        start: 1,
                        len: Some(5),
                    },
                ],
            }
        );
    }
}
