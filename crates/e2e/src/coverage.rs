//! Compile-time exhaustive registry mapping every `smoothie_protocol::Command` variant to its
//! owning live E2E test (or explicit interactive-only exemption).
//!
//! Adding a new `Command` variant in `crates/protocol` fails to compile here until it is assigned
//! to a live E2E test and verified by this module's offline audit tests.

use smoothie_protocol::Command;

/// Coverage status for one `smoothie_protocol::Command` variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandCoverage {
    /// Exercised in an ignored live Spotify + Soloist test under `crates/e2e/tests/{suite}`.
    LiveE2e {
        suite: &'static str,
        test: &'static str,
        /// Optional `LiveSession` helper method in `src/live.rs` that sends this command on the
        /// test's behalf (`None` means `Command::<Variant>` is sent directly in `suite`).
        harness_helper: Option<&'static str>,
    },
    /// Cannot run unattended because it requires interactive external user action.
    InteractiveOnly { reason: &'static str },
}

const fn live(suite: &'static str, test: &'static str) -> CommandCoverage {
    CommandCoverage::LiveE2e {
        suite,
        test,
        harness_helper: None,
    }
}

const fn live_via(
    suite: &'static str,
    test: &'static str,
    harness_helper: &'static str,
) -> CommandCoverage {
    CommandCoverage::LiveE2e {
        suite,
        test,
        harness_helper: Some(harness_helper),
    }
}

/// Maps every `smoothie_protocol::Command` variant to its owning live E2E test.
///
/// Do not add a wildcard `_ =>` arm: compile-time exhaustiveness enforces coverage for new
/// protocol commands.
pub fn command_coverage(cmd: &Command) -> CommandCoverage {
    match cmd {
        // --- System & Auth ---
        Command::GetSnapshot => live_via(
            "live_playback.rs",
            "play_tracks_pause_and_resume",
            ".snapshot()",
        ),
        Command::GetHealthAndTelemetry => live_via(
            "live_queue.rs",
            "local_queue_edits_stay_zero_http_until_flush",
            ".http_requests_total()",
        ),
        Command::GetPlaybackSettings => live(
            "live_playback.rs",
            "playback_settings_persist_and_apply_to_soloist",
        ),
        Command::SetPlaybackSettings { .. } => live(
            "live_playback.rs",
            "playback_settings_persist_and_apply_to_soloist",
        ),
        Command::GetUserProfile { .. } => {
            live("live_extras.rs", "user_profile_caches_and_force_refreshes")
        }
        Command::GetCoverArt { .. } => {
            live("live_extras.rs", "cover_art_downloads_and_hits_disk_cache")
        }
        Command::GetLyrics { .. } => live(
            "live_extras.rs",
            "lyrics_queries_lrclib_and_caches_in_sqlite",
        ),
        Command::GetBrowseHome { .. } => live(
            "live_extras.rs",
            "browse_home_aggregates_shelves_and_caches",
        ),
        Command::GetAlbum { .. } => live(
            "live_extras.rs",
            "catalog_detail_and_search_respect_personal_tier_limits",
        ),
        Command::GetArtist { .. } => live(
            "live_extras.rs",
            "catalog_detail_and_search_respect_personal_tier_limits",
        ),
        Command::GetExternalPlaylist { .. } => live(
            "live_extras.rs",
            "catalog_detail_and_search_respect_personal_tier_limits",
        ),
        Command::GetTrack { .. } => live(
            "live_extras.rs",
            "catalog_detail_and_search_respect_personal_tier_limits",
        ),
        Command::SearchCatalog { .. } => live(
            "live_extras.rs",
            "catalog_detail_and_search_respect_personal_tier_limits",
        ),
        Command::GetRecentlyPlayed { .. } => live(
            "live_extras.rs",
            "history_collections_library_mutations_and_playlist_details",
        ),
        Command::GetTopTracks { .. } => live(
            "live_extras.rs",
            "history_collections_library_mutations_and_playlist_details",
        ),
        Command::GetTopArtists { .. } => live(
            "live_extras.rs",
            "history_collections_library_mutations_and_playlist_details",
        ),
        Command::GetSavedAlbums { .. } => live(
            "live_extras.rs",
            "history_collections_library_mutations_and_playlist_details",
        ),
        Command::GetFollowedArtists { .. } => live(
            "live_extras.rs",
            "history_collections_library_mutations_and_playlist_details",
        ),
        Command::SaveToLibrary { .. } => live(
            "live_extras.rs",
            "history_collections_library_mutations_and_playlist_details",
        ),
        Command::RemoveFromLibrary { .. } => live(
            "live_extras.rs",
            "history_collections_library_mutations_and_playlist_details",
        ),
        Command::CheckLibraryContains { .. } => live(
            "live_extras.rs",
            "history_collections_library_mutations_and_playlist_details",
        ),
        Command::UpdatePlaylistDetails { .. } => live(
            "live_extras.rs",
            "history_collections_library_mutations_and_playlist_details",
        ),
        Command::StartOAuthLogin { .. } => CommandCoverage::InteractiveOnly {
            reason: "requires interactive Spotify browser OAuth PKCE callback",
        },
        Command::ShutdownDaemon => live_via(
            "live_playback.rs",
            "play_tracks_pause_and_resume",
            ".shutdown()",
        ),

        // --- Transport ---
        Command::PlayTracks { .. } => live(
            "live_sync.rs",
            "session_snapshot_resumes_saved_track_and_position",
        ),
        Command::PlayContext { .. } => live(
            "live_playback.rs",
            "shuffle_and_repeat_stay_in_sync_with_spotify",
        ),
        Command::Pause => live("live_playback.rs", "play_tracks_pause_and_resume"),
        Command::Resume => live("live_playback.rs", "play_tracks_pause_and_resume"),
        Command::TogglePlay => live("live_playback.rs", "play_tracks_pause_and_resume"),
        Command::Next => live("live_playback.rs", "next_and_prev_step_between_tracks"),
        Command::Prev => live("live_playback.rs", "next_and_prev_step_between_tracks"),
        Command::Seek { .. } => live("live_playback.rs", "seek_updates_spotify_progress"),
        Command::SetVolume { .. } => live("live_playback.rs", "volume_updates_active_soloist"),
        Command::SetShuffle { .. } => live(
            "live_playback.rs",
            "shuffle_and_repeat_stay_in_sync_with_spotify",
        ),
        Command::SetRepeat { .. } => live(
            "live_playback.rs",
            "shuffle_and_repeat_stay_in_sync_with_spotify",
        ),

        // --- Sync & Devices ---
        Command::ListDevices => live("live_sync.rs", "list_devices_matches_spotify_connect"),
        Command::ClaimLocal => live("live_sync.rs", "transfer_to_remote_and_claim_local"),
        Command::TransferTo { .. } => live(
            "live_sync.rs",
            "session_snapshot_resumes_saved_track_and_position",
        ),
        Command::ReconcileNow => live(
            "live_sync.rs",
            "reconcile_converges_external_spotify_changes",
        ),
        Command::ListSessionSnapshots => live(
            "live_sync.rs",
            "session_snapshot_resumes_saved_track_and_position",
        ),
        Command::ResumeSessionSnapshot { .. } => live(
            "live_sync.rs",
            "session_snapshot_resumes_saved_track_and_position",
        ),

        // --- Queue ---
        Command::GetQueueSlice { .. } => live(
            "live_queue.rs",
            "local_queue_edits_stay_zero_http_until_flush",
        ),
        Command::QueueInsertNext { .. } => live(
            "live_queue.rs",
            "local_queue_edits_stay_zero_http_until_flush",
        ),
        Command::QueueAppend { .. } => live(
            "live_queue.rs",
            "local_queue_edits_stay_zero_http_until_flush",
        ),
        Command::QueueRemove { .. } => live(
            "live_queue.rs",
            "local_queue_edits_stay_zero_http_until_flush",
        ),
        Command::QueueMove { .. } => live(
            "live_queue.rs",
            "local_queue_edits_stay_zero_http_until_flush",
        ),
        Command::QueueTransform { .. } => live(
            "live_queue.rs",
            "local_queue_edits_stay_zero_http_until_flush",
        ),
        Command::QueueSetLoopManual { .. } => live(
            "live_queue.rs",
            "loop_manual_repeats_manual_layer_without_context",
        ),
        Command::QueueClearExternal => live(
            "live_queue.rs",
            "clear_external_drains_spotify_queue_and_restores_track",
        ),
        Command::QueueUndo => live(
            "live_queue.rs",
            "local_queue_edits_stay_zero_http_until_flush",
        ),
        Command::QueueRedo => live(
            "live_queue.rs",
            "local_queue_edits_stay_zero_http_until_flush",
        ),
        Command::QueueSaveAsPlaylist { .. } => live(
            "live_queue.rs",
            "save_queue_as_playlist_creates_real_playlist",
        ),

        // --- Library (Local SQLite) ---
        Command::SearchLibrary { .. } => live(
            "live_library_stage.rs",
            "delta_library_sync_and_offline_search",
        ),
        Command::ListPlaylists => live(
            "live_library_stage.rs",
            "delta_library_sync_and_offline_search",
        ),
        Command::GetPlaylistTracks { .. } => live(
            "live_library_stage.rs",
            "delta_library_sync_and_offline_search",
        ),
        Command::GetLikedTracks => live(
            "live_library_stage.rs",
            "delta_library_sync_and_offline_search",
        ),
        Command::TriggerLibrarySync { .. } => live_via(
            "live_library_stage.rs",
            "delta_library_sync_and_offline_search",
            ".trigger_and_wait_library_sync(",
        ),
        Command::SetPlaylistLocked { .. } => live(
            "live_library_stage.rs",
            "locked_playlist_rejects_stage_commit_locally",
        ),
        Command::GetContextPrefs { .. } => {
            live("live_library_stage.rs", "context_prefs_and_saved_resume")
        }
        Command::SetContextPrefs { .. } => {
            live("live_library_stage.rs", "context_prefs_and_saved_resume")
        }

        // --- Playlist Staging ---
        Command::StageOpen { .. } => live(
            "live_library_stage.rs",
            "stage_transform_undo_redo_preview_and_commit",
        ),
        Command::StageGetTracks { .. } => live(
            "live_library_stage.rs",
            "stage_transform_undo_redo_preview_and_commit",
        ),
        Command::StageTransform { .. } => live(
            "live_library_stage.rs",
            "stage_transform_undo_redo_preview_and_commit",
        ),
        Command::StageSetOp { .. } => live(
            "live_library_stage.rs",
            "stage_set_op_merge_intersect_subtract_and_commit",
        ),
        Command::StageUndo { .. } => live(
            "live_library_stage.rs",
            "stage_transform_undo_redo_preview_and_commit",
        ),
        Command::StageRedo { .. } => live(
            "live_library_stage.rs",
            "stage_transform_undo_redo_preview_and_commit",
        ),
        Command::StagePreviewDiff { .. } => live(
            "live_library_stage.rs",
            "stage_transform_undo_redo_preview_and_commit",
        ),
        Command::StageCommit { .. } => live(
            "live_library_stage.rs",
            "stage_transform_undo_redo_preview_and_commit",
        ),
        Command::StageDiscard { .. } => live(
            "live_library_stage.rs",
            "stage_transform_undo_redo_preview_and_commit",
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::fs;
    use std::mem::discriminant;
    use std::path::Path;

    use smoothie_protocol::{
        AlbumId, ArtistId, BuilderOp, ContextPlaybackPrefs, ContextUri, DeviceId, PlaybackSettings,
        PlaylistId, PlaylistSetOp, RepeatMode, SnapshotId, StageId, TopTimeRange, TrackUri,
    };

    use super::*;

    fn command_variant_name(cmd: &Command) -> &'static str {
        match cmd {
            Command::GetSnapshot => "GetSnapshot",
            Command::GetHealthAndTelemetry => "GetHealthAndTelemetry",
            Command::GetPlaybackSettings => "GetPlaybackSettings",
            Command::SetPlaybackSettings { .. } => "SetPlaybackSettings",
            Command::GetUserProfile { .. } => "GetUserProfile",
            Command::GetCoverArt { .. } => "GetCoverArt",
            Command::GetLyrics { .. } => "GetLyrics",
            Command::GetBrowseHome { .. } => "GetBrowseHome",
            Command::GetAlbum { .. } => "GetAlbum",
            Command::GetArtist { .. } => "GetArtist",
            Command::GetExternalPlaylist { .. } => "GetExternalPlaylist",
            Command::GetTrack { .. } => "GetTrack",
            Command::SearchCatalog { .. } => "SearchCatalog",
            Command::GetRecentlyPlayed { .. } => "GetRecentlyPlayed",
            Command::GetTopTracks { .. } => "GetTopTracks",
            Command::GetTopArtists { .. } => "GetTopArtists",
            Command::GetSavedAlbums { .. } => "GetSavedAlbums",
            Command::GetFollowedArtists { .. } => "GetFollowedArtists",
            Command::SaveToLibrary { .. } => "SaveToLibrary",
            Command::RemoveFromLibrary { .. } => "RemoveFromLibrary",
            Command::CheckLibraryContains { .. } => "CheckLibraryContains",
            Command::UpdatePlaylistDetails { .. } => "UpdatePlaylistDetails",
            Command::StartOAuthLogin { .. } => "StartOAuthLogin",
            Command::ShutdownDaemon => "ShutdownDaemon",
            Command::PlayTracks { .. } => "PlayTracks",
            Command::PlayContext { .. } => "PlayContext",
            Command::Pause => "Pause",
            Command::Resume => "Resume",
            Command::TogglePlay => "TogglePlay",
            Command::Next => "Next",
            Command::Prev => "Prev",
            Command::Seek { .. } => "Seek",
            Command::SetVolume { .. } => "SetVolume",
            Command::SetShuffle { .. } => "SetShuffle",
            Command::SetRepeat { .. } => "SetRepeat",
            Command::ListDevices => "ListDevices",
            Command::ClaimLocal => "ClaimLocal",
            Command::TransferTo { .. } => "TransferTo",
            Command::ReconcileNow => "ReconcileNow",
            Command::ListSessionSnapshots => "ListSessionSnapshots",
            Command::ResumeSessionSnapshot { .. } => "ResumeSessionSnapshot",
            Command::GetQueueSlice { .. } => "GetQueueSlice",
            Command::QueueInsertNext { .. } => "QueueInsertNext",
            Command::QueueAppend { .. } => "QueueAppend",
            Command::QueueRemove { .. } => "QueueRemove",
            Command::QueueMove { .. } => "QueueMove",
            Command::QueueTransform { .. } => "QueueTransform",
            Command::QueueSetLoopManual { .. } => "QueueSetLoopManual",
            Command::QueueClearExternal => "QueueClearExternal",
            Command::QueueUndo => "QueueUndo",
            Command::QueueRedo => "QueueRedo",
            Command::QueueSaveAsPlaylist { .. } => "QueueSaveAsPlaylist",
            Command::SearchLibrary { .. } => "SearchLibrary",
            Command::ListPlaylists => "ListPlaylists",
            Command::GetPlaylistTracks { .. } => "GetPlaylistTracks",
            Command::GetLikedTracks => "GetLikedTracks",
            Command::TriggerLibrarySync { .. } => "TriggerLibrarySync",
            Command::SetPlaylistLocked { .. } => "SetPlaylistLocked",
            Command::GetContextPrefs { .. } => "GetContextPrefs",
            Command::SetContextPrefs { .. } => "SetContextPrefs",
            Command::StageOpen { .. } => "StageOpen",
            Command::StageGetTracks { .. } => "StageGetTracks",
            Command::StageTransform { .. } => "StageTransform",
            Command::StageSetOp { .. } => "StageSetOp",
            Command::StageUndo { .. } => "StageUndo",
            Command::StageRedo { .. } => "StageRedo",
            Command::StagePreviewDiff { .. } => "StagePreviewDiff",
            Command::StageCommit { .. } => "StageCommit",
            Command::StageDiscard { .. } => "StageDiscard",
        }
    }

    fn synthetic_sample_commands() -> Vec<Command> {
        vec![
            Command::GetSnapshot,
            Command::GetHealthAndTelemetry,
            Command::GetPlaybackSettings,
            Command::SetPlaybackSettings {
                settings: PlaybackSettings::default(),
            },
            Command::GetUserProfile {
                force_refresh: false,
            },
            Command::GetCoverArt {
                url: "https://img.example/synthetic.jpg".to_owned(),
            },
            Command::GetLyrics {
                track_uri: TrackUri::from("spotify:track:syn1"),
                title: "Synthetic Track".to_owned(),
                artist: "Synthetic Artist".to_owned(),
                album: None,
                duration_ms: None,
                force_refresh: false,
            },
            Command::GetBrowseHome {
                force_refresh: false,
            },
            Command::GetAlbum {
                album_id: AlbumId::from("alb_syn1"),
            },
            Command::GetArtist {
                artist_id: ArtistId::from("art_syn1"),
            },
            Command::GetExternalPlaylist {
                playlist_id: PlaylistId::from("pl_syn1"),
            },
            Command::GetTrack {
                track_id: "trk_syn1".to_owned(),
            },
            Command::SearchCatalog {
                query: "synthetic".to_owned(),
                limit: 10,
            },
            Command::GetRecentlyPlayed { limit: 10 },
            Command::GetTopTracks {
                time_range: TopTimeRange::ShortTerm,
                limit: 10,
            },
            Command::GetTopArtists {
                time_range: TopTimeRange::ShortTerm,
                limit: 10,
            },
            Command::GetSavedAlbums {
                limit: 10,
                offset: 0,
            },
            Command::GetFollowedArtists {
                limit: 10,
                after: None,
            },
            Command::SaveToLibrary {
                uris: vec!["spotify:track:syn1".to_owned()],
            },
            Command::RemoveFromLibrary {
                uris: vec!["spotify:track:syn1".to_owned()],
            },
            Command::CheckLibraryContains {
                uris: vec!["spotify:track:syn1".to_owned()],
            },
            Command::UpdatePlaylistDetails {
                playlist_id: PlaylistId::from("pl_syn1"),
                name: Some("Synthetic".to_owned()),
                description: None,
                public: Some(false),
            },
            Command::StartOAuthLogin {
                client_id: None,
                redirect_uri: None,
            },
            Command::ShutdownDaemon,
            Command::PlayTracks {
                uris: vec![TrackUri::from("spotify:track:syn1")],
                offset: 0,
                position_ms: 0,
            },
            Command::PlayContext {
                context_uri: ContextUri::from("spotify:playlist:pl_syn1"),
                offset: None,
                position_ms: 0,
                resume_saved: false,
                apply_saved_prefs: true,
            },
            Command::Pause,
            Command::Resume,
            Command::TogglePlay,
            Command::Next,
            Command::Prev,
            Command::Seek { position_ms: 0 },
            Command::SetVolume { pct: 0 },
            Command::SetShuffle { enabled: false },
            Command::SetRepeat {
                mode: RepeatMode::Off,
            },
            Command::ListDevices,
            Command::ClaimLocal,
            Command::TransferTo {
                device_id: DeviceId::from("dev_syn1"),
                handoff_queue: true,
            },
            Command::ReconcileNow,
            Command::ListSessionSnapshots,
            Command::ResumeSessionSnapshot { id: SnapshotId(1) },
            Command::GetQueueSlice {
                offset: 0,
                limit: 10,
            },
            Command::QueueInsertNext {
                uris: vec![TrackUri::from("spotify:track:syn1")],
            },
            Command::QueueAppend {
                uris: vec![TrackUri::from("spotify:track:syn1")],
            },
            Command::QueueRemove { indices: vec![0] },
            Command::QueueMove { from: 1, to: 0 },
            Command::QueueTransform {
                ops: vec![BuilderOp::Reverse],
            },
            Command::QueueSetLoopManual { enabled: true },
            Command::QueueClearExternal,
            Command::QueueUndo,
            Command::QueueRedo,
            Command::QueueSaveAsPlaylist {
                name: "Synthetic".to_owned(),
                public: false,
            },
            Command::SearchLibrary {
                query: "synthetic".to_owned(),
                limit: 10,
            },
            Command::ListPlaylists,
            Command::GetPlaylistTracks {
                playlist_id: PlaylistId::from("pl_syn1"),
            },
            Command::GetLikedTracks,
            Command::TriggerLibrarySync {
                force_full: false,
                force_liked: false,
            },
            Command::SetPlaylistLocked {
                playlist_id: PlaylistId::from("pl_syn1"),
                locked: true,
            },
            Command::GetContextPrefs {
                context_uri: ContextUri::from("spotify:playlist:pl_syn1"),
            },
            Command::SetContextPrefs {
                context_uri: ContextUri::from("spotify:playlist:pl_syn1"),
                prefs: ContextPlaybackPrefs {
                    shuffle: false,
                    repeat: RepeatMode::Off,
                    last_track_uri: None,
                    last_position_ms: 0,
                    has_saved_queue: false,
                },
            },
            Command::StageOpen {
                playlist_id: PlaylistId::from("pl_syn1"),
            },
            Command::StageGetTracks {
                stage_id: StageId(1),
                offset: 0,
                limit: 10,
            },
            Command::StageTransform {
                stage_id: StageId(1),
                ops: vec![BuilderOp::Reverse],
            },
            Command::StageSetOp {
                stage_id: StageId(1),
                op: PlaylistSetOp::Merge,
                other_playlist_id: PlaylistId::from("pl_syn2"),
            },
            Command::StageUndo {
                stage_id: StageId(1),
            },
            Command::StageRedo {
                stage_id: StageId(1),
            },
            Command::StagePreviewDiff {
                stage_id: StageId(1),
            },
            Command::StageCommit {
                stage_id: StageId(1),
            },
            Command::StageDiscard {
                stage_id: StageId(1),
            },
        ]
    }

    fn parse_protocol_command_variants(src: &str) -> HashSet<String> {
        let enum_start = src
            .find("pub enum Command")
            .expect("find `pub enum Command` in protocol/src/command.rs");
        let open_brace = enum_start
            + src[enum_start..]
                .find('{')
                .expect("find `{` for `pub enum Command`");

        let mut variants = HashSet::new();
        let mut depth = 0usize;
        for line in src[open_brace..].lines() {
            let code = line.split("//").next().unwrap_or("");
            let trimmed = code.trim();
            if depth == 1 && !trimmed.is_empty() && !trimmed.starts_with('#') {
                let ident: String = trimmed
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect();
                if !ident.is_empty() && ident.chars().next().is_some_and(char::is_uppercase) {
                    variants.insert(ident);
                }
            }
            for ch in code.chars() {
                match ch {
                    '{' => depth += 1,
                    '}' => {
                        depth = depth.saturating_sub(1);
                        if depth == 0 {
                            return variants;
                        }
                    }
                    _ => {}
                }
            }
        }
        panic!("unterminated `pub enum Command` block in protocol/src/command.rs");
    }

    /// Extracts `(start_byte, body_slice)` for the function starting at `fn_sig`, stopping at its
    /// matching closing brace while ignoring braces inside line comments and string literals.
    fn extract_fn_body<'a>(src: &'a str, fn_sig: &str) -> Option<(usize, &'a str)> {
        let fn_start = src.find(fn_sig)?;
        let bytes = src.as_bytes();

        // Advance past the parameter list `(...)` to locate the opening `{` of the body.
        let mut i = fn_start + fn_sig.len() - 1;
        let mut paren_depth = 0usize;
        while i < bytes.len() {
            match bytes[i] {
                b'(' => paren_depth += 1,
                b')' => {
                    paren_depth = paren_depth.saturating_sub(1);
                    if paren_depth == 0 {
                        i += 1;
                        break;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        while i < bytes.len() && bytes[i] != b'{' {
            i += 1;
        }
        if i >= bytes.len() {
            return None;
        }

        let mut brace_depth = 0usize;
        let mut in_string = false;
        let mut escaped = false;
        let mut in_line_comment = false;

        while i < bytes.len() {
            let b = bytes[i];
            if in_line_comment {
                if b == b'\n' {
                    in_line_comment = false;
                }
                i += 1;
                continue;
            }
            if in_string {
                if escaped {
                    escaped = false;
                } else if b == b'\\' {
                    escaped = true;
                } else if b == b'"' {
                    in_string = false;
                }
                i += 1;
                continue;
            }
            if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                in_line_comment = true;
                i += 2;
                continue;
            }
            if b == b'"' {
                in_string = true;
                i += 1;
                continue;
            }
            if b == b'{' {
                brace_depth += 1;
            } else if b == b'}' {
                brace_depth = brace_depth.saturating_sub(1);
                if brace_depth == 0 {
                    return Some((fn_start, &src[fn_start..=i]));
                }
            }
            i += 1;
        }
        None
    }

    fn contains_command_variant(body: &str, variant: &str) -> bool {
        let token = format!("Command::{variant}");
        let mut offset = 0;
        while let Some(pos) = body[offset..].find(&token) {
            let end = offset + pos + token.len();
            let next_is_ident = body
                .as_bytes()
                .get(end)
                .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
            if !next_is_ident {
                return true;
            }
            offset = end;
        }
        false
    }

    fn helper_method_name(helper: &str) -> &str {
        helper
            .strip_prefix('.')
            .and_then(|s| s.split('(').next())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| panic!("invalid harness_helper syntax: {helper:?}"))
    }

    #[test]
    fn every_registered_command_points_to_a_real_live_test_and_invocation() {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let live_harness_src =
            fs::read_to_string(manifest_dir.join("src").join("live.rs")).expect("read src/live.rs");
        let protocol_command_src = fs::read_to_string(
            manifest_dir
                .join("..")
                .join("protocol")
                .join("src")
                .join("command.rs"),
        )
        .expect("read crates/protocol/src/command.rs");

        let commands = synthetic_sample_commands();
        let protocol_variants = parse_protocol_command_variants(&protocol_command_src);
        let sampled_variants: HashSet<String> = commands
            .iter()
            .map(|c| command_variant_name(c).to_owned())
            .collect();
        assert_eq!(
            sampled_variants, protocol_variants,
            "synthetic_sample_commands() is out of sync with crates/protocol/src/command.rs"
        );

        let mut seen_discriminants = HashSet::new();
        let mut suite_sources: HashMap<&'static str, String> = HashMap::new();
        let mut interactive_only = Vec::new();

        for cmd in &commands {
            let variant = command_variant_name(cmd);
            assert!(
                seen_discriminants.insert(discriminant(cmd)),
                "duplicate Command variant in synthetic_sample_commands: {variant}"
            );

            match command_coverage(cmd) {
                CommandCoverage::LiveE2e {
                    suite,
                    test,
                    harness_helper,
                } => {
                    let src = suite_sources.entry(suite).or_insert_with(|| {
                        let path = manifest_dir.join("tests").join(suite);
                        fs::read_to_string(&path).unwrap_or_else(|e| {
                            panic!(
                                "coverage registry points to missing suite {}: {e}",
                                path.display()
                            )
                        })
                    });

                    let fn_sig = format!("async fn {test}(");
                    let (fn_start, test_body) =
                        extract_fn_body(src, &fn_sig).unwrap_or_else(|| {
                            panic!(
                                "Command::{variant} registered to missing test `{test}` in tests/{suite}"
                            )
                        });

                    // Confirm the owning test is a live ignored `#[tokio::test]` function.
                    let attr_header: Vec<&str> = src[..fn_start]
                        .lines()
                        .rev()
                        .take_while(|line| {
                            let t = line.trim();
                            t.starts_with("#[") || t.starts_with("//")
                        })
                        .collect();
                    assert!(
                        attr_header.iter().any(|l| l.trim() == "#[tokio::test]"),
                        "registered test `{test}` in tests/{suite} must carry #[tokio::test]"
                    );
                    assert!(
                        attr_header
                            .iter()
                            .any(|l| l.contains("#[ignore") && l.contains("live Spotify + Soloist")),
                        "registered test `{test}` in tests/{suite} must carry #[ignore = \"live Spotify + Soloist\"]"
                    );

                    if let Some(helper) = harness_helper {
                        assert!(
                            test_body.contains(helper),
                            "Command::{variant} expected harness helper `{helper}` inside `{test}` in tests/{suite}"
                        );
                        let method = helper_method_name(helper);
                        let helper_sig = format!("pub async fn {method}(");
                        let (_, helper_body) = extract_fn_body(&live_harness_src, &helper_sig)
                            .unwrap_or_else(|| {
                                panic!(
                                    "Command::{variant} harness helper `{helper_sig}` not found in src/live.rs"
                                )
                            });
                        assert!(
                            contains_command_variant(helper_body, variant),
                            "Command::{variant} not referenced inside `{helper_sig}` in src/live.rs"
                        );
                    } else {
                        assert!(
                            contains_command_variant(test_body, variant),
                            "Command::{variant} not referenced as `Command::{variant}` inside `{test}` in tests/{suite}"
                        );
                    }
                }
                CommandCoverage::InteractiveOnly { reason } => {
                    assert!(
                        !reason.is_empty(),
                        "InteractiveOnly reason must not be empty for {variant}"
                    );
                    interactive_only.push(variant);
                }
            }
        }

        assert_eq!(
            interactive_only,
            vec!["StartOAuthLogin"],
            "only StartOAuthLogin may be marked InteractiveOnly"
        );
    }
}
