//! Human-readable and JSON output formatting for `smoothie-ctl`.

use serde_json::json;
use smoothie_protocol::{
    ContextPlaybackPrefs, DaemonSnapshot, DeviceInfo, Event, HealthTelemetry, PlaylistDiffPreview,
    PlaylistSummary, QueueLayer, QueueSlice, QueueSummary, ResponseData, SessionSnapshotSummary,
    StageSummary, TrackSummary,
};

/// Formats a `ResponseData` reply for stdout (`--json` or human-readable).
pub fn print_response(seq: u64, data: &ResponseData, as_json: bool) {
    if as_json {
        let out = json!({ "seq": seq, "data": data });
        println!(
            "{}",
            serde_json::to_string_pretty(&out).unwrap_or_else(|_| "{}".to_owned())
        );
        return;
    }

    match data {
        ResponseData::Ack => println!("ok (seq {seq})"),
        ResponseData::Snapshot(snap) => print_snapshot(seq, snap),
        ResponseData::Health(health) => print_health(health),
        ResponseData::PlaybackSettings(s) => {
            println!("quality:        {}", s.quality.as_str());
            println!("normalize:      {}", s.normalize);
            println!(
                "audio_device:   {}",
                s.audio_device.as_deref().unwrap_or("system default")
            );
            println!("initial_volume: {}%", s.initial_volume);
            println!("cache_size_mb:  {} MiB", s.cache_size_mb);
        }
        ResponseData::UserProfile(Some(p)) => {
            println!(
                "user: {} ({}) product={} country={}",
                p.display_name.as_deref().unwrap_or(&p.id),
                p.id,
                p.product.as_deref().unwrap_or("-"),
                p.country.as_deref().unwrap_or("-")
            );
        }
        ResponseData::UserProfile(None) => println!("user: (not loaded)"),
        ResponseData::CoverArtPath { url, path } => {
            println!("cover_art: {} -> {}", url, path.display());
        }
        ResponseData::Lyrics(Some(l)) => {
            if l.instrumental {
                println!("lyrics ({}): [instrumental] ({})", l.track_uri, l.source);
            } else if !l.synced.is_empty() {
                println!(
                    "lyrics ({}): {} synced lines ({})",
                    l.track_uri,
                    l.synced.len(),
                    l.source
                );
                for line in &l.synced {
                    println!("  [{}] {}", format_duration(line.start_ms), line.text);
                }
            } else if let Some(plain) = &l.plain {
                println!(
                    "lyrics ({}): {} plain lines ({})",
                    l.track_uri,
                    plain.lines().count(),
                    l.source
                );
                for line in plain.lines() {
                    println!("  {line}");
                }
            } else {
                println!("lyrics ({}): (empty) ({})", l.track_uri, l.source);
            }
        }
        ResponseData::Lyrics(None) => println!("lyrics: (not found)"),
        ResponseData::BrowseHome(home) => {
            if home.shelves.is_empty() {
                println!("browse: (empty)");
            } else {
                for shelf in &home.shelves {
                    println!(
                        "shelf [{}] {} ({} items)",
                        shelf.id,
                        shelf.title,
                        shelf.items.len()
                    );
                }
            }
        }
        ResponseData::AlbumDetail(detail) => {
            println!(
                "album: {} ({}) [{} tracks]",
                detail.album.name,
                detail.album.id,
                detail.tracks.len()
            );
            print_tracks(&detail.tracks);
        }
        ResponseData::ArtistDetail(detail) => {
            println!(
                "artist: {} ({}) [{} releases]",
                detail.artist.name,
                detail.artist.id,
                detail.albums.len()
            );
            for alb in &detail.albums {
                println!("  {} ({})", alb.name, alb.id);
            }
        }
        ResponseData::PlaylistDetail(detail) => {
            println!(
                "playlist: {} ({}) [{} tracks]",
                detail.playlist.name,
                detail.playlist.id,
                detail.tracks.len()
            );
            print_tracks(&detail.tracks);
        }
        ResponseData::Track(track) => {
            println!("track: {}", format_track_inline(track));
        }
        ResponseData::CatalogSearch(res) => {
            println!(
                "catalog search {:?}: {} tracks, {} albums, {} artists, {} playlists",
                res.query,
                res.tracks.len(),
                res.albums.len(),
                res.artists.len(),
                res.playlists.len()
            );
            if !res.tracks.is_empty() {
                println!("tracks:");
                print_tracks(&res.tracks);
            }
            if !res.albums.is_empty() {
                println!("albums:");
                for alb in &res.albums {
                    println!("  {} ({})", alb.name, alb.id);
                }
            }
            if !res.artists.is_empty() {
                println!("artists:");
                for art in &res.artists {
                    println!("  {} ({})", art.name, art.id);
                }
            }
            if !res.playlists.is_empty() {
                println!("playlists:");
                print_playlists(&res.playlists);
            }
        }
        ResponseData::Albums(albums) => {
            for alb in albums {
                println!("{} ({})", alb.name, alb.id);
            }
        }
        ResponseData::Artists(artists) => {
            for art in artists {
                println!("{} ({})", art.name, art.id);
            }
        }
        ResponseData::FollowedArtists(page) => {
            for art in &page.artists {
                println!("{} ({})", art.name, art.id);
            }
            if let Some(cursor) = &page.next_cursor {
                println!("next_cursor: {cursor}");
            }
        }
        ResponseData::LibraryContains(flags) => {
            println!("contains: {flags:?}");
        }
        ResponseData::OAuthUrl { url } => {
            println!("Open this URL to authorize Smoothie:\n{url}");
        }
        ResponseData::Devices(devs) => print_devices(devs),
        ResponseData::SessionSnapshots(snaps) => print_session_snapshots(snaps),
        ResponseData::QueueSummary(q) => print_queue_summary(q),
        ResponseData::QueueSlice(slice) => print_queue_slice(slice),
        ResponseData::Tracks(tracks) => print_tracks(tracks),
        ResponseData::Playlists(playlists) => print_playlists(playlists),
        ResponseData::PlaylistCreated(pl) => {
            println!(
                "created playlist {} ({}) [{} tracks]",
                pl.name, pl.id, pl.track_count
            );
        }
        ResponseData::ContextPrefs(prefs) => print_context_prefs(prefs.as_ref()),
        ResponseData::Stage(stage) => print_stage_summary(stage),
        ResponseData::StageDiff(diff) => print_stage_diff(diff),
    }
}

/// Formats the initial `Welcome` snapshot for `status` or `watch`.
pub fn print_welcome_snapshot(daemon_pid: u32, seq: u64, snap: &DaemonSnapshot, as_json: bool) {
    if as_json {
        let line = json!({
            "type": "welcome",
            "daemon_pid": daemon_pid,
            "seq": seq,
            "snapshot": snap,
        });
        println!(
            "{}",
            serde_json::to_string(&line).unwrap_or_else(|_| "{}".to_owned())
        );
        return;
    }
    println!("daemon pid: {daemon_pid} (seq {seq})");
    print_snapshot(seq, snap);
}

/// Formats one streamed broadcast `Event` for `watch`.
pub fn print_event(seq: u64, event: &Event, as_json: bool) {
    if as_json {
        let line = json!({ "type": "event", "seq": seq, "event": event });
        println!(
            "{}",
            serde_json::to_string(&line).unwrap_or_else(|_| "{}".to_owned())
        );
        return;
    }

    match event {
        Event::SyncStateChanged {
            state,
            active_device_id,
            active_context_uri,
        } => {
            println!(
                "[seq {seq}] sync: {state:?} device={} context={}",
                active_device_id.as_ref().map(|d| d.as_str()).unwrap_or("-"),
                active_context_uri
                    .as_ref()
                    .map(|c| c.as_str())
                    .unwrap_or("-")
            );
        }
        Event::PlaybackChanged(pb) => {
            let track = pb
                .item
                .as_ref()
                .map(format_track_inline)
                .unwrap_or_else(|| "(none)".to_owned());
            println!(
                "[seq {seq}] playback: {:?} local={} vol={}% shuffle={} repeat={} | {track}",
                pb.status, pb.is_local_active, pb.volume_pct, pb.shuffle, pb.repeat
            );
        }
        Event::PositionCorrected(anchor) => {
            println!(
                "[seq {seq}] position: {}ms (speed {:.1})",
                anchor.position_ms, anchor.speed
            );
        }
        Event::QueueChanged(q) => {
            println!(
                "[seq {seq}] queue rev={}: ext={} manual={} ctx={} loop_manual={} dirty={}",
                q.revision,
                q.external_len,
                q.manual_len,
                q.context_len,
                q.loop_manual_only,
                q.dirty
            );
        }
        Event::LibrarySyncProgress(st) => {
            println!(
                "[seq {seq}] library_sync: {:?} ({}/{})",
                st.phase, st.synced_playlists, st.total_playlists
            );
        }
        Event::PlaylistsUpdated { changed_ids } => {
            println!(
                "[seq {seq}] playlists_updated: {} changed",
                changed_ids.len()
            );
        }
        Event::HealthChanged(h) => {
            println!(
                "[seq {seq}] health: soloist_connected={} soloist_registered={} oauth_authenticated={}",
                h.soloist_connected, h.soloist_registered, h.oauth_authenticated
            );
        }
        Event::UserProfileUpdated(p) => {
            println!(
                "[seq {seq}] user_profile: {} ({})",
                p.display_name.as_deref().unwrap_or(&p.id),
                p.id
            );
        }
        Event::Notice {
            level,
            code,
            message,
            retry_after_secs,
        } => {
            if let Some(secs) = retry_after_secs {
                println!(
                    "[seq {seq}] notice [{level:?}/{code:?}]: {message} (retry_after={secs}s)"
                );
            } else {
                println!("[seq {seq}] notice [{level:?}/{code:?}]: {message}");
            }
        }
    }
}

fn print_snapshot(_seq: u64, snap: &DaemonSnapshot) {
    println!("sync:     {:?}", snap.sync_state);
    let pb = &snap.playback;
    println!(
        "playback: {:?} (local={}, vol={}%, shuffle={}, repeat={})",
        pb.status, pb.is_local_active, pb.volume_pct, pb.shuffle, pb.repeat
    );
    if let Some(track) = &pb.item {
        println!("track:    {}", format_track_inline(track));
    } else {
        println!("track:    (none)");
    }
    if let Some(pos) = pb.position {
        let projected =
            project_position_ms(pos, pb.item.as_ref().map(|t| t.duration_ms).unwrap_or(0));
        println!(
            "position: {} / {}",
            format_duration(projected),
            pb.item
                .as_ref()
                .map(|t| format_duration(t.duration_ms))
                .unwrap_or_else(|| "0:00".to_owned())
        );
    }
    if let Some(ctx) = &pb.context_uri {
        println!("context:  {ctx}");
    }
    print_queue_summary(&snap.queue);
    println!(
        "library:  {} playlists, {} tracks (sync {:?}: {}/{})",
        snap.playlist_count,
        snap.track_count,
        snap.library_sync.phase,
        snap.library_sync.synced_playlists,
        snap.library_sync.total_playlists
    );
    println!(
        "health:   soloist={} registered={} oauth={} http_reqs={} 429s={}",
        snap.health.soloist_connected,
        snap.health.soloist_registered,
        snap.health.oauth_authenticated,
        snap.health.http_requests_total,
        snap.health.http_429_count
    );
}

fn print_health(h: &HealthTelemetry) {
    println!("soloist_connected:     {}", h.soloist_connected);
    println!("soloist_registered:    {}", h.soloist_registered);
    println!(
        "soloist_device_id:     {}",
        h.soloist_device_id
            .as_ref()
            .map(|d| d.as_str())
            .unwrap_or("-")
    );
    println!(
        "soloist_expires_days:  {}",
        h.soloist_expires_in_days
            .map(|d| d.to_string())
            .unwrap_or_else(|| "-".to_owned())
    );
    println!("oauth_authenticated:   {}", h.oauth_authenticated);
    println!("http_requests_total:   {}", h.http_requests_total);
    println!("http_bytes_rx:         {}", h.http_bytes_rx);
    println!("http_429_count:        {}", h.http_429_count);
    println!("background_in_flight:  {}", h.background_in_flight);
}

fn print_devices(devices: &[DeviceInfo]) {
    if devices.is_empty() {
        println!("(no Spotify Connect devices visible)");
        return;
    }
    for dev in devices {
        let active = if dev.is_active { "*" } else { " " };
        let local = if dev.is_local { " [local]" } else { "" };
        let vol = dev
            .volume_pct
            .map(|v| format!("{v}%"))
            .unwrap_or_else(|| "-".to_owned());
        println!(
            "{active} {} ({}) id={} vol={vol}{local}",
            dev.name, dev.device_type, dev.id
        );
    }
}

fn print_session_snapshots(snaps: &[SessionSnapshotSummary]) {
    if snaps.is_empty() {
        println!("(no saved session snapshots)");
        return;
    }
    for s in snaps {
        println!(
            "#{} {} | {} @ {} (queue={}, shuffle={}, repeat={})",
            s.id.0,
            s.label,
            format_track_inline(&s.track),
            format_duration(s.position_ms),
            s.queue_len,
            s.shuffle,
            s.repeat
        );
    }
}

fn print_queue_summary(q: &QueueSummary) {
    println!(
        "queue:    rev={} ext={} manual={} ctx={} loop_manual={} dirty={} undo={} redo={}",
        q.revision,
        q.external_len,
        q.manual_len,
        q.context_len,
        q.loop_manual_only,
        q.dirty,
        q.can_undo,
        q.can_redo
    );
}

fn print_queue_slice(slice: &QueueSlice) {
    println!(
        "queue slice rev={} (offset {}, showing {} of {})",
        slice.revision,
        slice.offset,
        slice.entries.len(),
        slice.total_len
    );
    for entry in &slice.entries {
        let marker = if slice.active_index == Some(entry.index) {
            '*'
        } else {
            ' '
        };
        let tag = match entry.layer {
            QueueLayer::ExternalQueue => "ext",
            QueueLayer::Manual => "man",
            QueueLayer::Context => "ctx",
        };
        println!(
            " {marker}{:>4} [{tag}] {} ({})",
            entry.index,
            format_track_inline(&entry.track),
            entry.track.uri
        );
    }
}

fn print_tracks(tracks: &[TrackSummary]) {
    if tracks.is_empty() {
        println!("(no tracks)");
        return;
    }
    for (idx, track) in tracks.iter().enumerate() {
        println!(
            "  {:>4} {} ({})",
            idx,
            format_track_inline(track),
            track.uri
        );
    }
}

fn print_playlists(playlists: &[PlaylistSummary]) {
    if playlists.is_empty() {
        println!("(no cached playlists)");
        return;
    }
    for pl in playlists {
        let lock = if pl.locked { " [locked]" } else { "" };
        println!(
            "{} | {} ({} tracks, by {}){lock}",
            pl.id, pl.name, pl.track_count, pl.owner_name
        );
    }
}

fn print_context_prefs(prefs: Option<&ContextPlaybackPrefs>) {
    match prefs {
        Some(p) => {
            println!(
                "shuffle={} repeat={} last_track={} last_pos={} saved_queue={}",
                p.shuffle,
                p.repeat,
                p.last_track_uri.as_ref().map(|u| u.as_str()).unwrap_or("-"),
                format_duration(p.last_position_ms),
                p.has_saved_queue
            );
        }
        None => println!("(no saved preferences for this context)"),
    }
}

fn print_stage_summary(s: &StageSummary) {
    println!(
        "stage #{} playlist={} tracks={} locked={} dirty={} undo={} redo={}",
        s.stage_id.0, s.playlist_id, s.track_count, s.locked, s.dirty, s.can_undo, s.can_redo
    );
}

fn print_stage_diff(d: &PlaylistDiffPreview) {
    println!(
        "diff stage #{} ({}): +{} -{} ~{} | http_calls={} preserves_added_at={} naive_replace={}",
        d.stage_id.0,
        d.playlist_id,
        d.added,
        d.removed,
        d.moved,
        d.estimated_http_calls,
        d.preserves_added_at,
        d.uses_naive_replace
    );
}

fn format_track_inline(track: &TrackSummary) -> String {
    let artists = if track.artists.is_empty() {
        "Unknown Artist".to_owned()
    } else {
        track
            .artists
            .iter()
            .map(|a| a.name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    format!(
        "{} - {} [{}]",
        artists,
        track.name,
        format_duration(track.duration_ms)
    )
}

fn project_position_ms(anchor: smoothie_protocol::PositionAnchor, duration_ms: u64) -> u64 {
    let raw = if anchor.timestamp_ms > 0 && anchor.speed > 0.0 {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as i64;
        let elapsed_ms = now_ms.saturating_sub(anchor.timestamp_ms).max(0) as u64;
        let delta = (elapsed_ms as f64 * f64::from(anchor.speed)) as u64;
        anchor.position_ms.saturating_add(delta)
    } else {
        anchor.position_ms
    };
    if duration_ms > 0 {
        raw.min(duration_ms)
    } else {
        raw
    }
}

fn format_duration(ms: u64) -> String {
    let total_secs = ms / 1000;
    let mins = total_secs / 60;
    let secs = total_secs % 60;
    format!("{mins}:{secs:02}")
}
