//! Persistent client-only state: per-context playback prefs, session snapshots, and queue
//! checkpoints.

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use smoothie_protocol::{
    ContextPlaybackPrefs, ContextUri, PlaybackSettings, PlaylistId, QueueLayer, RepeatMode,
    SessionSnapshotSummary, SnapshotId, TrackSummary, TrackUri, UserProfile,
};

use crate::store::{Store, StoreError};

const KEY_QUEUE_CHECKPOINT: &str = "queue_checkpoint";
const KEY_SCRATCH_PLAYLIST_ID: &str = "scratch_playlist_id";
const KEY_LAST_LIBRARY_SYNC_MS: &str = "last_library_sync_ms";
const KEY_LIKED_TRACKS_SYNCED_AT_MS: &str = "liked_tracks_synced_at_ms";
const KEY_PLAYBACK_SETTINGS: &str = "playback_settings";
const KEY_USER_PROFILE: &str = "user_profile";

/// One persisted upcoming track entry stored inside a session snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedQueueItem {
    pub layer: QueueLayer,
    pub uri: TrackUri,
}

/// Full per-context playback preferences and saved queue loaded on demand when resuming.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextResumeState {
    pub prefs: ContextPlaybackPrefs,
    pub queue: Vec<PersistedQueueItem>,
    pub loop_manual_only: bool,
}

/// Write payload used to persist durable per-context playback and queue resume state.
#[derive(Debug, Clone)]
pub struct ContextResumeWrite {
    pub shuffle: bool,
    pub repeat: RepeatMode,
    pub last_track_uri: Option<TrackUri>,
    pub last_position_ms: u64,
    pub queue: Vec<PersistedQueueItem>,
    pub loop_manual_only: bool,
}

/// Input payload used to save a new session snapshot in SQLite.
#[derive(Debug, Clone)]
pub struct NewSessionSnapshot {
    pub label: String,
    pub device_name: Option<String>,
    pub context_uri: Option<ContextUri>,
    pub track: TrackSummary,
    pub position_ms: u64,
    pub queue: Vec<PersistedQueueItem>,
    pub shuffle: bool,
    pub repeat: RepeatMode,
    pub loop_manual_only: bool,
    pub saved_at_ms: i64,
}

/// Full hydrated session snapshot including its saved upcoming queue items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionSnapshotRecord {
    pub summary: SessionSnapshotSummary,
    pub queue: Vec<PersistedQueueItem>,
}

/// Lightweight local queue checkpoint restored immediately on cold start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedQueueState {
    pub current: Option<TrackUri>,
    pub context_uri: Option<ContextUri>,
    pub manual_queue: Vec<TrackUri>,
    pub context_queue: Vec<TrackUri>,
    #[serde(default)]
    pub manual_cursor: Option<usize>,
    pub loop_manual_only: bool,
}

impl Store {
    /// Returns saved shuffle/repeat preferences and compact resume metadata for a `ContextUri`.
    pub fn get_context_prefs(
        &self,
        context_uri: &ContextUri,
    ) -> Result<Option<ContextPlaybackPrefs>, StoreError> {
        let prefs = self
            .conn
            .query_row(
                "SELECT shuffle, repeat_mode, last_track_uri, last_position_ms, last_queue_json
                 FROM context_prefs
                 WHERE context_uri = ?1",
                params![context_uri.as_str()],
                |r| {
                    let shuffle: i64 = r.get(0)?;
                    let repeat_raw: String = r.get(1)?;
                    let last_track_uri: Option<String> = r.get(2)?;
                    let last_position_ms: i64 = r.get(3)?;
                    let last_queue_json: Option<String> = r.get(4)?;
                    let has_saved_queue = last_queue_json
                        .as_deref()
                        .is_some_and(|s| !s.is_empty() && s != "[]");
                    Ok(ContextPlaybackPrefs {
                        shuffle: shuffle != 0,
                        repeat: repeat_raw.parse().unwrap_or(RepeatMode::Off),
                        last_track_uri: last_track_uri.map(TrackUri::from),
                        last_position_ms: last_position_ms.max(0) as u64,
                        has_saved_queue,
                    })
                },
            )
            .optional()?;
        Ok(prefs)
    }

    /// Saves or updates per-context shuffle/repeat preferences while preserving any
    /// previously recorded last track, position, and saved queue.
    pub fn set_context_prefs(
        &mut self,
        context_uri: &ContextUri,
        prefs: &ContextPlaybackPrefs,
        updated_at_ms: i64,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO context_prefs (
                context_uri, shuffle, repeat_mode, last_track_uri, last_position_ms, updated_at_ms
             )
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(context_uri) DO UPDATE SET
                shuffle = excluded.shuffle,
                repeat_mode = excluded.repeat_mode,
                last_track_uri = COALESCE(excluded.last_track_uri, context_prefs.last_track_uri),
                last_position_ms = CASE
                    WHEN excluded.last_track_uri IS NOT NULL THEN excluded.last_position_ms
                    ELSE context_prefs.last_position_ms
                END,
                updated_at_ms = excluded.updated_at_ms",
            params![
                context_uri.as_str(),
                i64::from(prefs.shuffle),
                prefs.repeat.as_str(),
                prefs.last_track_uri.as_ref().map(TrackUri::as_str),
                prefs.last_position_ms as i64,
                updated_at_ms,
            ],
        )?;
        Ok(())
    }

    /// Persists durable per-context playback preferences together with the last played track,
    /// position, and saved upcoming queue for resuming this context later.
    pub fn save_context_resume_state(
        &mut self,
        context_uri: &ContextUri,
        state: &ContextResumeWrite,
        updated_at_ms: i64,
    ) -> Result<(), StoreError> {
        let queue_json = if state.queue.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&state.queue)?)
        };
        self.conn.execute(
            "INSERT INTO context_prefs (
                context_uri, shuffle, repeat_mode, last_track_uri, last_position_ms,
                last_queue_json, loop_manual_only, updated_at_ms
             )
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(context_uri) DO UPDATE SET
                shuffle = excluded.shuffle,
                repeat_mode = excluded.repeat_mode,
                last_track_uri = excluded.last_track_uri,
                last_position_ms = excluded.last_position_ms,
                last_queue_json = excluded.last_queue_json,
                loop_manual_only = excluded.loop_manual_only,
                updated_at_ms = excluded.updated_at_ms",
            params![
                context_uri.as_str(),
                i64::from(state.shuffle),
                state.repeat.as_str(),
                state.last_track_uri.as_ref().map(TrackUri::as_str),
                state.last_position_ms as i64,
                queue_json,
                i64::from(state.loop_manual_only),
                updated_at_ms,
            ],
        )?;
        Ok(())
    }

    /// Loads full per-context playback preferences and saved queue on demand for resuming.
    pub fn get_context_resume_state(
        &self,
        context_uri: &ContextUri,
    ) -> Result<Option<ContextResumeState>, StoreError> {
        let decoded = self
            .conn
            .query_row(
                "SELECT
                    shuffle, repeat_mode, last_track_uri, last_position_ms,
                    last_queue_json, loop_manual_only
                 FROM context_prefs
                 WHERE context_uri = ?1",
                params![context_uri.as_str()],
                decode_context_resume_row,
            )
            .optional()?;
        match decoded {
            Some(res) => Ok(Some(res?)),
            None => Ok(None),
        }
    }

    /// Inserts a new local session snapshot and returns its assigned `SnapshotId`.
    pub fn save_session_snapshot(
        &mut self,
        snap: &NewSessionSnapshot,
    ) -> Result<SnapshotId, StoreError> {
        let track_json = serde_json::to_string(&snap.track)?;
        let queue_json = serde_json::to_string(&snap.queue)?;
        self.conn.execute(
            "INSERT INTO session_snapshots (
                label, device_name, context_uri, track_uri, track_json,
                position_ms, queue_json, shuffle, repeat_mode, loop_manual_only, saved_at_ms
             )
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                snap.label,
                snap.device_name,
                snap.context_uri.as_ref().map(ContextUri::as_str),
                snap.track.uri.as_str(),
                track_json,
                snap.position_ms as i64,
                queue_json,
                i64::from(snap.shuffle),
                snap.repeat.as_str(),
                i64::from(snap.loop_manual_only),
                snap.saved_at_ms,
            ],
        )?;
        Ok(SnapshotId(self.conn.last_insert_rowid()))
    }

    /// Lists recent session snapshots ordered newest-first.
    pub fn list_session_snapshots(
        &self,
        limit: usize,
    ) -> Result<Vec<SessionSnapshotSummary>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT
                id, label, device_name, context_uri, track_json, position_ms,
                queue_json, shuffle, repeat_mode, loop_manual_only, saved_at_ms
             FROM session_snapshots
             ORDER BY saved_at_ms DESC, id DESC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit as i64], decode_snapshot_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row??.summary);
        }
        Ok(out)
    }

    /// Fetches a full session snapshot (including its saved queue) by `SnapshotId`.
    pub fn get_session_snapshot(
        &self,
        id: SnapshotId,
    ) -> Result<Option<SessionSnapshotRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT
                id, label, device_name, context_uri, track_json, position_ms,
                queue_json, shuffle, repeat_mode, loop_manual_only, saved_at_ms
             FROM session_snapshots
             WHERE id = ?1",
        )?;
        match stmt
            .query_row(params![id.0], decode_snapshot_row)
            .optional()?
        {
            Some(decoded) => Ok(Some(decoded?)),
            None => Ok(None),
        }
    }

    /// Returns the most recent saved session snapshot for a given `ContextUri` (for
    /// `resume_saved`).
    pub fn latest_session_snapshot_for_context(
        &self,
        context_uri: &ContextUri,
    ) -> Result<Option<SessionSnapshotRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT
                id, label, device_name, context_uri, track_json, position_ms,
                queue_json, shuffle, repeat_mode, loop_manual_only, saved_at_ms
             FROM session_snapshots
             WHERE context_uri = ?1
             ORDER BY saved_at_ms DESC, id DESC
             LIMIT 1",
        )?;
        match stmt
            .query_row(params![context_uri.as_str()], decode_snapshot_row)
            .optional()?
        {
            Some(decoded) => Ok(Some(decoded?)),
            None => Ok(None),
        }
    }

    /// Trims old session snapshots beyond the newest `max_keep` entries.
    pub fn prune_session_snapshots(&mut self, max_keep: usize) -> Result<usize, StoreError> {
        let deleted = self.conn.execute(
            "DELETE FROM session_snapshots
             WHERE id NOT IN (
                SELECT id FROM session_snapshots
                ORDER BY saved_at_ms DESC, id DESC
                LIMIT ?1
             )",
            params![max_keep as i64],
        )?;
        Ok(deleted)
    }

    /// Saves the active local queue checkpoint for instant cold-start restoration.
    pub fn save_queue_checkpoint(
        &mut self,
        state: &PersistedQueueState,
        updated_at_ms: i64,
    ) -> Result<(), StoreError> {
        self.set_kv_json(KEY_QUEUE_CHECKPOINT, state, updated_at_ms)
    }

    /// Loads the last saved local queue checkpoint, if one exists.
    pub fn load_queue_checkpoint(&self) -> Result<Option<PersistedQueueState>, StoreError> {
        self.get_kv_json(KEY_QUEUE_CHECKPOINT)
    }

    /// Returns the cached reusable scratch playlist ID used for oversized queue handoffs.
    pub fn get_scratch_playlist_id(&self) -> Result<Option<PlaylistId>, StoreError> {
        self.get_kv_json(KEY_SCRATCH_PLAYLIST_ID)
    }

    /// Persists the reusable scratch playlist ID for future oversized queue handoffs.
    pub fn set_scratch_playlist_id(
        &mut self,
        playlist_id: &PlaylistId,
        updated_at_ms: i64,
    ) -> Result<(), StoreError> {
        self.set_kv_json(KEY_SCRATCH_PLAYLIST_ID, playlist_id, updated_at_ms)
    }

    /// Returns the Unix epoch timestamp (ms) of the last completed library sync.
    pub fn get_last_library_sync_ms(&self) -> Result<Option<i64>, StoreError> {
        self.get_kv_json(KEY_LAST_LIBRARY_SYNC_MS)
    }

    /// Records the Unix epoch timestamp (ms) of the last completed library sync.
    pub fn set_last_library_sync_ms(&mut self, ts_ms: i64) -> Result<(), StoreError> {
        self.set_kv_json(KEY_LAST_LIBRARY_SYNC_MS, &ts_ms, ts_ms)
    }

    /// Returns the Unix epoch timestamp (ms) of the last completed Liked Songs sync.
    pub fn get_liked_tracks_synced_at_ms(&self) -> Result<Option<i64>, StoreError> {
        self.get_kv_json(KEY_LIKED_TRACKS_SYNCED_AT_MS)
    }

    /// Records the Unix epoch timestamp (ms) of the last completed Liked Songs sync.
    pub fn set_liked_tracks_synced_at_ms(&mut self, ts_ms: i64) -> Result<(), StoreError> {
        self.set_kv_json(KEY_LIKED_TRACKS_SYNCED_AT_MS, &ts_ms, ts_ms)
    }

    /// Clears the cached Liked Songs sync timestamp so the next delta sync refetches Liked Songs.
    pub fn clear_liked_tracks_synced_at_ms(&mut self) -> Result<(), StoreError> {
        self.delete_kv(KEY_LIKED_TRACKS_SYNCED_AT_MS)
    }

    /// Loads persisted local playback backend settings, falling back to defaults when unset.
    pub fn get_playback_settings(&self) -> Result<PlaybackSettings, StoreError> {
        Ok(self.get_kv_json(KEY_PLAYBACK_SETTINGS)?.unwrap_or_default())
    }

    /// Persists local playback backend settings in SQLite `kv_state`.
    pub fn save_playback_settings(
        &mut self,
        settings: &PlaybackSettings,
        updated_at_ms: i64,
    ) -> Result<(), StoreError> {
        self.set_kv_json(KEY_PLAYBACK_SETTINGS, settings, updated_at_ms)
    }

    /// Loads the cached Spotify user profile from SQLite `kv_state`, if present.
    pub fn get_user_profile(&self) -> Result<Option<UserProfile>, StoreError> {
        self.get_kv_json(KEY_USER_PROFILE)
    }

    /// Persists the authenticated Spotify user profile in SQLite `kv_state`.
    pub fn save_user_profile(
        &mut self,
        profile: &UserProfile,
        updated_at_ms: i64,
    ) -> Result<(), StoreError> {
        self.set_kv_json(KEY_USER_PROFILE, profile, updated_at_ms)
    }

    fn set_kv_json<T: Serialize>(
        &mut self,
        key: &str,
        value: &T,
        updated_at_ms: i64,
    ) -> Result<(), StoreError> {
        let value_json = serde_json::to_string(value)?;
        self.conn.execute(
            "INSERT INTO kv_state (key, value_json, updated_at_ms)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET
                value_json = excluded.value_json,
                updated_at_ms = excluded.updated_at_ms",
            params![key, value_json, updated_at_ms],
        )?;
        Ok(())
    }

    fn get_kv_json<T: for<'de> Deserialize<'de>>(
        &self,
        key: &str,
    ) -> Result<Option<T>, StoreError> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT value_json FROM kv_state WHERE key = ?1",
                params![key],
                |r| r.get(0),
            )
            .optional()?;
        match raw {
            Some(json) => Ok(Some(serde_json::from_str(&json)?)),
            None => Ok(None),
        }
    }

    fn delete_kv(&mut self, key: &str) -> Result<(), StoreError> {
        self.conn
            .execute("DELETE FROM kv_state WHERE key = ?1", params![key])?;
        Ok(())
    }
}

fn decode_context_resume_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<ContextResumeState, StoreError>> {
    let shuffle: i64 = row.get(0)?;
    let repeat_raw: String = row.get(1)?;
    let last_track_uri: Option<String> = row.get(2)?;
    let last_position_ms: i64 = row.get(3)?;
    let last_queue_json: Option<String> = row.get(4)?;
    let loop_manual_only: i64 = row.get(5)?;

    let parsed = (|| -> Result<ContextResumeState, StoreError> {
        let queue: Vec<PersistedQueueItem> = match last_queue_json {
            Some(raw) if !raw.is_empty() => serde_json::from_str(&raw)?,
            _ => Vec::new(),
        };
        let has_saved_queue = !queue.is_empty();
        Ok(ContextResumeState {
            prefs: ContextPlaybackPrefs {
                shuffle: shuffle != 0,
                repeat: repeat_raw.parse().unwrap_or(RepeatMode::Off),
                last_track_uri: last_track_uri.map(TrackUri::from),
                last_position_ms: last_position_ms.max(0) as u64,
                has_saved_queue,
            },
            queue,
            loop_manual_only: loop_manual_only != 0,
        })
    })();

    Ok(parsed)
}

fn decode_snapshot_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<SessionSnapshotRecord, StoreError>> {
    let id: i64 = row.get(0)?;
    let label: String = row.get(1)?;
    let device_name: Option<String> = row.get(2)?;
    let context_uri: Option<String> = row.get(3)?;
    let track_json: String = row.get(4)?;
    let position_ms: i64 = row.get(5)?;
    let queue_json: String = row.get(6)?;
    let shuffle: i64 = row.get(7)?;
    let repeat_raw: String = row.get(8)?;
    let loop_manual_only: i64 = row.get(9)?;
    let saved_at_ms: i64 = row.get(10)?;

    let parsed = (|| -> Result<SessionSnapshotRecord, StoreError> {
        let track: TrackSummary = serde_json::from_str(&track_json)?;
        let queue: Vec<PersistedQueueItem> = serde_json::from_str(&queue_json)?;
        let summary = SessionSnapshotSummary {
            id: SnapshotId(id),
            label,
            device_name,
            context_uri: context_uri.map(ContextUri::from),
            track,
            position_ms: position_ms.max(0) as u64,
            queue_len: queue.len(),
            shuffle: shuffle != 0,
            repeat: repeat_raw.parse().unwrap_or(RepeatMode::Off),
            loop_manual_only: loop_manual_only != 0,
            saved_at_ms,
        };
        Ok(SessionSnapshotRecord { summary, queue })
    })();

    Ok(parsed)
}
