//! Versioned SQLite schema migrations for the local-first `store` module.

use rusqlite::Connection;

use crate::store::StoreError;

/// Current schema version tracked via SQLite `PRAGMA user_version`.
pub const CURRENT_SCHEMA_VERSION: u32 = 1;

/// Applies pending forward schema migrations atomically.
pub(crate) fn migrate(conn: &mut Connection) -> Result<(), StoreError> {
    let version: u32 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if version > CURRENT_SCHEMA_VERSION {
        return Err(StoreError::UnsupportedSchemaVersion {
            found: version,
            supported: CURRENT_SCHEMA_VERSION,
        });
    }

    if version < 1 {
        apply_v1(conn)?;
    }

    Ok(())
}

fn apply_v1(conn: &mut Connection) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    tx.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS tracks (
            uri TEXT PRIMARY KEY,
            linked_from_uri TEXT,
            isrc TEXT,
            name TEXT NOT NULL,
            artists_json TEXT NOT NULL,
            artists_text TEXT NOT NULL,
            album_id TEXT,
            album_name TEXT NOT NULL,
            duration_ms INTEGER NOT NULL,
            explicit INTEGER NOT NULL DEFAULT 0,
            release_year INTEGER,
            cover_url TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_tracks_linked_from
            ON tracks (linked_from_uri)
            WHERE linked_from_uri IS NOT NULL;

        CREATE INDEX IF NOT EXISTS idx_tracks_isrc
            ON tracks (isrc)
            WHERE isrc IS NOT NULL;

        CREATE VIRTUAL TABLE IF NOT EXISTS tracks_fts USING fts5(
            uri UNINDEXED,
            name,
            artists,
            album,
            tokenize = 'unicode61'
        );

        CREATE TABLE IF NOT EXISTS playlists (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            owner_name TEXT NOT NULL DEFAULT '',
            snapshot_id TEXT NOT NULL,
            track_count INTEGER NOT NULL DEFAULT 0,
            public INTEGER,
            collaborative INTEGER NOT NULL DEFAULT 0,
            locked INTEGER NOT NULL DEFAULT 0,
            cover_url TEXT,
            synced_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS playlist_items (
            playlist_id TEXT NOT NULL REFERENCES playlists(id) ON DELETE CASCADE,
            position INTEGER NOT NULL,
            track_uri TEXT NOT NULL REFERENCES tracks(uri),
            added_at TEXT,
            PRIMARY KEY (playlist_id, position)
        );

        CREATE INDEX IF NOT EXISTS idx_playlist_items_uri
            ON playlist_items (track_uri);

        CREATE TABLE IF NOT EXISTS liked_tracks (
            position INTEGER PRIMARY KEY,
            track_uri TEXT NOT NULL REFERENCES tracks(uri),
            added_at TEXT
        );

        CREATE TABLE IF NOT EXISTS context_prefs (
            context_uri TEXT PRIMARY KEY,
            shuffle INTEGER NOT NULL,
            repeat_mode TEXT NOT NULL,
            last_track_uri TEXT,
            last_position_ms INTEGER NOT NULL DEFAULT 0,
            last_queue_json TEXT,
            loop_manual_only INTEGER NOT NULL DEFAULT 0,
            updated_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS session_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            label TEXT NOT NULL,
            device_name TEXT,
            context_uri TEXT,
            track_uri TEXT NOT NULL,
            track_json TEXT NOT NULL,
            position_ms INTEGER NOT NULL,
            queue_json TEXT NOT NULL,
            shuffle INTEGER NOT NULL,
            repeat_mode TEXT NOT NULL,
            loop_manual_only INTEGER NOT NULL DEFAULT 0,
            saved_at_ms INTEGER NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_session_snapshots_context
            ON session_snapshots (context_uri, saved_at_ms DESC);

        CREATE INDEX IF NOT EXISTS idx_session_snapshots_saved_at
            ON session_snapshots (saved_at_ms DESC);

        CREATE TABLE IF NOT EXISTS kv_state (
            key TEXT PRIMARY KEY,
            value_json TEXT NOT NULL,
            updated_at_ms INTEGER NOT NULL
        );

        PRAGMA user_version = 1;
        ",
    )?;
    tx.commit()?;
    Ok(())
}
