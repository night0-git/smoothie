//! Playlist, track, liked-library, playlist-lock, and FTS5 search operations.

use std::collections::{HashMap, HashSet};

use rusqlite::{OptionalExtension, Transaction, params};
use smoothie_protocol::{
    AlbumId, AlbumRef, ArtistRef, ContextPlaybackPrefs, MediaType, PlaylistId, PlaylistSummary,
    RepeatMode, TrackSummary, TrackUri,
};

use crate::store::{Store, StoreError};

/// Metadata payload provided when upserting a playlist from Spotify sync or local commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaylistWriteMeta {
    pub id: PlaylistId,
    pub name: String,
    pub owner_name: String,
    pub snapshot_id: String,
    pub public: Option<bool>,
    pub collaborative: bool,
    pub cover_url: Option<String>,
}

/// Ordered playlist item combining normalized track metadata and Spotify's `added_at` timestamp.
#[derive(Debug, Clone)]
pub struct StoredPlaylistTrack {
    pub track: TrackSummary,
    pub added_at: Option<String>,
}

impl Store {
    /// Returns stored `(playlist_id -> snapshot_id)` pairs for zero-fetch delta sync checks.
    pub fn stored_playlist_snapshots(&self) -> Result<HashMap<PlaylistId, String>, StoreError> {
        let mut stmt = self.conn.prepare("SELECT id, snapshot_id FROM playlists")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                PlaylistId::from(row.get::<_, String>(0)?),
                row.get::<_, String>(1)?,
            ))
        })?;
        let mut out = HashMap::new();
        for row in rows {
            let (id, snap) = row?;
            out.insert(id, snap);
        }
        Ok(out)
    }

    /// Updates playlist metadata when `snapshot_id` is unchanged, preserving local `locked` state.
    pub fn touch_playlist_meta(
        &mut self,
        meta: &PlaylistWriteMeta,
        track_count: u32,
        synced_at_ms: i64,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO playlists (
                id, name, owner_name, snapshot_id, track_count, public, collaborative, cover_url, synced_at_ms
             )
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                owner_name = excluded.owner_name,
                snapshot_id = excluded.snapshot_id,
                track_count = excluded.track_count,
                public = excluded.public,
                collaborative = excluded.collaborative,
                cover_url = excluded.cover_url,
                synced_at_ms = excluded.synced_at_ms",
            params![
                meta.id.as_str(),
                meta.name,
                meta.owner_name,
                meta.snapshot_id,
                i64::from(track_count),
                meta.public.map(i64::from),
                i64::from(meta.collaborative),
                meta.cover_url,
                synced_at_ms,
            ],
        )?;
        Ok(())
    }

    /// Atomically upserts playlist metadata, its normalized tracks, and its ordered items.
    ///
    /// Preserves the local `locked` flag on existing rows so remote syncs never unlock a playlist.
    pub fn upsert_playlist_with_items(
        &mut self,
        meta: &PlaylistWriteMeta,
        items: &[StoredPlaylistTrack],
        synced_at_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "INSERT INTO playlists (
                id, name, owner_name, snapshot_id, track_count, public, collaborative, cover_url, synced_at_ms
             )
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                owner_name = excluded.owner_name,
                snapshot_id = excluded.snapshot_id,
                track_count = excluded.track_count,
                public = excluded.public,
                collaborative = excluded.collaborative,
                cover_url = excluded.cover_url,
                synced_at_ms = excluded.synced_at_ms",
            params![
                meta.id.as_str(),
                meta.name,
                meta.owner_name,
                meta.snapshot_id,
                items.len() as i64,
                meta.public.map(i64::from),
                i64::from(meta.collaborative),
                meta.cover_url,
                synced_at_ms,
            ],
        )?;

        tx.execute(
            "DELETE FROM playlist_items WHERE playlist_id = ?1",
            params![meta.id.as_str()],
        )?;

        let tracks: Vec<&TrackSummary> = items.iter().map(|it| &it.track).collect();
        upsert_tracks_tx(&tx, &tracks)?;

        {
            let mut stmt = tx.prepare(
                "INSERT INTO playlist_items (playlist_id, position, track_uri, added_at)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for (pos, item) in items.iter().enumerate() {
                stmt.execute(params![
                    meta.id.as_str(),
                    pos as i64,
                    item.track.uri.as_str(),
                    item.added_at,
                ])?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    /// Commits our own authoritative playlist edit locally immediately after Spotify writes succeed.
    ///
    /// Avoids stale reads caused by Spotify's playlist listing lagging behind recent writes.
    pub fn commit_local_playlist_items(
        &mut self,
        playlist_id: &PlaylistId,
        new_snapshot_id: &str,
        items: &[StoredPlaylistTrack],
        synced_at_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let locked: Option<i64> = tx
            .query_row(
                "SELECT locked FROM playlists WHERE id = ?1",
                params![playlist_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        match locked {
            None => return Err(StoreError::NotFound(format!("playlist {playlist_id}"))),
            Some(v) if v != 0 => {
                return Err(StoreError::PlaylistLocked {
                    playlist_id: playlist_id.to_string(),
                });
            }
            Some(_) => {}
        }

        tx.execute(
            "UPDATE playlists
             SET snapshot_id = ?2, track_count = ?3, synced_at_ms = ?4
             WHERE id = ?1",
            params![
                playlist_id.as_str(),
                new_snapshot_id,
                items.len() as i64,
                synced_at_ms,
            ],
        )?;
        tx.execute(
            "DELETE FROM playlist_items WHERE playlist_id = ?1",
            params![playlist_id.as_str()],
        )?;

        let tracks: Vec<&TrackSummary> = items.iter().map(|it| &it.track).collect();
        upsert_tracks_tx(&tx, &tracks)?;
        upsert_fts_tx(&tx, &tracks)?;

        {
            let mut stmt = tx.prepare(
                "INSERT INTO playlist_items (playlist_id, position, track_uri, added_at)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for (pos, item) in items.iter().enumerate() {
                stmt.execute(params![
                    playlist_id.as_str(),
                    pos as i64,
                    item.track.uri.as_str(),
                    item.added_at,
                ])?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    /// Removes playlists that are no longer present in the user's Spotify library.
    pub fn prune_removed_playlists(
        &mut self,
        live_ids: &[PlaylistId],
    ) -> Result<usize, StoreError> {
        let keep: HashSet<&str> = live_ids.iter().map(PlaylistId::as_str).collect();
        let existing: Vec<String> = {
            let mut stmt = self.conn.prepare("SELECT id FROM playlists")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        let tx = self.conn.transaction()?;
        let mut removed = 0usize;
        for id in existing {
            if !keep.contains(id.as_str()) {
                removed += tx.execute("DELETE FROM playlists WHERE id = ?1", params![id])?;
            }
        }
        tx.commit()?;
        Ok(removed)
    }

    /// Sets or clears the local daemon-enforced safety lock on a playlist.
    pub fn set_playlist_locked(
        &mut self,
        playlist_id: &PlaylistId,
        locked: bool,
    ) -> Result<(), StoreError> {
        let affected = self.conn.execute(
            "UPDATE playlists SET locked = ?2 WHERE id = ?1",
            params![playlist_id.as_str(), i64::from(locked)],
        )?;
        if affected == 0 {
            return Err(StoreError::NotFound(format!("playlist {playlist_id}")));
        }
        Ok(())
    }

    /// Clears a playlist's stored `snapshot_id` so the next delta sync refetches its items.
    pub fn clear_playlist_snapshot_id(&self, playlist_id: &PlaylistId) -> Result<(), StoreError> {
        self.conn.execute(
            "UPDATE playlists SET snapshot_id = '' WHERE id = ?1",
            params![playlist_id.as_str()],
        )?;
        Ok(())
    }

    /// Updates cached playlist `name` and/or `public` fields, returning whether a row matched.
    pub fn update_playlist_details(
        &self,
        playlist_id: &PlaylistId,
        name: Option<&str>,
        public: Option<bool>,
    ) -> Result<bool, StoreError> {
        if name.is_none() && public.is_none() {
            return Ok(false);
        }
        let rows_changed = self.conn.execute(
            "UPDATE playlists
             SET name = COALESCE(?2, name),
                 public = COALESCE(?3, public)
             WHERE id = ?1",
            params![playlist_id.as_str(), name, public.map(i64::from)],
        )?;
        Ok(rows_changed > 0)
    }

    /// Returns whether a playlist currently has the local safety lock enabled.
    pub fn is_playlist_locked(&self, playlist_id: &PlaylistId) -> Result<bool, StoreError> {
        let locked: Option<i64> = self
            .conn
            .query_row(
                "SELECT locked FROM playlists WHERE id = ?1",
                params![playlist_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        match locked {
            Some(v) => Ok(v != 0),
            None => Err(StoreError::NotFound(format!("playlist {playlist_id}"))),
        }
    }

    /// Lists all cached playlists joined with their saved per-context playback preferences.
    pub fn list_playlists(&self) -> Result<Vec<PlaylistSummary>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT
                p.id, p.name, p.owner_name, p.snapshot_id, p.track_count,
                p.public, p.collaborative, p.locked, p.cover_url,
                c.shuffle, c.repeat_mode, c.last_track_uri, c.last_position_ms,
                c.last_queue_json
             FROM playlists p
             LEFT JOIN context_prefs c
                ON c.context_uri = ('spotify:playlist:' || p.id)
             ORDER BY p.name COLLATE NOCASE ASC",
        )?;

        let rows = stmt.query_map([], |row| {
            let shuffle: Option<i64> = row.get(9)?;
            let repeat_raw: Option<String> = row.get(10)?;
            let last_track_uri: Option<String> = row.get(11)?;
            let last_position_ms: Option<i64> = row.get(12)?;
            let last_queue_json: Option<String> = row.get(13)?;
            let has_saved_queue = last_queue_json
                .as_deref()
                .is_some_and(|s| !s.is_empty() && s != "[]");
            let playback_prefs = match (shuffle, repeat_raw) {
                (Some(sh), Some(rep)) => Some(ContextPlaybackPrefs {
                    shuffle: sh != 0,
                    repeat: rep.parse().unwrap_or(RepeatMode::Off),
                    last_track_uri: last_track_uri.map(TrackUri::from),
                    last_position_ms: last_position_ms.unwrap_or(0).max(0) as u64,
                    has_saved_queue,
                }),
                _ => None,
            };

            Ok(PlaylistSummary {
                id: PlaylistId::from(row.get::<_, String>(0)?),
                name: row.get(1)?,
                owner_name: row.get(2)?,
                snapshot_id: row.get(3)?,
                track_count: row.get::<_, i64>(4)?.max(0) as u32,
                public: row.get::<_, Option<i64>>(5)?.map(|v| v != 0),
                collaborative: row.get::<_, i64>(6)? != 0,
                locked: row.get::<_, i64>(7)? != 0,
                playback_prefs,
                cover_url: row.get(8)?,
            })
        })?;

        rows.collect::<Result<Vec<_>, _>>()
            .map_err(StoreError::from)
    }

    /// Returns the ordered tracks belonging to a cached playlist.
    pub fn get_playlist_tracks(
        &self,
        playlist_id: &PlaylistId,
    ) -> Result<Vec<TrackSummary>, StoreError> {
        let exists: Option<i64> = self
            .conn
            .query_row(
                "SELECT 1 FROM playlists WHERE id = ?1",
                params![playlist_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        if exists.is_none() {
            return Err(StoreError::NotFound(format!("playlist {playlist_id}")));
        }

        let mut stmt = self.conn.prepare(
            "SELECT
                t.uri, t.linked_from_uri, t.isrc, t.name, t.artists_json,
                t.album_id, t.album_name, t.duration_ms, t.explicit,
                t.release_year, t.cover_url
             FROM playlist_items pi
             JOIN tracks t ON t.uri = pi.track_uri
             WHERE pi.playlist_id = ?1
             ORDER BY pi.position ASC",
        )?;

        let rows = stmt.query_map(params![playlist_id.as_str()], decode_track_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row??);
        }
        Ok(out)
    }

    /// Atomically replaces the cached liked tracks list and upserts track metadata and FTS5 rows.
    pub fn replace_liked_tracks(
        &mut self,
        items: &[StoredPlaylistTrack],
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute("DELETE FROM liked_tracks", [])?;
        let tracks: Vec<&TrackSummary> = items.iter().map(|it| &it.track).collect();
        upsert_tracks_tx(&tx, &tracks)?;
        upsert_fts_tx(&tx, &tracks)?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO liked_tracks (position, track_uri, added_at)
                 VALUES (?1, ?2, ?3)",
            )?;
            for (pos, item) in items.iter().enumerate() {
                stmt.execute(params![pos as i64, item.track.uri.as_str(), item.added_at,])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Returns all locally synced Liked Songs ordered by their saved position.
    pub fn get_liked_tracks(&self) -> Result<Vec<TrackSummary>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT
                t.uri, t.linked_from_uri, t.isrc, t.name, t.artists_json,
                t.album_id, t.album_name, t.duration_ms, t.explicit,
                t.release_year, t.cover_url
             FROM liked_tracks lt
             JOIN tracks t ON t.uri = lt.track_uri
             ORDER BY lt.position ASC",
        )?;

        let rows = stmt.query_map([], decode_track_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row??);
        }
        Ok(out)
    }

    /// Upserts standalone track records into the local metadata cache and FTS5 index.
    pub fn upsert_tracks(&mut self, tracks: &[TrackSummary]) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let refs: Vec<&TrackSummary> = tracks.iter().collect();
        upsert_tracks_tx(&tx, &refs)?;
        upsert_fts_tx(&tx, &refs)?;
        tx.commit()?;
        Ok(())
    }

    /// Resolves a track by exact URI first, falling back to `linked_from_uri` for relinked tracks.
    pub fn get_track_by_uri_or_relink(
        &self,
        uri: &TrackUri,
    ) -> Result<Option<TrackSummary>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT
                uri, linked_from_uri, isrc, name, artists_json,
                album_id, album_name, duration_ms, explicit,
                release_year, cover_url
             FROM tracks
             WHERE uri = ?1 OR linked_from_uri = ?1
             ORDER BY CASE WHEN uri = ?1 THEN 0 ELSE 1 END
             LIMIT 1",
        )?;
        match stmt
            .query_row(params![uri.as_str()], decode_track_row)
            .optional()?
        {
            Some(decoded) => Ok(Some(decoded?)),
            None => Ok(None),
        }
    }

    /// Rebuilds the FTS5 index from `tracks` in one transaction after a bulk library sync.
    pub fn rebuild_fts(&mut self) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute("DELETE FROM tracks_fts", [])?;
        tx.execute(
            "INSERT INTO tracks_fts (uri, name, artists, album)
             SELECT uri, name, artists_text, album_name FROM tracks",
            [],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Runs a zero-network local FTS5 Unicode prefix search across track title, artists, and album.
    pub fn search_tracks(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<TrackSummary>, StoreError> {
        let Some(fts_query) = build_fts_query(query) else {
            return Ok(Vec::new());
        };
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut stmt = self.conn.prepare(
            "SELECT
                t.uri, t.linked_from_uri, t.isrc, t.name, t.artists_json,
                t.album_id, t.album_name, t.duration_ms, t.explicit,
                t.release_year, t.cover_url
             FROM tracks_fts f
             JOIN tracks t ON t.uri = f.uri
             WHERE tracks_fts MATCH ?1
             ORDER BY bm25(tracks_fts)
             LIMIT ?2",
        )?;

        let rows = stmt.query_map(params![fts_query, limit as i64], decode_track_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row??);
        }
        Ok(out)
    }
}

fn upsert_tracks_tx(tx: &Transaction<'_>, tracks: &[&TrackSummary]) -> Result<(), StoreError> {
    let mut stmt = tx.prepare(
        "INSERT INTO tracks (
            uri, linked_from_uri, isrc, name, artists_json, artists_text,
            album_id, album_name, duration_ms, explicit, release_year, cover_url
         )
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
         ON CONFLICT(uri) DO UPDATE SET
            linked_from_uri = COALESCE(excluded.linked_from_uri, tracks.linked_from_uri),
            isrc = COALESCE(excluded.isrc, tracks.isrc),
            name = excluded.name,
            artists_json = excluded.artists_json,
            artists_text = excluded.artists_text,
            album_id = COALESCE(excluded.album_id, tracks.album_id),
            album_name = excluded.album_name,
            duration_ms = excluded.duration_ms,
            explicit = excluded.explicit,
            release_year = COALESCE(excluded.release_year, tracks.release_year),
            cover_url = COALESCE(excluded.cover_url, tracks.cover_url)",
    )?;

    for tr in tracks {
        let artists_json = serde_json::to_string(&tr.artists)?;
        let artists_text = join_artist_names(&tr.artists);
        stmt.execute(params![
            tr.uri.as_str(),
            tr.linked_from_uri.as_ref().map(TrackUri::as_str),
            tr.isrc,
            tr.name,
            artists_json,
            artists_text,
            tr.album.id.as_ref().map(AlbumId::as_str),
            tr.album.name,
            tr.duration_ms as i64,
            i64::from(tr.explicit),
            tr.release_year.map(i64::from),
            tr.cover_url,
        ])?;
    }
    Ok(())
}

fn upsert_fts_tx(tx: &Transaction<'_>, tracks: &[&TrackSummary]) -> Result<(), StoreError> {
    let mut del = tx.prepare("DELETE FROM tracks_fts WHERE uri = ?1")?;
    let mut ins = tx.prepare(
        "INSERT INTO tracks_fts (uri, name, artists, album)
         VALUES (?1, ?2, ?3, ?4)",
    )?;
    for tr in tracks {
        let artists_text = join_artist_names(&tr.artists);
        del.execute(params![tr.uri.as_str()])?;
        ins.execute(params![
            tr.uri.as_str(),
            tr.name,
            artists_text,
            tr.album.name
        ])?;
    }
    Ok(())
}

fn decode_track_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Result<TrackSummary, StoreError>> {
    let uri: String = row.get(0)?;
    let linked_from_uri: Option<String> = row.get(1)?;
    let isrc: Option<String> = row.get(2)?;
    let name: String = row.get(3)?;
    let artists_json: String = row.get(4)?;
    let album_id: Option<String> = row.get(5)?;
    let album_name: String = row.get(6)?;
    let duration_ms: i64 = row.get(7)?;
    let explicit: i64 = row.get(8)?;
    let release_year: Option<i64> = row.get(9)?;
    let cover_url: Option<String> = row.get(10)?;

    Ok(serde_json::from_str::<Vec<ArtistRef>>(&artists_json)
        .map_err(StoreError::from)
        .map(|artists| {
            let media_type = MediaType::from_uri_and_entity(&uri, None);
            TrackSummary {
                uri: TrackUri::from(uri),
                media_type,
                linked_from_uri: linked_from_uri.map(TrackUri::from),
                isrc,
                name,
                artists,
                album: AlbumRef {
                    id: album_id.map(AlbumId::from),
                    name: album_name,
                },
                duration_ms: duration_ms.max(0) as u64,
                explicit: explicit != 0,
                release_year: release_year.and_then(|y| u16::try_from(y).ok()),
                cover_url,
            }
        }))
}

fn join_artist_names(artists: &[ArtistRef]) -> String {
    artists
        .iter()
        .map(|a| a.name.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Converts user search text into an FTS5 multi-token prefix expression (`"tok1"* AND "tok2"*`).
fn build_fts_query(raw: &str) -> Option<String> {
    let sanitized: String = raw
        .chars()
        .map(|c| if c == '\0' || c.is_control() { ' ' } else { c })
        .collect();
    let tokens: Vec<String> = sanitized
        .split_whitespace()
        .filter_map(|tok| {
            let cleaned: String = tok.chars().filter(|c| *c != '"').collect();
            if cleaned.chars().any(char::is_alphanumeric) {
                Some(format!("\"{cleaned}\"*"))
            } else {
                None
            }
        })
        .collect();

    if tokens.is_empty() {
        None
    } else {
        Some(tokens.join(" AND "))
    }
}
