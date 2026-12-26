//! Local-first SQLite (WAL + FTS5) storage engine.
//!
//! Enables fast cold-start reads, zero-fetch `snapshot_id` delta syncs,
//! daemon-enforced playlist locks, per-context playback preferences, and
//! deterministic session/queue checkpoints.

mod library;
mod schema;
mod state;

use std::path::{Path, PathBuf};

use rusqlite::Connection;
use thiserror::Error;

pub use library::{PlaylistWriteMeta, StoredPlaylistTrack};
pub use schema::CURRENT_SCHEMA_VERSION;
pub use state::{
    ContextResumeState, ContextResumeWrite, NewSessionSnapshot, PersistedQueueItem,
    PersistedQueueState, SessionSnapshotRecord,
};

/// Errors returned by SQLite store operations.
#[derive(Debug, Error)]
pub enum StoreError {
    #[error("database schema version {found} is newer than supported version {supported}")]
    UnsupportedSchemaVersion { found: u32, supported: u32 },

    #[error("playlist {playlist_id} is locked; unlock it before modifying")]
    PlaylistLocked { playlist_id: String },

    #[error("record not found: {0}")]
    NotFound(String),

    #[error("corrupt stored data: {0}")]
    CorruptData(String),

    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("json serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("filesystem I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Summary table counts for cold-start snapshots and diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LibraryCounts {
    pub playlists: u32,
    pub tracks: u32,
    pub liked_tracks: u32,
    pub session_snapshots: u32,
}

/// Synchronous handle to the daemon's local SQLite database.
pub struct Store {
    path: Option<PathBuf>,
    conn: Connection,
}

impl Store {
    /// Opens or initializes the on-disk SQLite database in WAL mode and runs migrations.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(path)?;
        configure_connection(&conn, true)?;
        schema::migrate(&mut conn)?;
        Ok(Self {
            path: Some(path.to_path_buf()),
            conn,
        })
    }

    /// Opens an isolated in-memory SQLite database with the full schema (used in tests).
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let mut conn = Connection::open_in_memory()?;
        configure_connection(&conn, false)?;
        schema::migrate(&mut conn)?;
        Ok(Self { path: None, conn })
    }

    /// Returns the on-disk database path, or `None` for in-memory instances.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Returns high-level row counts used to populate `DaemonSnapshot`.
    pub fn library_counts(&self) -> Result<LibraryCounts, StoreError> {
        let count = |table: &str| -> Result<u32, StoreError> {
            let sql = format!("SELECT COUNT(*) FROM {table}");
            let n: i64 = self.conn.query_row(&sql, [], |row| row.get(0))?;
            Ok(n.max(0) as u32)
        };
        Ok(LibraryCounts {
            playlists: count("playlists")?,
            tracks: count("tracks")?,
            liked_tracks: count("liked_tracks")?,
            session_snapshots: count("session_snapshots")?,
        })
    }
}

fn configure_connection(conn: &Connection, enable_wal: bool) -> Result<(), StoreError> {
    if enable_wal {
        conn.execute_batch("PRAGMA journal_mode = WAL;")?;
    }
    conn.execute_batch(
        "
        PRAGMA synchronous = NORMAL;
        PRAGMA foreign_keys = ON;
        PRAGMA temp_store = MEMORY;
        PRAGMA busy_timeout = 5000;
        ",
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use smoothie_protocol::{
        AlbumId, AlbumRef, ArtistId, ArtistRef, ContextPlaybackPrefs, ContextUri, MediaType,
        PlaylistId, QueueLayer, RepeatMode, TrackSummary, TrackUri,
    };

    use super::*;

    fn track(uri: &str, name: &str, artists: &[&str], album: &str) -> TrackSummary {
        TrackSummary {
            uri: TrackUri::from(uri),
            media_type: MediaType::from_uri_and_entity(uri, None),
            linked_from_uri: None,
            isrc: None,
            name: name.to_owned(),
            artists: artists
                .iter()
                .map(|s| ArtistRef {
                    id: Some(ArtistId::from(format!("art_{}", s.to_lowercase()))),
                    name: (*s).to_owned(),
                })
                .collect(),
            album: AlbumRef {
                id: Some(AlbumId::from(format!("alb_{}", album.to_lowercase()))),
                name: album.to_owned(),
            },
            duration_ms: 210_000,
            explicit: false,
            release_year: Some(2024),
            cover_url: Some("https://i.scdn.co/image/test".to_owned()),
        }
    }

    #[test]
    fn playlist_upsert_preserves_local_lock_and_joins_context_prefs() {
        let mut store = Store::open_in_memory().unwrap();
        let pid = PlaylistId::from("pl_focus");

        let meta_v1 = PlaylistWriteMeta {
            id: pid.clone(),
            name: "Focus".to_owned(),
            owner_name: "owner-1".to_owned(),
            snapshot_id: "snap-1".to_owned(),
            public: Some(false),
            collaborative: false,
            cover_url: None,
        };
        let items_v1 = vec![
            StoredPlaylistTrack {
                track: track(
                    "spotify:track:1",
                    "Track One",
                    &["Artist Alpha"],
                    "Album One",
                ),
                added_at: Some("2026-01-01T00:00:00Z".to_owned()),
            },
            StoredPlaylistTrack {
                track: track(
                    "spotify:track:2",
                    "Track Two",
                    &["Artist Beta", "Artist Gamma"],
                    "Album Two",
                ),
                added_at: None,
            },
        ];

        store
            .upsert_playlist_with_items(&meta_v1, &items_v1, 1000)
            .unwrap();
        store.set_playlist_locked(&pid, true).unwrap();
        assert!(store.is_playlist_locked(&pid).unwrap());

        let ctx = ContextUri::from("spotify:playlist:pl_focus");
        store
            .save_context_resume_state(
                &ctx,
                &ContextResumeWrite {
                    shuffle: true,
                    repeat: RepeatMode::Context,
                    last_track_uri: Some(TrackUri::from("spotify:track:2")),
                    last_position_ms: 42_000,
                    queue: vec![PersistedQueueItem {
                        layer: QueueLayer::Manual,
                        uri: TrackUri::from("spotify:track:1"),
                    }],
                    loop_manual_only: true,
                },
                1050,
            )
            .unwrap();

        // Toggling shuffle/repeat via set_context_prefs must preserve saved track and queue.
        let updated_prefs = ContextPlaybackPrefs {
            shuffle: false,
            repeat: RepeatMode::Track,
            last_track_uri: None,
            last_position_ms: 0,
            has_saved_queue: false,
        };
        store.set_context_prefs(&ctx, &updated_prefs, 1080).unwrap();

        // Syncing updated remote metadata must never clobber the local `locked` safety flag.
        let meta_v2 = PlaylistWriteMeta {
            snapshot_id: "snap-2".to_owned(),
            name: "Focus Renamed".to_owned(),
            ..meta_v1
        };
        store.touch_playlist_meta(&meta_v2, 2, 2000).unwrap();

        let playlists = store.list_playlists().unwrap();
        assert_eq!(playlists.len(), 1);
        assert_eq!(playlists[0].name, "Focus Renamed");
        assert_eq!(playlists[0].snapshot_id, "snap-2");
        assert!(playlists[0].locked);
        assert_eq!(
            playlists[0].playback_prefs,
            Some(ContextPlaybackPrefs {
                shuffle: false,
                repeat: RepeatMode::Track,
                last_track_uri: Some(TrackUri::from("spotify:track:2")),
                last_position_ms: 42_000,
                has_saved_queue: true,
            })
        );

        let resume = store.get_context_resume_state(&ctx).unwrap().unwrap();
        assert_eq!(resume.queue.len(), 1);
        assert!(resume.loop_manual_only);
        assert_eq!(
            resume.prefs.last_track_uri.as_ref().map(TrackUri::as_str),
            Some("spotify:track:2")
        );

        let fetched = store.get_playlist_tracks(&pid).unwrap();
        assert_eq!(fetched.len(), 2);
        assert_eq!(fetched[0].uri.as_str(), "spotify:track:1");
        let names: Vec<&str> = fetched[1].artists.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(names, vec!["Artist Beta", "Artist Gamma"]);
        assert_eq!(
            fetched[1].album.id.as_ref().map(AlbumId::as_str),
            Some("alb_album two")
        );
    }

    #[test]
    fn fts5_unicode_and_multi_token_prefix_search() {
        let mut store = Store::open_in_memory().unwrap();
        let meta = PlaylistWriteMeta {
            id: PlaylistId::from("pl_mix"),
            name: "Mix".to_owned(),
            owner_name: "owner-1".to_owned(),
            snapshot_id: "s1".to_owned(),
            public: Some(false),
            collaborative: false,
            cover_url: None,
        };
        let items = vec![
            StoredPlaylistTrack {
                track: track(
                    "spotify:track:uni1",
                    "Café Lumière",
                    &["Ensemble Nord"],
                    "Études",
                ),
                added_at: None,
            },
            StoredPlaylistTrack {
                track: track(
                    "spotify:track:en1",
                    "Starlight Drift",
                    &["Synthwave Trio"],
                    "Night Drive",
                ),
                added_at: None,
            },
        ];

        store
            .upsert_playlist_with_items(&meta, &items, 1000)
            .unwrap();
        store.rebuild_fts().unwrap();

        let unicode_hits = store.search_tracks("Café", 10).unwrap();
        assert_eq!(unicode_hits.len(), 1);
        assert_eq!(unicode_hits[0].uri.as_str(), "spotify:track:uni1");

        // Multi-token search spans artist + title prefixes cleanly.
        let cross_hits = store.search_tracks("synth starl", 10).unwrap();
        assert_eq!(cross_hits.len(), 1);
        assert_eq!(cross_hits[0].uri.as_str(), "spotify:track:en1");

        // Blank or punctuation-only queries return empty without FTS5 errors.
        assert!(store.search_tracks("   \"\"  ", 10).unwrap().is_empty());
    }

    #[test]
    fn relink_lookup_matches_original_linked_from_uri() {
        let mut store = Store::open_in_memory().unwrap();
        let mut relinked = track(
            "spotify:track:new_market",
            "Relinked Sample",
            &["Sample Artist"],
            "Sample EP",
        );
        relinked.linked_from_uri = Some(TrackUri::from("spotify:track:old_catalog"));
        relinked.isrc = Some("US0002400099".to_owned());

        store.upsert_tracks(&[relinked]).unwrap();

        let direct = store
            .get_track_by_uri_or_relink(&TrackUri::from("spotify:track:new_market"))
            .unwrap()
            .unwrap();
        let via_relink = store
            .get_track_by_uri_or_relink(&TrackUri::from("spotify:track:old_catalog"))
            .unwrap()
            .unwrap();
        assert_eq!(direct.uri, via_relink.uri);
        assert_eq!(via_relink.name, "Relinked Sample");
        assert_eq!(via_relink.isrc.as_deref(), Some("US0002400099"));
    }

    #[test]
    fn session_snapshots_and_queue_checkpoint_round_trip() {
        let mut store = Store::open_in_memory().unwrap();
        let t1 = track("spotify:track:a", "Song A", &["Artist A"], "Album A");
        let ctx = ContextUri::from("spotify:playlist:daily");

        let snap_id = store
            .save_session_snapshot(&NewSessionSnapshot {
                label: "Daily Mix on PC".to_owned(),
                device_name: Some("Desktop".to_owned()),
                context_uri: Some(ctx.clone()),
                track: t1.clone(),
                position_ms: 45_500,
                queue: vec![PersistedQueueItem {
                    layer: QueueLayer::Manual,
                    uri: TrackUri::from("spotify:track:b"),
                }],
                shuffle: true,
                repeat: RepeatMode::Context,
                loop_manual_only: true,
                saved_at_ms: 5_000,
            })
            .unwrap();

        let loaded = store.get_session_snapshot(snap_id).unwrap().unwrap();
        assert_eq!(loaded.summary.position_ms, 45_500);
        assert!(loaded.summary.shuffle);
        assert_eq!(loaded.summary.repeat, RepeatMode::Context);
        assert!(loaded.summary.loop_manual_only);
        assert_eq!(loaded.queue.len(), 1);

        let latest = store
            .latest_session_snapshot_for_context(&ctx)
            .unwrap()
            .unwrap();
        assert_eq!(latest.summary.id, snap_id);

        let checkpoint = PersistedQueueState {
            current: Some(t1.uri),
            context_uri: Some(ctx),
            manual_queue: vec![TrackUri::from("spotify:track:m1")],
            context_queue: vec![TrackUri::from("spotify:track:c1")],
            manual_cursor: Some(0),
            loop_manual_only: true,
        };
        store.save_queue_checkpoint(&checkpoint, 6_000).unwrap();
        assert_eq!(store.load_queue_checkpoint().unwrap(), Some(checkpoint));
    }

    #[test]
    fn wal_database_reopens_cleanly_on_disk() {
        let dir = std::env::temp_dir().join(format!("smoothied-store-test-{}", std::process::id()));
        let db_path = dir.join("library.db");
        let _ = std::fs::remove_dir_all(&dir);

        {
            let mut store = Store::open(&db_path).unwrap();
            let ctx = ContextUri::from("spotify:album:abc");
            store
                .set_context_prefs(
                    &ctx,
                    &ContextPlaybackPrefs {
                        shuffle: false,
                        repeat: RepeatMode::Off,
                        last_track_uri: None,
                        last_position_ms: 0,
                        has_saved_queue: false,
                    },
                    1_000,
                )
                .unwrap();
        }

        let reopened = Store::open(&db_path).unwrap();
        let prefs = reopened
            .get_context_prefs(&ContextUri::from("spotify:album:abc"))
            .unwrap();
        assert_eq!(
            prefs,
            Some(ContextPlaybackPrefs {
                shuffle: false,
                repeat: RepeatMode::Off,
                last_track_uri: None,
                last_position_ms: 0,
                has_saved_queue: false,
            })
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn locked_playlist_rejects_local_commit_until_unlocked() {
        let mut store = Store::open_in_memory().unwrap();
        let pid = PlaylistId::from("pl_guard");
        let meta = PlaylistWriteMeta {
            id: pid.clone(),
            name: "Beloved".to_owned(),
            owner_name: "owner-1".to_owned(),
            snapshot_id: "s1".to_owned(),
            public: Some(false),
            collaborative: false,
            cover_url: None,
        };
        let initial = vec![StoredPlaylistTrack {
            track: track("spotify:track:1", "Original", &["Artist"], "Album"),
            added_at: None,
        }];
        store
            .upsert_playlist_with_items(&meta, &initial, 100)
            .unwrap();
        store.set_playlist_locked(&pid, true).unwrap();

        let edited = vec![StoredPlaylistTrack {
            track: track("spotify:track:2", "Replacement", &["Artist"], "Album"),
            added_at: None,
        }];
        let err = store
            .commit_local_playlist_items(&pid, "s2", &edited, 200)
            .unwrap_err();
        assert!(matches!(err, StoreError::PlaylistLocked { .. }));

        // Unlocking allows authoritative local commit and updates FTS5 immediately.
        store.set_playlist_locked(&pid, false).unwrap();
        store
            .commit_local_playlist_items(&pid, "s2", &edited, 300)
            .unwrap();
        let tracks = store.get_playlist_tracks(&pid).unwrap();
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].uri.as_str(), "spotify:track:2");
        assert_eq!(store.search_tracks("Replacement", 5).unwrap().len(), 1);
    }

    #[test]
    fn pruning_playlists_and_session_snapshots() {
        let mut store = Store::open_in_memory().unwrap();
        for id in ["p1", "p2"] {
            let meta = PlaylistWriteMeta {
                id: PlaylistId::from(id),
                name: id.to_owned(),
                owner_name: "owner-1".to_owned(),
                snapshot_id: "s1".to_owned(),
                public: None,
                collaborative: false,
                cover_url: None,
            };
            store
                .upsert_playlist_with_items(
                    &meta,
                    &[StoredPlaylistTrack {
                        track: track(&format!("spotify:track:{id}"), id, &["A"], "Al"),
                        added_at: None,
                    }],
                    100,
                )
                .unwrap();
        }
        let removed = store
            .prune_removed_playlists(&[PlaylistId::from("p1")])
            .unwrap();
        assert_eq!(removed, 1);
        assert_eq!(store.list_playlists().unwrap().len(), 1);

        let t = track("spotify:track:s", "Song", &["A"], "Al");
        for ts in [100i64, 200, 300] {
            store
                .save_session_snapshot(&NewSessionSnapshot {
                    label: format!("snap-{ts}"),
                    device_name: None,
                    context_uri: None,
                    track: t.clone(),
                    position_ms: ts as u64,
                    queue: Vec::new(),
                    shuffle: false,
                    repeat: RepeatMode::Off,
                    loop_manual_only: false,
                    saved_at_ms: ts,
                })
                .unwrap();
        }
        let deleted = store.prune_session_snapshots(2).unwrap();
        assert_eq!(deleted, 1);
        let remaining = store.list_session_snapshots(10).unwrap();
        assert_eq!(remaining.len(), 2);
        assert_eq!(remaining[0].label, "snap-300");
        assert_eq!(remaining[1].label, "snap-200");
    }

    #[test]
    fn fts5_ignores_standalone_punctuation_and_control_chars() {
        let mut store = Store::open_in_memory().unwrap();
        store
            .upsert_tracks(&[
                track("spotify:track:rock", "Rock & Roll", &["Group Q"], "Disk R"),
                track("spotify:track:dash", "A - B", &["Duo Z"], "Disk D"),
                track("spotify:track:slash", "XY/ZW", &["Trio W"], "Disk S"),
            ])
            .unwrap();

        let rock_hits = store.search_tracks("Rock & Roll", 10).unwrap();
        assert_eq!(rock_hits.len(), 1);
        assert_eq!(rock_hits[0].uri.as_str(), "spotify:track:rock");

        let dash_hits = store.search_tracks("A - B", 10).unwrap();
        assert_eq!(dash_hits.len(), 1);
        assert_eq!(dash_hits[0].uri.as_str(), "spotify:track:dash");

        let slash_hits = store.search_tracks("XY/ZW", 10).unwrap();
        assert_eq!(slash_hits.len(), 1);
        assert_eq!(slash_hits[0].uri.as_str(), "spotify:track:slash");

        // Embedded NUL and control characters are split cleanly without SQLITE_ERROR.
        let nul_hits = store.search_tracks("Rock\0Roll\t", 10).unwrap();
        assert_eq!(nul_hits.len(), 1);
        assert_eq!(nul_hits[0].uri.as_str(), "spotify:track:rock");

        // Punctuation-only and control-only inputs return empty without FTS5 errors.
        assert!(store.search_tracks("& - /", 10).unwrap().is_empty());
        assert!(store.search_tracks("\0\r\n", 10).unwrap().is_empty());
    }

    #[test]
    fn clear_snapshot_id_and_update_playlist_details() {
        let mut store = Store::open_in_memory().unwrap();
        let pid = PlaylistId::from("pl_edit");
        let meta = PlaylistWriteMeta {
            id: pid.clone(),
            name: "Initial".to_owned(),
            owner_name: "owner-1".to_owned(),
            snapshot_id: "snap-42".to_owned(),
            public: Some(false),
            collaborative: false,
            cover_url: None,
        };
        store.touch_playlist_meta(&meta, 0, 1000).unwrap();

        assert!(
            store
                .update_playlist_details(&pid, Some("Renamed"), None)
                .unwrap()
        );
        let after_name = &store.list_playlists().unwrap()[0];
        assert_eq!(after_name.name, "Renamed");
        assert_eq!(after_name.public, Some(false));

        assert!(
            store
                .update_playlist_details(&pid, None, Some(true))
                .unwrap()
        );
        let after_public = &store.list_playlists().unwrap()[0];
        assert_eq!(after_public.name, "Renamed");
        assert_eq!(after_public.public, Some(true));

        assert!(
            !store
                .update_playlist_details(&PlaylistId::from("pl_missing"), Some("Nope"), Some(false))
                .unwrap()
        );
        assert!(!store.update_playlist_details(&pid, None, None).unwrap());

        store.clear_playlist_snapshot_id(&pid).unwrap();
        let snaps = store.stored_playlist_snapshots().unwrap();
        assert_eq!(snaps.get(&pid).map(String::as_str), Some(""));
    }
}
