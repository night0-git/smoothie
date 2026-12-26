//! Isolated transform engine for local queue and playlist manipulation, powers the core QoL
//! features of Smoothie.
//!
//! This module handles track identity matching, deterministic filters/reorders, layered queue
//! management, and staged playlist diff planning, while keeping them isolated from SQLite, HTTP,
//! and playback transport dependencies.

pub mod identity;
pub mod ops;
pub mod playlist;
pub mod queue;

use thiserror::Error;

pub use identity::{
    normalize_isrc, track_matches_uri_or_relink, tracks_match_isrc, tracks_match_relink,
    tracks_match_smart,
};
pub use ops::{apply_op, apply_ops, apply_set_op};
pub use playlist::{
    PlaylistStage, PlaylistWriteOp, SPOTIFY_BATCH_LIMIT, StageManager, WritePlan, WriteStrategy,
    plan_minimal_diff_raw, plan_naive_replace, plan_optimal_diff, simulate_ops,
};
pub use queue::{DIRECT_URI_PLAY_LIMIT, QueueBuilder};

/// Errors produced by queue or playlist builder mutations.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum BuilderError {
    #[error("index {index} is out of bounds for length {len}")]
    IndexOutOfBounds { index: usize, len: usize },

    #[error("nothing to undo")]
    NothingToUndo,

    #[error("nothing to redo")]
    NothingToRedo,

    #[error("playlist {playlist_id} is locked; unlock it before committing")]
    PlaylistLocked { playlist_id: String },

    #[error("external spotify queue items cannot be edited or reordered")]
    ExternalQueueImmutable,

    #[error("playlist stage {stage_id} not found")]
    StageNotFound { stage_id: u64 },
}

#[cfg(test)]
mod tests {
    use smoothie_protocol::{
        AlbumId, AlbumRef, ArtistId, ArtistRef, BuilderOp, ContextUri, MediaType, PlaylistId,
        PlaylistSetOp, QueueLayer, SortField, TrackSummary, TrackUri,
    };

    use super::*;

    fn artist(id: &str, name: &str) -> ArtistRef {
        ArtistRef {
            id: Some(ArtistId::from(id)),
            name: name.to_owned(),
        }
    }

    fn album(id: &str, name: &str) -> AlbumRef {
        AlbumRef {
            id: Some(AlbumId::from(id)),
            name: name.to_owned(),
        }
    }

    fn mk_track(
        id: &str,
        name: &str,
        artists: &[&str],
        album_name: &str,
        duration_ms: u64,
        explicit: bool,
        release_year: Option<u16>,
    ) -> TrackSummary {
        TrackSummary {
            uri: TrackUri::from(format!("spotify:track:{id}")),
            media_type: MediaType::Track,
            linked_from_uri: None,
            isrc: None,
            name: name.to_owned(),
            artists: artists
                .iter()
                .map(|s| artist(&format!("art_{}", s.to_lowercase()), s))
                .collect(),
            album: album(&format!("alb_{}", album_name.to_lowercase()), album_name),
            duration_ms,
            explicit,
            release_year,
            cover_url: None,
        }
    }

    fn simple(id: &str, artist: &str) -> TrackSummary {
        mk_track(
            id,
            &format!("Title {id}"),
            &[artist],
            "Album A",
            200_000,
            false,
            Some(2024),
        )
    }

    #[test]
    fn smart_dedupe_matches_isrc_and_relinks_while_preserving_distinct_versions() {
        let mut album_release = mk_track(
            "t1",
            "Northern Lights",
            &["Artist Alpha"],
            "Debut Album",
            210_000,
            true,
            Some(2020),
        );
        album_release.isrc = Some("US0002000001".to_owned());

        // Same recording on a single release with slightly different silence padding.
        let mut single_release = mk_track(
            "t2",
            "Northern Lights",
            &["Artist Alpha"],
            "Northern Lights (Single)",
            213_200,
            true,
            Some(2020),
        );
        single_release.isrc = Some("us-000-20-00001".to_owned());

        // Market-relinked copy pointing back to t1 even without an ISRC populated.
        let mut relink = mk_track(
            "t3",
            "Northern Lights",
            &["Artist Alpha"],
            "Regional Edition",
            210_000,
            true,
            Some(2020),
        );
        relink.linked_from_uri = Some(album_release.uri.clone());

        // Clean edition has identical title, artist, and duration but its own ISRC.
        let mut clean_version = mk_track(
            "t4",
            "Northern Lights",
            &["Artist Alpha"],
            "Debut Album",
            210_000,
            false,
            Some(2020),
        );
        clean_version.isrc = Some("US0002000002".to_owned());

        // Alternate mix/remaster with a distinct ISRC stays separate.
        let mut remix = mk_track(
            "t5",
            "Northern Lights (Acoustic)",
            &["Artist Alpha"],
            "Sessions",
            210_500,
            false,
            Some(2021),
        );
        remix.isrc = Some("US0002100003".to_owned());

        assert!(tracks_match_isrc(&album_release, &single_release));
        assert!(tracks_match_smart(&album_release, &single_release));
        assert!(tracks_match_relink(&album_release, &relink));
        assert!(!tracks_match_smart(&album_release, &clean_version));
        assert!(!tracks_match_smart(&album_release, &remix));

        let out = apply_op(
            vec![
                album_release.clone(),
                single_release,
                relink,
                clean_version.clone(),
                remix.clone(),
            ],
            &BuilderOp::DedupeSmart,
        );
        let uris: Vec<&str> = out.iter().map(|t| t.uri.as_str()).collect();
        assert_eq!(
            uris,
            vec!["spotify:track:t1", "spotify:track:t4", "spotify:track:t5"]
        );

        // Fallback when ISRC is absent matches exact (title, artists, explicit) symmetrically.
        let no_isrc_explicit = mk_track(
            "local1",
            "Northern Lights",
            &["Artist Alpha"],
            "Local Folder",
            210_000,
            true,
            None,
        );
        let no_isrc_clean = mk_track(
            "local2",
            "Northern Lights",
            &["Artist Alpha"],
            "Local Folder",
            210_000,
            false,
            None,
        );
        let fallback_a = apply_op(
            vec![
                no_isrc_explicit.clone(),
                album_release.clone(),
                no_isrc_clean.clone(),
            ],
            &BuilderOp::DedupeSmart,
        );
        let fallback_b = apply_op(
            vec![album_release, no_isrc_explicit, no_isrc_clean],
            &BuilderOp::DedupeSmart,
        );
        assert_eq!(fallback_a.len(), 2);
        assert_eq!(fallback_b.len(), 2);
    }

    #[test]
    fn builder_ops_filter_sort_shuffle_interleave_and_slice() {
        let tracks = vec![
            mk_track(
                "1",
                "Delta",
                &["Artist B"],
                "Night",
                180_000,
                true,
                Some(2022),
            ),
            mk_track("2", "Alpha", &["Artist A"], "Dawn", 240_000, false, None),
            mk_track(
                "3",
                "Gamma",
                &["Artist A"],
                "Night",
                120_000,
                false,
                Some(2025),
            ),
            mk_track(
                "4",
                "Beta",
                &["Artist A"],
                "Dawn",
                300_000,
                false,
                Some(2020),
            ),
            mk_track(
                "5",
                "Epsilon",
                &["Artist C"],
                "Noon",
                200_000,
                false,
                Some(2021),
            ),
        ];

        // Multi-op filter chain.
        let filtered = apply_ops(
            tracks.clone(),
            &[
                BuilderOp::FilterExplicit {
                    allow_explicit: false,
                },
                BuilderOp::FilterDuration {
                    min_ms: Some(150_000),
                    max_ms: Some(260_000),
                },
                BuilderOp::FilterText {
                    query: "dawn alpha".to_owned(),
                    keep: true,
                },
            ],
        );
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].uri.as_str(), "spotify:track:2");

        // Sort by ReleaseYear keeps `None` last even when descending.
        let sorted = apply_op(
            tracks.clone(),
            &BuilderOp::Sort {
                by: SortField::ReleaseYear,
                descending: true,
            },
        );
        let years: Vec<Option<u16>> = sorted.iter().map(|t| t.release_year).collect();
        assert_eq!(
            years,
            vec![Some(2025), Some(2022), Some(2021), Some(2020), None]
        );

        // Exact ArtistId matching distinguishes same-name artists and avoids substring collisions.
        let short_name = TrackSummary {
            artists: vec![artist("art_eve", "Eve")],
            ..simple("s1", "Eve")
        };
        let superstring_name = TrackSummary {
            artists: vec![artist("art_steve", "Steve")],
            ..simple("s2", "Steve")
        };
        let homonym_other = TrackSummary {
            artists: vec![artist("art_eve_2", "Eve")],
            ..simple("s3", "Eve")
        };
        let only_eve = apply_op(
            vec![short_name.clone(), superstring_name, homonym_other],
            &BuilderOp::KeepArtist {
                artist: artist("art_eve", "Eve"),
            },
        );
        assert_eq!(only_eve.len(), 1);
        assert_eq!(only_eve[0].uri, short_name.uri);

        // Interleave avoids adjacent tracks by Artist A (3 of 5 tracks).
        let interleaved = apply_op(tracks.clone(), &BuilderOp::InterleaveByArtist);
        let artists: Vec<&str> = interleaved
            .iter()
            .map(|t| t.artists[0].name.as_str())
            .collect();
        for pair in artists.windows(2) {
            assert_ne!(pair[0], pair[1], "adjacent duplicate artist in {artists:?}");
        }

        // Deterministic shuffle preserves the prefix and repeats identically for the same seed.
        let shuf_a = apply_op(
            tracks.clone(),
            &BuilderOp::Shuffle {
                preserve_prefix: 2,
                seed: Some(99),
            },
        );
        let shuf_b = apply_op(
            tracks.clone(),
            &BuilderOp::Shuffle {
                preserve_prefix: 2,
                seed: Some(99),
            },
        );
        assert_eq!(shuf_a, shuf_b);
        assert_eq!(shuf_a[0].uri, tracks[0].uri);
        assert_eq!(shuf_a[1].uri, tracks[1].uri);

        // Slice clamps cleanly past end.
        let sliced = apply_op(
            tracks,
            &BuilderOp::Slice {
                start: 3,
                len: Some(10),
            },
        );
        assert_eq!(sliced.len(), 2);
        assert_eq!(sliced[0].uri.as_str(), "spotify:track:4");
    }

    #[test]
    fn set_ops_respect_relink_identity() {
        let a1 = simple("a1", "Artist A");
        let a2 = simple("a2", "Artist B");
        let mut a2_relinked = simple("a2_alt", "Artist B");
        a2_relinked.linked_from_uri = Some(a2.uri.clone());
        let b1 = simple("b1", "Artist C");

        let merged = apply_set_op(
            vec![a1.clone(), a2.clone()],
            &[a2_relinked.clone(), b1.clone()],
            PlaylistSetOp::Merge,
        );
        let merged_uris: Vec<&str> = merged.iter().map(|t| t.uri.as_str()).collect();
        assert_eq!(
            merged_uris,
            vec!["spotify:track:a1", "spotify:track:a2", "spotify:track:b1"]
        );

        let intersected = apply_set_op(
            vec![a1.clone(), a2.clone()],
            &[a2_relinked.clone(), b1.clone()],
            PlaylistSetOp::Intersect,
        );
        assert_eq!(intersected.len(), 1);
        assert_eq!(intersected[0].uri, a2.uri);

        let subtracted = apply_set_op(
            vec![a1.clone(), a2],
            &[a2_relinked, b1],
            PlaylistSetOp::Subtract,
        );
        assert_eq!(subtracted.len(), 1);
        assert_eq!(subtracted[0].uri, a1.uri);
    }

    #[test]
    fn queue_builder_layers_moves_transforms_and_undo_redo() {
        let mut qb = QueueBuilder::new();
        qb.sync_from_remote(
            Some(ContextUri::from("spotify:playlist:p1")),
            Some(simple("cur", "Artist A")),
            vec![simple("e0", "Artist E")],
            vec![
                simple("c0", "Artist A"),
                simple("c1", "Artist B"),
                simple("c2", "Artist A"),
            ],
        );

        qb.insert_next(vec![simple("m0", "Artist B")]);
        qb.append(vec![simple("m1", "Artist A")]);

        // Unified view order: [e0 (Ext), m0 (Man), m1 (Man), c0 (Ctx), c1 (Ctx), c2 (Ctx)].
        let slice = qb.slice(0, 10);
        assert_eq!(slice.total_len, 6);
        assert_eq!(slice.entries[0].layer, QueueLayer::ExternalQueue);
        assert_eq!(slice.entries[1].layer, QueueLayer::Manual);
        assert_eq!(slice.entries[3].layer, QueueLayer::Context);

        // External queue entries cannot be removed or reordered.
        let rev_before = qb.summary().revision;
        assert_eq!(
            qb.remove_indices(&[0, 2]).unwrap_err(),
            BuilderError::ExternalQueueImmutable
        );
        assert_eq!(
            qb.move_item(0, 1).unwrap_err(),
            BuilderError::ExternalQueueImmutable
        );
        assert_eq!(
            qb.move_item(1, 0).unwrap_err(),
            BuilderError::ExternalQueueImmutable
        );
        assert_eq!(qb.summary().revision, rev_before);

        // Move c0 (index 3) into manual slot at index 1.
        qb.move_item(3, 1).unwrap();
        let after_move: Vec<String> = qb
            .slice(0, 10)
            .entries
            .into_iter()
            .map(|e| e.track.uri.to_string())
            .collect();
        assert_eq!(
            after_move,
            vec![
                "spotify:track:e0",
                "spotify:track:c0",
                "spotify:track:m0",
                "spotify:track:m1",
                "spotify:track:c1",
                "spotify:track:c2",
            ]
        );
        assert_eq!(qb.manual_queue().len(), 3);
        assert_eq!(qb.context_queue().len(), 2);

        // Filter out Artist B across both manual and context layers while keeping external intact.
        qb.transform(&[BuilderOp::DropArtist {
            artist: artist("art_artist b", "Artist B"),
        }]);
        assert_eq!(qb.external_queue().len(), 1);
        assert_eq!(qb.manual_queue().len(), 2);
        assert_eq!(qb.context_queue().len(), 1);

        // Undo restores Artist B; redo drops Artist B again.
        qb.undo().unwrap();
        assert_eq!(qb.manual_queue().len(), 3);
        assert_eq!(qb.context_queue().len(), 2);

        qb.redo().unwrap();
        assert_eq!(qb.manual_queue().len(), 2);
        assert_eq!(qb.context_queue().len(), 1);
    }

    #[test]
    fn queue_builder_manual_loop_wraps_and_materializes_without_context_leakage() {
        let mut qb = QueueBuilder::new();
        qb.load_context(
            Some(ContextUri::from("spotify:playlist:p1")),
            Some(simple("c0", "Artist C")),
            vec![simple("c1", "Artist C"), simple("c2", "Artist C")],
        );
        qb.append(vec![simple("m1", "Artist M"), simple("m2", "Artist M")]);
        qb.set_loop_manual_only(true);

        // Materialized Connect URIs start with current, then loop [m1, m2] without c1/c2.
        let uris = qb.materialized_uris(7, false);
        let uri_strs: Vec<&str> = uris.iter().map(TrackUri::as_str).collect();
        assert_eq!(
            uri_strs,
            vec![
                "spotify:track:c0",
                "spotify:track:m1",
                "spotify:track:m2",
                "spotify:track:m1",
                "spotify:track:m2",
                "spotify:track:m1",
                "spotify:track:m2",
            ]
        );

        // Stepping forward cycles strictly through m1 -> m2 -> m1 -> m2.
        let mut played = Vec::new();
        for _ in 0..4 {
            played.push(qb.advance_next().unwrap().uri.to_string());
        }
        assert_eq!(
            played,
            vec![
                "spotify:track:m1",
                "spotify:track:m2",
                "spotify:track:m1",
                "spotify:track:m2",
            ]
        );

        // Turning off loop-manual at m1 plays the remaining track (m2) while keeping the full
        // manual queue visible, then clears manual_queue when advancing into context_queue.
        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:m1");
        assert_eq!(qb.manual_cursor(), Some(0));
        qb.set_loop_manual_only(false);
        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:m2");
        assert_eq!(qb.manual_cursor(), Some(1));
        assert_eq!(qb.manual_queue().len(), 2);
        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:c1");
        assert!(qb.manual_queue().is_empty());
        assert_eq!(qb.manual_cursor(), None);
    }

    #[test]
    fn queue_builder_save_as_playlist_excludes_external_and_does_not_unroll_loop() {
        let mut qb = QueueBuilder::new();
        qb.sync_from_remote(
            Some(ContextUri::from("spotify:playlist:p1")),
            Some(simple("cur", "Artist A")),
            vec![simple("ext1", "Artist E")],
            vec![simple("ctx1", "Artist C"), simple("ctx2", "Artist C")],
        );
        qb.append(vec![simple("man1", "Artist M"), simple("man2", "Artist M")]);
        qb.set_loop_manual_only(true);

        let saved_tracks = qb.save_as_playlist_tracks();
        let saved: Vec<&str> = saved_tracks.iter().map(|t| t.uri.as_str()).collect();
        assert_eq!(
            saved,
            vec![
                "spotify:track:cur",
                "spotify:track:man1",
                "spotify:track:man2",
                "spotify:track:ctx1",
                "spotify:track:ctx2",
            ]
        );
    }

    #[test]
    fn queue_builder_reconciles_natural_backend_advance_and_steps_prev() {
        let mut qb = QueueBuilder::new();
        let c0 = simple("c0", "Artist A");
        let c1 = simple("c1", "Artist B");
        let mut c1_relinked = simple("c1_market", "Artist B");
        c1_relinked.linked_from_uri = Some(c1.uri.clone());

        qb.load_context(None, Some(c0.clone()), vec![c1, simple("c2", "Artist C")]);
        assert!(!qb.is_dirty());

        // Backend naturally moves to relinked c1 -> queue advances without setting dirty.
        assert!(qb.reconcile_backend_track(&c1_relinked));
        assert!(!qb.is_dirty());
        assert_eq!(qb.current().unwrap().uri.as_str(), "spotify:track:c1");
        assert_eq!(qb.context_queue().len(), 1);

        // Step prev restores c0 and puts c1 back at the front of context_queue.
        let back = qb.step_prev().unwrap();
        assert_eq!(back.uri, c0.uri);
        assert_eq!(qb.context_queue()[0].uri.as_str(), "spotify:track:c1");
    }

    #[test]
    fn minimal_diff_planner_handles_edits_duplicates_and_cost_fallback() {
        let current: Vec<TrackUri> = (0..150)
            .map(|i| TrackUri::from(format!("spotify:track:t{i:04}")))
            .collect();
        let mut desired = current.clone();
        for idx in [120, 90, 45, 12, 3] {
            desired.remove(idx);
        }
        let block: Vec<TrackUri> = desired.drain(110..113).collect();
        for (offset, uri) in block.into_iter().enumerate() {
            desired.insert(5 + offset, uri);
        }
        let moved = desired.remove(20);
        desired.insert(130, moved);
        for i in 150..155 {
            desired.push(TrackUri::from(format!("spotify:track:t{i:04}")));
        }

        let plan = plan_optimal_diff(&current, &desired);
        assert_eq!(plan.strategy, WriteStrategy::MinimalDiff);
        assert_eq!(plan.remove_calls, 1);
        assert_eq!(plan.reorder_calls, 2);
        assert_eq!(plan.add_calls, 1);
        assert!(plan.preserves_added_at());
        assert_eq!(simulate_ops(&current, &plan.ops), desired);

        // Duplicate URIs force safe naive replace fallback.
        let dup_cur = vec![
            TrackUri::from("spotify:track:x"),
            TrackUri::from("spotify:track:x"),
            TrackUri::from("spotify:track:y"),
        ];
        let dup_des = vec![
            TrackUri::from("spotify:track:x"),
            TrackUri::from("spotify:track:y"),
        ];
        let dup_plan = plan_optimal_diff(&dup_cur, &dup_des);
        assert_eq!(dup_plan.strategy, WriteStrategy::NaiveReplaceDuplicates);
        assert!(!dup_plan.preserves_added_at());
        assert_eq!(simulate_ops(&dup_cur, &dup_plan.ops), dup_des);

        // Full reversal of 40 tracks costs fewer calls with naive replace (1 vs many reorders).
        let small: Vec<TrackUri> = (0..40)
            .map(|i| TrackUri::from(format!("spotify:track:s{i:02}")))
            .collect();
        let mut rev = small.clone();
        rev.reverse();
        let rev_plan = plan_optimal_diff(&small, &rev);
        assert_eq!(rev_plan.strategy, WriteStrategy::NaiveReplaceCostOptimal);
        assert_eq!(rev_plan.total_calls(), 1);
        assert_eq!(simulate_ops(&small, &rev_plan.ops), rev);
    }

    #[test]
    fn stage_manager_enforces_playlist_lock_undo_redo_and_diff_preview() {
        let mut mgr = StageManager::new();
        let pid = PlaylistId::from("pl_work");
        let initial = vec![
            simple("t1", "Artist A"),
            simple("t2", "Artist B"),
            simple("t3", "Artist A"),
        ];

        let summary = mgr.open(pid.clone(), initial, true);
        assert!(summary.locked);
        assert!(!summary.dirty);

        let sid = summary.stage_id;
        let updated = mgr
            .get_mut(sid)
            .unwrap()
            .apply_ops(&[BuilderOp::DropArtist {
                artist: artist("art_artist b", "Artist B"),
            }]);
        assert!(updated.dirty);
        assert!(updated.can_undo);
        assert_eq!(updated.track_count, 2);

        let extra = vec![simple("t4", "Artist C")];
        mgr.get_mut(sid)
            .unwrap()
            .apply_set_op(PlaylistSetOp::Merge, &extra);

        let preview = mgr.get(sid).unwrap().diff_preview();
        assert_eq!(preview.added, 1);
        assert_eq!(preview.removed, 1);
        assert_eq!(preview.moved, 0);
        assert!(preview.preserves_added_at);
        assert_eq!(preview.estimated_http_calls, 2);

        // Locked playlist rejects commit until unlocked.
        let err = mgr.get(sid).unwrap().prepare_commit().unwrap_err();
        assert!(matches!(err, BuilderError::PlaylistLocked { .. }));

        mgr.sync_lock_state(&pid, false);
        let plan = mgr.get(sid).unwrap().prepare_commit().unwrap();
        assert_eq!(plan.strategy, WriteStrategy::MinimalDiff);

        // Undo removes t4, redo restores it.
        let undone = mgr.get_mut(sid).unwrap().undo().unwrap();
        assert_eq!(undone.track_count, 2);
        assert!(undone.can_redo);
        let redone = mgr.get_mut(sid).unwrap().redo().unwrap();
        assert_eq!(redone.track_count, 3);

        mgr.remove(sid).unwrap();
        assert!(mgr.is_empty());
    }

    #[test]
    fn queue_builder_manual_loop_step_prev_round_trip_without_duplication() {
        // Two-track manual loop round trip.
        let mut qb = QueueBuilder::new();
        qb.load_context(
            Some(ContextUri::from("spotify:playlist:p_loop")),
            Some(simple("c0", "Artist C")),
            vec![simple("c1", "Artist C")],
        );
        qb.append(vec![simple("m1", "Artist M"), simple("m2", "Artist M")]);
        qb.set_loop_manual_only(true);

        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:m1");
        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:m2");
        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:m1");
        assert_eq!(qb.manual_cursor(), Some(0));
        assert_eq!(
            qb.manual_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:m1", "spotify:track:m2"]
        );

        assert_eq!(qb.step_prev().unwrap().uri.as_str(), "spotify:track:m2");
        assert_eq!(qb.manual_cursor(), Some(1));
        assert_eq!(
            qb.manual_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:m1", "spotify:track:m2"]
        );

        assert_eq!(qb.step_prev().unwrap().uri.as_str(), "spotify:track:m1");
        assert_eq!(qb.manual_cursor(), Some(0));
        assert_eq!(
            qb.manual_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:m1", "spotify:track:m2"]
        );

        assert_eq!(qb.step_prev().unwrap().uri.as_str(), "spotify:track:c0");
        assert_eq!(qb.manual_cursor(), None);
        assert_eq!(
            qb.manual_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:m1", "spotify:track:m2"]
        );

        // Single-track manual loop round trip keeps the track displayed in manual_queue.
        let mut single = QueueBuilder::new();
        single.load_context(None, Some(simple("s0", "Artist C")), vec![]);
        single.append(vec![simple("only", "Artist M")]);
        single.set_loop_manual_only(true);

        assert_eq!(
            single.advance_next().unwrap().uri.as_str(),
            "spotify:track:only"
        );
        assert_eq!(single.manual_cursor(), Some(0));
        assert_eq!(single.manual_queue().len(), 1);

        for _ in 0..3 {
            assert_eq!(
                single.advance_next().unwrap().uri.as_str(),
                "spotify:track:only"
            );
            assert_eq!(single.manual_cursor(), Some(0));
            assert_eq!(single.manual_queue().len(), 1);
        }
        for _ in 0..3 {
            assert_eq!(
                single.step_prev().unwrap().uri.as_str(),
                "spotify:track:only"
            );
            assert_eq!(single.manual_cursor(), Some(0));
            assert_eq!(single.manual_queue().len(), 1);
        }
        assert_eq!(single.step_prev().unwrap().uri.as_str(), "spotify:track:s0");
        assert_eq!(single.manual_cursor(), None);
        assert_eq!(
            single
                .manual_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:only"]
        );

        // Single-track manual loop when external_queue intercepts the next slot.
        let mut with_ext = QueueBuilder::new();
        with_ext.sync_from_remote(None, Some(simple("m_only", "Artist M")), vec![], vec![]);
        with_ext.append(vec![simple("m_only", "Artist M")]);
        with_ext.set_loop_manual_only(true);
        assert_eq!(
            with_ext.advance_next().unwrap().uri.as_str(),
            "spotify:track:m_only"
        );
        with_ext.sync_external_only(vec![simple("e1", "Artist E")]);
        assert!(with_ext.has_local_layering());
        assert_eq!(
            with_ext.advance_next().unwrap().uri.as_str(),
            "spotify:track:e1"
        );
        assert_eq!(with_ext.manual_cursor(), None);
        assert_eq!(
            with_ext
                .manual_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:m_only"]
        );
        assert_eq!(
            with_ext.step_prev().unwrap().uri.as_str(),
            "spotify:track:m_only"
        );
        assert_eq!(with_ext.manual_cursor(), Some(0));
        assert_eq!(
            with_ext
                .manual_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:m_only"]
        );
        assert_eq!(
            with_ext
                .external_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec!["spotify:track:e1"]
        );
    }

    #[test]
    fn queue_builder_layering_and_sync_external_only_helpers() {
        let mut qb = QueueBuilder::new();
        assert!(!qb.has_local_layering());

        qb.sync_from_remote(
            Some(ContextUri::from("spotify:playlist:p_ext")),
            Some(simple("c0", "Artist A")),
            vec![simple("e0", "Artist E")],
            vec![simple("c1", "Artist A")],
        );
        assert!(!qb.has_local_layering());
        assert!(!qb.is_dirty());

        let rev_before = qb.summary().revision;
        qb.sync_external_only(vec![simple("e0", "Artist E")]);
        assert_eq!(qb.summary().revision, rev_before);

        qb.sync_external_only(vec![simple("e1", "Artist E")]);
        assert_eq!(qb.summary().revision, rev_before + 1);
        assert!(!qb.is_dirty());
        assert_eq!(qb.current().unwrap().uri.as_str(), "spotify:track:c0");
        assert_eq!(qb.external_queue()[0].uri.as_str(), "spotify:track:e1");

        qb.append(vec![simple("m0", "Artist M")]);
        assert!(qb.has_local_layering());
        qb.mark_clean();
        assert!(!qb.is_dirty());

        let rev_dirty = qb.summary().revision;
        qb.mark_dirty();
        assert!(qb.is_dirty());
        assert_eq!(qb.summary().revision, rev_dirty + 1);
    }

    #[test]
    fn stage_advance_original_by_ops_supports_partial_commit_retries() {
        let pid = PlaylistId::from("pl_retry");
        let t1 = simple("t1", "Artist A");
        let t2 = simple("t2", "Artist B");
        let t3 = simple("t3", "Artist C");
        let t4 = simple("t4", "Artist D");
        let t5 = simple("t5", "Artist E");

        let mut mgr = StageManager::new();
        let summary = mgr.open(pid, vec![t1.clone(), t2.clone(), t3.clone()], false);
        let sid = summary.stage_id;

        // Desired: remove t2, reorder [t3, t1], add t4.
        let stage = mgr.get_mut(sid).unwrap();
        stage.apply_ops(&[BuilderOp::DropArtist {
            artist: artist("art_artist b", "Artist B"),
        }]);
        stage.apply_set_op(PlaylistSetOp::Merge, std::slice::from_ref(&t4));
        stage.apply_ops(&[BuilderOp::Reverse]);
        // current is now [t4, t3, t1].
        let full_plan = stage.prepare_commit().unwrap();
        assert_eq!(full_plan.strategy, WriteStrategy::MinimalDiff);
        assert!(full_plan.ops.len() >= 2);

        // Simulate executing only the Remove op, then re-planning.
        mgr.advance_original_by_ops(sid, &full_plan.ops[..1])
            .unwrap();
        let remaining_plan = mgr.get(sid).unwrap().prepare_commit().unwrap();
        assert_eq!(remaining_plan.remove_calls, 0);
        let orig_after_rem: Vec<TrackUri> = mgr
            .get(sid)
            .unwrap()
            .original_tracks()
            .iter()
            .map(|t| t.uri.clone())
            .collect();
        let desired_uris: Vec<TrackUri> = mgr
            .get(sid)
            .unwrap()
            .current_tracks()
            .iter()
            .map(|t| t.uri.clone())
            .collect();
        assert_eq!(
            simulate_ops(&orig_after_rem, &remaining_plan.ops),
            desired_uris
        );

        // Apply remaining ops (Reorder + Add) -> plan becomes NoOp.
        mgr.advance_original_by_ops(sid, &remaining_plan.ops)
            .unwrap();
        let noop_plan = mgr.get(sid).unwrap().prepare_commit().unwrap();
        assert_eq!(noop_plan.strategy, WriteStrategy::NoOp);
        assert_eq!(noop_plan.total_calls(), 0);

        // Directly verify Replace and unknown-URI fallback resolution.
        let stage = mgr.get_mut(sid).unwrap();
        let unknown_ep = TrackUri::from("spotify:episode:ep_unknown");
        stage.advance_original_by_ops(&[
            PlaylistWriteOp::Replace {
                uris: vec![t1.uri.clone(), t5.uri.clone()],
            },
            PlaylistWriteOp::Add {
                uris: vec![unknown_ep.clone()],
                position: 1,
            },
        ]);
        let replaced = stage.original_tracks();
        assert_eq!(replaced.len(), 3);
        assert_eq!(replaced[0].uri, t1.uri);
        assert_eq!(replaced[0].name, t1.name);
        assert_eq!(replaced[1].uri, unknown_ep);
        assert_eq!(replaced[1].media_type, MediaType::Episode);
        assert_eq!(replaced[2].uri, t5.uri);
    }

    #[test]
    fn queue_builder_load_context_resets_loop_manual_only() {
        let mut qb = QueueBuilder::new();
        qb.load_context(
            Some(ContextUri::from("spotify:playlist:p1")),
            Some(simple("t1", "Artist A")),
            vec![simple("t2", "Artist A")],
        );
        qb.insert_next(vec![simple("m1", "Artist M")]);
        qb.set_loop_manual_only(true);
        assert!(qb.loop_manual_only());
        assert!(qb.has_local_layering());

        let summary = qb.load_context(
            Some(ContextUri::from("spotify:playlist:p2")),
            Some(simple("n1", "Artist B")),
            vec![simple("n2", "Artist B")],
        );
        assert!(!summary.loop_manual_only);
        assert!(!qb.loop_manual_only());
        assert!(!qb.has_local_layering());
        assert!(!qb.is_dirty());
        assert!(qb.manual_queue().is_empty());

        // Undo restores the previous loop_manual_only setting.
        qb.undo().unwrap();
        assert!(qb.loop_manual_only());
        assert_eq!(qb.manual_queue().len(), 1);
    }

    #[test]
    fn queue_builder_sync_from_remote_resets_local_state_and_preserves_undo() {
        let mut qb = QueueBuilder::new();
        qb.restore_checkpoint(
            Some(ContextUri::from("spotify:playlist:p1")),
            Some(simple("t1", "Artist A")),
            vec![simple("m1", "Artist M")],
            vec![simple("t2", "Artist A")],
            None,
            true,
        );
        // Advance into the manual layer so history and current_layer are non-default.
        assert_eq!(
            qb.advance_next().unwrap().uri,
            TrackUri::from("spotify:track:m1")
        );
        assert_eq!(qb.current_layer(), QueueLayer::Manual);
        assert!(!qb.history().is_empty());
        assert!(qb.loop_manual_only());

        let summary = qb.sync_from_remote(
            Some(ContextUri::from("spotify:playlist:p2")),
            Some(simple("r1", "Artist R")),
            vec![simple("ext1", "Artist E")],
            vec![simple("r2", "Artist R")],
        );
        assert!(!summary.loop_manual_only);
        assert!(!qb.loop_manual_only());
        assert!(!qb.has_local_layering());
        assert!(!qb.is_dirty());
        assert_eq!(qb.current_layer(), QueueLayer::Context);
        assert!(qb.manual_queue().is_empty());
        assert!(qb.history().is_empty());
        assert_eq!(qb.external_queue().len(), 1);
        assert_eq!(qb.context_queue().len(), 1);
        // Undo history recorded before mirroring stays intact so accidental load_context
        // switches remain undoable after Soloist emits QueueChanged.
        assert!(summary.can_undo);
    }

    #[test]
    fn queue_builder_manual_loop_displays_full_queue_until_disabled_and_drained() {
        let mut qb = QueueBuilder::new();
        qb.load_context(
            Some(ContextUri::from("spotify:playlist:p_full")),
            Some(simple("c0", "Artist C")),
            vec![simple("c1", "Artist C"), simple("c2", "Artist C")],
        );
        qb.append(vec![
            simple("m1", "Artist M"),
            simple("m2", "Artist M"),
            simple("m3", "Artist M"),
        ]);

        // Entering manual_queue enters cursor mode immediately even when loop_manual_only is off,
        // so active_index and the full manual queue stay consistent before and after toggling loop.
        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:m1");
        assert_eq!(qb.manual_queue().len(), 3);
        assert_eq!(qb.manual_cursor(), Some(0));
        let summary = qb.set_loop_manual_only(true);
        assert_eq!(summary.manual_len, 3);
        assert_eq!(summary.manual_cursor, Some(0));

        // Slice reports active_index matching summary.active_manual_index() and keeps all 3 visible.
        let slice = qb.slice(0, 10);
        assert_eq!(slice.entries.len(), 5);
        assert_eq!(slice.active_index, Some(0));
        assert_eq!(summary.active_manual_index(), Some(0));

        // Advance around the 3-track loop and verify clean backward reconcile (clean prev).
        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:m2");
        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:m3");
        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:m1");
        qb.mark_clean();
        assert!(qb.reconcile_backend_track(&simple("m3", "Artist M")));
        assert_eq!(qb.manual_cursor(), Some(2));
        assert!(!qb.is_dirty());
        assert!(qb.reconcile_backend_track(&simple("m2", "Artist M")));
        assert_eq!(qb.manual_cursor(), Some(1));
        assert!(!qb.is_dirty());

        // On m2: full queue stays in stable order, save_as_playlist avoids duplicating m2.
        assert_eq!(
            qb.save_as_playlist_tracks()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec![
                "spotify:track:m1",
                "spotify:track:m2",
                "spotify:track:m3",
                "spotify:track:c1",
                "spotify:track:c2",
            ]
        );

        // insert_next places tracks right after the active cursor (m2 -> m_next -> m3).
        qb.insert_next(vec![simple("m_next", "Artist M")]);
        assert_eq!(qb.manual_cursor(), Some(1));
        assert_eq!(
            qb.manual_queue()
                .iter()
                .map(|t| t.uri.as_str())
                .collect::<Vec<_>>(),
            vec![
                "spotify:track:m1",
                "spotify:track:m2",
                "spotify:track:m_next",
                "spotify:track:m3",
            ]
        );

        // Removing an entry before cursor shifts cursor left; removing cursor itself keeps current
        // playing and resumes at the following entry.
        qb.remove_indices(&[0]).unwrap();
        assert_eq!(qb.manual_cursor(), Some(0));
        qb.undo().unwrap();
        assert_eq!(qb.manual_cursor(), Some(1));

        // Moving m2 (index 1) to index 2 moves manual_cursor with it.
        qb.move_item(1, 2).unwrap();
        assert_eq!(qb.manual_cursor(), Some(2));
        qb.undo().unwrap();
        assert_eq!(qb.manual_cursor(), Some(1));

        // Disable loop_manual_only mid-loop: full manual_queue stays visible while draining
        // m_next -> m3, does not replay m1, then clears once playback enters c1.
        qb.set_loop_manual_only(false);
        assert_eq!(
            qb.materialized_uris(10, false)
                .iter()
                .map(TrackUri::as_str)
                .collect::<Vec<_>>(),
            vec![
                "spotify:track:m2",
                "spotify:track:m_next",
                "spotify:track:m3",
                "spotify:track:c1",
                "spotify:track:c2",
            ]
        );
        assert_eq!(
            qb.advance_next().unwrap().uri.as_str(),
            "spotify:track:m_next"
        );
        assert_eq!(qb.manual_cursor(), Some(2));
        assert_eq!(qb.manual_queue().len(), 4);

        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:m3");
        assert_eq!(qb.manual_cursor(), Some(3));
        assert_eq!(qb.manual_queue().len(), 4);

        assert_eq!(qb.advance_next().unwrap().uri.as_str(), "spotify:track:c1");
        assert_eq!(qb.manual_cursor(), None);
        assert!(qb.manual_queue().is_empty());

        // Stepping back from c1 restores the cleared manual queue at its last entry (m3).
        assert_eq!(qb.step_prev().unwrap().uri.as_str(), "spotify:track:m3");
        assert_eq!(qb.manual_cursor(), Some(3));
        assert_eq!(qb.manual_queue().len(), 4);

        // restore_checkpoint re-attaches persisted manual_cursor even when loop_manual_only is off.
        let mut restored_non_loop = QueueBuilder::new();
        let summary_non_loop = restored_non_loop.restore_checkpoint(
            Some(ContextUri::from("spotify:playlist:p_full")),
            Some(simple("m2", "Artist M")),
            vec![
                simple("m1", "Artist M"),
                simple("m2", "Artist M"),
                simple("m3", "Artist M"),
            ],
            vec![simple("c1", "Artist C")],
            Some(1),
            false,
        );
        assert_eq!(summary_non_loop.manual_cursor, Some(1));
        assert_eq!(restored_non_loop.current_layer(), QueueLayer::Manual);

        // Legacy loop-manual checkpoints without manual_cursor still re-attach via current match.
        let mut restored = QueueBuilder::new();
        let summary = restored.restore_checkpoint(
            Some(ContextUri::from("spotify:playlist:p_full")),
            Some(simple("m2", "Artist M")),
            vec![
                simple("m1", "Artist M"),
                simple("m2", "Artist M"),
                simple("m3", "Artist M"),
            ],
            vec![simple("c1", "Artist C")],
            None,
            true,
        );
        assert_eq!(summary.manual_cursor, Some(1));
        assert_eq!(restored.current_layer(), QueueLayer::Manual);

        // Even with empty history after checkpoint restore, clean prev reconciles backward.
        assert!(restored.reconcile_backend_track(&simple("m1", "Artist M")));
        assert_eq!(restored.manual_cursor(), Some(0));
        assert!(restored.reconcile_backend_track(&simple("m3", "Artist M")));
        assert_eq!(restored.manual_cursor(), Some(2));
    }
}
