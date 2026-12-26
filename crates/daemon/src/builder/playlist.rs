//! Playlist staging buffers, undo/redo history, and LCS minimal-diff write planner.

use std::collections::{HashMap, HashSet};

use smoothie_protocol::{
    AlbumRef, BuilderOp, MediaType, PlaylistDiffPreview, PlaylistId, PlaylistSetOp, StageId,
    StageSummary, TrackSummary, TrackUri,
};

use crate::builder::BuilderError;
use crate::builder::ops::{apply_ops, apply_set_op};

/// Maximum number of track URIs accepted per Spotify playlist write call.
pub const SPOTIFY_BATCH_LIMIT: usize = 100;

/// Extra HTTP calls tolerated for incremental diffs to preserve Spotify `added_at`
/// timestamps on surviving tracks before switching to full replacement.
const PRESERVE_ADDED_AT_CALL_SLACK: usize = 4;

/// Maximum undo depth retained per open playlist staging buffer.
const MAX_STAGE_UNDO_DEPTH: usize = 64;

/// Single Spotify `/playlists/{id}/items` write operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlaylistWriteOp {
    Remove {
        uris: Vec<TrackUri>,
    },
    Reorder {
        range_start: usize,
        insert_before: usize,
        range_length: usize,
    },
    Add {
        uris: Vec<TrackUri>,
        position: usize,
    },
    Replace {
        uris: Vec<TrackUri>,
    },
}

/// Strategy selected by the playlist diff planner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteStrategy {
    /// Playlist is unchanged; zero API calls needed.
    NoOp,
    /// Incremental `DELETE` + LCS `PUT` reorder + `POST` add preserving `added_at`.
    MinimalDiff,
    /// Full replacement required because duplicate URIs make URI-based `DELETE` unsafe.
    NaiveReplaceDuplicates,
    /// Full replacement chosen because heavy reordering costs more calls than replacing.
    NaiveReplaceCostOptimal,
}

/// Complete planned sequence of Spotify Web API mutations for a playlist commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WritePlan {
    pub strategy: WriteStrategy,
    pub ops: Vec<PlaylistWriteOp>,
    pub remove_calls: usize,
    pub reorder_calls: usize,
    pub add_calls: usize,
    pub replace_calls: usize,
}

impl WritePlan {
    /// Total number of sequential Web API requests required to execute this plan.
    pub fn total_calls(&self) -> usize {
        self.ops.len()
    }

    /// Returns true when untouched tracks keep their original Spotify `added_at` timestamps.
    pub fn preserves_added_at(&self) -> bool {
        matches!(
            self.strategy,
            WriteStrategy::NoOp | WriteStrategy::MinimalDiff
        )
    }

    /// Returns true when the plan replaces the playlist instead of applying incremental diffs.
    pub fn uses_naive_replace(&self) -> bool {
        matches!(
            self.strategy,
            WriteStrategy::NaiveReplaceDuplicates | WriteStrategy::NaiveReplaceCostOptimal
        )
    }

    fn from_ops(strategy: WriteStrategy, ops: Vec<PlaylistWriteOp>) -> Self {
        let mut remove_calls = 0;
        let mut reorder_calls = 0;
        let mut add_calls = 0;
        let mut replace_calls = 0;
        for op in &ops {
            match op {
                PlaylistWriteOp::Remove { .. } => remove_calls += 1,
                PlaylistWriteOp::Reorder { .. } => reorder_calls += 1,
                PlaylistWriteOp::Add { .. } => add_calls += 1,
                PlaylistWriteOp::Replace { .. } => replace_calls += 1,
            }
        }
        Self {
            strategy,
            ops,
            remove_calls,
            reorder_calls,
            add_calls,
            replace_calls,
        }
    }
}

/// Plans a full replacement (`PUT` first batch + `POST` remaining batches of 100).
pub fn plan_naive_replace(desired: &[TrackUri]) -> WritePlan {
    let mut ops = Vec::new();
    let first_end = desired.len().min(SPOTIFY_BATCH_LIMIT);
    ops.push(PlaylistWriteOp::Replace {
        uris: desired[..first_end].to_vec(),
    });
    let mut pos = first_end;
    while pos < desired.len() {
        let end = (pos + SPOTIFY_BATCH_LIMIT).min(desired.len());
        ops.push(PlaylistWriteOp::Add {
            uris: desired[pos..end].to_vec(),
            position: pos,
        });
        pos = end;
    }
    WritePlan::from_ops(WriteStrategy::NaiveReplaceCostOptimal, ops)
}

/// Computes an incremental write plan (batch remove + LCS block reorder + batch add),
/// falling back to replacement only when duplicate URIs make URI-based `DELETE` unsafe.
pub fn plan_minimal_diff_raw(current: &[TrackUri], desired: &[TrackUri]) -> WritePlan {
    if current == desired {
        return WritePlan::from_ops(WriteStrategy::NoOp, Vec::new());
    }

    // Spotify's URI-based DELETE removes every occurrence of a URI, so playlists with
    // duplicates must fall back to full replacement.
    if has_duplicates(current) || has_duplicates(desired) {
        let mut plan = plan_naive_replace(desired);
        plan.strategy = WriteStrategy::NaiveReplaceDuplicates;
        return plan;
    }

    let desired_set: HashSet<&str> = desired.iter().map(TrackUri::as_str).collect();
    let mut ops: Vec<PlaylistWriteOp> = Vec::new();

    // Phase 1: batch-remove URIs no longer present in `desired`.
    let to_remove: Vec<TrackUri> = current
        .iter()
        .filter(|u| !desired_set.contains(u.as_str()))
        .cloned()
        .collect();
    for chunk in to_remove.chunks(SPOTIFY_BATCH_LIMIT) {
        ops.push(PlaylistWriteOp::Remove {
            uris: chunk.to_vec(),
        });
    }

    let mut work: Vec<TrackUri> = current
        .iter()
        .filter(|u| desired_set.contains(u.as_str()))
        .cloned()
        .collect();
    let kept_set: HashSet<&str> = current
        .iter()
        .filter(|u| desired_set.contains(u.as_str()))
        .map(TrackUri::as_str)
        .collect();
    let desired_kept: Vec<TrackUri> = desired
        .iter()
        .filter(|u| kept_set.contains(u.as_str()))
        .cloned()
        .collect();

    // Phase 2: move contiguous non-LCS blocks so `work` matches `desired_kept`.
    if work != desired_kept {
        let lcs_set = compute_lcs_set(&work, &desired_kept);
        let mut idx = 0usize;
        while idx < desired_kept.len() {
            if lcs_set.contains(desired_kept[idx].as_str()) {
                idx += 1;
                continue;
            }

            let start_pos = work
                .iter()
                .position(|u| u == &desired_kept[idx])
                .expect("kept URI missing from working list");
            let mut run_len = 1usize;
            while idx + run_len < desired_kept.len()
                && !lcs_set.contains(desired_kept[idx + run_len].as_str())
                && start_pos + run_len < work.len()
                && work[start_pos + run_len] == desired_kept[idx + run_len]
            {
                run_len += 1;
            }

            let insert_before = if idx == 0 {
                0
            } else {
                let pred = &desired_kept[idx - 1];
                let pred_pos = work
                    .iter()
                    .position(|u| u == pred)
                    .expect("predecessor missing from working list");
                pred_pos + 1
            };

            let is_noop = insert_before >= start_pos && insert_before <= start_pos + run_len;
            if !is_noop {
                apply_reorder(&mut work, start_pos, insert_before, run_len);
                ops.push(PlaylistWriteOp::Reorder {
                    range_start: start_pos,
                    insert_before,
                    range_length: run_len,
                });
            }
            idx += run_len;
        }
    }
    debug_assert_eq!(work, desired_kept);

    // Phase 3: insert contiguous runs of newly added URIs in batches of up to 100.
    let mut pos = 0usize;
    while pos < desired.len() {
        if pos < work.len() && work[pos] == desired[pos] {
            pos += 1;
            continue;
        }
        let run_start = pos;
        let mut to_add = Vec::new();
        while pos < desired.len() && !kept_set.contains(desired[pos].as_str()) {
            to_add.push(desired[pos].clone());
            pos += 1;
        }
        let mut insert_pos = run_start;
        for chunk in to_add.chunks(SPOTIFY_BATCH_LIMIT) {
            let chunk_vec = chunk.to_vec();
            for (offset, uri) in chunk_vec.iter().enumerate() {
                work.insert(insert_pos + offset, uri.clone());
            }
            ops.push(PlaylistWriteOp::Add {
                uris: chunk_vec,
                position: insert_pos,
            });
            insert_pos += chunk.len();
        }
    }
    debug_assert_eq!(work, desired);

    WritePlan::from_ops(WriteStrategy::MinimalDiff, ops)
}

/// Computes the preferred Spotify write plan, preserving `added_at` timestamps via incremental
/// diffs for normal edits and falling back to full replacement when duplicate URIs exist, the
/// playlist is cleared, or heavy reordering exceeds the incremental call budget.
pub fn plan_optimal_diff(current: &[TrackUri], desired: &[TrackUri]) -> WritePlan {
    if current == desired {
        return WritePlan::from_ops(WriteStrategy::NoOp, Vec::new());
    }
    let minimal = plan_minimal_diff_raw(current, desired);
    if minimal.uses_naive_replace() {
        return minimal;
    }
    let naive = plan_naive_replace(desired);
    let slack = if desired.is_empty() {
        0
    } else {
        PRESERVE_ADDED_AT_CALL_SLACK
    };
    if minimal.total_calls() > naive.total_calls() + slack {
        naive
    } else {
        minimal
    }
}

/// Simulates Spotify's `/playlists/{id}/items` mutations in memory for verification.
pub fn simulate_ops(current: &[TrackUri], ops: &[PlaylistWriteOp]) -> Vec<TrackUri> {
    let mut state = current.to_vec();
    for op in ops {
        match op {
            PlaylistWriteOp::Remove { uris } => {
                let drop_set: HashSet<&str> = uris.iter().map(TrackUri::as_str).collect();
                state.retain(|u| !drop_set.contains(u.as_str()));
            }
            PlaylistWriteOp::Reorder {
                range_start,
                insert_before,
                range_length,
            } => {
                apply_reorder(&mut state, *range_start, *insert_before, *range_length);
            }
            PlaylistWriteOp::Add { uris, position } => {
                let pos = (*position).min(state.len());
                for (offset, uri) in uris.iter().enumerate() {
                    state.insert(pos + offset, uri.clone());
                }
            }
            PlaylistWriteOp::Replace { uris } => {
                state = uris.clone();
            }
        }
    }
    state
}

/// Local staged editing buffer for a single playlist with undo/redo and diff preview.
#[derive(Debug, Clone)]
pub struct PlaylistStage {
    stage_id: StageId,
    playlist_id: PlaylistId,
    locked: bool,
    original: Vec<TrackSummary>,
    current: Vec<TrackSummary>,
    undo_stack: Vec<Vec<TrackSummary>>,
    redo_stack: Vec<Vec<TrackSummary>>,
}

impl PlaylistStage {
    /// Creates a new staging buffer initialized with a playlist's cached tracks.
    pub fn new(
        stage_id: StageId,
        playlist_id: PlaylistId,
        tracks: Vec<TrackSummary>,
        locked: bool,
    ) -> Self {
        Self {
            stage_id,
            playlist_id,
            locked,
            original: tracks.clone(),
            current: tracks,
            undo_stack: Vec::new(),
            redo_stack: Vec::new(),
        }
    }

    /// Returns the staging buffer's identifier.
    pub fn stage_id(&self) -> StageId {
        self.stage_id
    }

    /// Returns the target playlist ID.
    pub fn playlist_id(&self) -> &PlaylistId {
        &self.playlist_id
    }

    /// Returns whether the target playlist is currently locked against commits.
    pub fn is_locked(&self) -> bool {
        self.locked
    }

    /// Updates the cached lock flag when `SetPlaylistLocked` toggles while staged.
    pub fn set_locked(&mut self, locked: bool) {
        self.locked = locked;
    }

    /// Returns the original tracks loaded when the stage opened.
    pub fn original_tracks(&self) -> &[TrackSummary] {
        &self.original
    }

    /// Returns the current staged tracks.
    pub fn current_tracks(&self) -> &[TrackSummary] {
        &self.current
    }

    /// Returns a paginated slice of the staged track list.
    pub fn tracks_slice(&self, offset: usize, limit: usize) -> Vec<TrackSummary> {
        if offset >= self.current.len() || limit == 0 {
            return Vec::new();
        }
        let end = offset.saturating_add(limit).min(self.current.len());
        self.current[offset..end].to_vec()
    }

    /// Returns the wire `StageSummary` describing this buffer.
    pub fn summary(&self) -> StageSummary {
        StageSummary {
            stage_id: self.stage_id,
            playlist_id: self.playlist_id.clone(),
            track_count: self.current.len(),
            locked: self.locked,
            can_undo: !self.undo_stack.is_empty(),
            can_redo: !self.redo_stack.is_empty(),
            dirty: self.is_dirty(),
        }
    }

    /// Returns true when the staged URI order differs from the original snapshot.
    pub fn is_dirty(&self) -> bool {
        self.original.len() != self.current.len()
            || self
                .original
                .iter()
                .zip(self.current.iter())
                .any(|(a, b)| a.uri != b.uri)
    }

    /// Applies one or more `BuilderOp` transforms locally, pushing an undo entry on change.
    pub fn apply_ops(&mut self, ops: &[BuilderOp]) -> StageSummary {
        if ops.is_empty() {
            return self.summary();
        }
        let next = apply_ops(self.current.clone(), ops);
        self.commit_staged_change(next);
        self.summary()
    }

    /// Applies a multi-playlist set operation (`Merge`, `Intersect`, `Subtract`) locally.
    pub fn apply_set_op(&mut self, op: PlaylistSetOp, other: &[TrackSummary]) -> StageSummary {
        let next = apply_set_op(self.current.clone(), other, op);
        self.commit_staged_change(next);
        self.summary()
    }

    /// Restores the previous staged track list from the undo stack.
    pub fn undo(&mut self) -> Result<StageSummary, BuilderError> {
        let prev = self.undo_stack.pop().ok_or(BuilderError::NothingToUndo)?;
        let cur = std::mem::replace(&mut self.current, prev);
        self.redo_stack.push(cur);
        Ok(self.summary())
    }

    /// Re-applies an undone staged track list from the redo stack.
    pub fn redo(&mut self) -> Result<StageSummary, BuilderError> {
        let next = self.redo_stack.pop().ok_or(BuilderError::NothingToRedo)?;
        let cur = std::mem::replace(&mut self.current, next);
        self.undo_stack.push(cur);
        Ok(self.summary())
    }

    /// Computes the optimal Spotify write plan transforming `original` into `current`.
    pub fn plan_write(&self) -> WritePlan {
        let orig_uris: Vec<TrackUri> = self.original.iter().map(|t| t.uri.clone()).collect();
        let cur_uris: Vec<TrackUri> = self.current.iter().map(|t| t.uri.clone()).collect();
        plan_optimal_diff(&orig_uris, &cur_uris)
    }

    /// Computes a human-readable diff preview before any Spotify write executes.
    pub fn diff_preview(&self) -> PlaylistDiffPreview {
        let orig_uris: Vec<TrackUri> = self.original.iter().map(|t| t.uri.clone()).collect();
        let cur_uris: Vec<TrackUri> = self.current.iter().map(|t| t.uri.clone()).collect();
        let plan = plan_optimal_diff(&orig_uris, &cur_uris);
        let (added, removed, moved) = compute_diff_counts(&orig_uris, &cur_uris);

        PlaylistDiffPreview {
            stage_id: self.stage_id,
            playlist_id: self.playlist_id.clone(),
            added,
            removed,
            moved,
            estimated_http_calls: plan.total_calls(),
            preserves_added_at: plan.preserves_added_at(),
            uses_naive_replace: plan.uses_naive_replace(),
        }
    }

    /// Verifies that the playlist is unlocked and returns the executable write plan.
    pub fn prepare_commit(&self) -> Result<WritePlan, BuilderError> {
        if self.locked {
            return Err(BuilderError::PlaylistLocked {
                playlist_id: self.playlist_id.to_string(),
            });
        }
        Ok(self.plan_write())
    }

    /// Advances `original` by a prefix of already-executed write operations so retrying
    /// `prepare_commit()` after partial Spotify execution only plans the remaining diff.
    pub fn advance_original_by_ops(&mut self, ops: &[PlaylistWriteOp]) {
        for op in ops {
            match op {
                PlaylistWriteOp::Remove { uris } => {
                    let drop_set: HashSet<&str> = uris.iter().map(TrackUri::as_str).collect();
                    self.original.retain(|t| !drop_set.contains(t.uri.as_str()));
                }
                PlaylistWriteOp::Reorder {
                    range_start,
                    insert_before,
                    range_length,
                } => {
                    apply_reorder(
                        &mut self.original,
                        *range_start,
                        *insert_before,
                        *range_length,
                    );
                }
                PlaylistWriteOp::Add { uris, position } => {
                    let pos = (*position).min(self.original.len());
                    let resolved: Vec<TrackSummary> =
                        uris.iter().map(|u| self.resolve_track_for_uri(u)).collect();
                    for (offset, track) in resolved.into_iter().enumerate() {
                        self.original.insert(pos + offset, track);
                    }
                }
                PlaylistWriteOp::Replace { uris } => {
                    self.original = uris.iter().map(|u| self.resolve_track_for_uri(u)).collect();
                }
            }
        }
    }

    fn resolve_track_for_uri(&self, uri: &TrackUri) -> TrackSummary {
        if let Some(track) = self
            .current
            .iter()
            .chain(self.original.iter())
            .find(|t| &t.uri == uri)
        {
            return track.clone();
        }
        TrackSummary {
            uri: uri.clone(),
            media_type: MediaType::from_uri_and_entity(uri.as_str(), None),
            linked_from_uri: None,
            isrc: None,
            name: String::new(),
            artists: Vec::new(),
            album: AlbumRef {
                id: None,
                name: String::new(),
            },
            duration_ms: 0,
            explicit: false,
            release_year: None,
            cover_url: None,
        }
    }

    fn commit_staged_change(&mut self, next: Vec<TrackSummary>) {
        if next == self.current {
            return;
        }
        let prev = std::mem::replace(&mut self.current, next);
        self.undo_stack.push(prev);
        if self.undo_stack.len() > MAX_STAGE_UNDO_DEPTH {
            let excess = self.undo_stack.len() - MAX_STAGE_UNDO_DEPTH;
            self.undo_stack.drain(0..excess);
        }
        self.redo_stack.clear();
    }
}

/// Registry owning active playlist staging buffers keyed by `StageId`.
#[derive(Debug)]
pub struct StageManager {
    /// Next monotonic identifier assigned by `StageManager::open`.
    next_stage_id: StageId,
    stages: HashMap<StageId, PlaylistStage>,
}

impl Default for StageManager {
    fn default() -> Self {
        Self::new()
    }
}

impl StageManager {
    /// Creates an empty stage registry.
    pub fn new() -> Self {
        Self {
            next_stage_id: StageId(1),
            stages: HashMap::new(),
        }
    }

    /// Opens a new staging buffer for `playlist_id` and returns its initial summary.
    pub fn open(
        &mut self,
        playlist_id: PlaylistId,
        tracks: Vec<TrackSummary>,
        locked: bool,
    ) -> StageSummary {
        let stage_id = self.next_stage_id;
        self.next_stage_id = StageId(stage_id.0.wrapping_add(1).max(1));
        let stage = PlaylistStage::new(stage_id, playlist_id, tracks, locked);
        let summary = stage.summary();
        self.stages.insert(stage_id, stage);
        summary
    }

    /// Borrows an open stage immutably.
    pub fn get(&self, stage_id: StageId) -> Result<&PlaylistStage, BuilderError> {
        self.stages
            .get(&stage_id)
            .ok_or(BuilderError::StageNotFound {
                stage_id: stage_id.0,
            })
    }

    /// Borrows an open stage mutably.
    pub fn get_mut(&mut self, stage_id: StageId) -> Result<&mut PlaylistStage, BuilderError> {
        self.stages
            .get_mut(&stage_id)
            .ok_or(BuilderError::StageNotFound {
                stage_id: stage_id.0,
            })
    }

    /// Removes and returns an open stage (used by discard or after commit succeeds).
    pub fn remove(&mut self, stage_id: StageId) -> Result<PlaylistStage, BuilderError> {
        self.stages
            .remove(&stage_id)
            .ok_or(BuilderError::StageNotFound {
                stage_id: stage_id.0,
            })
    }

    /// Synchronizes lock status onto all open stages targeting `playlist_id`.
    pub fn sync_lock_state(&mut self, playlist_id: &PlaylistId, locked: bool) {
        for stage in self.stages.values_mut() {
            if stage.playlist_id() == playlist_id {
                stage.set_locked(locked);
            }
        }
    }

    /// Advances an open stage's `original` snapshot by already-executed write operations.
    pub fn advance_original_by_ops(
        &mut self,
        stage_id: StageId,
        ops: &[PlaylistWriteOp],
    ) -> Result<(), BuilderError> {
        self.get_mut(stage_id)?.advance_original_by_ops(ops);
        Ok(())
    }

    /// Returns the number of currently open staging buffers.
    pub fn len(&self) -> usize {
        self.stages.len()
    }

    /// Returns true when no staging buffers are open.
    pub fn is_empty(&self) -> bool {
        self.stages.is_empty()
    }
}

fn compute_diff_counts(original: &[TrackUri], desired: &[TrackUri]) -> (usize, usize, usize) {
    let mut orig_counts: HashMap<&str, usize> = HashMap::new();
    for u in original {
        *orig_counts.entry(u.as_str()).or_insert(0) += 1;
    }

    let mut desired_counts: HashMap<&str, usize> = HashMap::new();
    for u in desired {
        *desired_counts.entry(u.as_str()).or_insert(0) += 1;
    }

    let mut added = 0usize;
    for (uri, &d_count) in &desired_counts {
        let o_count = orig_counts.get(uri).copied().unwrap_or(0);
        if d_count > o_count {
            added += d_count - o_count;
        }
    }

    let mut removed = 0usize;
    for (uri, &o_count) in &orig_counts {
        let d_count = desired_counts.get(uri).copied().unwrap_or(0);
        if o_count > d_count {
            removed += o_count - d_count;
        }
    }

    if original == desired {
        return (0, 0, 0);
    }

    let moved = if !has_duplicates(original) && !has_duplicates(desired) {
        let desired_set: HashSet<&str> = desired.iter().map(TrackUri::as_str).collect();
        let kept_orig: Vec<TrackUri> = original
            .iter()
            .filter(|u| desired_set.contains(u.as_str()))
            .cloned()
            .collect();
        let kept_set: HashSet<&str> = kept_orig.iter().map(TrackUri::as_str).collect();
        let kept_desired: Vec<TrackUri> = desired
            .iter()
            .filter(|u| kept_set.contains(u.as_str()))
            .cloned()
            .collect();
        let lcs_len = compute_lcs_set(&kept_orig, &kept_desired).len();
        kept_orig.len().saturating_sub(lcs_len)
    } else {
        // Pair each surviving duplicate occurrence in order, then measure out-of-order items via
        // LIS.
        let mut positions_by_uri: HashMap<&str, Vec<usize>> = HashMap::new();
        for (idx, u) in desired.iter().enumerate() {
            positions_by_uri.entry(u.as_str()).or_default().push(idx);
        }
        let mut cursor_by_uri: HashMap<&str, usize> = HashMap::new();
        let mut matched_positions = Vec::new();
        for u in original {
            if let Some(positions) = positions_by_uri.get(u.as_str()) {
                let cursor = cursor_by_uri.entry(u.as_str()).or_insert(0);
                if *cursor < positions.len() {
                    matched_positions.push(positions[*cursor]);
                    *cursor += 1;
                }
            }
        }
        let lis_len = lis_length(&matched_positions);
        matched_positions.len().saturating_sub(lis_len)
    };

    (added, removed, moved)
}

fn apply_reorder<T>(arr: &mut Vec<T>, range_start: usize, insert_before: usize, range_len: usize) {
    let start = range_start.min(arr.len());
    let end = start.saturating_add(range_len).min(arr.len());
    let actual_len = end - start;
    let moved: Vec<T> = arr.drain(start..end).collect();
    let dst = if insert_before > start {
        insert_before.saturating_sub(actual_len)
    } else {
        insert_before
    };
    let dst = dst.min(arr.len());
    for (offset, item) in moved.into_iter().enumerate() {
        arr.insert(dst + offset, item);
    }
}

fn has_duplicates(list: &[TrackUri]) -> bool {
    let mut seen = HashSet::with_capacity(list.len());
    list.iter().any(|u| !seen.insert(u.as_str()))
}

/// Computes the Longest Common Subsequence of two duplicate-free lists in O(n log n) time.
fn compute_lcs_set<'a>(work: &[TrackUri], target: &'a [TrackUri]) -> HashSet<&'a str> {
    let target_pos: HashMap<&str, usize> = target
        .iter()
        .enumerate()
        .map(|(i, u)| (u.as_str(), i))
        .collect();

    let seq: Vec<usize> = work
        .iter()
        .filter_map(|u| target_pos.get(u.as_str()).copied())
        .collect();

    if seq.is_empty() {
        return HashSet::new();
    }

    let mut tails: Vec<usize> = Vec::new();
    let mut prev: Vec<Option<usize>> = vec![None; seq.len()];

    for (i, &val) in seq.iter().enumerate() {
        let pos = tails.partition_point(|&tail_idx| seq[tail_idx] < val);
        if pos > 0 {
            prev[i] = Some(tails[pos - 1]);
        }
        if pos == tails.len() {
            tails.push(i);
        } else {
            tails[pos] = i;
        }
    }

    let mut lcs_uris = HashSet::new();
    let mut cur = tails.last().copied();
    while let Some(seq_idx) = cur {
        lcs_uris.insert(target[seq[seq_idx]].as_str());
        cur = prev[seq_idx];
    }
    lcs_uris
}

fn lis_length(seq: &[usize]) -> usize {
    let mut tails: Vec<usize> = Vec::new();
    for &val in seq {
        let pos = tails.partition_point(|&t| t < val);
        if pos == tails.len() {
            tails.push(val);
        } else {
            tails[pos] = val;
        }
    }
    tails.len()
}
