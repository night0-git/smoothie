//! Layered local queue state with undo/redo, manual-loop, and Connect materialization.

use std::collections::HashSet;

use smoothie_protocol::{
    BuilderOp, ContextUri, QueueEntry, QueueLayer, QueueSlice, QueueSummary, TrackSummary, TrackUri,
};

use crate::builder::BuilderError;
use crate::builder::identity::{SmartDedupeIndex, tracks_match_relink};
use crate::builder::ops::{apply_op, shuffle_slice};

/// Maximum number of URIs sent directly in a single Spotify `PUT /me/player/play` call.
pub const DIRECT_URI_PLAY_LIMIT: usize = 1_000;

/// Maximum number of repeated manual-loop tracks materialized into a Connect URI list.
const MANUAL_LOOP_MATERIALIZE_CAP: usize = 80;

/// Maximum number of undo states retained in memory.
const MAX_UNDO_DEPTH: usize = 64;

/// Maximum number of recently played tracks retained in `history`.
const MAX_HISTORY_LEN: usize = 200;

#[derive(Debug, Clone, PartialEq, Eq)]
struct HistoryItem {
    layer: QueueLayer,
    track: TrackSummary,
    /// True when advancing appended a copy of `track` to the tail of `manual_queue` under
    /// `loop_manual_only` (and it was not immediately popped back as `current`).
    looped_to_manual_tail: bool,
    /// True when a single-track `manual_queue` loop immediately popped the pushed track back as
    /// `current`, so stepping backward must not re-insert `current` onto `manual_queue`.
    self_looped: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct QueueMemento {
    context_uri: Option<ContextUri>,
    current: Option<TrackSummary>,
    current_layer: QueueLayer,
    external_queue: Vec<TrackSummary>,
    manual_queue: Vec<TrackSummary>,
    context_queue: Vec<TrackSummary>,
    history: Vec<HistoryItem>,
    loop_manual_only: bool,
}

/// Local layered queue engine owning `external_queue`, `manual_queue`, `context_queue`, playback
/// `history`, and bounded undo/redo history.
#[derive(Debug, Clone)]
pub struct QueueBuilder {
    context_uri: Option<ContextUri>,
    current: Option<TrackSummary>,
    current_layer: QueueLayer,
    external_queue: Vec<TrackSummary>,
    manual_queue: Vec<TrackSummary>,
    context_queue: Vec<TrackSummary>,
    history: Vec<HistoryItem>,
    loop_manual_only: bool,
    revision: u64,
    dirty: bool,
    undo_stack: Vec<QueueMemento>,
    redo_stack: Vec<QueueMemento>,
}

impl Default for QueueBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl QueueBuilder {
    /// Creates an empty queue builder.
    pub fn new() -> Self {
        Self {
            context_uri: None,
            current: None,
            current_layer: QueueLayer::Context,
            external_queue: Vec::new(),
            manual_queue: Vec::new(),
            context_queue: Vec::new(),
            history: Vec::new(),
            loop_manual_only: false,
            revision: 0,
            dirty: false,
            undo_stack: Vec::new(),
            redo_stack: Vec::new(),
        }
    }

    /// Replaces the active queue from a newly started playback context, recording an undo
    /// snapshot so accidental context switches can be undone.
    pub fn load_context(
        &mut self,
        context_uri: Option<ContextUri>,
        current: Option<TrackSummary>,
        context_queue: Vec<TrackSummary>,
    ) -> QueueSummary {
        self.push_undo_if_non_empty();
        self.replace_layers(
            context_uri,
            current,
            Vec::new(),
            Vec::new(),
            context_queue,
            false,
        )
    }

    /// Hydrates queue state from a persisted cold-start checkpoint without marking it dirty.
    pub fn restore_checkpoint(
        &mut self,
        context_uri: Option<ContextUri>,
        current: Option<TrackSummary>,
        manual_queue: Vec<TrackSummary>,
        context_queue: Vec<TrackSummary>,
        loop_manual_only: bool,
    ) -> QueueSummary {
        self.undo_stack.clear();
        self.redo_stack.clear();
        self.replace_layers(
            context_uri,
            current,
            Vec::new(),
            manual_queue,
            context_queue,
            loop_manual_only,
        )
    }

    /// Mirrors remote Connect queue state (preserving pre-existing Spotify `source: "queue"`
    /// entries in `external_queue`) without creating local dirty edits or clearing undo history.
    pub fn sync_from_remote(
        &mut self,
        context_uri: Option<ContextUri>,
        current: Option<TrackSummary>,
        external_queue: Vec<TrackSummary>,
        context_queue: Vec<TrackSummary>,
    ) -> QueueSummary {
        self.replace_layers(
            context_uri,
            current,
            external_queue,
            Vec::new(),
            context_queue,
            false,
        )
    }

    /// Replaces active queue layers and resets transient local state (`current_layer`, `history`,
    /// `dirty`) in one place so reset entry points cannot leave stale local flags behind.
    fn replace_layers(
        &mut self,
        context_uri: Option<ContextUri>,
        current: Option<TrackSummary>,
        external_queue: Vec<TrackSummary>,
        manual_queue: Vec<TrackSummary>,
        context_queue: Vec<TrackSummary>,
        loop_manual_only: bool,
    ) -> QueueSummary {
        self.context_uri = context_uri;
        self.current = current;
        self.current_layer = QueueLayer::Context;
        self.external_queue = external_queue;
        self.manual_queue = manual_queue;
        self.context_queue = context_queue;
        self.history.clear();
        self.loop_manual_only = loop_manual_only;
        self.dirty = false;
        self.bump_revision();
        self.summary()
    }

    /// Returns the compact `QueueSummary` broadcast in `Event::QueueChanged`.
    pub fn summary(&self) -> QueueSummary {
        QueueSummary {
            revision: self.revision,
            current: self.current.clone(),
            external_len: self.external_queue.len(),
            manual_len: self.manual_queue.len(),
            context_len: self.context_queue.len(),
            loop_manual_only: self.loop_manual_only,
            dirty: self.dirty,
            can_undo: !self.undo_stack.is_empty(),
            can_redo: !self.redo_stack.is_empty(),
        }
    }

    /// Returns a paginated slice across the unified upcoming layers
    /// (`ExternalQueue -> Manual -> Context`).
    pub fn slice(&self, offset: usize, limit: usize) -> QueueSlice {
        let total_len = self.upcoming_len();
        if offset >= total_len || limit == 0 {
            return QueueSlice {
                revision: self.revision,
                offset,
                total_len,
                entries: Vec::new(),
            };
        }

        let end = offset.saturating_add(limit).min(total_len);
        let mut entries = Vec::with_capacity(end - offset);
        for index in offset..end {
            let (layer, track) = self.entry_at(index).expect("index within upcoming_len");
            entries.push(QueueEntry {
                index,
                layer,
                track: track.clone(),
            });
        }

        QueueSlice {
            revision: self.revision,
            offset,
            total_len,
            entries,
        }
    }

    /// Returns the active context URI, if any.
    pub fn context_uri(&self) -> Option<&ContextUri> {
        self.context_uri.as_ref()
    }

    /// Returns the currently playing track, if any.
    pub fn current(&self) -> Option<&TrackSummary> {
        self.current.as_ref()
    }

    /// Returns the layer from which `current` originated.
    pub fn current_layer(&self) -> QueueLayer {
        self.current_layer
    }

    /// Returns pre-existing external Spotify queue entries.
    pub fn external_queue(&self) -> &[TrackSummary] {
        &self.external_queue
    }

    /// Returns local manually queued tracks.
    pub fn manual_queue(&self) -> &[TrackSummary] {
        &self.manual_queue
    }

    /// Returns upcoming context tracks.
    pub fn context_queue(&self) -> &[TrackSummary] {
        &self.context_queue
    }

    /// Returns recently played tracks, newest last.
    pub fn history(&self) -> Vec<&TrackSummary> {
        self.history.iter().map(|h| &h.track).collect()
    }

    /// Returns whether manual-only looping is currently enabled.
    pub fn loop_manual_only(&self) -> bool {
        self.loop_manual_only
    }

    /// Returns true when local edits have not yet been flushed to Spotify Connect.
    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Clears the `dirty` flag after the playback layer flushes the queue to Connect.
    pub fn mark_clean(&mut self) {
        self.dirty = false;
    }

    /// Marks local queue state as dirty and bumps its revision.
    pub fn mark_dirty(&mut self) {
        self.dirty = true;
        self.bump_revision();
    }

    /// Returns true when local manual layering or manual-only looping is active.
    pub fn has_local_layering(&self) -> bool {
        !self.manual_queue.is_empty()
            || self.current_layer == QueueLayer::Manual
            || self.loop_manual_only
    }

    /// Replaces only `external_queue` when it changed, preserving `current`, `manual_queue`,
    /// `context_queue`, `loop_manual_only`, and `dirty`.
    pub fn sync_external_only(&mut self, external_queue: Vec<TrackSummary>) {
        if self.external_queue != external_queue {
            self.external_queue = external_queue;
            self.bump_revision();
        }
    }

    /// Clears `external_queue` after the playback layer finishes draining Spotify's
    /// server-side `source: "queue"` entries.
    pub(crate) fn clear_external(&mut self) {
        if !self.external_queue.is_empty() {
            self.external_queue.clear();
            self.bump_revision();
        }
    }

    /// Total number of upcoming tracks across all three layers.
    pub fn upcoming_len(&self) -> usize {
        self.external_queue.len() + self.manual_queue.len() + self.context_queue.len()
    }

    /// Inserts tracks at the front of `manual_queue` so they play immediately next.
    pub fn insert_next(&mut self, tracks: Vec<TrackSummary>) -> QueueSummary {
        if tracks.is_empty() {
            return self.summary();
        }
        self.push_undo();
        self.manual_queue.splice(0..0, tracks);
        self.dirty = true;
        self.bump_revision();
        self.summary()
    }

    /// Appends tracks to the end of `manual_queue` (ahead of `context_queue`).
    pub fn append(&mut self, tracks: Vec<TrackSummary>) -> QueueSummary {
        if tracks.is_empty() {
            return self.summary();
        }
        self.push_undo();
        self.manual_queue.extend(tracks);
        self.dirty = true;
        self.bump_revision();
        self.summary()
    }

    /// Removes one or more tracks by unified upcoming index (`0`-based).
    ///
    /// Rejects indices pointing into `external_queue` because Spotify's server-side
    /// `source: "queue"` entries cannot be removed individually.
    pub fn remove_indices(&mut self, indices: &[usize]) -> Result<QueueSummary, BuilderError> {
        let ext_len = self.external_queue.len();
        if indices.iter().any(|&i| i < ext_len) {
            return Err(BuilderError::ExternalQueueImmutable);
        }

        let total = self.upcoming_len();
        let drop_set: HashSet<usize> = indices.iter().copied().filter(|&i| i < total).collect();
        if drop_set.is_empty() {
            return Ok(self.summary());
        }

        self.push_undo();
        let man_end = ext_len + self.manual_queue.len();

        let mut man_idx = ext_len;
        self.manual_queue.retain(|_| {
            let keep = !drop_set.contains(&man_idx);
            man_idx += 1;
            keep
        });

        let mut ctx_idx = man_end;
        self.context_queue.retain(|_| {
            let keep = !drop_set.contains(&ctx_idx);
            ctx_idx += 1;
            keep
        });

        self.dirty = true;
        self.bump_revision();
        Ok(self.summary())
    }

    /// Moves a track from unified index `from` to unified index `to`, supporting moves within
    /// and across `manual_queue` and `context_queue`.
    ///
    /// Rejects moves involving `external_queue` indices because Spotify's server-side
    /// `source: "queue"` layer is immutable and always precedes local queue layers.
    pub fn move_item(&mut self, from: usize, to: usize) -> Result<QueueSummary, BuilderError> {
        let total = self.upcoming_len();
        if from >= total {
            return Err(BuilderError::IndexOutOfBounds {
                index: from,
                len: total,
            });
        }
        if to >= total {
            return Err(BuilderError::IndexOutOfBounds {
                index: to,
                len: total,
            });
        }
        let ext_len = self.external_queue.len();
        if from < ext_len || to < ext_len {
            return Err(BuilderError::ExternalQueueImmutable);
        }
        if from == to {
            return Ok(self.summary());
        }

        self.push_undo();

        let man_end = ext_len + self.manual_queue.len();
        let dest_is_manual = to < man_end;

        let item = if from < man_end {
            self.manual_queue.remove(from - ext_len)
        } else {
            self.context_queue.remove(from - man_end)
        };

        if dest_is_manual {
            let dst = to.saturating_sub(ext_len).min(self.manual_queue.len());
            self.manual_queue.insert(dst, item);
        } else {
            let start = ext_len + self.manual_queue.len();
            let dst = to.saturating_sub(start).min(self.context_queue.len());
            self.context_queue.insert(dst, item);
        }

        self.dirty = true;
        self.bump_revision();
        Ok(self.summary())
    }

    /// Applies one or more `BuilderOp` transforms across the local mutable queue layers
    /// (`manual_queue` and `context_queue`) while preserving the `Manual -> Context` layer
    /// invariant.
    pub fn transform(&mut self, ops: &[BuilderOp]) -> QueueSummary {
        if ops.is_empty() {
            return self.summary();
        }
        let before_manual = self.manual_queue.clone();
        let before_context = self.context_queue.clone();

        for op in ops {
            self.apply_layered_op(op);
        }

        if self.manual_queue != before_manual || self.context_queue != before_context {
            let memento = QueueMemento {
                context_uri: self.context_uri.clone(),
                current: self.current.clone(),
                current_layer: self.current_layer,
                external_queue: self.external_queue.clone(),
                manual_queue: before_manual,
                context_queue: before_context,
                history: self.history.clone(),
                loop_manual_only: self.loop_manual_only,
            };
            self.push_memento(memento);
            self.dirty = true;
            self.bump_revision();
        }

        self.summary()
    }

    /// Enables or disables looping scoped strictly to `manual_queue`.
    pub fn set_loop_manual_only(&mut self, enabled: bool) -> QueueSummary {
        if self.loop_manual_only == enabled {
            return self.summary();
        }
        self.push_undo();
        self.loop_manual_only = enabled;
        self.dirty = true;
        self.bump_revision();
        self.summary()
    }

    /// Advances playback to the next track, honoring `loop_manual_only` wrap-around.
    pub fn advance_next(&mut self) -> Option<TrackSummary> {
        self.push_undo();
        let next = self.advance_internal();
        if next.is_some() {
            self.bump_revision();
        } else {
            // Undo stack does not need an entry when nothing could advance.
            self.undo_stack.pop();
        }
        next
    }

    /// Steps backward to the most recent track in `history`, pushing the current track back onto
    /// the front of its originating layer.
    pub fn step_prev(&mut self) -> Option<TrackSummary> {
        let prev = self.history.last().cloned()?;
        self.push_undo();
        self.history.pop();

        if !prev.self_looped {
            if prev.looped_to_manual_tail
                && self
                    .manual_queue
                    .last()
                    .is_some_and(|t| t.uri == prev.track.uri)
            {
                self.manual_queue.pop();
            }

            if let Some(cur) = self.current.take() {
                match self.current_layer {
                    QueueLayer::ExternalQueue => self.external_queue.insert(0, cur),
                    QueueLayer::Manual => self.manual_queue.insert(0, cur),
                    QueueLayer::Context => self.context_queue.insert(0, cur),
                }
            }
        }

        self.current = Some(prev.track.clone());
        self.current_layer = prev.layer;
        self.dirty = true;
        self.bump_revision();
        Some(prev.track)
    }

    /// Reconciles an incoming playback track transition from the backend without marking the queue
    /// dirty when the backend advanced naturally to our expected head.
    pub fn reconcile_backend_track(&mut self, playing: &TrackSummary) -> bool {
        if self
            .current
            .as_ref()
            .is_some_and(|cur| tracks_match_relink(cur, playing))
        {
            return false;
        }

        let expected_next = self.peek_next_track();
        if expected_next.is_some_and(|next| tracks_match_relink(next, playing)) {
            self.advance_internal();
            self.bump_revision();
            return true;
        }
        false
    }

    /// Restores the previous queue state from the undo stack.
    pub fn undo(&mut self) -> Result<QueueSummary, BuilderError> {
        let prev = self.undo_stack.pop().ok_or(BuilderError::NothingToUndo)?;
        let current = self.snapshot_memento();
        self.redo_stack.push(current);
        self.restore_memento(prev);
        self.dirty = true;
        self.bump_revision();
        Ok(self.summary())
    }

    /// Re-applies a previously undone queue state from the redo stack.
    pub fn redo(&mut self) -> Result<QueueSummary, BuilderError> {
        let next = self.redo_stack.pop().ok_or(BuilderError::NothingToRedo)?;
        let current = self.snapshot_memento();
        self.undo_stack.push(current);
        self.restore_memento(next);
        self.dirty = true;
        self.bump_revision();
        Ok(self.summary())
    }

    /// Flattens the active session into an ordered track list suitable for Connect playback
    /// materialization (`PUT /me/player/play { uris }`).
    ///
    /// Pass `include_external = false` when overriding playback on the same device (Spotify
    /// preserves its own `source: "queue"` entries across `play` calls) and `include_external =
    /// true` when handing off to a different device.
    pub fn materialized_tracks(&self, max_len: usize, include_external: bool) -> Vec<TrackSummary> {
        if max_len == 0 {
            return Vec::new();
        }

        let mut out = Vec::new();
        if let Some(cur) = &self.current {
            out.push(cur.clone());
        }
        if include_external {
            for tr in &self.external_queue {
                if out.len() >= max_len {
                    return out;
                }
                out.push(tr.clone());
            }
        }

        if self.loop_manual_only {
            let cycle = self.manual_loop_cycle();
            if !cycle.is_empty() {
                let target_len = max_len.min(MANUAL_LOOP_MATERIALIZE_CAP);
                for tr in &self.manual_queue {
                    if out.len() >= target_len {
                        return out;
                    }
                    out.push(tr.clone());
                }
                while out.len() < target_len {
                    for tr in &cycle {
                        if out.len() >= target_len {
                            break;
                        }
                        out.push(tr.clone());
                    }
                }
                return out;
            }
        }

        for tr in &self.manual_queue {
            if out.len() >= max_len {
                return out;
            }
            out.push(tr.clone());
        }
        for tr in &self.context_queue {
            if out.len() >= max_len {
                return out;
            }
            out.push(tr.clone());
        }
        out
    }

    /// Convenience wrapper returning only `TrackUri`s from `materialized_tracks`.
    pub fn materialized_uris(&self, max_len: usize, include_external: bool) -> Vec<TrackUri> {
        self.materialized_tracks(max_len, include_external)
            .into_iter()
            .map(|t| t.uri)
            .collect()
    }

    /// Returns the ordered list of local tracks (`current`, `manual_queue`, then `context_queue`)
    /// used by `Command::QueueSaveAsPlaylist`.
    ///
    /// Excludes `external_queue` and emits `manual_queue` once without `loop_manual_only`
    /// unrolling.
    pub fn save_as_playlist_tracks(&self) -> Vec<TrackSummary> {
        let mut out = Vec::with_capacity(
            usize::from(self.current.is_some())
                + self.manual_queue.len()
                + self.context_queue.len(),
        );
        if let Some(cur) = &self.current {
            out.push(cur.clone());
        }
        out.extend(self.manual_queue.iter().cloned());
        out.extend(self.context_queue.iter().cloned());
        out
    }

    fn apply_layered_op(&mut self, op: &BuilderOp) {
        match op {
            BuilderOp::DedupeExact => {
                let mut seen =
                    HashSet::with_capacity(self.manual_queue.len() + self.context_queue.len());
                self.manual_queue
                    .retain(|t| seen.insert(t.uri.as_str().to_owned()));
                self.context_queue
                    .retain(|t| seen.insert(t.uri.as_str().to_owned()));
            }
            BuilderOp::DedupeSmart => {
                let mut index = SmartDedupeIndex::default();
                self.manual_queue.retain(|t| index.insert_if_unique(t));
                self.context_queue.retain(|t| index.insert_if_unique(t));
            }
            BuilderOp::Slice { start, len } => {
                let man_len = self.manual_queue.len();
                let total = man_len + self.context_queue.len();
                let start = (*start).min(total);
                let end = match len {
                    Some(n) => start.saturating_add(*n).min(total),
                    None => total,
                };

                let man_start = start.min(man_len);
                let man_end = end.min(man_len);
                self.manual_queue = self.manual_queue.drain(man_start..man_end).collect();

                let ctx_start = start.saturating_sub(man_len);
                let ctx_end = end.saturating_sub(man_len);
                self.context_queue = self.context_queue.drain(ctx_start..ctx_end).collect();
            }
            BuilderOp::Shuffle {
                preserve_prefix,
                seed,
            } => {
                let man_len = self.manual_queue.len();
                if *preserve_prefix >= man_len {
                    let ctx_prefix = (preserve_prefix - man_len).min(self.context_queue.len());
                    shuffle_slice(&mut self.context_queue[ctx_prefix..], *seed);
                } else {
                    let man_prefix = (*preserve_prefix).min(man_len);
                    shuffle_slice(&mut self.manual_queue[man_prefix..], *seed);
                    let ctx_seed = seed.map(|s| s.wrapping_add(1));
                    shuffle_slice(&mut self.context_queue[..], ctx_seed);
                }
            }
            other => {
                let manual = std::mem::take(&mut self.manual_queue);
                let context = std::mem::take(&mut self.context_queue);
                self.manual_queue = apply_op(manual, other);
                self.context_queue = apply_op(context, other);
            }
        }
    }

    fn advance_internal(&mut self) -> Option<TrackSummary> {
        let outgoing = self.current.take();
        let outgoing_layer = self.current_layer;
        let mut pushed_to_empty_manual = false;

        if let Some(prev) = outgoing {
            let mut looped_to_manual_tail = false;
            if self.loop_manual_only && outgoing_layer == QueueLayer::Manual {
                pushed_to_empty_manual = self.manual_queue.is_empty();
                self.manual_queue.push(prev.clone());
                looped_to_manual_tail = true;
            }
            self.push_history(HistoryItem {
                layer: outgoing_layer,
                track: prev,
                looped_to_manual_tail,
                self_looped: false,
            });
        }

        if !self.external_queue.is_empty() {
            let next = self.external_queue.remove(0);
            self.current_layer = QueueLayer::ExternalQueue;
            self.current = Some(next.clone());
            Some(next)
        } else if !self.manual_queue.is_empty() {
            let next = self.manual_queue.remove(0);
            self.current_layer = QueueLayer::Manual;
            self.current = Some(next.clone());
            if pushed_to_empty_manual && let Some(last) = self.history.last_mut() {
                last.looped_to_manual_tail = false;
                last.self_looped = true;
            }
            Some(next)
        } else if !self.context_queue.is_empty() {
            let next = self.context_queue.remove(0);
            self.current_layer = QueueLayer::Context;
            self.current = Some(next.clone());
            Some(next)
        } else {
            self.current = None;
            None
        }
    }

    fn peek_next_track(&self) -> Option<&TrackSummary> {
        if let Some(tr) = self.external_queue.first() {
            return Some(tr);
        }
        if let Some(tr) = self.manual_queue.first() {
            return Some(tr);
        }
        if self.loop_manual_only && self.current_layer == QueueLayer::Manual {
            return self.current.as_ref();
        }
        self.context_queue.first()
    }

    fn manual_loop_cycle(&self) -> Vec<TrackSummary> {
        let mut cycle = Vec::with_capacity(self.manual_queue.len() + 1);
        if self.current_layer == QueueLayer::Manual
            && let Some(cur) = &self.current
        {
            cycle.push(cur.clone());
        }
        cycle.extend(self.manual_queue.iter().cloned());
        cycle
    }

    fn entry_at(&self, index: usize) -> Option<(QueueLayer, &TrackSummary)> {
        if index < self.external_queue.len() {
            return Some((QueueLayer::ExternalQueue, &self.external_queue[index]));
        }
        let man_idx = index - self.external_queue.len();
        if man_idx < self.manual_queue.len() {
            return Some((QueueLayer::Manual, &self.manual_queue[man_idx]));
        }
        let ctx_idx = man_idx - self.manual_queue.len();
        self.context_queue
            .get(ctx_idx)
            .map(|tr| (QueueLayer::Context, tr))
    }

    fn push_history(&mut self, item: HistoryItem) {
        self.history.push(item);
        if self.history.len() > MAX_HISTORY_LEN {
            let excess = self.history.len() - MAX_HISTORY_LEN;
            self.history.drain(0..excess);
        }
    }

    fn push_undo_if_non_empty(&mut self) {
        if self.current.is_some() || self.upcoming_len() > 0 {
            self.push_undo();
        }
    }

    fn push_undo(&mut self) {
        let memento = self.snapshot_memento();
        self.push_memento(memento);
    }

    fn push_memento(&mut self, memento: QueueMemento) {
        self.undo_stack.push(memento);
        if self.undo_stack.len() > MAX_UNDO_DEPTH {
            let excess = self.undo_stack.len() - MAX_UNDO_DEPTH;
            self.undo_stack.drain(0..excess);
        }
        self.redo_stack.clear();
    }

    fn snapshot_memento(&self) -> QueueMemento {
        QueueMemento {
            context_uri: self.context_uri.clone(),
            current: self.current.clone(),
            current_layer: self.current_layer,
            external_queue: self.external_queue.clone(),
            manual_queue: self.manual_queue.clone(),
            context_queue: self.context_queue.clone(),
            history: self.history.clone(),
            loop_manual_only: self.loop_manual_only,
        }
    }

    fn restore_memento(&mut self, memento: QueueMemento) {
        self.context_uri = memento.context_uri;
        self.current = memento.current;
        self.current_layer = memento.current_layer;
        self.external_queue = memento.external_queue;
        self.manual_queue = memento.manual_queue;
        self.context_queue = memento.context_queue;
        self.history = memento.history;
        self.loop_manual_only = memento.loop_manual_only;
    }

    fn bump_revision(&mut self) {
        self.revision = self.revision.wrapping_add(1);
    }
}
