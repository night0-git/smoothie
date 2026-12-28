//! Layered local queue state with undo/redo, manual-loop, and Connect materialization.

use std::collections::HashSet;

use smoothie_protocol::{
    BuilderOp, ContextUri, QueueEntry, QueueLayer, QueueSlice, QueueSummary, TrackSummary, TrackUri,
};

use crate::builder::BuilderError;
use crate::builder::identity::{SmartDedupeIndex, tracks_match_isrc, tracks_match_relink};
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
    /// Cursor index inside `manual_queue` when this track was playing in cursor mode.
    manual_cursor: Option<usize>,
    /// Deferred resume index inside `manual_queue` when an external track interrupted cursor mode.
    manual_resume_index: Option<usize>,
    /// Full `manual_queue` cleared when a non-looping cursor-mode manual queue ran out,
    /// preserved so `step_prev` can restore it intact.
    cleared_manual_queue: Option<Vec<TrackSummary>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct QueueMemento {
    context_uri: Option<ContextUri>,
    current: Option<TrackSummary>,
    current_layer: QueueLayer,
    external_queue: Vec<TrackSummary>,
    manual_queue: Vec<TrackSummary>,
    context_queue: Vec<TrackSummary>,
    manual_cursor: Option<usize>,
    manual_resume_index: Option<usize>,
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
    /// Active cursor inside `manual_queue` when playing in full-display manual loop mode (or while
    /// draining a previously looped manual queue to completion).
    manual_cursor: Option<usize>,
    /// Next manual slot to resume at after an `external_queue` interruption or removal of the
    /// currently playing manual entry.
    manual_resume_index: Option<usize>,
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
            manual_cursor: None,
            manual_resume_index: None,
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
        manual_cursor: Option<usize>,
        loop_manual_only: bool,
    ) -> QueueSummary {
        self.undo_stack.clear();
        self.redo_stack.clear();
        let _ = self.replace_layers(
            context_uri,
            current,
            Vec::new(),
            manual_queue,
            context_queue,
            loop_manual_only,
        );
        // Re-attach the persisted cursor when valid; fall back to matching `current` inside
        // `manual_queue` for older loop-manual checkpoints saved before `manual_cursor` existed.
        let resolved_cursor = manual_cursor
            .filter(|&idx| idx < self.manual_queue.len())
            .or_else(|| {
                if self.loop_manual_only
                    && let Some(cur) = &self.current
                {
                    self.manual_queue
                        .iter()
                        .position(|tr| tracks_match_relink(tr, cur))
                } else {
                    None
                }
            });
        if let Some(idx) = resolved_cursor {
            self.current_layer = QueueLayer::Manual;
            self.manual_cursor = Some(idx);
        }
        self.summary()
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

    /// Replaces active queue layers and resets transient local state (`current_layer`,
    /// `manual_cursor`, `manual_resume_index`, `history`, `dirty`) in one place so reset entry
    /// points cannot leave stale local flags behind.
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
        self.manual_cursor = None;
        self.manual_resume_index = None;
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
            manual_cursor: self.manual_cursor,
            loop_manual_only: self.loop_manual_only,
            dirty: self.dirty,
            can_undo: !self.undo_stack.is_empty(),
            can_redo: !self.redo_stack.is_empty(),
        }
    }

    /// Returns a paginated slice across the unified queue layers (`ExternalQueue -> Manual -> Context`).
    pub fn slice(&self, offset: usize, limit: usize) -> QueueSlice {
        let total_len = self.upcoming_len();
        let active_index = self.manual_cursor.map(|i| self.external_queue.len() + i);
        if offset >= total_len || limit == 0 {
            return QueueSlice {
                revision: self.revision,
                offset,
                total_len,
                active_index,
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
            active_index,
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

    /// Returns the zero-based cursor inside `manual_queue` when playing in cursor mode.
    pub fn manual_cursor(&self) -> Option<usize> {
        self.manual_cursor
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
            || self.manual_cursor.is_some()
            || self.manual_resume_index.is_some()
    }

    /// Returns true when a flattened Spotify Connect queue (`remote_current` + `remote_ctx`)
    /// matches this builder's own materialized playback order, indicating Connect is echoing
    /// our previously flushed local queue rather than an unrelated remote session.
    pub fn matches_flattened_remote(
        &self,
        remote_current: Option<&TrackSummary>,
        remote_ctx: &[TrackSummary],
    ) -> bool {
        let (Some(local_cur), Some(rem_cur)) = (&self.current, remote_current) else {
            return false;
        };
        if !(tracks_match_relink(local_cur, rem_cur) || tracks_match_isrc(local_cur, rem_cur)) {
            return false;
        }

        let expected = self.materialized_tracks(1 + remote_ctx.len(), false);
        let expected_upcoming = &expected[1..];
        if expected_upcoming.is_empty() {
            return remote_ctx.is_empty();
        }
        if remote_ctx.is_empty() {
            return false;
        }

        let check_len = expected_upcoming.len().min(remote_ctx.len());
        expected_upcoming[..check_len]
            .iter()
            .zip(&remote_ctx[..check_len])
            .all(|(exp, rem)| tracks_match_relink(exp, rem) || tracks_match_isrc(exp, rem))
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

    /// Inserts tracks at the front of `manual_queue` (or immediately after the active manual
    /// cursor) so they play immediately next.
    pub fn insert_next(&mut self, tracks: Vec<TrackSummary>) -> QueueSummary {
        if tracks.is_empty() {
            return self.summary();
        }
        self.push_undo();
        let insert_at = self
            .next_manual_slot()
            .map_or(0, |slot| slot.min(self.manual_queue.len()));
        self.manual_queue.splice(insert_at..insert_at, tracks);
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
        let old_cursor = self.manual_cursor;
        let old_resume = self.manual_resume_index;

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

        if self.manual_queue.is_empty() {
            self.manual_cursor = None;
            self.manual_resume_index = None;
        } else if let Some(cur) = old_cursor {
            let removed_before = (0..cur)
                .filter(|&i| drop_set.contains(&(ext_len + i)))
                .count();
            if drop_set.contains(&(ext_len + cur)) {
                self.manual_cursor = None;
                self.manual_resume_index =
                    Some((cur - removed_before).min(self.manual_queue.len()));
            } else {
                self.manual_cursor = Some(cur - removed_before);
            }
        } else if let Some(res) = old_resume {
            let removed_before = (0..res)
                .filter(|&i| drop_set.contains(&(ext_len + i)))
                .count();
            self.manual_resume_index = Some((res - removed_before).min(self.manual_queue.len()));
        }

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
        let src_is_manual = from < man_end;
        let dest_is_manual = to < man_end;

        let item = if src_is_manual {
            self.manual_queue.remove(from - ext_len)
        } else {
            self.context_queue.remove(from - man_end)
        };

        if dest_is_manual {
            let dst = to.saturating_sub(ext_len).min(self.manual_queue.len());
            self.manual_queue.insert(dst, item);
            if src_is_manual {
                let src = from - ext_len;
                if let Some(cur) = self.manual_cursor {
                    self.manual_cursor = Some(if cur == src {
                        dst
                    } else if src < cur && dst >= cur {
                        cur - 1
                    } else if src > cur && dst <= cur {
                        cur + 1
                    } else {
                        cur
                    });
                } else if let Some(res) = self.manual_resume_index {
                    let updated = if res == src {
                        dst
                    } else if src < res && dst >= res {
                        res - 1
                    } else if src > res && dst <= res {
                        res + 1
                    } else {
                        res
                    };
                    self.manual_resume_index = Some(updated.min(self.manual_queue.len()));
                }
            } else if let Some(cur) = self.manual_cursor {
                if dst <= cur {
                    self.manual_cursor = Some(cur + 1);
                }
            } else if let Some(res) = self.manual_resume_index
                && dst <= res
            {
                self.manual_resume_index = Some(res + 1);
            }
        } else {
            let start = ext_len + self.manual_queue.len();
            let dst = to.saturating_sub(start).min(self.context_queue.len());
            self.context_queue.insert(dst, item);
            if src_is_manual {
                let src = from - ext_len;
                if self.manual_queue.is_empty() {
                    self.manual_cursor = None;
                    self.manual_resume_index = None;
                } else if let Some(cur) = self.manual_cursor {
                    if cur == src {
                        self.manual_cursor = None;
                        self.manual_resume_index = Some(src.min(self.manual_queue.len()));
                    } else if src < cur {
                        self.manual_cursor = Some(cur - 1);
                    }
                } else if let Some(res) = self.manual_resume_index
                    && src < res
                {
                    self.manual_resume_index = Some(res - 1);
                }
            }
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
        let before_cursor = self.manual_cursor;
        let before_resume = self.manual_resume_index;

        for op in ops {
            self.apply_layered_op(op);
        }

        if self.manual_queue != before_manual || self.context_queue != before_context {
            if self.manual_queue.is_empty() {
                self.manual_cursor = None;
                self.manual_resume_index = None;
            } else if before_cursor.is_some() {
                if let Some(cur) = &self.current
                    && let Some(new_idx) = self
                        .manual_queue
                        .iter()
                        .position(|tr| tracks_match_relink(tr, cur))
                {
                    self.manual_cursor = Some(new_idx);
                    self.manual_resume_index = None;
                } else {
                    self.manual_cursor = None;
                    self.manual_resume_index = Some(0);
                }
            } else if let Some(res) = before_resume {
                self.manual_resume_index = Some(res.min(self.manual_queue.len()));
            }

            let memento = QueueMemento {
                context_uri: self.context_uri.clone(),
                current: self.current.clone(),
                current_layer: self.current_layer,
                external_queue: self.external_queue.clone(),
                manual_queue: before_manual,
                context_queue: before_context,
                manual_cursor: before_cursor,
                manual_resume_index: before_resume,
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
    ///
    /// Because `manual_queue` stays in cursor mode whenever playback enters the manual layer,
    /// toggling this flag only controls wrap-around versus draining into `context_queue`.
    pub fn set_loop_manual_only(&mut self, enabled: bool) -> QueueSummary {
        if self.loop_manual_only == enabled {
            return self.summary();
        }
        self.push_undo();
        self.loop_manual_only = enabled;
        if enabled
            && let Some(res) = self.manual_resume_index
            && res >= self.manual_queue.len()
            && !self.manual_queue.is_empty()
        {
            self.manual_resume_index = Some(0);
        }
        self.dirty = true;
        self.bump_revision();
        self.summary()
    }

    /// Clears `loop_manual_only` in response to an external Connect shuffle change without
    /// pushing an undo entry or marking the local queue dirty for a flush override.
    pub(crate) fn clear_loop_manual_only(&mut self) -> bool {
        if !self.loop_manual_only {
            return false;
        }
        self.loop_manual_only = false;
        self.bump_revision();
        true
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
    /// the front of its originating layer unless it is already tracked in place by `manual_cursor`.
    pub fn step_prev(&mut self) -> Option<TrackSummary> {
        if self.history.is_empty() {
            return None;
        }
        self.push_undo();
        let prev = self.step_prev_internal()?;
        self.dirty = true;
        self.bump_revision();
        Some(prev)
    }

    /// Reconciles an incoming playback track transition from the backend without marking the queue
    /// dirty when the backend stepped naturally forward (`peek_next_track`) or backward
    /// (`history.last()` / previous cursor slot).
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

        if self
            .history
            .last()
            .is_some_and(|prev| tracks_match_relink(&prev.track, playing))
        {
            self.step_prev_internal();
            self.bump_revision();
            return true;
        }

        if let Some(cur_idx) = self.manual_cursor {
            let prev_idx = if cur_idx > 0 {
                Some(cur_idx - 1)
            } else if self.loop_manual_only && self.manual_queue.len() > 1 {
                Some(self.manual_queue.len() - 1)
            } else {
                None
            };
            if let Some(idx) = prev_idx
                && self
                    .manual_queue
                    .get(idx)
                    .is_some_and(|tr| tracks_match_relink(tr, playing))
            {
                self.manual_cursor = Some(idx);
                self.current_layer = QueueLayer::Manual;
                self.current = Some(self.manual_queue[idx].clone());
                self.bump_revision();
                return true;
            }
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

        if let Some(slot) = self.next_manual_slot() {
            let tail = self.manual_queue.get(slot..).unwrap_or(&[]);
            if self.loop_manual_only && !self.manual_queue.is_empty() {
                let target_len = max_len.min(MANUAL_LOOP_MATERIALIZE_CAP);
                for tr in tail {
                    if out.len() >= target_len {
                        return out;
                    }
                    out.push(tr.clone());
                }
                while out.len() < target_len {
                    for tr in &self.manual_queue {
                        if out.len() >= target_len {
                            break;
                        }
                        out.push(tr.clone());
                    }
                }
                return out;
            }

            for tr in tail {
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
            return out;
        }

        if self.loop_manual_only && !self.manual_queue.is_empty() {
            let target_len = max_len.min(MANUAL_LOOP_MATERIALIZE_CAP);
            while out.len() < target_len {
                for tr in &self.manual_queue {
                    if out.len() >= target_len {
                        break;
                    }
                    out.push(tr.clone());
                }
            }
            return out;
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
    /// Excludes `external_queue` and emits `manual_queue` once in stable order without
    /// `loop_manual_only` unrolling or duplicating `current` when `manual_cursor` is active.
    pub fn save_as_playlist_tracks(&self) -> Vec<TrackSummary> {
        let current_in_manual = self.manual_cursor.is_some();
        let mut out = Vec::with_capacity(
            usize::from(self.current.is_some() && !current_in_manual)
                + self.manual_queue.len()
                + self.context_queue.len(),
        );
        if !current_in_manual && let Some(cur) = &self.current {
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

    fn next_manual_slot(&self) -> Option<usize> {
        self.manual_cursor
            .map(|idx| idx + 1)
            .or(self.manual_resume_index)
    }

    fn advance_internal(&mut self) -> Option<TrackSummary> {
        let outgoing = self.current.take();
        let outgoing_layer = self.current_layer;
        let outgoing_cursor = self.manual_cursor.take();
        let outgoing_resume = self.manual_resume_index.take();
        let next_manual_slot = outgoing_cursor.map(|idx| idx + 1).or(outgoing_resume);

        if !self.external_queue.is_empty() {
            if let Some(prev) = outgoing {
                self.push_history(HistoryItem {
                    layer: outgoing_layer,
                    track: prev,
                    manual_cursor: outgoing_cursor,
                    manual_resume_index: outgoing_resume,
                    cleared_manual_queue: None,
                });
            }
            if let Some(slot) = next_manual_slot {
                self.manual_resume_index = if slot < self.manual_queue.len() {
                    Some(slot)
                } else if self.loop_manual_only && !self.manual_queue.is_empty() {
                    Some(0)
                } else {
                    Some(self.manual_queue.len())
                };
            }
            let next = self.external_queue.remove(0);
            self.current_layer = QueueLayer::ExternalQueue;
            self.current = Some(next.clone());
            return Some(next);
        }

        if let Some(slot) = next_manual_slot {
            let resolved = if slot < self.manual_queue.len() {
                Some(slot)
            } else if self.loop_manual_only && !self.manual_queue.is_empty() {
                Some(0)
            } else {
                None
            };

            if let Some(next_idx) = resolved {
                if let Some(prev) = outgoing {
                    self.push_history(HistoryItem {
                        layer: outgoing_layer,
                        track: prev,
                        manual_cursor: outgoing_cursor,
                        manual_resume_index: outgoing_resume,
                        cleared_manual_queue: None,
                    });
                }
                let next = self.manual_queue[next_idx].clone();
                self.current_layer = QueueLayer::Manual;
                self.manual_cursor = Some(next_idx);
                self.current = Some(next.clone());
                return Some(next);
            }

            // A non-looping cursor-mode manual queue has run out; clear it and continue to context.
            let cleared =
                (!self.manual_queue.is_empty()).then(|| std::mem::take(&mut self.manual_queue));
            if let Some(prev) = outgoing {
                self.push_history(HistoryItem {
                    layer: outgoing_layer,
                    track: prev,
                    manual_cursor: outgoing_cursor,
                    manual_resume_index: outgoing_resume,
                    cleared_manual_queue: cleared,
                });
            }
            if !self.context_queue.is_empty() {
                let next = self.context_queue.remove(0);
                self.current_layer = QueueLayer::Context;
                self.current = Some(next.clone());
                return Some(next);
            }
            self.current = None;
            return None;
        }

        if let Some(prev) = outgoing {
            self.push_history(HistoryItem {
                layer: outgoing_layer,
                track: prev,
                manual_cursor: outgoing_cursor,
                manual_resume_index: outgoing_resume,
                cleared_manual_queue: None,
            });
        }

        if !self.manual_queue.is_empty() {
            self.current_layer = QueueLayer::Manual;
            self.manual_cursor = Some(0);
            let next = self.manual_queue[0].clone();
            self.current = Some(next.clone());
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

    fn step_prev_internal(&mut self) -> Option<TrackSummary> {
        let prev = self.history.pop()?;

        let current_in_manual_cursor =
            self.current_layer == QueueLayer::Manual && self.manual_cursor.is_some();
        if let Some(cur) = self.current.take()
            && !current_in_manual_cursor
        {
            match self.current_layer {
                QueueLayer::ExternalQueue => self.external_queue.insert(0, cur),
                QueueLayer::Manual => self.manual_queue.insert(0, cur),
                QueueLayer::Context => self.context_queue.insert(0, cur),
            }
        }

        if let Some(cleared) = prev.cleared_manual_queue {
            self.manual_queue = cleared;
        }

        self.current = Some(prev.track.clone());
        self.current_layer = prev.layer;
        self.manual_cursor = prev.manual_cursor.filter(|&i| i < self.manual_queue.len());
        self.manual_resume_index = prev
            .manual_resume_index
            .map(|i| i.min(self.manual_queue.len()));
        Some(prev.track)
    }

    fn peek_next_track(&self) -> Option<&TrackSummary> {
        if let Some(tr) = self.external_queue.first() {
            return Some(tr);
        }
        if let Some(slot) = self.next_manual_slot() {
            if let Some(tr) = self.manual_queue.get(slot) {
                return Some(tr);
            }
            if self.loop_manual_only {
                return self.manual_queue.first();
            }
            return self.context_queue.first();
        }
        if let Some(tr) = self.manual_queue.first() {
            return Some(tr);
        }
        self.context_queue.first()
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
            manual_cursor: self.manual_cursor,
            manual_resume_index: self.manual_resume_index,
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
        self.manual_cursor = memento.manual_cursor;
        self.manual_resume_index = memento.manual_resume_index;
        self.history = memento.history;
        self.loop_manual_only = memento.loop_manual_only;
    }

    fn bump_revision(&mut self) {
        self.revision = self.revision.wrapping_add(1);
    }
}
