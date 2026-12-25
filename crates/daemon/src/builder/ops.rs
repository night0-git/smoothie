//! Shared deterministic track-list transforms and playlist set operations.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::{SystemTime, UNIX_EPOCH};

use smoothie_protocol::{BuilderOp, PlaylistSetOp, SortField, TrackSummary};

use crate::builder::identity::{RelinkIndex, SmartDedupeIndex, normalize_text};

static SHUFFLE_NONCE: AtomicU64 = AtomicU64::new(1);

/// Applies a sequence of `BuilderOp` transforms deterministically in order.
pub fn apply_ops(mut tracks: Vec<TrackSummary>, ops: &[BuilderOp]) -> Vec<TrackSummary> {
    for op in ops {
        tracks = apply_op(tracks, op);
    }
    tracks
}

/// Applies a single `BuilderOp` transform to an owned track list.
pub fn apply_op(mut tracks: Vec<TrackSummary>, op: &BuilderOp) -> Vec<TrackSummary> {
    match op {
        BuilderOp::KeepArtist { artist } => {
            tracks.retain(|t| t.artists.iter().any(|a| a.matches(artist)));
            tracks
        }
        BuilderOp::DropArtist { artist } => {
            tracks.retain(|t| !t.artists.iter().any(|a| a.matches(artist)));
            tracks
        }
        BuilderOp::KeepAlbum { album } => {
            tracks.retain(|t| t.album.matches(album));
            tracks
        }
        BuilderOp::DropAlbum { album } => {
            tracks.retain(|t| !t.album.matches(album));
            tracks
        }
        BuilderOp::FilterText { query, keep } => {
            let tokens: Vec<String> = query
                .split_whitespace()
                .map(str::to_lowercase)
                .filter(|t| !t.is_empty())
                .collect();
            if tokens.is_empty() {
                return tracks;
            }
            tracks.retain(|t| matches_text_tokens(t, &tokens) == *keep);
            tracks
        }
        BuilderOp::FilterDuration { min_ms, max_ms } => {
            tracks.retain(|t| {
                let min_ok = min_ms.is_none_or(|min| t.duration_ms >= min);
                let max_ok = max_ms.is_none_or(|max| t.duration_ms <= max);
                min_ok && max_ok
            });
            tracks
        }
        BuilderOp::FilterExplicit { allow_explicit } => {
            if !*allow_explicit {
                tracks.retain(|t| !t.explicit);
            }
            tracks
        }
        BuilderOp::DedupeExact => {
            let mut seen = HashSet::with_capacity(tracks.len());
            tracks.retain(|t| seen.insert(t.uri.as_str().to_owned()));
            tracks
        }
        BuilderOp::DedupeSmart => {
            let mut index = SmartDedupeIndex::default();
            tracks.retain(|t| index.insert_if_unique(t));
            tracks
        }
        BuilderOp::Sort { by, descending } => {
            sort_tracks(&mut tracks, *by, *descending);
            tracks
        }
        BuilderOp::Reverse => {
            tracks.reverse();
            tracks
        }
        BuilderOp::Shuffle {
            preserve_prefix,
            seed,
        } => {
            let prefix = (*preserve_prefix).min(tracks.len());
            shuffle_slice(&mut tracks[prefix..], *seed);
            tracks
        }
        BuilderOp::InterleaveByArtist => interleave_by_artist(tracks),
        BuilderOp::Slice { start, len } => {
            let start = (*start).min(tracks.len());
            let end = match len {
                Some(n) => start.saturating_add(*n).min(tracks.len()),
                None => tracks.len(),
            };
            tracks.drain(start..end).collect()
        }
    }
}

/// Combines `base` with `other` using relink-aware set semantics.
pub fn apply_set_op(
    mut base: Vec<TrackSummary>,
    other: &[TrackSummary],
    op: PlaylistSetOp,
) -> Vec<TrackSummary> {
    match op {
        PlaylistSetOp::Merge => {
            let mut seen = RelinkIndex::default();
            for track in &base {
                seen.insert(track);
            }
            for track in other {
                if !seen.contains(track) {
                    seen.insert(track);
                    base.push(track.clone());
                }
            }
            base
        }
        PlaylistSetOp::Intersect => {
            let mut other_index = RelinkIndex::default();
            for track in other {
                other_index.insert(track);
            }
            base.retain(|track| other_index.contains(track));
            base
        }
        PlaylistSetOp::Subtract => {
            let mut other_index = RelinkIndex::default();
            for track in other {
                other_index.insert(track);
            }
            base.retain(|track| !other_index.contains(track));
            base
        }
    }
}

fn matches_text_tokens(track: &TrackSummary, tokens_lower: &[String]) -> bool {
    let title = track.name.to_lowercase();
    let album = track.album.name.to_lowercase();
    let artists: Vec<String> = track
        .artists
        .iter()
        .map(|a| a.name.to_lowercase())
        .collect();

    tokens_lower.iter().all(|tok| {
        title.contains(tok.as_str())
            || album.contains(tok.as_str())
            || artists.iter().any(|a| a.contains(tok.as_str()))
    })
}

fn sort_tracks(tracks: &mut [TrackSummary], by: SortField, descending: bool) {
    tracks.sort_by(|a, b| {
        let primary = match by {
            SortField::Title => a.name.to_lowercase().cmp(&b.name.to_lowercase()),
            SortField::Artist => primary_artist_lower(a)
                .cmp(&primary_artist_lower(b))
                .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase())),
            SortField::Album => a
                .album
                .name
                .to_lowercase()
                .cmp(&b.album.name.to_lowercase())
                .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase())),
            SortField::Duration => a.duration_ms.cmp(&b.duration_ms),
            SortField::ReleaseYear => {
                // Keep tracks with unknown release years at the end in both sort directions.
                return match (a.release_year, b.release_year) {
                    (Some(ya), Some(yb)) => {
                        let ord = ya.cmp(&yb);
                        let directed = if descending { ord.reverse() } else { ord };
                        directed.then_with(|| tie_break(a, b))
                    }
                    (Some(_), None) => Ordering::Less,
                    (None, Some(_)) => Ordering::Greater,
                    (None, None) => tie_break(a, b),
                };
            }
        };

        let directed = if descending {
            primary.reverse()
        } else {
            primary
        };
        directed.then_with(|| tie_break(a, b))
    });
}

fn primary_artist_lower(track: &TrackSummary) -> String {
    track
        .artists
        .first()
        .map(|a| a.name.to_lowercase())
        .unwrap_or_default()
}

fn tie_break(a: &TrackSummary, b: &TrackSummary) -> Ordering {
    a.name
        .to_lowercase()
        .cmp(&b.name.to_lowercase())
        .then_with(|| a.uri.as_str().cmp(b.uri.as_str()))
}

/// Spreads tracks by the same primary artist apart by greedily selecting the artist with the
/// highest remaining count that differs from the immediately previous artist.
fn interleave_by_artist(tracks: Vec<TrackSummary>) -> Vec<TrackSummary> {
    if tracks.len() <= 2 {
        return tracks;
    }

    struct ArtistBucket {
        first_seen: usize,
        items: VecDeque<TrackSummary>,
    }

    let mut buckets: Vec<ArtistBucket> = Vec::new();
    let mut artist_to_idx: HashMap<String, usize> = HashMap::new();

    for (pos, track) in tracks.into_iter().enumerate() {
        let key = match track.artists.first() {
            Some(a) => match &a.id {
                Some(id) => format!("id:{}", id.as_str()),
                None => format!("name:{}", normalize_text(&a.name)),
            },
            None => String::new(),
        };
        if let Some(&bucket_idx) = artist_to_idx.get(&key) {
            buckets[bucket_idx].items.push_back(track);
        } else {
            let bucket_idx = buckets.len();
            artist_to_idx.insert(key, bucket_idx);
            let mut items = VecDeque::new();
            items.push_back(track);
            buckets.push(ArtistBucket {
                first_seen: pos,
                items,
            });
        }
    }

    let total: usize = buckets.iter().map(|b| b.items.len()).sum();
    let mut out = Vec::with_capacity(total);
    let mut last_bucket: Option<usize> = None;

    for _ in 0..total {
        let pick_best = |exclude: Option<usize>, buckets: &[ArtistBucket]| -> Option<usize> {
            buckets
                .iter()
                .enumerate()
                .filter(|(idx, b)| !b.items.is_empty() && Some(*idx) != exclude)
                .max_by(|(_, a), (_, b)| {
                    a.items
                        .len()
                        .cmp(&b.items.len())
                        .then_with(|| b.first_seen.cmp(&a.first_seen))
                })
                .map(|(idx, _)| idx)
        };

        let chosen = pick_best(last_bucket, &buckets)
            .or_else(|| pick_best(None, &buckets))
            .expect("remaining track count guaranteed non-zero");

        let track = buckets[chosen]
            .items
            .pop_front()
            .expect("chosen bucket guaranteed non-empty");
        out.push(track);
        last_bucket = Some(chosen);
    }

    out
}

pub(crate) fn shuffle_slice<T>(slice: &mut [T], seed: Option<u64>) {
    if slice.len() <= 1 {
        return;
    }
    let mut rng = SplitMix64::new(seed.unwrap_or_else(generate_ephemeral_seed));
    for i in (1..slice.len()).rev() {
        let j = (rng.next_u64() as usize) % (i + 1);
        slice.swap(i, j);
    }
}

fn generate_ephemeral_seed() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0x9E37_79B9_7F4A_7C15);
    let nonce = SHUFFLE_NONCE.fetch_add(1, AtomicOrdering::Relaxed);
    nanos ^ nonce.wrapping_mul(0xBF58_476D_1CE4_E5B9)
}

/// Lightweight deterministic PRNG for reproducible `Shuffle { seed: Some(..) }`.
struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}
