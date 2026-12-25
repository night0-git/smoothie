//! Canonical track identity matching via Spotify URI, relink alias, and ISO 3901 ISRC.

use std::collections::HashSet;

use smoothie_protocol::{TrackSummary, TrackUri};

/// Normalizes an ISRC string by stripping separators and uppercasing ASCII alphanumerics.
///
/// Returns `None` when the input contains no alphanumeric characters.
pub fn normalize_isrc(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

/// Returns true when `track` matches `uri` either directly or via `linked_from_uri`.
pub fn track_matches_uri_or_relink(track: &TrackSummary, uri: &TrackUri) -> bool {
    track.uri == *uri || track.linked_from_uri.as_ref() == Some(uri)
}

/// Returns true when two tracks represent the same catalog item directly or across a
/// Spotify market relink.
pub fn tracks_match_relink(a: &TrackSummary, b: &TrackSummary) -> bool {
    if a.uri == b.uri {
        return true;
    }
    if a.linked_from_uri.as_ref() == Some(&b.uri) || b.linked_from_uri.as_ref() == Some(&a.uri) {
        return true;
    }
    matches!(
        (&a.linked_from_uri, &b.linked_from_uri),
        (Some(la), Some(lb)) if la == lb
    )
}

/// Returns true when both tracks carry a normalized ISRC that matches.
pub fn tracks_match_isrc(a: &TrackSummary, b: &TrackSummary) -> bool {
    matches!(
        (track_isrc(a), track_isrc(b)),
        (Some(ia), Some(ib)) if ia == ib
    )
}

/// Returns true when two tracks represent the same recording:
/// 1. Exact URI or `linked_from_uri` relink match.
/// 2. Matching ISO 3901 ISRC when both tracks carry an ISRC (distinct ISRCs are kept separate,
///    preserving explicit/clean, mono/stereo, live, acoustic, and remix variants).
/// 3. Exact normalized `(title, artists, explicit)` fallback only when either track lacks an ISRC.
pub fn tracks_match_smart(a: &TrackSummary, b: &TrackSummary) -> bool {
    if tracks_match_relink(a, b) {
        return true;
    }
    match (track_isrc(a), track_isrc(b)) {
        (Some(ia), Some(ib)) => ia == ib,
        _ => match (
            ExactMetadataKey::from_track(a),
            ExactMetadataKey::from_track(b),
        ) {
            (Some(ka), Some(kb)) => ka == kb,
            _ => false,
        },
    }
}

/// Lookup index for O(1)-average relink-aware membership tests.
#[derive(Debug, Default)]
pub(crate) struct RelinkIndex {
    uris: HashSet<String>,
}

impl RelinkIndex {
    /// Inserts both the canonical URI and optional `linked_from_uri` alias.
    pub(crate) fn insert(&mut self, track: &TrackSummary) {
        self.uris.insert(track.uri.as_str().to_owned());
        if let Some(linked) = &track.linked_from_uri {
            self.uris.insert(linked.as_str().to_owned());
        }
    }

    /// Returns true if `track` matches any inserted URI or relink alias.
    pub(crate) fn contains(&self, track: &TrackSummary) -> bool {
        if self.uris.contains(track.uri.as_str()) {
            return true;
        }
        track
            .linked_from_uri
            .as_ref()
            .is_some_and(|linked| self.uris.contains(linked.as_str()))
    }
}

/// Exact fallback identity key used only when at least one track has no ISRC.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ExactMetadataKey {
    title: String,
    artists: Vec<String>,
    explicit: bool,
}

impl ExactMetadataKey {
    fn from_track(track: &TrackSummary) -> Option<Self> {
        let title = normalize_text(&track.name);
        let artists: Vec<String> = track
            .artists
            .iter()
            .map(|a| normalize_text(&a.name))
            .filter(|a| !a.is_empty())
            .collect();
        if title.is_empty() || artists.is_empty() {
            return None;
        }
        Some(Self {
            title,
            artists,
            explicit: track.explicit,
        })
    }
}

/// Lookup index for O(1)-average canonical recording deduplication.
///
/// Mirrors `tracks_match_smart` symmetrically: tracks with different ISRCs are never collapsed via
/// metadata fallback, while tracks missing an ISRC match exact normalized `(title, artists,
/// explicit)` against any previously seen track.
#[derive(Debug, Default)]
pub(crate) struct SmartDedupeIndex {
    relink: RelinkIndex,
    isrcs: HashSet<String>,
    metadata_without_isrc: HashSet<ExactMetadataKey>,
    metadata_all: HashSet<ExactMetadataKey>,
}

impl SmartDedupeIndex {
    /// Checks whether `track` duplicates any previously recorded track; if not, records
    /// it and returns `true`.
    pub(crate) fn insert_if_unique(&mut self, track: &TrackSummary) -> bool {
        if self.relink.contains(track) {
            return false;
        }

        let meta = ExactMetadataKey::from_track(track);
        if let Some(isrc) = track_isrc(track) {
            if self.isrcs.contains(&isrc) {
                return false;
            }
            if meta
                .as_ref()
                .is_some_and(|k| self.metadata_without_isrc.contains(k))
            {
                return false;
            }
            self.relink.insert(track);
            self.isrcs.insert(isrc);
            if let Some(k) = meta {
                self.metadata_all.insert(k);
            }
            return true;
        }

        if meta.as_ref().is_some_and(|k| self.metadata_all.contains(k)) {
            return false;
        }
        self.relink.insert(track);
        if let Some(k) = meta {
            self.metadata_without_isrc.insert(k.clone());
            self.metadata_all.insert(k);
        }
        true
    }
}

/// Lowercases and collapses non-alphanumeric separators to single spaces.
pub(crate) fn normalize_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut pending_space = false;

    for ch in raw.chars() {
        if ch.is_alphanumeric() {
            if pending_space && !out.is_empty() {
                out.push(' ');
            }
            pending_space = false;
            for lc in ch.to_lowercase() {
                out.push(lc);
            }
        } else if !out.is_empty() {
            pending_space = true;
        }
    }
    out
}

fn track_isrc(track: &TrackSummary) -> Option<String> {
    track.isrc.as_deref().and_then(normalize_isrc)
}
