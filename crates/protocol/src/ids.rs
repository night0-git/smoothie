//! Strongly-typed domain identifiers shared across the IPC boundary.

use std::fmt;

use serde::{Deserialize, Serialize};

macro_rules! string_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);

        impl $name {
            /// Returns the underlying string slice.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_owned())
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

string_id!(
    /// Spotify track URI (for example, `spotify:track:...`).
    TrackUri
);

string_id!(
    /// Spotify playback context URI (playlist, album, artist, collection, or synthetic
    /// `spotify:webapi:...`).
    ContextUri
);

string_id!(
    /// Spotify playlist identifier (base62 ID without the `spotify:playlist:` prefix).
    PlaylistId
);

string_id!(
    /// Spotify artist identifier (base62 ID without the `spotify:artist:` prefix).
    ArtistId
);

string_id!(
    /// Spotify album identifier (base62 ID without the `spotify:album:` prefix).
    AlbumId
);

string_id!(
    /// Spotify Connect device identifier.
    DeviceId
);

/// Opaque handle identifying an active playlist staging buffer in the daemon.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StageId(pub u64);

impl fmt::Display for StageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "stage-{}", self.0)
    }
}

/// Identifier for a persisted local session snapshot in SQLite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SnapshotId(pub i64);

impl fmt::Display for SnapshotId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "snapshot-{}", self.0)
    }
}
