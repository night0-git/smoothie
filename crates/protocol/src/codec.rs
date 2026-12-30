//! Wire framing: 4-byte big-endian length prefix + named-field MessagePack.
//!
//! Uses `rmp_serde::to_vec_named` so wire payloads stay compact binary while
//! tolerating additive or reordered struct fields (`#[serde(default)]`).

use serde::Serialize;
use serde::de::DeserializeOwned;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::MAX_FRAME_BYTES;

/// Number of bytes in the big-endian frame length header.
pub const FRAME_HEADER_BYTES: usize = 4;

/// Errors produced when encoding, decoding, or validating wire frames.
#[derive(Debug, Error)]
pub enum CodecError {
    #[error("frame payload length {len} exceeds maximum allowed size {max}")]
    FrameTooLarge { len: usize, max: usize },

    #[error("received empty zero-length frame")]
    EmptyFrame,

    #[error("unexpected end of stream while reading frame")]
    UnexpectedEof,

    #[error("messagepack serialization error: {0}")]
    Encode(String),

    #[error("messagepack deserialization error: {0}")]
    Decode(String),

    #[error("transport I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Encodes `msg` into a length-prefixed named-field MessagePack frame.
pub fn encode_frame<T: Serialize>(msg: &T) -> Result<Vec<u8>, CodecError> {
    let payload = rmp_serde::to_vec_named(msg).map_err(|e| CodecError::Encode(e.to_string()))?;
    if payload.len() > MAX_FRAME_BYTES {
        return Err(CodecError::FrameTooLarge {
            len: payload.len(),
            max: MAX_FRAME_BYTES,
        });
    }

    let len = payload.len() as u32;
    let mut frame = Vec::with_capacity(FRAME_HEADER_BYTES + payload.len());
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

/// Decodes a raw MessagePack payload (without the 4-byte length prefix).
pub fn decode_payload<T: DeserializeOwned>(payload: &[u8]) -> Result<T, CodecError> {
    rmp_serde::from_slice(payload).map_err(|e| CodecError::Decode(e.to_string()))
}

/// Serializes and writes one complete length-prefixed frame, flushing the stream.
pub async fn write_frame<W, T>(writer: &mut W, msg: &T) -> Result<(), CodecError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let frame = encode_frame(msg)?;
    writer.write_all(&frame).await?;
    writer.flush().await?;
    Ok(())
}

/// Reads one length-prefixed MessagePack frame from `reader`.
///
/// Returns `Ok(None)` when the peer closes the connection cleanly on a frame
/// boundary, or `Err(CodecError::UnexpectedEof)` if EOF happens mid-frame.
pub async fn read_frame<R, T>(reader: &mut R) -> Result<Option<T>, CodecError>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let mut header = [0u8; FRAME_HEADER_BYTES];
    let mut filled = 0usize;

    while filled < FRAME_HEADER_BYTES {
        let n = reader.read(&mut header[filled..]).await?;
        if n == 0 {
            if filled == 0 {
                return Ok(None);
            }
            return Err(CodecError::UnexpectedEof);
        }
        filled += n;
    }

    let len = u32::from_be_bytes(header) as usize;
    if len == 0 {
        return Err(CodecError::EmptyFrame);
    }
    if len > MAX_FRAME_BYTES {
        return Err(CodecError::FrameTooLarge {
            len,
            max: MAX_FRAME_BYTES,
        });
    }

    let mut payload = vec![0u8; len];
    match reader.read_exact(&mut payload).await {
        Ok(_) => decode_payload(&payload).map(Some),
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
            Err(CodecError::UnexpectedEof)
        }
        Err(err) => Err(CodecError::Io(err)),
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use tokio::io::AsyncWriteExt;

    use super::*;
    use crate::{
        AlbumId, AlbumRef, ArtistId, ArtistRef, BuilderOp, ClientFrame, Command,
        ContextPlaybackPrefs, ContextUri, DaemonSnapshot, DeviceId, Event, HealthTelemetry,
        IpcError, LibrarySyncPhase, LibrarySyncState, MediaType, NoticeCode, NoticeLevel,
        PROTOCOL_VERSION, PlaybackState, PlaybackStatus, PositionAnchor, QueueSummary, RepeatMode,
        ResponseData, ServerFrame, SortField, SyncState, TrackSummary, TrackUri,
    };

    fn sample_track() -> TrackSummary {
        TrackSummary {
            uri: TrackUri::from("spotify:track:test_track_1"),
            media_type: MediaType::Track,
            linked_from_uri: Some(TrackUri::from("spotify:track:test_track_origin_1")),
            isrc: Some("US0002400001".to_owned()),
            name: "Sample Track".to_owned(),
            artists: vec![
                ArtistRef {
                    id: Some(ArtistId::from("art_1")),
                    name: "Artist One".to_owned(),
                },
                ArtistRef {
                    id: Some(ArtistId::from("art_2")),
                    name: "Artist Two".to_owned(),
                },
            ],
            album: AlbumRef {
                id: Some(AlbumId::from("alb_1")),
                name: "Sample Album".to_owned(),
            },
            duration_ms: 210_000,
            explicit: false,
            release_year: Some(2024),
            cover_url: Some("https://i.scdn.co/image/example".to_owned()),
        }
    }

    fn sample_snapshot() -> DaemonSnapshot {
        DaemonSnapshot {
            sync_state: SyncState::LocalActive,
            playback: PlaybackState {
                status: PlaybackStatus::Playing,
                is_local_active: true,
                active_device: Some(crate::DeviceInfo {
                    id: DeviceId::from("soloist-dev-1"),
                    name: "Smoothie".to_owned(),
                    device_type: "Computer".to_owned(),
                    is_active: true,
                    is_local: true,
                    is_restricted: false,
                    volume_pct: Some(65),
                    supports_volume: Some(true),
                }),
                context_uri: Some(ContextUri::from("spotify:playlist:abc123")),
                item: Some(sample_track()),
                position: Some(PositionAnchor {
                    position_ms: 45_120,
                    timestamp_ms: 1_797_563_652_391,
                    speed: 1.0,
                }),
                volume_pct: 65,
                shuffle: true,
                repeat: RepeatMode::Context,
            },
            queue: QueueSummary {
                revision: 7,
                current: Some(sample_track()),
                external_len: 1,
                manual_len: 3,
                context_len: 42,
                manual_cursor: Some(1),
                loop_manual_only: true,
                dirty: false,
                can_undo: true,
                can_redo: false,
            },
            playlist_count: 4,
            track_count: 120,
            library_sync: LibrarySyncState {
                phase: LibrarySyncPhase::Idle,
                synced_playlists: 4,
                total_playlists: 4,
                last_completed_ms: Some(1_700_000_000_000),
            },
            health: HealthTelemetry {
                soloist_connected: true,
                soloist_registered: true,
                soloist_device_id: Some(DeviceId::from("soloist-dev-1")),
                soloist_expires_in_days: Some(30),
                oauth_authenticated: true,
                http_requests_total: 10,
                http_bytes_rx: 4_096,
                http_429_count: 0,
                background_in_flight: 0,
            },
            user_profile: Some(crate::UserProfile {
                id: "synthetic_user_1".to_owned(),
                display_name: Some("Synthetic Listener".to_owned()),
                avatar_url: Some("https://example.invalid/avatar.jpg".to_owned()),
                product: Some("premium".to_owned()),
                country: Some("US".to_owned()),
            }),
        }
    }

    #[tokio::test]
    async fn round_trips_client_and_server_frames() {
        let (mut tx, mut rx) = tokio::io::duplex(64 * 1024);

        let client_frames = vec![
            ClientFrame::Hello {
                protocol_version: PROTOCOL_VERSION,
                client_name: "ctl-test".to_owned(),
            },
            ClientFrame::Request {
                id: 1,
                cmd: Command::PlayContext {
                    context_uri: ContextUri::from("spotify:playlist:xyz"),
                    offset: Some(crate::Offset::Position(3)),
                    position_ms: 45_000,
                    resume_saved: true,
                    apply_saved_prefs: true,
                },
            },
            ClientFrame::Request {
                id: 2,
                cmd: Command::QueueTransform {
                    ops: vec![
                        BuilderOp::KeepArtist {
                            artist: ArtistRef {
                                id: Some(ArtistId::from("art_1")),
                                name: "Artist One".to_owned(),
                            },
                        },
                        BuilderOp::DedupeSmart,
                        BuilderOp::Sort {
                            by: SortField::Duration,
                            descending: true,
                        },
                        BuilderOp::Shuffle {
                            preserve_prefix: 2,
                            seed: Some(42),
                        },
                    ],
                },
            },
            ClientFrame::Request {
                id: 3,
                cmd: Command::SetContextPrefs {
                    context_uri: ContextUri::from("spotify:album:test_album_1"),
                    prefs: ContextPlaybackPrefs {
                        shuffle: false,
                        repeat: RepeatMode::Off,
                        last_track_uri: Some(TrackUri::from("spotify:track:test_track_1")),
                        last_position_ms: 12_500,
                        has_saved_queue: true,
                    },
                },
            },
        ];

        for frame in &client_frames {
            write_frame(&mut tx, frame).await.unwrap();
        }
        tx.shutdown().await.unwrap();

        let mut decoded = Vec::new();
        while let Some(frame) = read_frame::<_, ClientFrame>(&mut rx).await.unwrap() {
            decoded.push(frame);
        }
        assert_eq!(decoded, client_frames);

        let (mut stx, mut srx) = tokio::io::duplex(64 * 1024);
        let server_frames = vec![
            ServerFrame::Welcome {
                protocol_version: PROTOCOL_VERSION,
                daemon_pid: 12345,
                seq: 10,
                snapshot: Box::new(sample_snapshot()),
            },
            ServerFrame::Response {
                id: 1,
                seq: 11,
                result: Ok(ResponseData::Ack),
            },
            ServerFrame::Response {
                id: 2,
                seq: 11,
                result: Err(IpcError::PlaylistLocked {
                    playlist_id: crate::PlaylistId::from("pl123"),
                }),
            },
            ServerFrame::Event {
                seq: 12,
                event: Event::Notice {
                    level: NoticeLevel::Warning,
                    code: NoticeCode::ClientResyncRequired,
                    message: "client lagged behind broadcast buffer".to_owned(),
                    retry_after_secs: None,
                },
            },
        ];

        for frame in &server_frames {
            write_frame(&mut stx, frame).await.unwrap();
        }
        stx.shutdown().await.unwrap();

        let mut decoded_server = Vec::new();
        while let Some(frame) = read_frame::<_, ServerFrame>(&mut srx).await.unwrap() {
            decoded_server.push(frame);
        }
        assert_eq!(decoded_server, server_frames);
    }

    #[test]
    fn named_fields_tolerate_additive_schema_evolution() {
        #[derive(Serialize)]
        struct OldPayload {
            name: String,
        }

        #[derive(Debug, PartialEq, Eq, Deserialize)]
        struct NewPayload {
            name: String,
            #[serde(default)]
            locked: bool,
        }

        let wire = encode_frame(&OldPayload {
            name: "Daily Mix".to_owned(),
        })
        .unwrap();
        let decoded: NewPayload = decode_payload(&wire[FRAME_HEADER_BYTES..]).unwrap();
        assert_eq!(
            decoded,
            NewPayload {
                name: "Daily Mix".to_owned(),
                locked: false,
            }
        );
    }

    #[tokio::test]
    async fn rejects_oversized_empty_and_truncated_frames() {
        // Oversized header must be rejected before allocating.
        let (mut tx, mut rx) = tokio::io::duplex(64);
        let bad_len = (MAX_FRAME_BYTES as u32) + 1;
        tx.write_all(&bad_len.to_be_bytes()).await.unwrap();
        tx.shutdown().await.unwrap();
        let err = read_frame::<_, ClientFrame>(&mut rx).await.unwrap_err();
        assert!(matches!(err, CodecError::FrameTooLarge { .. }));

        // Zero-length header is rejected.
        let (mut tx, mut rx) = tokio::io::duplex(64);
        tx.write_all(&0u32.to_be_bytes()).await.unwrap();
        tx.shutdown().await.unwrap();
        let err = read_frame::<_, ClientFrame>(&mut rx).await.unwrap_err();
        assert!(matches!(err, CodecError::EmptyFrame));

        // Truncated header triggers UnexpectedEof rather than clean Ok(None).
        let (mut tx, mut rx) = tokio::io::duplex(64);
        tx.write_all(&[0x00, 0x01]).await.unwrap();
        tx.shutdown().await.unwrap();
        let err = read_frame::<_, ClientFrame>(&mut rx).await.unwrap_err();
        assert!(matches!(err, CodecError::UnexpectedEof));

        // Truncated body triggers UnexpectedEof.
        let (mut tx, mut rx) = tokio::io::duplex(64);
        tx.write_all(&10u32.to_be_bytes()).await.unwrap();
        tx.write_all(&[1, 2, 3]).await.unwrap();
        tx.shutdown().await.unwrap();
        let err = read_frame::<_, ClientFrame>(&mut rx).await.unwrap_err();
        assert!(matches!(err, CodecError::UnexpectedEof));
    }

    fn round_trip_frame<T>(msg: &T) -> T
    where
        T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
    {
        let wire = encode_frame(msg).expect("frame should encode");
        assert!(wire.len() > FRAME_HEADER_BYTES);
        let declared_len = u32::from_be_bytes([wire[0], wire[1], wire[2], wire[3]]) as usize;
        assert_eq!(declared_len, wire.len() - FRAME_HEADER_BYTES);
        let decoded: T = decode_payload(&wire[FRAME_HEADER_BYTES..]).expect("frame should decode");
        assert_eq!(&decoded, msg);
        decoded
    }

    fn command_tag(cmd: &Command) -> &'static str {
        match cmd {
            Command::GetSnapshot => "GetSnapshot",
            Command::GetHealthAndTelemetry => "GetHealthAndTelemetry",
            Command::GetPlaybackSettings => "GetPlaybackSettings",
            Command::SetPlaybackSettings { .. } => "SetPlaybackSettings",
            Command::GetUserProfile { .. } => "GetUserProfile",
            Command::GetCoverArt { .. } => "GetCoverArt",
            Command::GetLyrics { .. } => "GetLyrics",
            Command::GetBrowseHome { .. } => "GetBrowseHome",
            Command::GetAlbum { .. } => "GetAlbum",
            Command::GetArtist { .. } => "GetArtist",
            Command::GetExternalPlaylist { .. } => "GetExternalPlaylist",
            Command::GetTrack { .. } => "GetTrack",
            Command::SearchCatalog { .. } => "SearchCatalog",
            Command::GetRecentlyPlayed { .. } => "GetRecentlyPlayed",
            Command::GetTopTracks { .. } => "GetTopTracks",
            Command::GetTopArtists { .. } => "GetTopArtists",
            Command::GetSavedAlbums { .. } => "GetSavedAlbums",
            Command::GetFollowedArtists { .. } => "GetFollowedArtists",
            Command::SaveToLibrary { .. } => "SaveToLibrary",
            Command::RemoveFromLibrary { .. } => "RemoveFromLibrary",
            Command::CheckLibraryContains { .. } => "CheckLibraryContains",
            Command::UpdatePlaylistDetails { .. } => "UpdatePlaylistDetails",
            Command::StartOAuthLogin { .. } => "StartOAuthLogin",
            Command::ShutdownDaemon => "ShutdownDaemon",
            Command::PlayTracks { .. } => "PlayTracks",
            Command::PlayContext { .. } => "PlayContext",
            Command::Pause => "Pause",
            Command::Resume => "Resume",
            Command::TogglePlay => "TogglePlay",
            Command::Next => "Next",
            Command::Prev => "Prev",
            Command::Seek { .. } => "Seek",
            Command::SetVolume { .. } => "SetVolume",
            Command::SetShuffle { .. } => "SetShuffle",
            Command::SetRepeat { .. } => "SetRepeat",
            Command::ListDevices => "ListDevices",
            Command::ClaimLocal => "ClaimLocal",
            Command::TransferTo { .. } => "TransferTo",
            Command::ReconcileNow => "ReconcileNow",
            Command::ListSessionSnapshots => "ListSessionSnapshots",
            Command::ResumeSessionSnapshot { .. } => "ResumeSessionSnapshot",
            Command::GetQueueSlice { .. } => "GetQueueSlice",
            Command::QueueInsertNext { .. } => "QueueInsertNext",
            Command::QueueAppend { .. } => "QueueAppend",
            Command::QueueRemove { .. } => "QueueRemove",
            Command::QueueMove { .. } => "QueueMove",
            Command::QueueTransform { .. } => "QueueTransform",
            Command::QueueSetLoopManual { .. } => "QueueSetLoopManual",
            Command::QueueClearExternal => "QueueClearExternal",
            Command::QueueUndo => "QueueUndo",
            Command::QueueRedo => "QueueRedo",
            Command::QueueSaveAsPlaylist { .. } => "QueueSaveAsPlaylist",
            Command::SearchLibrary { .. } => "SearchLibrary",
            Command::ListPlaylists => "ListPlaylists",
            Command::GetPlaylistTracks { .. } => "GetPlaylistTracks",
            Command::GetLikedTracks => "GetLikedTracks",
            Command::TriggerLibrarySync { .. } => "TriggerLibrarySync",
            Command::SetPlaylistLocked { .. } => "SetPlaylistLocked",
            Command::GetContextPrefs { .. } => "GetContextPrefs",
            Command::SetContextPrefs { .. } => "SetContextPrefs",
            Command::StageOpen { .. } => "StageOpen",
            Command::StageGetTracks { .. } => "StageGetTracks",
            Command::StageTransform { .. } => "StageTransform",
            Command::StageSetOp { .. } => "StageSetOp",
            Command::StageUndo { .. } => "StageUndo",
            Command::StageRedo { .. } => "StageRedo",
            Command::StagePreviewDiff { .. } => "StagePreviewDiff",
            Command::StageCommit { .. } => "StageCommit",
            Command::StageDiscard { .. } => "StageDiscard",
        }
    }

    fn builder_op_tag(op: &BuilderOp) -> &'static str {
        match op {
            BuilderOp::KeepArtist { .. } => "KeepArtist",
            BuilderOp::DropArtist { .. } => "DropArtist",
            BuilderOp::KeepAlbum { .. } => "KeepAlbum",
            BuilderOp::DropAlbum { .. } => "DropAlbum",
            BuilderOp::FilterText { .. } => "FilterText",
            BuilderOp::FilterDuration { .. } => "FilterDuration",
            BuilderOp::FilterExplicit { .. } => "FilterExplicit",
            BuilderOp::DedupeExact => "DedupeExact",
            BuilderOp::DedupeSmart => "DedupeSmart",
            BuilderOp::Sort { .. } => "Sort",
            BuilderOp::Reverse => "Reverse",
            BuilderOp::Shuffle { .. } => "Shuffle",
            BuilderOp::InterleaveByArtist => "InterleaveByArtist",
            BuilderOp::Slice { .. } => "Slice",
        }
    }

    fn response_tag(data: &ResponseData) -> &'static str {
        match data {
            ResponseData::Ack => "Ack",
            ResponseData::Snapshot(_) => "Snapshot",
            ResponseData::Health(_) => "Health",
            ResponseData::PlaybackSettings(_) => "PlaybackSettings",
            ResponseData::UserProfile(_) => "UserProfile",
            ResponseData::CoverArtPath { .. } => "CoverArtPath",
            ResponseData::Lyrics(_) => "Lyrics",
            ResponseData::BrowseHome(_) => "BrowseHome",
            ResponseData::AlbumDetail(_) => "AlbumDetail",
            ResponseData::ArtistDetail(_) => "ArtistDetail",
            ResponseData::PlaylistDetail(_) => "PlaylistDetail",
            ResponseData::Track(_) => "Track",
            ResponseData::CatalogSearch(_) => "CatalogSearch",
            ResponseData::Albums(_) => "Albums",
            ResponseData::Artists(_) => "Artists",
            ResponseData::FollowedArtists(_) => "FollowedArtists",
            ResponseData::LibraryContains(_) => "LibraryContains",
            ResponseData::OAuthUrl { .. } => "OAuthUrl",
            ResponseData::Devices(_) => "Devices",
            ResponseData::SessionSnapshots(_) => "SessionSnapshots",
            ResponseData::QueueSummary(_) => "QueueSummary",
            ResponseData::QueueSlice(_) => "QueueSlice",
            ResponseData::Tracks(_) => "Tracks",
            ResponseData::Playlists(_) => "Playlists",
            ResponseData::PlaylistCreated(_) => "PlaylistCreated",
            ResponseData::ContextPrefs(_) => "ContextPrefs",
            ResponseData::Stage(_) => "Stage",
            ResponseData::StageDiff(_) => "StageDiff",
        }
    }

    fn ipc_error_tag(err: &IpcError) -> &'static str {
        match err {
            IpcError::ProtocolVersionMismatch { .. } => "ProtocolVersionMismatch",
            IpcError::NotAuthenticated => "NotAuthenticated",
            IpcError::PlaylistLocked { .. } => "PlaylistLocked",
            IpcError::ExternalQueueImmutable => "ExternalQueueImmutable",
            IpcError::TransferInFlight => "TransferInFlight",
            IpcError::SoloistExpired => "SoloistExpired",
            IpcError::RateLimited { .. } => "RateLimited",
            IpcError::NotFound { .. } => "NotFound",
            IpcError::InvalidArgument { .. } => "InvalidArgument",
            IpcError::BackendUnavailable { .. } => "BackendUnavailable",
            IpcError::Internal { .. } => "Internal",
        }
    }

    fn event_tag(ev: &Event) -> &'static str {
        match ev {
            Event::SyncStateChanged { .. } => "SyncStateChanged",
            Event::PlaybackChanged(_) => "PlaybackChanged",
            Event::PositionCorrected(_) => "PositionCorrected",
            Event::QueueChanged(_) => "QueueChanged",
            Event::LibrarySyncProgress(_) => "LibrarySyncProgress",
            Event::PlaylistsUpdated { .. } => "PlaylistsUpdated",
            Event::HealthChanged(_) => "HealthChanged",
            Event::UserProfileUpdated(_) => "UserProfileUpdated",
            Event::Notice { .. } => "Notice",
        }
    }

    fn notice_code_tag(code: NoticeCode) -> &'static str {
        match code {
            NoticeCode::SoloistExpiringSoon => "SoloistExpiringSoon",
            NoticeCode::SoloistExpired => "SoloistExpired",
            NoticeCode::RateLimited => "RateLimited",
            NoticeCode::TransferRejected => "TransferRejected",
            NoticeCode::AuthRequired => "AuthRequired",
            NoticeCode::LibrarySyncFailed => "LibrarySyncFailed",
            NoticeCode::ClientResyncRequired => "ClientResyncRequired",
        }
    }

    #[test]
    fn exhaustive_command_and_builder_op_wire_round_trip() {
        let artist = ArtistRef {
            id: Some(ArtistId::from("art_1")),
            name: "Artist One".to_owned(),
        };
        let album = AlbumRef {
            id: Some(AlbumId::from("alb_1")),
            name: "Album One".to_owned(),
        };
        let uri = TrackUri::from("spotify:track:synthetic_1");
        let ctx = ContextUri::from("spotify:playlist:synthetic_pl_1");
        let pl = crate::PlaylistId::from("synthetic_pl_1");
        let stage = crate::StageId(7);
        let prefs = ContextPlaybackPrefs {
            shuffle: true,
            repeat: RepeatMode::Track,
            last_track_uri: Some(uri.clone()),
            last_position_ms: 9_000,
            has_saved_queue: true,
        };

        let all_ops = vec![
            BuilderOp::KeepArtist {
                artist: artist.clone(),
            },
            BuilderOp::DropArtist { artist },
            BuilderOp::KeepAlbum {
                album: album.clone(),
            },
            BuilderOp::DropAlbum { album },
            BuilderOp::FilterText {
                query: "synthetic".to_owned(),
                keep: true,
            },
            BuilderOp::FilterDuration {
                min_ms: Some(60_000),
                max_ms: Some(300_000),
            },
            BuilderOp::FilterExplicit {
                allow_explicit: false,
            },
            BuilderOp::DedupeExact,
            BuilderOp::DedupeSmart,
            BuilderOp::Sort {
                by: SortField::Title,
                descending: false,
            },
            BuilderOp::Reverse,
            BuilderOp::Shuffle {
                preserve_prefix: 1,
                seed: Some(99),
            },
            BuilderOp::InterleaveByArtist,
            BuilderOp::Slice {
                start: 0,
                len: Some(10),
            },
        ];

        let mut seen_ops = std::collections::HashSet::new();
        for op in &all_ops {
            seen_ops.insert(builder_op_tag(op));
            round_trip_frame(op);
        }
        assert_eq!(seen_ops.len(), 14);

        for field in [
            SortField::Title,
            SortField::Artist,
            SortField::Album,
            SortField::Duration,
            SortField::ReleaseYear,
        ] {
            let _ = match field {
                SortField::Title => "Title",
                SortField::Artist => "Artist",
                SortField::Album => "Album",
                SortField::Duration => "Duration",
                SortField::ReleaseYear => "ReleaseYear",
            };
            round_trip_frame(&field);
        }

        for set_op in [
            crate::PlaylistSetOp::Merge,
            crate::PlaylistSetOp::Intersect,
            crate::PlaylistSetOp::Subtract,
        ] {
            let _ = match set_op {
                crate::PlaylistSetOp::Merge => "Merge",
                crate::PlaylistSetOp::Intersect => "Intersect",
                crate::PlaylistSetOp::Subtract => "Subtract",
            };
            round_trip_frame(&set_op);
        }

        for repeat in [RepeatMode::Off, RepeatMode::Context, RepeatMode::Track] {
            let _ = match repeat {
                RepeatMode::Off => "Off",
                RepeatMode::Context => "Context",
                RepeatMode::Track => "Track",
            };
            round_trip_frame(&repeat);
        }

        let all_commands = vec![
            Command::GetSnapshot,
            Command::GetHealthAndTelemetry,
            Command::StartOAuthLogin {
                client_id: Some("synthetic-client-id".to_owned()),
                redirect_uri: Some("http://127.0.0.1:8888/callback".to_owned()),
            },
            Command::ShutdownDaemon,
            Command::PlayTracks {
                uris: vec![uri.clone()],
                offset: 0,
                position_ms: 1_500,
            },
            Command::PlayContext {
                context_uri: ctx.clone(),
                offset: Some(crate::Offset::Uri(TrackUri::from(
                    "spotify:track:synthetic_1",
                ))),
                position_ms: 3_000,
                resume_saved: true,
                apply_saved_prefs: false,
            },
            Command::Pause,
            Command::Resume,
            Command::TogglePlay,
            Command::Next,
            Command::Prev,
            Command::Seek { position_ms: 4_500 },
            Command::SetVolume { pct: 75 },
            Command::SetShuffle { enabled: true },
            Command::SetRepeat {
                mode: RepeatMode::Context,
            },
            Command::ListDevices,
            Command::ClaimLocal,
            Command::TransferTo {
                device_id: DeviceId::from("remote-dev-1"),
                handoff_queue: true,
            },
            Command::ReconcileNow,
            Command::ListSessionSnapshots,
            Command::ResumeSessionSnapshot {
                id: crate::SnapshotId(42),
            },
            Command::GetQueueSlice {
                offset: 0,
                limit: 50,
            },
            Command::QueueInsertNext {
                uris: vec![uri.clone()],
            },
            Command::QueueAppend { uris: vec![uri] },
            Command::QueueRemove {
                indices: vec![0, 2],
            },
            Command::QueueMove { from: 1, to: 0 },
            Command::QueueTransform {
                ops: all_ops.clone(),
            },
            Command::QueueSetLoopManual { enabled: true },
            Command::QueueClearExternal,
            Command::QueueUndo,
            Command::QueueRedo,
            Command::QueueSaveAsPlaylist {
                name: "Synthetic Queue".to_owned(),
                public: false,
            },
            Command::SearchLibrary {
                query: "synthetic".to_owned(),
                limit: 20,
            },
            Command::ListPlaylists,
            Command::GetPlaylistTracks {
                playlist_id: pl.clone(),
            },
            Command::GetLikedTracks,
            Command::TriggerLibrarySync {
                force_full: true,
                force_liked: true,
            },
            Command::SetPlaylistLocked {
                playlist_id: pl.clone(),
                locked: true,
            },
            Command::GetContextPrefs {
                context_uri: ctx.clone(),
            },
            Command::SetContextPrefs {
                context_uri: ctx,
                prefs,
            },
            Command::StageOpen {
                playlist_id: pl.clone(),
            },
            Command::StageGetTracks {
                stage_id: stage,
                offset: 0,
                limit: 25,
            },
            Command::StageTransform {
                stage_id: stage,
                ops: all_ops,
            },
            Command::StageSetOp {
                stage_id: stage,
                op: crate::PlaylistSetOp::Merge,
                other_playlist_id: pl,
            },
            Command::StageUndo { stage_id: stage },
            Command::StageRedo { stage_id: stage },
            Command::StagePreviewDiff { stage_id: stage },
            Command::StageCommit { stage_id: stage },
            Command::StageDiscard { stage_id: stage },
            Command::GetPlaybackSettings,
            Command::SetPlaybackSettings {
                settings: crate::PlaybackSettings {
                    quality: crate::AudioQuality::VeryHigh,
                    normalize: false,
                    audio_device: Some("alsa_output.default".to_owned()),
                    initial_volume: 60,
                    cache_size_mb: 1024,
                },
            },
            Command::GetUserProfile {
                force_refresh: true,
            },
            Command::GetCoverArt {
                url: "https://example.invalid/cover.jpg".to_owned(),
            },
            Command::GetLyrics {
                track_uri: TrackUri::from("spotify:track:synthetic_1"),
                title: "Synthetic Track".to_owned(),
                artist: "Artist One".to_owned(),
                album: Some("Album One".to_owned()),
                duration_ms: Some(180_000),
                force_refresh: false,
            },
            Command::GetBrowseHome {
                force_refresh: false,
            },
            Command::GetAlbum {
                album_id: AlbumId::from("alb_1"),
            },
            Command::GetArtist {
                artist_id: ArtistId::from("art_1"),
            },
            Command::GetExternalPlaylist {
                playlist_id: crate::PlaylistId::from("synthetic_pl_ext"),
            },
            Command::GetTrack {
                track_id: "synthetic_1".to_owned(),
            },
            Command::SearchCatalog {
                query: "synthetic".to_owned(),
                limit: 10,
            },
            Command::GetRecentlyPlayed { limit: 20 },
            Command::GetTopTracks {
                time_range: crate::TopTimeRange::ShortTerm,
                limit: 20,
            },
            Command::GetTopArtists {
                time_range: crate::TopTimeRange::LongTerm,
                limit: 20,
            },
            Command::GetSavedAlbums {
                limit: 20,
                offset: 0,
            },
            Command::GetFollowedArtists {
                limit: 20,
                after: Some("art_1".to_owned()),
            },
            Command::SaveToLibrary {
                uris: vec!["spotify:track:synthetic_1".to_owned()],
            },
            Command::RemoveFromLibrary {
                uris: vec!["spotify:track:synthetic_1".to_owned()],
            },
            Command::CheckLibraryContains {
                uris: vec!["spotify:track:synthetic_1".to_owned()],
            },
            Command::UpdatePlaylistDetails {
                playlist_id: crate::PlaylistId::from("synthetic_pl_1"),
                name: Some("Renamed Mix".to_owned()),
                description: Some("Updated description".to_owned()),
                public: Some(false),
            },
        ];

        let mut seen = std::collections::HashSet::new();
        for (i, cmd) in all_commands.into_iter().enumerate() {
            seen.insert(command_tag(&cmd));
            round_trip_frame(&ClientFrame::Request {
                id: (i as u64) + 1,
                cmd,
            });
        }
        assert_eq!(seen.len(), 69);
    }

    #[test]
    fn exhaustive_response_event_and_error_wire_round_trip() {
        let snap = sample_snapshot();
        let track = sample_track();
        let pl_summary = crate::PlaylistSummary {
            id: crate::PlaylistId::from("synthetic_pl_1"),
            name: "Synthetic Mix".to_owned(),
            owner_name: "synthetic_user".to_owned(),
            snapshot_id: "snap_1".to_owned(),
            track_count: 10,
            public: Some(false),
            collaborative: false,
            locked: true,
            playback_prefs: None,
            cover_url: Some("https://example.invalid/pl.jpg".to_owned()),
        };

        let all_responses = vec![
            ResponseData::Ack,
            ResponseData::Snapshot(Box::new(snap.clone())),
            ResponseData::Health(snap.health.clone()),
            ResponseData::OAuthUrl {
                url: "https://accounts.example.invalid/authorize".to_owned(),
            },
            ResponseData::Devices(vec![crate::DeviceInfo {
                id: DeviceId::from("dev_1"),
                name: "Smoothie".to_owned(),
                device_type: "Computer".to_owned(),
                is_active: true,
                is_local: true,
                is_restricted: false,
                volume_pct: Some(50),
                supports_volume: Some(true),
            }]),
            ResponseData::SessionSnapshots(vec![crate::SessionSnapshotSummary {
                id: crate::SnapshotId(1),
                label: "Session One".to_owned(),
                device_name: Some("Smoothie".to_owned()),
                context_uri: Some(ContextUri::from("spotify:playlist:synthetic_pl_1")),
                track: track.clone(),
                position_ms: 12_000,
                queue_len: 5,
                shuffle: false,
                repeat: RepeatMode::Off,
                loop_manual_only: false,
                saved_at_ms: 1_700_000_000_000,
            }]),
            ResponseData::QueueSummary(snap.queue.clone()),
            ResponseData::QueueSlice(crate::QueueSlice {
                revision: 2,
                offset: 0,
                total_len: 3,
                active_index: Some(1),
                entries: vec![
                    crate::QueueEntry {
                        index: 0,
                        layer: crate::QueueLayer::ExternalQueue,
                        track: track.clone(),
                    },
                    crate::QueueEntry {
                        index: 1,
                        layer: crate::QueueLayer::Manual,
                        track: track.clone(),
                    },
                    crate::QueueEntry {
                        index: 2,
                        layer: crate::QueueLayer::Context,
                        track: track.clone(),
                    },
                ],
            }),
            ResponseData::Tracks(vec![track]),
            ResponseData::Playlists(vec![pl_summary.clone()]),
            ResponseData::PlaylistCreated(pl_summary),
            ResponseData::ContextPrefs(Some(ContextPlaybackPrefs {
                shuffle: false,
                repeat: RepeatMode::Off,
                last_track_uri: None,
                last_position_ms: 0,
                has_saved_queue: false,
            })),
            ResponseData::Stage(crate::StageSummary {
                stage_id: crate::StageId(3),
                playlist_id: crate::PlaylistId::from("synthetic_pl_1"),
                track_count: 10,
                locked: false,
                can_undo: true,
                can_redo: false,
                dirty: true,
            }),
            ResponseData::StageDiff(crate::PlaylistDiffPreview {
                stage_id: crate::StageId(3),
                playlist_id: crate::PlaylistId::from("synthetic_pl_1"),
                added: 2,
                removed: 1,
                moved: 1,
                estimated_http_calls: 3,
                preserves_added_at: true,
                uses_naive_replace: false,
            }),
            ResponseData::PlaybackSettings(crate::PlaybackSettings::default()),
            ResponseData::UserProfile(snap.user_profile.clone()),
            ResponseData::CoverArtPath {
                url: "https://example.invalid/cover.jpg".to_owned(),
                path: std::path::PathBuf::from("/var/cache/smoothie/art/abc.img"),
            },
            ResponseData::Lyrics(Some(crate::LyricsResult {
                track_uri: TrackUri::from("spotify:track:synthetic_1"),
                instrumental: false,
                synced: vec![crate::SyncedLyricLine {
                    start_ms: 12_340,
                    text: "Synthetic line one".to_owned(),
                }],
                plain: Some("Synthetic line one".to_owned()),
                source: "lrclib".to_owned(),
            })),
            ResponseData::BrowseHome(crate::BrowseHome {
                shelves: vec![crate::BrowseShelf {
                    id: "recently_played".to_owned(),
                    title: "Recently Played".to_owned(),
                    items: vec![
                        crate::BrowseItem::Track(sample_track()),
                        crate::BrowseItem::Album(crate::AlbumSummary {
                            id: AlbumId::from("alb_1"),
                            name: "Album One".to_owned(),
                            artists: vec![ArtistRef {
                                id: Some(ArtistId::from("art_1")),
                                name: "Artist One".to_owned(),
                            }],
                            release_year: Some(2024),
                            total_tracks: 10,
                            cover_url: Some("https://example.invalid/alb.jpg".to_owned()),
                        }),
                        crate::BrowseItem::Artist(crate::ArtistSummary {
                            id: ArtistId::from("art_1"),
                            name: "Artist One".to_owned(),
                            image_url: Some("https://example.invalid/art.jpg".to_owned()),
                        }),
                        crate::BrowseItem::Playlist(crate::PlaylistSummary {
                            id: crate::PlaylistId::from("synthetic_pl_1"),
                            name: "Synthetic Mix".to_owned(),
                            owner_name: "synthetic_user".to_owned(),
                            snapshot_id: "snap_1".to_owned(),
                            track_count: 10,
                            public: Some(false),
                            collaborative: false,
                            locked: false,
                            playback_prefs: None,
                            cover_url: None,
                        }),
                    ],
                }],
                fetched_at_ms: 1_700_000_000_000,
            }),
            ResponseData::AlbumDetail(crate::AlbumDetail {
                album: crate::AlbumSummary {
                    id: AlbumId::from("alb_1"),
                    name: "Album One".to_owned(),
                    artists: vec![ArtistRef {
                        id: Some(ArtistId::from("art_1")),
                        name: "Artist One".to_owned(),
                    }],
                    release_year: Some(2024),
                    total_tracks: 1,
                    cover_url: Some("https://example.invalid/alb.jpg".to_owned()),
                },
                album_type: Some("album".to_owned()),
                label: Some("Synthetic Records".to_owned()),
                tracks: vec![sample_track()],
            }),
            ResponseData::ArtistDetail(crate::ArtistDetail {
                artist: crate::ArtistSummary {
                    id: ArtistId::from("art_1"),
                    name: "Artist One".to_owned(),
                    image_url: Some("https://example.invalid/art.jpg".to_owned()),
                },
                albums: vec![crate::AlbumSummary {
                    id: AlbumId::from("alb_1"),
                    name: "Album One".to_owned(),
                    artists: vec![],
                    release_year: Some(2024),
                    total_tracks: 10,
                    cover_url: None,
                }],
            }),
            ResponseData::PlaylistDetail(crate::PlaylistDetail {
                playlist: crate::PlaylistSummary {
                    id: crate::PlaylistId::from("synthetic_pl_ext"),
                    name: "External Mix".to_owned(),
                    owner_name: "synthetic_owner".to_owned(),
                    snapshot_id: "snap_ext".to_owned(),
                    track_count: 1,
                    public: Some(true),
                    collaborative: false,
                    locked: false,
                    playback_prefs: None,
                    cover_url: None,
                },
                description: Some("Synthetic playlist description".to_owned()),
                tracks: vec![sample_track()],
            }),
            ResponseData::Track(sample_track()),
            ResponseData::CatalogSearch(crate::CatalogSearchResults {
                query: "synthetic".to_owned(),
                tracks: vec![sample_track()],
                albums: vec![],
                artists: vec![],
                playlists: vec![],
            }),
            ResponseData::Albums(vec![crate::AlbumSummary {
                id: AlbumId::from("alb_1"),
                name: "Album One".to_owned(),
                artists: vec![],
                release_year: Some(2024),
                total_tracks: 10,
                cover_url: None,
            }]),
            ResponseData::Artists(vec![crate::ArtistSummary {
                id: ArtistId::from("art_1"),
                name: "Artist One".to_owned(),
                image_url: None,
            }]),
            ResponseData::FollowedArtists(crate::FollowedArtistsPage {
                artists: vec![crate::ArtistSummary {
                    id: ArtistId::from("art_1"),
                    name: "Artist One".to_owned(),
                    image_url: None,
                }],
                next_cursor: Some("art_1".to_owned()),
            }),
            ResponseData::LibraryContains(vec![true, false]),
        ];

        let mut seen_resp = std::collections::HashSet::new();
        for (i, data) in all_responses.into_iter().enumerate() {
            seen_resp.insert(response_tag(&data));
            round_trip_frame(&ServerFrame::Response {
                id: (i as u64) + 1,
                seq: (i as u64) + 1,
                result: Ok(data),
            });
        }
        assert_eq!(seen_resp.len(), 28);

        let all_errors = vec![
            IpcError::ProtocolVersionMismatch {
                client: 1,
                daemon: 2,
            },
            IpcError::NotAuthenticated,
            IpcError::PlaylistLocked {
                playlist_id: crate::PlaylistId::from("synthetic_pl_1"),
            },
            IpcError::ExternalQueueImmutable,
            IpcError::TransferInFlight,
            IpcError::SoloistExpired,
            IpcError::RateLimited {
                retry_after_secs: 5,
            },
            IpcError::NotFound {
                detail: "missing".to_owned(),
            },
            IpcError::InvalidArgument {
                detail: "bad arg".to_owned(),
            },
            IpcError::BackendUnavailable {
                detail: "offline".to_owned(),
            },
            IpcError::Internal {
                detail: "fault".to_owned(),
            },
        ];

        let mut seen_errs = std::collections::HashSet::new();
        for (i, err) in all_errors.into_iter().enumerate() {
            seen_errs.insert(ipc_error_tag(&err));
            round_trip_frame(&ServerFrame::Response {
                id: (i as u64) + 100,
                seq: (i as u64) + 100,
                result: Err(err),
            });
        }
        assert_eq!(seen_errs.len(), 11);

        let all_events = vec![
            Event::SyncStateChanged {
                state: SyncState::Reconciling,
                active_device_id: Some(DeviceId::from("dev_1")),
                active_context_uri: Some(ContextUri::from("spotify:playlist:synthetic_pl_1")),
            },
            Event::PlaybackChanged(Box::new(snap.playback.clone())),
            Event::PositionCorrected(PositionAnchor {
                position_ms: 15_000,
                timestamp_ms: 1_700_000_000_000,
                speed: 1.0,
            }),
            Event::QueueChanged(snap.queue.clone()),
            Event::LibrarySyncProgress(LibrarySyncState {
                phase: LibrarySyncPhase::Running,
                synced_playlists: 2,
                total_playlists: 5,
                last_completed_ms: None,
            }),
            Event::PlaylistsUpdated {
                changed_ids: vec![crate::PlaylistId::from("synthetic_pl_1")],
            },
            Event::HealthChanged(snap.health.clone()),
            Event::UserProfileUpdated(snap.user_profile.clone().unwrap()),
            Event::Notice {
                level: NoticeLevel::Error,
                code: NoticeCode::RateLimited,
                message: "rate limited".to_owned(),
                retry_after_secs: Some(3),
            },
        ];

        let mut seen_events = std::collections::HashSet::new();
        for (i, event) in all_events.into_iter().enumerate() {
            seen_events.insert(event_tag(&event));
            round_trip_frame(&ServerFrame::Event {
                seq: (i as u64) + 200,
                event,
            });
        }
        assert_eq!(seen_events.len(), 9);

        let mut seen_codes = std::collections::HashSet::new();
        for code in [
            NoticeCode::SoloistExpiringSoon,
            NoticeCode::SoloistExpired,
            NoticeCode::RateLimited,
            NoticeCode::TransferRejected,
            NoticeCode::AuthRequired,
            NoticeCode::LibrarySyncFailed,
            NoticeCode::ClientResyncRequired,
        ] {
            seen_codes.insert(notice_code_tag(code));
            round_trip_frame(&code);
        }
        assert_eq!(seen_codes.len(), 7);

        for level in [NoticeLevel::Info, NoticeLevel::Warning, NoticeLevel::Error] {
            let _ = match level {
                NoticeLevel::Info => "Info",
                NoticeLevel::Warning => "Warning",
                NoticeLevel::Error => "Error",
            };
            round_trip_frame(&level);
        }

        for state in [
            SyncState::Detached,
            SyncState::RemoteActive,
            SyncState::ClaimingLocal,
            SyncState::LocalActive,
            SyncState::TransferringOut,
            SyncState::Reconciling,
        ] {
            let _ = match state {
                SyncState::Detached => "Detached",
                SyncState::RemoteActive => "RemoteActive",
                SyncState::ClaimingLocal => "ClaimingLocal",
                SyncState::LocalActive => "LocalActive",
                SyncState::TransferringOut => "TransferringOut",
                SyncState::Reconciling => "Reconciling",
            };
            round_trip_frame(&state);
        }

        for status in [
            PlaybackStatus::Idle,
            PlaybackStatus::Buffering,
            PlaybackStatus::Playing,
            PlaybackStatus::Paused,
        ] {
            let _ = match status {
                PlaybackStatus::Idle => "Idle",
                PlaybackStatus::Buffering => "Buffering",
                PlaybackStatus::Playing => "Playing",
                PlaybackStatus::Paused => "Paused",
            };
            round_trip_frame(&status);
        }

        for phase in [
            LibrarySyncPhase::Idle,
            LibrarySyncPhase::Running,
            LibrarySyncPhase::Failed,
        ] {
            let _ = match phase {
                LibrarySyncPhase::Idle => "Idle",
                LibrarySyncPhase::Running => "Running",
                LibrarySyncPhase::Failed => "Failed",
            };
            round_trip_frame(&phase);
        }
    }

    #[test]
    fn schema_evolution_defaults_and_encode_decode_error_guards() {
        // Older wire payload omitting #[serde(default)] fields must decode cleanly.
        #[derive(Serialize)]
        struct MinimalHealth {
            soloist_connected: bool,
            oauth_authenticated: bool,
            http_requests_total: u64,
            http_bytes_rx: u64,
            http_429_count: u64,
            background_in_flight: usize,
        }

        let wire = encode_frame(&MinimalHealth {
            soloist_connected: false,
            oauth_authenticated: true,
            http_requests_total: 3,
            http_bytes_rx: 256,
            http_429_count: 0,
            background_in_flight: 0,
        })
        .unwrap();
        let decoded: HealthTelemetry = decode_payload(&wire[FRAME_HEADER_BYTES..]).unwrap();
        assert!(decoded.oauth_authenticated);
        assert_eq!(decoded.soloist_device_id, None);
        assert_eq!(decoded.soloist_expires_in_days, None);

        // Encoding a payload larger than MAX_FRAME_BYTES fails with FrameTooLarge.
        let oversized = vec![0u8; MAX_FRAME_BYTES + 16];
        let err = encode_frame(&oversized).unwrap_err();
        assert!(matches!(err, CodecError::FrameTooLarge { .. }));

        // Corrupt MessagePack bytes fail with CodecError::Decode.
        let bad = decode_payload::<ClientFrame>(&[0xFF, 0x00, 0xAB]).unwrap_err();
        assert!(matches!(bad, CodecError::Decode(_)));
    }

    #[test]
    fn media_type_classification_round_trip_and_schema_compat() {
        assert_eq!(
            MediaType::from_uri_and_entity("spotify:track:t1", None),
            MediaType::Track
        );
        assert_eq!(
            MediaType::from_uri_and_entity("spotify:episode:ep1", None),
            MediaType::Episode
        );
        assert_eq!(
            MediaType::from_uri_and_entity("spotify:local:artist:album:title:120", Some("track")),
            MediaType::Local
        );
        assert_eq!(
            MediaType::from_uri_and_entity("spotify:audiobook:ab1", None),
            MediaType::Audiobook
        );
        assert_eq!(
            MediaType::from_uri_and_entity("spotify:chapter:ch1", None),
            MediaType::Audiobook
        );
        assert_eq!(
            MediaType::from_uri_and_entity("spotify:custom:1", Some("episode")),
            MediaType::Episode
        );
        assert_eq!(
            MediaType::from_uri_and_entity("spotify:custom:2", Some("chapter")),
            MediaType::Audiobook
        );
        assert_eq!(
            MediaType::from_uri_and_entity("spotify:future:1", Some("future_kind")),
            MediaType::Unknown
        );

        for variant in [
            MediaType::Track,
            MediaType::Episode,
            MediaType::Local,
            MediaType::Audiobook,
            MediaType::Unknown,
        ] {
            let _ = match variant {
                MediaType::Track => "Track",
                MediaType::Episode => "Episode",
                MediaType::Local => "Local",
                MediaType::Audiobook => "Audiobook",
                MediaType::Unknown => "Unknown",
            };
            round_trip_frame(&variant);

            let mut item = sample_track();
            item.media_type = variant;
            let decoded = round_trip_frame(&item);
            assert_eq!(decoded.media_type, variant);
        }

        // Legacy TrackSummary wire payloads omitting `media_type` default to `MediaType::Track`.
        #[derive(Serialize)]
        struct LegacyTrackSummary {
            uri: TrackUri,
            name: String,
            artists: Vec<ArtistRef>,
            album: AlbumRef,
            duration_ms: u64,
        }

        let legacy_wire = encode_frame(&LegacyTrackSummary {
            uri: TrackUri::from("spotify:track:legacy_1"),
            name: "Legacy Track".to_owned(),
            artists: Vec::new(),
            album: AlbumRef {
                id: None,
                name: "Legacy Album".to_owned(),
            },
            duration_ms: 120_000,
        })
        .unwrap();
        let decoded_legacy: TrackSummary =
            decode_payload(&legacy_wire[FRAME_HEADER_BYTES..]).unwrap();
        assert_eq!(decoded_legacy.media_type, MediaType::Track);

        // Future enum variants decode cleanly as `MediaType::Unknown` via `#[serde(other)]`.
        #[derive(Serialize)]
        enum FutureMediaType {
            LiveEvent,
        }

        let future_wire = encode_frame(&FutureMediaType::LiveEvent).unwrap();
        let decoded_future: MediaType = decode_payload(&future_wire[FRAME_HEADER_BYTES..]).unwrap();
        assert_eq!(decoded_future, MediaType::Unknown);
    }
}
