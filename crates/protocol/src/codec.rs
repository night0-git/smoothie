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
        IpcError, LibrarySyncPhase, LibrarySyncState, NoticeCode, NoticeLevel, PROTOCOL_VERSION,
        PlaybackState, PlaybackStatus, PositionAnchor, QueueSummary, RepeatMode, ResponseData,
        ServerFrame, SortField, SyncState, TrackSummary, TrackUri,
    };

    fn sample_track() -> TrackSummary {
        TrackSummary {
            uri: TrackUri::from("spotify:track:test_track_1"),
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
                active_device_id: Some(DeviceId::from("soloist-dev-1")),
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
                soloist_device_id: Some(DeviceId::from("soloist-dev-1")),
                soloist_expires_in_days: Some(30),
                oauth_authenticated: true,
                http_requests_total: 10,
                http_bytes_rx: 4_096,
                http_429_count: 0,
                background_in_flight: 0,
            },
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
                    offset: Some(3),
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
}
