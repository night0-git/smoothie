//! Background `snapshot_id` delta library synchronization worker.
//!
//! Fetches playlist metadata, only downloads track lists whose `snapshot_id` changed
//! (or all playlists when `force_full` is true), enforces the background concurrency cap,
//! and streams completed batches back to the single-owner daemon actor for SQLite commits.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use smoothie_protocol::PlaylistId;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;

use crate::net::{BACKGROUND_MAX_CONCURRENCY, NetClient, PriorityLane, RemotePlaylistMeta};
use crate::store::{PlaylistWriteMeta, StoredPlaylistTrack};
use crate::sync::now_epoch_ms;

/// Maximum age of a cached Liked Songs sync before a non-forced delta sync refetches
/// `GET /me/tracks` (5 minutes).
pub(crate) const LIKED_TRACKS_DELTA_TTL_MS: i64 = 5 * 60 * 1000;

/// Incremental progress messages sent from the background library sync task to `DaemonCore`.
pub(crate) enum LibrarySyncMsg {
    Discovered {
        total_playlists: u32,
        unchanged: Vec<RemotePlaylistMeta>,
        live_ids: Vec<PlaylistId>,
    },
    PlaylistFetched {
        meta: PlaylistWriteMeta,
        items: Vec<StoredPlaylistTrack>,
    },
    PlaylistFailed {
        playlist_id: PlaylistId,
        error: String,
    },
    LikedTracksFetched {
        items: Vec<StoredPlaylistTrack>,
    },
    Finished {
        completed_ms: i64,
    },
    Failed {
        error: String,
    },
}

/// Spawns one background delta library synchronization pass on `PriorityLane::Background`.
pub(crate) fn spawn_library_sync<N>(
    net: N,
    existing_snapshots: HashMap<PlaylistId, String>,
    force_full: bool,
    skip_liked_tracks: bool,
    tx: mpsc::UnboundedSender<LibrarySyncMsg>,
) -> tokio::task::JoinHandle<()>
where
    N: NetClient + Clone + Send + Sync + 'static,
{
    tokio::spawn(async move {
        let started = Instant::now();
        tracing::info!(
            target: "daemon::library",
            force_full,
            skip_liked_tracks,
            cached_playlists = existing_snapshots.len(),
            "starting background library sync"
        );
        let remote = match net.list_user_playlists(PriorityLane::Background).await {
            Ok(list) => list,
            Err(err) => {
                tracing::warn!(
                    target: "daemon::library",
                    error = %err,
                    "failed to list user playlists during library sync"
                );
                let _ = tx.send(LibrarySyncMsg::Failed {
                    error: err.to_string(),
                });
                return;
            }
        };

        let total_playlists = remote.len() as u32;
        let live_ids: Vec<PlaylistId> = remote.iter().map(|p| p.meta.id.clone()).collect();

        let mut unchanged = Vec::new();
        let mut to_fetch = Vec::new();
        for pl in remote {
            let is_same = !force_full
                && existing_snapshots.get(&pl.meta.id).map(String::as_str)
                    == Some(pl.meta.snapshot_id.as_str());
            if is_same {
                unchanged.push(pl);
            } else {
                to_fetch.push(pl);
            }
        }
        tracing::info!(
            target: "daemon::library",
            total_playlists,
            unchanged = unchanged.len(),
            to_fetch = to_fetch.len(),
            "library sync delta computed"
        );

        if tx
            .send(LibrarySyncMsg::Discovered {
                total_playlists,
                unchanged,
                live_ids,
            })
            .is_err()
        {
            return;
        }

        let sem = Arc::new(Semaphore::new(BACKGROUND_MAX_CONCURRENCY));
        let mut tasks = JoinSet::new();

        for pl in to_fetch {
            let net_c = net.clone();
            let sem_c = Arc::clone(&sem);
            let tx_c = tx.clone();
            tasks.spawn(async move {
                let Ok(_permit) = sem_c.acquire_owned().await else {
                    return;
                };
                match net_c
                    .fetch_playlist_items(&pl.meta.id, PriorityLane::Background)
                    .await
                {
                    Ok(items) => {
                        let _ = tx_c.send(LibrarySyncMsg::PlaylistFetched {
                            meta: pl.meta,
                            items,
                        });
                    }
                    Err(err) => {
                        tracing::warn!(
                            target: "daemon::library",
                            playlist_id = %pl.meta.id,
                            error = %err,
                            "failed to fetch playlist items"
                        );
                        let _ = tx_c.send(LibrarySyncMsg::PlaylistFailed {
                            playlist_id: pl.meta.id,
                            error: err.to_string(),
                        });
                    }
                }
            });
        }

        while tasks.join_next().await.is_some() {}

        if skip_liked_tracks {
            tracing::debug!(
                target: "daemon::library",
                "skipping liked tracks fetch within delta ttl"
            );
        } else {
            match net.fetch_liked_tracks(PriorityLane::Background).await {
                Ok(items) => {
                    tracing::debug!(
                        target: "daemon::library",
                        liked_tracks = items.len(),
                        "fetched liked tracks"
                    );
                    let _ = tx.send(LibrarySyncMsg::LikedTracksFetched { items });
                }
                Err(err) => {
                    tracing::warn!(
                        target: "daemon::library",
                        error = %err,
                        "failed to sync liked tracks"
                    );
                    let _ = tx.send(LibrarySyncMsg::Failed {
                        error: format!("failed to sync liked tracks: {err}"),
                    });
                    return;
                }
            }
        }

        tracing::info!(
            target: "daemon::library",
            elapsed_ms = started.elapsed().as_millis() as u64,
            "background library sync finished"
        );
        let _ = tx.send(LibrarySyncMsg::Finished {
            completed_ms: now_epoch_ms(),
        });
    })
}
