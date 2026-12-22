use protocol::{Event, PlaybackStatus, SyncState, TrackUri};
use tokio::sync::broadcast::error::{RecvError, TryRecvError};
use tokio::time::{Instant, timeout_at};

use super::DaemonCore;
use crate::builder::{DIRECT_URI_PLAY_LIMIT, track_matches_uri_or_relink};
use crate::ipc::NetRuntime;
use crate::playback::{BackendEvent, BackendQueueSource, PlaybackBackend, PlaybackError};
use crate::sync::SyncError;

enum Confirmation<'a> {
    Skip,
    RestoredTrack(&'a TrackUri),
    Cleanup,
    FinalState {
        volume: Option<u8>,
        restored: Option<(&'a TrackUri, PlaybackStatus)>,
    },
}

impl<B: PlaybackBackend + 'static, N: NetRuntime> DaemonCore<B, N> {
    pub(super) async fn clear_external_queue(&mut self) -> Result<(), SyncError> {
        if self.sync.sync_state() != SyncState::LocalActive {
            return Err(SyncError::NotLocalActive);
        }
        let queue = self.sync.backend().fetch_queue(0).await?;
        // Apply events that predate the mute, including the queue read itself.
        // They belong to normal playback and cannot confirm a subsequent skip.
        for _ in 0..self.backend_rx.len() {
            match self.backend_rx.try_recv() {
                Ok(event) => self.on_backend_event(event).await,
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Closed) => return Err(PlaybackError::Disconnected.into()),
                Err(TryRecvError::Lagged(_)) => {
                    self.request_backend_state().await;
                    return Err(PlaybackError::WebSocket(
                        "missed backend events before drain".into(),
                    )
                    .into());
                }
            }
        }
        if self.sync.sync_state() != SyncState::LocalActive {
            return Err(SyncError::NotLocalActive);
        }
        let count = queue
            .upcoming
            .iter()
            .filter(|e| e.source == BackendQueueSource::ExternalQueue)
            .count();
        if count == 0 {
            self.sync.queue_mut().clear_external();
            self.emit_event(Event::QueueChanged(self.sync.queue().summary()));
            return Ok(());
        }

        let device = self
            .sync
            .backend()
            .device_id()
            .ok_or(SyncError::LocalDeviceUnavailable)?;
        let saved = self.sync.playback_state();
        let volume = saved.volume_pct;
        let was_playing = saved.status == PlaybackStatus::Playing;
        let position = self.sync.projected_position_ms();
        let mut uris = self
            .sync
            .queue()
            .materialized_uris(DIRECT_URI_PLAY_LIMIT, false);
        if uris.is_empty()
            && let Some(item) = &saved.item
        {
            uris.push(item.uri.clone());
        }

        let mut all_skips_confirmed = false;
        let drain = async {
            self.sync.backend().set_volume(0).await?;
            for _ in 0..count {
                self.sync.backend().skip_next().await?;
                self.wait_for_drain_confirmation(Confirmation::Skip).await?;
            }
            all_skips_confirmed = true;
            if let Some(target) = uris.first() {
                self.net
                    .play_uris(Some(&device), &uris, 0, position)
                    .await?;
                self.wait_for_drain_confirmation(Confirmation::RestoredTrack(target))
                    .await?;
            }
            Ok::<_, SyncError>(())
        }
        .await;

        // A skip can resume paused playback even when restoring the track fails.
        let pause = if !was_playing && self.sync.sync_state() == SyncState::LocalActive {
            self.sync.backend().pause().await
        } else {
            Ok(())
        };
        let unmute = self.sync.backend().set_volume(volume).await;
        // Read back the state after cleanup. Consume intervening drain events on
        // the same receiver the actor uses for ordinary playback boundaries.
        let restored = if drain.is_ok() && pause.is_ok() {
            uris.first().map(|target| {
                (
                    target,
                    if was_playing {
                        PlaybackStatus::Playing
                    } else {
                        PlaybackStatus::Paused
                    },
                )
            })
        } else {
            None
        };
        let reconcile = self
            .reconcile_after_drain(unmute.is_ok().then_some(volume), restored)
            .await;
        let result = drain
            .and(pause.map_err(Into::into))
            .and(unmute.map_err(Into::into))
            .and(reconcile);
        if all_skips_confirmed {
            // The external entries were consumed even if restoring playback failed.
            self.sync.queue_mut().clear_external();
            if result.is_ok() {
                self.sync.queue_mut().mark_clean();
            }
            self.emit_event(Event::QueueChanged(self.sync.queue().summary()));
        }
        result
    }

    async fn reconcile_after_drain(
        &mut self,
        volume: Option<u8>,
        restored: Option<(&TrackUri, PlaybackStatus)>,
    ) -> Result<(), SyncError> {
        // A state push already queued before get_state cannot confirm cleanup.
        let mut buffered = Ok(());
        for _ in 0..self.backend_rx.len() {
            match self.backend_rx.try_recv() {
                Ok(event) => {
                    if let Err(err) = self.route_drain_event(&Confirmation::Cleanup, event).await {
                        buffered = Err(err);
                    }
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Closed) => return Err(PlaybackError::Disconnected.into()),
                Err(TryRecvError::Lagged(_)) => continue,
            }
        }
        if self.sync.sync_state() != SyncState::LocalActive {
            return Err(SyncError::NotLocalActive);
        }
        self.sync.backend().request_state().await?;
        self.wait_for_drain_confirmation(Confirmation::FinalState { volume, restored })
            .await?;
        buffered
    }

    async fn wait_for_drain_confirmation(
        &mut self,
        expected: Confirmation<'_>,
    ) -> Result<(), SyncError> {
        let deadline = Instant::now() + self.cfg.sync.confirm_timeout;
        loop {
            let received = timeout_at(deadline, self.backend_rx.recv())
                .await
                .map_err(|_| {
                    PlaybackError::Timeout("waiting for external queue drain confirmation".into())
                })?;
            let event = match received {
                Ok(event) => event,
                Err(RecvError::Closed) => return Err(PlaybackError::Disconnected.into()),
                Err(RecvError::Lagged(_)) => {
                    return Err(PlaybackError::WebSocket(
                        "missed backend events during drain".into(),
                    )
                    .into());
                }
            };
            if self.route_drain_event(&expected, event).await? {
                return Ok(());
            }
        }
    }

    async fn route_drain_event(
        &mut self,
        expected: &Confirmation<'_>,
        event: BackendEvent,
    ) -> Result<bool, SyncError> {
        match (expected, &event) {
            (_, BackendEvent::Expired) => {
                self.on_backend_event(event).await;
                return Err(PlaybackError::Expired.into());
            }
            (_, BackendEvent::Disconnected { .. }) => {
                self.on_backend_event(event).await;
                return Err(PlaybackError::Disconnected.into());
            }
            (_, BackendEvent::DeviceChanged { is_active: false }) => {
                self.on_backend_event(event).await;
                return Err(SyncError::NotLocalActive);
            }
            (_, BackendEvent::PlaybackState(s)) if !s.is_active => {
                self.on_backend_event(event).await;
                return Err(SyncError::NotLocalActive);
            }
            (Confirmation::Skip, BackendEvent::TrackChanged(_)) => return Ok(true),
            (Confirmation::RestoredTrack(uri), BackendEvent::TrackChanged(Some(t)))
                if track_matches_uri_or_relink(t, uri) =>
            {
                return Ok(true);
            }
            (Confirmation::RestoredTrack(uri), BackendEvent::PlaybackState(s))
                if s.item
                    .as_ref()
                    .is_some_and(|t| track_matches_uri_or_relink(t, uri)) =>
            {
                return Ok(true);
            }
            (Confirmation::FinalState { volume, restored }, BackendEvent::PlaybackState(state))
                if volume.is_none_or(|pct| state.volume_pct == pct)
                    && restored.is_none_or(|(uri, status)| {
                        state
                            .item
                            .as_ref()
                            .is_some_and(|track| track_matches_uri_or_relink(track, uri))
                            && state.status == status
                    }) =>
            {
                self.on_backend_event(event).await;
                return Ok(true);
            }
            (_, BackendEvent::CommandFailed { command, message })
                if matches!(
                    command.as_str(),
                    "skip_next" | "set_volume" | "pause" | "get_state"
                ) =>
            {
                return Err(PlaybackError::WebSocket(format!("{command}: {message}")).into());
            }
            (
                _,
                BackendEvent::Ready { .. }
                | BackendEvent::AuthState { .. }
                | BackendEvent::DeviceChanged { .. }
                | BackendEvent::OptionsChanged { .. }
                | BackendEvent::CommandFailed { .. },
            ) => self.on_backend_event(event).await,
            _ => {}
        }
        Ok(false)
    }
}
