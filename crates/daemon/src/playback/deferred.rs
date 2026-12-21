//! Late-binding `PlaybackBackend` wrapper for decoupled cold-start boot.
//!
//! Allows the daemon to bind local IPC and serve SQLite library/queue commands immediately
//! while the real audio backend (`SoloistBackend`) starts asynchronously in parallel.

use std::sync::{Arc, RwLock};

use protocol::{DeviceId, RepeatMode};
use tokio::sync::{Mutex, broadcast};

use crate::playback::{BackendEvent, BackendQueueSnapshot, PlaybackBackend, PlaybackError};

const DEFERRED_EVENT_CAPACITY: usize = 256;

struct DeferredInner<B> {
    backend: RwLock<Option<B>>,
    event_tx: broadcast::Sender<BackendEvent>,
    forwarder: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

/// `PlaybackBackend` handle that begins detached and binds a live backend once ready.
pub struct DeferredBackend<B> {
    inner: Arc<DeferredInner<B>>,
}

impl<B> Clone for DeferredBackend<B> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<B> Default for DeferredBackend<B>
where
    B: PlaybackBackend + Clone + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<B> DeferredBackend<B>
where
    B: PlaybackBackend + Clone + 'static,
{
    /// Creates an initially detached backend handle ready to accept event subscriptions.
    pub fn new() -> Self {
        let (event_tx, _) = broadcast::channel(DEFERRED_EVENT_CAPACITY);
        Self {
            inner: Arc::new(DeferredInner {
                backend: RwLock::new(None),
                event_tx,
                forwarder: Mutex::new(None),
            }),
        }
    }

    /// Attaches a running `PlaybackBackend`, starts forwarding its events, and requests a fresh
    /// playback snapshot so `SyncEngine` catches up immediately.
    pub async fn attach(&self, backend: B) {
        let mut rx = backend.subscribe();
        let device_id = backend.device_id();
        let expires_in_days = backend.expires_in_days();

        {
            let mut slot = self.inner.backend.write().unwrap();
            *slot = Some(backend.clone());
        }

        let tx = self.inner.event_tx.clone();
        let forwarder = tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(ev) => {
                        let _ = tx.send(ev);
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });

        {
            let mut prev = self.inner.forwarder.lock().await;
            if let Some(old) = prev.replace(forwarder) {
                old.abort();
            }
        }

        if device_id.is_some() || expires_in_days.is_some() {
            let _ = self.inner.event_tx.send(BackendEvent::Ready {
                device_id,
                expires_in_days,
            });
        }
        let _ = backend.request_state().await;
    }

    /// Broadcasts a startup failure onto the event stream when background backend boot fails.
    pub fn emit_startup_failure(&self, err: &PlaybackError) {
        let ev = match err {
            PlaybackError::Expired => BackendEvent::Expired,
            other => BackendEvent::Disconnected {
                reason: other.to_string(),
            },
        };
        let _ = self.inner.event_tx.send(ev);
    }

    fn current(&self) -> Option<B> {
        self.inner.backend.read().unwrap().clone()
    }
}

impl<B> PlaybackBackend for DeferredBackend<B>
where
    B: PlaybackBackend + Clone + 'static,
{
    fn device_id(&self) -> Option<DeviceId> {
        self.current().and_then(|b| b.device_id())
    }

    fn expires_in_days(&self) -> Option<i32> {
        self.current().and_then(|b| b.expires_in_days())
    }

    fn is_connected(&self) -> bool {
        self.current().is_some_and(|b| b.is_connected())
    }

    fn is_registered(&self) -> bool {
        self.current().is_some_and(|b| b.is_registered())
    }

    fn apply_settings(&self, settings: &protocol::PlaybackSettings) {
        if let Some(b) = self.current() {
            b.apply_settings(settings);
        }
    }

    fn subscribe(&self) -> broadcast::Receiver<BackendEvent> {
        self.inner.event_tx.subscribe()
    }

    async fn activate(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.activate().await
    }

    async fn deactivate(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.deactivate().await
    }

    async fn resume(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.resume().await
    }

    async fn pause(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.pause().await
    }

    async fn skip_next(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.skip_next().await
    }

    async fn skip_prev(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.skip_prev().await
    }

    async fn seek(&self, position_ms: u64) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.seek(position_ms).await
    }

    async fn set_volume(&self, pct: u8) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.set_volume(pct).await
    }

    async fn set_shuffle(&self, enabled: bool) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.set_shuffle(enabled).await
    }

    async fn set_repeat(&self, mode: RepeatMode) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.set_repeat(mode).await
    }

    async fn request_state(&self) -> Result<(), PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.request_state().await
    }

    async fn fetch_queue(&self, limit: usize) -> Result<BackendQueueSnapshot, PlaybackError> {
        let b = self.current().ok_or(PlaybackError::Disconnected)?;
        b.fetch_queue(limit).await
    }

    async fn shutdown(&self) {
        let backend = { self.inner.backend.write().unwrap().take() };
        if let Some(handle) = self.inner.forwarder.lock().await.take() {
            handle.abort();
        }
        if let Some(b) = backend {
            b.shutdown().await;
        }
    }
}
