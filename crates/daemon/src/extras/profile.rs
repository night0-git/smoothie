//! Authenticated Spotify user profile (`GET /me`) service.
//!
//! Fetches the signed-in account profile through `daemon::net`, caches it in memory for instant
//! reads, and notifies `DaemonCore` via `ExtrasMsg::UserProfileFetched` so `Store` persists it to
//! SQLite `kv_state` and broadcasts `Event::UserProfileUpdated`.

use std::sync::{Arc, RwLock};

use smoothie_protocol::{Command, IpcError, ResponseData, UserProfile};
use tokio::sync::mpsc;

use crate::extras::{ExtrasContext, ExtrasMsg, ExtrasReply, ExtrasService};
use crate::net::{NetClient, NetError, PriorityLane};

/// Non-blocking Spotify account profile service owned by `ExtrasHub`.
#[derive(Debug, Default)]
pub struct ProfileService {
    cached: Arc<RwLock<Option<UserProfile>>>,
    bg_task: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl ProfileService {
    /// Creates an idle `ProfileService` with no cold-start network I/O.
    pub fn new() -> Self {
        Self::default()
    }

    /// Hydrates the in-memory profile cache from SQLite during cold start.
    pub fn hydrate_cached(&self, profile: Option<UserProfile>) {
        if let Ok(mut slot) = self.cached.write() {
            *slot = profile;
        }
    }

    /// Returns the currently cached `UserProfile`, if any.
    pub fn cached(&self) -> Option<UserProfile> {
        self.cached.read().ok().and_then(|g| g.clone())
    }

    /// Spawns a non-blocking background `GET /me` refresh on `PriorityLane::Background`.
    pub fn spawn_background_refresh<N: NetClient + Clone + Send + Sync + 'static>(
        &self,
        net: N,
        notify_tx: mpsc::UnboundedSender<ExtrasMsg>,
    ) {
        let cached = Arc::clone(&self.cached);
        let handle = tokio::spawn(async move {
            match net.get_current_user_profile(PriorityLane::Background).await {
                Ok(profile) => {
                    if let Ok(mut slot) = cached.write() {
                        *slot = Some(profile.clone());
                    }
                    let _ = notify_tx.send(ExtrasMsg::UserProfileFetched(profile));
                }
                Err(err) => {
                    tracing::debug!(
                        target: "daemon::extras",
                        error = %err,
                        "background GET /me failed"
                    );
                }
            }
        });
        if let Ok(mut prev) = self.bg_task.lock()
            && let Some(old) = prev.replace(handle)
        {
            old.abort();
        }
    }

    /// Serves `Command::GetUserProfile` from cache when available, or spawns an async
    /// `PriorityLane::Interactive` `GET /me` fetch off the `DaemonCore` actor loop.
    pub fn dispatch_get<N: NetClient + Clone + Send + Sync + 'static>(
        &self,
        net: N,
        notify_tx: mpsc::UnboundedSender<ExtrasMsg>,
        force_refresh: bool,
        seq: u64,
        reply: ExtrasReply,
    ) {
        if !force_refresh && let Some(profile) = self.cached() {
            let _ = reply.send((seq, Ok(ResponseData::UserProfile(Some(profile)))));
            return;
        }

        let cached = Arc::clone(&self.cached);
        tokio::spawn(async move {
            let result = match net
                .get_current_user_profile(PriorityLane::Interactive)
                .await
            {
                Ok(profile) => {
                    if let Ok(mut slot) = cached.write() {
                        *slot = Some(profile.clone());
                    }
                    let _ = notify_tx.send(ExtrasMsg::UserProfileFetched(profile.clone()));
                    Ok(ResponseData::UserProfile(Some(profile)))
                }
                Err(err) => Err(map_net_err(err)),
            };
            let _ = reply.send((seq, result));
        });
    }

    /// Aborts any in-flight background profile refresh during daemon shutdown.
    pub fn shutdown(&self) {
        if let Ok(mut slot) = self.bg_task.lock()
            && let Some(handle) = slot.take()
        {
            handle.abort();
        }
    }
}

impl<N: NetClient + Clone + Send + Sync + 'static> ExtrasService<N> for ProfileService {
    fn try_dispatch(
        &self,
        ctx: &ExtrasContext<N>,
        cmd: Command,
        seq: u64,
        reply: ExtrasReply,
    ) -> Option<(Command, ExtrasReply)> {
        match cmd {
            Command::GetUserProfile { force_refresh } => {
                self.dispatch_get(
                    ctx.net.clone(),
                    ctx.notify_tx.clone(),
                    force_refresh,
                    seq,
                    reply,
                );
                None
            }
            other => Some((other, reply)),
        }
    }

    fn on_authenticated(&self, ctx: &ExtrasContext<N>) {
        self.spawn_background_refresh(ctx.net.clone(), ctx.notify_tx.clone());
    }

    fn shutdown(&self) {
        ProfileService::shutdown(self);
    }
}

fn map_net_err(err: NetError) -> IpcError {
    match err {
        NetError::NotAuthenticated => IpcError::NotAuthenticated,
        NetError::RateLimited { retry_after_secs } => IpcError::RateLimited { retry_after_secs },
        other => IpcError::BackendUnavailable {
            detail: other.to_string(),
        },
    }
}
