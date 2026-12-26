//! 3-lane traffic scheduler (`Interactive > Reconcile > Background`), strict `Retry-After`
//! gatekeeper, single-flight GET coalescing, and atomic HTTP telemetry counters.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, Semaphore, broadcast};

use crate::net::NetError;

/// Maximum concurrent in-flight requests allowed in the `Background` traffic lane.
pub const BACKGROUND_MAX_CONCURRENCY: usize = 4;

/// Upper bound applied when clamping server-provided `Retry-After` headers.
const MAX_RETRY_AFTER_SECS: u64 = 120;

/// Traffic priority lane controlling preemption and rate-limit behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PriorityLane {
    /// Immediate user-initiated transport, transfer, or search actions.
    Interactive,
    /// Post-transfer state and queue reconciliation behind interactive commands.
    Reconcile,
    /// Bulk delta library sync and cover-art fetches that yield to urgent traffic.
    Background,
}

/// Snapshot of accumulated HTTP egress telemetry exposed via `HealthTelemetry`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NetTelemetrySnapshot {
    pub http_requests_total: u64,
    pub http_bytes_rx: u64,
    pub http_429_count: u64,
    pub background_in_flight: usize,
}

/// Atomic counters updated on every outbound HTTP response.
#[derive(Debug, Default)]
pub struct NetTelemetry {
    http_requests_total: AtomicU64,
    http_bytes_rx: AtomicU64,
    http_429_count: AtomicU64,
    background_in_flight: AtomicUsize,
}

impl NetTelemetry {
    /// Records one completed HTTP response.
    pub fn record_response(&self, status: u16, bytes_rx: usize) {
        self.http_requests_total.fetch_add(1, Ordering::Relaxed);
        self.http_bytes_rx
            .fetch_add(bytes_rx as u64, Ordering::Relaxed);
        if status == 429 {
            self.http_429_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Returns a point-in-time snapshot of all counters.
    pub fn snapshot(&self) -> NetTelemetrySnapshot {
        NetTelemetrySnapshot {
            http_requests_total: self.http_requests_total.load(Ordering::Relaxed),
            http_bytes_rx: self.http_bytes_rx.load(Ordering::Relaxed),
            http_429_count: self.http_429_count.load(Ordering::Relaxed),
            background_in_flight: self.background_in_flight.load(Ordering::Relaxed),
        }
    }
}

/// RAII permit representing one active request slot in the scheduler.
pub(crate) struct LanePermit {
    lane: PriorityLane,
    scheduler: Arc<SchedulerInner>,
    _bg_permit: Option<OwnedSemaphorePermit>,
}

impl Drop for LanePermit {
    fn drop(&mut self) {
        match self.lane {
            PriorityLane::Interactive | PriorityLane::Reconcile => {
                if self.scheduler.urgent_active.fetch_sub(1, Ordering::SeqCst) == 1 {
                    self.scheduler.urgent_idle.notify_waiters();
                }
            }
            PriorityLane::Background => {
                self.scheduler
                    .telemetry
                    .background_in_flight
                    .fetch_sub(1, Ordering::Relaxed);
            }
        }
    }
}

struct SchedulerInner {
    bg_semaphore: Arc<Semaphore>,
    urgent_active: AtomicUsize,
    urgent_idle: Notify,
    rate_limit_until: Mutex<Option<Instant>>,
    telemetry: NetTelemetry,
}

/// Coordinates lane concurrency, urgent preemption, and `Retry-After` backoff.
#[derive(Clone)]
pub struct Scheduler {
    inner: Arc<SchedulerInner>,
}

impl Default for Scheduler {
    fn default() -> Self {
        Self::new(BACKGROUND_MAX_CONCURRENCY)
    }
}

impl Scheduler {
    /// Creates a scheduler capping the `Background` lane at `background_concurrency`.
    pub fn new(background_concurrency: usize) -> Self {
        let cap = background_concurrency.max(1);
        Self {
            inner: Arc::new(SchedulerInner {
                bg_semaphore: Arc::new(Semaphore::new(cap)),
                urgent_active: AtomicUsize::new(0),
                urgent_idle: Notify::new(),
                rate_limit_until: Mutex::new(None),
                telemetry: NetTelemetry::default(),
            }),
        }
    }

    /// Acquires a dispatch permit for `lane`.
    ///
    /// - `Interactive` and `Reconcile` fail fast when a global `Retry-After` gate is active
    ///   so UI interactions stay responsive instead of silently stalling.
    /// - `Background` waits for any active `Retry-After` window, caps concurrency at the
    ///   configured ceiling, and yields while urgent requests are in flight.
    pub(crate) async fn acquire(&self, lane: PriorityLane) -> Result<LanePermit, NetError> {
        match lane {
            PriorityLane::Interactive | PriorityLane::Reconcile => {
                if let Some(remaining) = self.remaining_rate_limit().await {
                    let retry_after_secs = remaining.as_secs().max(1);
                    tracing::debug!(
                        target: "daemon::http",
                        lane = ?lane,
                        retry_after_secs,
                        "fast-failing urgent request under active Retry-After gate"
                    );
                    return Err(NetError::RateLimited { retry_after_secs });
                }
                self.inner.urgent_active.fetch_add(1, Ordering::SeqCst);
                Ok(LanePermit {
                    lane,
                    scheduler: Arc::clone(&self.inner),
                    _bg_permit: None,
                })
            }
            PriorityLane::Background => {
                loop {
                    if let Some(remaining) = self.remaining_rate_limit().await {
                        tokio::time::sleep(remaining).await;
                        continue;
                    }

                    // Yield until no interactive or reconcile requests are active.
                    while self.inner.urgent_active.load(Ordering::SeqCst) > 0 {
                        let notified = self.inner.urgent_idle.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        if self.inner.urgent_active.load(Ordering::SeqCst) == 0 {
                            break;
                        }
                        notified.await;
                    }

                    let permit = self
                        .inner
                        .bg_semaphore
                        .clone()
                        .acquire_owned()
                        .await
                        .map_err(|_| NetError::Closed)?;

                    // Re-check rate-limit and urgent state after waking from the semaphore.
                    if self.remaining_rate_limit().await.is_some()
                        || self.inner.urgent_active.load(Ordering::SeqCst) > 0
                    {
                        drop(permit);
                        continue;
                    }

                    self.inner
                        .telemetry
                        .background_in_flight
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(LanePermit {
                        lane,
                        scheduler: Arc::clone(&self.inner),
                        _bg_permit: Some(permit),
                    });
                }
            }
        }
    }

    /// Activates the `Retry-After` gate for at least `retry_after_secs` seconds.
    pub(crate) async fn note_rate_limited(&self, retry_after_secs: u64) -> u64 {
        let clamped = retry_after_secs.clamp(1, MAX_RETRY_AFTER_SECS);
        let until = Instant::now() + Duration::from_secs(clamped);
        let mut guard = self.inner.rate_limit_until.lock().await;
        match *guard {
            Some(existing) if existing >= until => {}
            _ => *guard = Some(until),
        }
        clamped
    }

    /// Returns the remaining duration of any active `Retry-After` gate.
    pub(crate) async fn remaining_rate_limit(&self) -> Option<Duration> {
        let mut guard = self.inner.rate_limit_until.lock().await;
        if let Some(until) = *guard {
            let now = Instant::now();
            if until > now {
                return Some(until.duration_since(now));
            }
            *guard = None;
        }
        None
    }

    /// Records response metrics in the shared telemetry counters.
    pub(crate) fn record_response(&self, status: u16, bytes_rx: usize) {
        self.inner.telemetry.record_response(status, bytes_rx);
    }

    /// Returns a point-in-time snapshot of HTTP egress telemetry.
    pub fn telemetry_snapshot(&self) -> NetTelemetrySnapshot {
        self.inner.telemetry.snapshot()
    }
}

/// Cloneable structured error fanned out to joiners of a coalesced `NetClient` request.
#[derive(Debug, Clone)]
pub(crate) enum CoalescedNetError {
    NotAuthenticated,
    AuthFailed(String),
    RateLimited { retry_after_secs: u64 },
    Api { status: u16, message: String },
    InvalidConfig(String),
    Closed,
    Other(String),
}

impl From<&NetError> for CoalescedNetError {
    fn from(err: &NetError) -> Self {
        match err {
            NetError::NotAuthenticated => Self::NotAuthenticated,
            NetError::AuthFailed(msg) => Self::AuthFailed(msg.clone()),
            NetError::RateLimited { retry_after_secs } => Self::RateLimited {
                retry_after_secs: *retry_after_secs,
            },
            NetError::Api { status, message } => Self::Api {
                status: *status,
                message: message.clone(),
            },
            NetError::InvalidConfig(msg) => Self::InvalidConfig(msg.clone()),
            NetError::Closed => Self::Closed,
            NetError::CoalescedFailure(msg) => Self::Other(msg.clone()),
            NetError::PartialWritePlan { .. }
            | NetError::Http(_)
            | NetError::Json(_)
            | NetError::Io(_) => Self::Other(err.to_string()),
        }
    }
}

impl From<CoalescedNetError> for NetError {
    fn from(err: CoalescedNetError) -> Self {
        match err {
            CoalescedNetError::NotAuthenticated => Self::NotAuthenticated,
            CoalescedNetError::AuthFailed(msg) => Self::AuthFailed(msg),
            CoalescedNetError::RateLimited { retry_after_secs } => {
                Self::RateLimited { retry_after_secs }
            }
            CoalescedNetError::Api { status, message } => Self::Api { status, message },
            CoalescedNetError::InvalidConfig(msg) => Self::InvalidConfig(msg),
            CoalescedNetError::Closed => Self::Closed,
            CoalescedNetError::Other(msg) => Self::CoalescedFailure(msg),
        }
    }
}

type InflightMap<T, E> = Arc<Mutex<HashMap<String, broadcast::Sender<Result<T, E>>>>>;

/// Deduplicates identical concurrent in-flight requests by key.
pub(crate) struct InflightCoalescer<T = String, E = CoalescedNetError> {
    inflight: InflightMap<T, E>,
}

impl<T, E> Clone for InflightCoalescer<T, E> {
    fn clone(&self) -> Self {
        Self {
            inflight: Arc::clone(&self.inflight),
        }
    }
}

impl<T, E> Default for InflightCoalescer<T, E> {
    fn default() -> Self {
        Self {
            inflight: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

struct CoalesceCleanup<T: Send + 'static, E: Send + 'static> {
    key: String,
    inflight: InflightMap<T, E>,
}

impl<T: Send + 'static, E: Send + 'static> Drop for CoalesceCleanup<T, E> {
    fn drop(&mut self) {
        let key = std::mem::take(&mut self.key);
        let inflight = Arc::clone(&self.inflight);
        if let Ok(mut map) = inflight.try_lock() {
            map.remove(&key);
        } else {
            tokio::spawn(async move {
                inflight.lock().await.remove(&key);
            });
        }
    }
}

#[cfg(any(
    feature = "extras-art",
    feature = "extras-lyrics",
    feature = "extras-browse"
))]
impl<T: Clone + Send + 'static, E: Clone + Send + 'static> InflightCoalescer<T, E> {
    /// Joins an already in-flight request for `key`, or runs `fetch` once and fans out the result.
    pub(crate) async fn run_or_join_result<F, Fut>(
        &self,
        key: String,
        fetch: F,
        closed_err: impl FnOnce() -> E,
    ) -> Result<T, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let (tx, existing_rx) = {
            let mut map = self.inflight.lock().await;
            if let Some(tx) = map.get(&key) {
                (None, Some(tx.subscribe()))
            } else {
                let (tx, _rx) = broadcast::channel(1);
                map.insert(key.clone(), tx.clone());
                (Some(tx), None)
            }
        };

        if let Some(mut rx) = existing_rx {
            tracing::debug!(
                target: "daemon::http",
                path = %crate::log::format_http_target(&key),
                "joined in-flight coalesced GET"
            );
            return match rx.recv().await {
                Ok(res) => res,
                Err(_) => Err(closed_err()),
            };
        }

        let tx = tx.expect("leader branch always creates sender");
        let _cleanup = CoalesceCleanup {
            key: key.clone(),
            inflight: Arc::clone(&self.inflight),
        };

        let result = fetch().await;
        {
            let mut map = self.inflight.lock().await;
            map.remove(&key);
        }
        let _ = tx.send(result.clone());
        result
    }
}

impl InflightCoalescer<String, CoalescedNetError> {
    /// Joins an already in-flight `GET` for `key`, or runs `fetch` once and fans out the body.
    pub(crate) async fn run_or_join<F, Fut>(
        &self,
        key: String,
        log_url: &str,
        fetch: F,
    ) -> Result<String, NetError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<String, NetError>>,
    {
        let (tx, existing_rx) = {
            let mut map = self.inflight.lock().await;
            if let Some(tx) = map.get(&key) {
                (None, Some(tx.subscribe()))
            } else {
                let (tx, _rx) = broadcast::channel(1);
                map.insert(key.clone(), tx.clone());
                (Some(tx), None)
            }
        };

        if let Some(mut rx) = existing_rx {
            tracing::debug!(
                target: "daemon::http",
                path = %crate::log::format_http_target(log_url),
                "joined in-flight coalesced GET"
            );
            return match rx.recv().await {
                Ok(Ok(body)) => Ok(body),
                Ok(Err(msg)) => Err(NetError::CoalescedFailure(msg)),
                Err(_) => Err(NetError::Closed),
            };
        }

        let tx = tx.expect("leader branch always creates sender");
        let _cleanup = CoalesceCleanup {
            key: key.clone(),
            inflight: Arc::clone(&self.inflight),
        };

        let result = fetch().await;
        {
            let mut map = self.inflight.lock().await;
            map.remove(&key);
        }
        match &result {
            Ok(body) => {
                let _ = tx.send(Ok(body.clone()));
            }
            Err(err) => {
                let _ = tx.send(Err(CoalescedNetError::from(err)));
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn background_acquire_wakes_promptly_when_urgent_permit_drops() {
        let scheduler = Scheduler::new(2);
        let urgent = scheduler.acquire(PriorityLane::Interactive).await.unwrap();

        let sched_bg = scheduler.clone();
        let bg_task =
            tokio::spawn(async move { sched_bg.acquire(PriorityLane::Background).await.unwrap() });

        tokio::task::yield_now().await;
        assert!(!bg_task.is_finished());

        drop(urgent);
        let _bg_permit = tokio::time::timeout(Duration::from_millis(250), bg_task)
            .await
            .expect("background acquire must wake promptly after urgent permit drop")
            .unwrap();

        // Exercise repeated concurrent urgent drops to catch any lost-wakeup window.
        for _ in 0..100 {
            let urgent_permit = scheduler.acquire(PriorityLane::Interactive).await.unwrap();
            let sched_waiter = scheduler.clone();
            let waiter = tokio::spawn(async move {
                sched_waiter
                    .acquire(PriorityLane::Background)
                    .await
                    .unwrap()
            });
            let dropper = tokio::spawn(async move {
                tokio::task::yield_now().await;
                drop(urgent_permit);
            });
            dropper.await.unwrap();
            let _permit = tokio::time::timeout(Duration::from_millis(250), waiter)
                .await
                .expect("background acquire must not stall on urgent release race")
                .unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn coalesce_cleanup_disarm_preserves_subsequent_leader() {
        let coalescer: InflightCoalescer<String, CoalescedNetError> = InflightCoalescer::default();
        let key = "urgent:https://example.invalid/resource".to_owned();

        // Verify directly that dropping a disarmed cleanup guard does not evict a new leader.
        let mut leader1_cleanup = CoalesceCleanup {
            key: key.clone(),
            inflight: Arc::clone(&coalescer.inflight),
            armed: true,
        };
        leader1_cleanup.disarm();

        let (started2_tx, started2_rx) = tokio::sync::oneshot::channel::<()>();
        let (release2_tx, release2_rx) = tokio::sync::oneshot::channel::<()>();
        let leader2_calls = Arc::new(AtomicUsize::new(0));

        let c2 = coalescer.clone();
        let k2 = key.clone();
        let calls2 = Arc::clone(&leader2_calls);
        let leader2 = tokio::spawn(async move {
            c2.run_or_join(k2, "https://example.invalid/resource", || async move {
                calls2.fetch_add(1, Ordering::SeqCst);
                let _ = started2_tx.send(());
                let _ = release2_rx.await;
                Ok("leader-2".to_owned())
            })
            .await
        });

        started2_rx.await.unwrap();
        // Dropping leader 1's disarmed cleanup must leave leader 2 registered in the inflight map.
        drop(leader1_cleanup);

        let c_join = coalescer.clone();
        let k_join = key.clone();
        let joiner_calls = Arc::clone(&leader2_calls);
        let joiner = tokio::spawn(async move {
            c_join
                .run_or_join(k_join, "https://example.invalid/resource", || async move {
                    joiner_calls.fetch_add(1, Ordering::SeqCst);
                    Ok("unexpected-leader-3".to_owned())
                })
                .await
        });

        // Wait deterministically until the joiner has subscribed to leader 2's channel.
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let subs = coalescer
                    .inflight
                    .lock()
                    .await
                    .get(&key)
                    .map(|tx| tx.receiver_count())
                    .unwrap_or(0);
                if subs >= 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("joiner should subscribe to leader 2");
        let _ = release2_tx.send(());

        assert_eq!(leader2.await.unwrap().unwrap(), "leader-2");
        assert_eq!(joiner.await.unwrap().unwrap(), "leader-2");
        assert_eq!(leader2_calls.load(Ordering::SeqCst), 1);

        // Verify end-to-end handover: leader 2 starts immediately upon leader 1 completion
        // and a subsequent joiner still coalesces onto leader 2.
        for round in 0..20 {
            let round_key = format!("urgent:https://example.invalid/round-{round}");
            let (l1_started_tx, l1_started_rx) = tokio::sync::oneshot::channel::<()>();
            let (l1_release_tx, l1_release_rx) = tokio::sync::oneshot::channel::<()>();
            let (l2_started_tx, l2_started_rx) = tokio::sync::oneshot::channel::<()>();
            let (l2_release_tx, l2_release_rx) = tokio::sync::oneshot::channel::<()>();
            let l2_execs = Arc::new(AtomicUsize::new(0));

            let c1 = coalescer.clone();
            let k1 = round_key.clone();
            let t_l1 = tokio::spawn(async move {
                c1.run_or_join(k1, "https://example.invalid/round", || async move {
                    let _ = l1_started_tx.send(());
                    let _ = l1_release_rx.await;
                    Ok("r1".to_owned())
                })
                .await
            });

            l1_started_rx.await.unwrap();

            // Joiner wakes as soon as leader 1 sends its result and immediately spawns leader 2.
            let c_handover = coalescer.clone();
            let k_handover = round_key.clone();
            let l2_e = Arc::clone(&l2_execs);
            let t_l2 = tokio::spawn(async move {
                let first = c_handover
                    .run_or_join(
                        k_handover.clone(),
                        "https://example.invalid/round",
                        || async move { Ok("unexpected".to_owned()) },
                    )
                    .await
                    .unwrap();
                assert_eq!(first, "r1");
                c_handover
                    .run_or_join(k_handover, "https://example.invalid/round", || async move {
                        l2_e.fetch_add(1, Ordering::SeqCst);
                        let _ = l2_started_tx.send(());
                        let _ = l2_release_rx.await;
                        Ok("r2".to_owned())
                    })
                    .await
            });

            // Wait deterministically until t_l2 has joined leader 1 before releasing leader 1.
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let subs = coalescer
                        .inflight
                        .lock()
                        .await
                        .get(&round_key)
                        .map(|tx| tx.receiver_count())
                        .unwrap_or(0);
                    if subs >= 1 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("handover task should join leader 1");

            let _ = l1_release_tx.send(());
            assert_eq!(t_l1.await.unwrap().unwrap(), "r1");

            l2_started_rx.await.unwrap();
            let c_j2 = coalescer.clone();
            let k_j2 = round_key.clone();
            let l2_e2 = Arc::clone(&l2_execs);
            let t_j2 = tokio::spawn(async move {
                c_j2.run_or_join(k_j2, "https://example.invalid/round", || async move {
                    l2_e2.fetch_add(1, Ordering::SeqCst);
                    Ok("unexpected-r3".to_owned())
                })
                .await
            });

            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let subs = coalescer
                        .inflight
                        .lock()
                        .await
                        .get(&round_key)
                        .map(|tx| tx.receiver_count())
                        .unwrap_or(0);
                    if subs >= 1 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("joiner 2 should subscribe to leader 2");

            let _ = l2_release_tx.send(());
            assert_eq!(t_l2.await.unwrap().unwrap(), "r2");
            assert_eq!(t_j2.await.unwrap().unwrap(), "r2");
            assert_eq!(l2_execs.load(Ordering::SeqCst), 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn background_acquire_wakes_promptly_when_urgent_permit_drops() {
        let scheduler = Scheduler::new(2);
        let urgent = scheduler.acquire(PriorityLane::Interactive).await.unwrap();

        let sched_bg = scheduler.clone();
        let bg_task =
            tokio::spawn(async move { sched_bg.acquire(PriorityLane::Background).await.unwrap() });

        tokio::task::yield_now().await;
        assert!(!bg_task.is_finished());

        drop(urgent);
        let _bg_permit = tokio::time::timeout(Duration::from_millis(250), bg_task)
            .await
            .expect("background acquire must wake promptly after urgent permit drop")
            .unwrap();

        // Exercise repeated concurrent urgent drops to catch any lost-wakeup window.
        for _ in 0..100 {
            let urgent_permit = scheduler.acquire(PriorityLane::Interactive).await.unwrap();
            let sched_waiter = scheduler.clone();
            let waiter = tokio::spawn(async move {
                sched_waiter
                    .acquire(PriorityLane::Background)
                    .await
                    .unwrap()
            });
            let dropper = tokio::spawn(async move {
                tokio::task::yield_now().await;
                drop(urgent_permit);
            });
            dropper.await.unwrap();
            let _permit = tokio::time::timeout(Duration::from_millis(250), waiter)
                .await
                .expect("background acquire must not stall on urgent release race")
                .unwrap();
        }
    }

}
