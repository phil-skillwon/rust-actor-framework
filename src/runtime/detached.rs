//! Detached background task registry, [`DetachedHandle`], and [`TaskFailed`].
//!
//! Detached tasks spawned via `ctx.spawn_detached` or `ctx.pipe_to_self` are
//! tracked here and uniformly aborted during step 4 (`Kill`) of
//! `ActorSystem::shutdown`.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};

use tokio::runtime::Handle;
use tokio::task::AbortHandle;

use crate::error::PanicError;

/// Failure delivered to a `pipe_to_self` mapper when the detached future panics
/// or is cancelled.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum TaskFailed {
    /// The detached future panicked (requires `panic = "unwind"`).
    Panicked(PanicError),
    /// The detached future was aborted before completion.
    Cancelled,
}

impl fmt::Display for TaskFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Panicked(err) => write!(f, "detached task panicked: {err}"),
            Self::Cancelled => f.write_str("detached task cancelled"),
        }
    }
}

impl std::error::Error for TaskFailed {}

/// Handle returned by `Context::spawn_detached` and `Context::pipe_to_self`.
///
/// Dropping a `DetachedHandle` detaches the task (it continues running until
/// completion or system shutdown); call [`DetachedHandle::abort`] to cancel it
/// early.
///
/// # Example
///
/// ```
/// use raf::{ActorSystem, ActorSystemConfig};
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// let handle = sys.spawn_detached(std::future::pending::<()>());
/// handle.abort();
/// sys.block_on(async {
///     while !handle.is_finished() {
///         tokio::task::yield_now().await;
///     }
/// });
/// assert!(handle.is_finished());
/// sys.shutdown_blocking().unwrap();
/// ```
#[derive(Clone, Debug)]
pub struct DetachedHandle {
    abort: Option<AbortHandle>,
}

impl DetachedHandle {
    #[inline]
    pub(crate) fn new(abort: AbortHandle) -> Self {
        Self { abort: Some(abort) }
    }

    #[inline]
    pub(crate) fn already_finished() -> Self {
        Self { abort: None }
    }

    /// Aborts the underlying detached Tokio task.
    #[inline]
    pub fn abort(&self) {
        if let Some(ref abort) = self.abort {
            abort.abort();
        }
    }

    /// Returns `true` if the underlying task has completed or been aborted.
    #[inline]
    pub fn is_finished(&self) -> bool {
        self.abort.as_ref().is_none_or(AbortHandle::is_finished)
    }
}

/// Zero-dependency future wrapper capturing panics on every `poll` without
/// spawning a second supervisor task.
pub(crate) struct CatchUnwindFuture<F> {
    inner: F,
}

impl<F> CatchUnwindFuture<F> {
    #[inline]
    pub(crate) const fn new(inner: F) -> Self {
        Self { inner }
    }
}

impl<F: Future + Unpin> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, PanicError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let fut = Pin::new(&mut self.inner);
        match catch_unwind(AssertUnwindSafe(|| fut.poll(cx))) {
            Ok(Poll::Ready(val)) => Poll::Ready(Ok(val)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(PanicError::from_panic_payload(&*payload))),
        }
    }
}

#[derive(Debug, Default)]
struct RegistryState {
    tasks: HashMap<u64, Option<AbortHandle>>,
    /// Monotonic generation bumped by `abort_all` / `close_and_abort_all` so
    /// concurrent `spawn_*` calls that began before an abort cannot escape
    /// cancellation (`RT-B3`).
    abort_gen: u64,
    closed: bool,
}

struct RegistryEntryGuard {
    id: u64,
    state: Arc<Mutex<RegistryState>>,
}

impl Drop for RegistryEntryGuard {
    fn drop(&mut self) {
        {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            st.tasks.remove(&self.id);
        }
        crate::telemetry::detached_task_finished();
    }
}

/// System-wide registry tracking all live detached tasks so `ActorSystem::shutdown`
/// can abort them cleanly in step 4.
#[derive(Debug)]
pub(crate) struct DetachedRegistry {
    next_id: AtomicU64,
    state: Arc<Mutex<RegistryState>>,
}

impl DetachedRegistry {
    pub(crate) fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            state: Arc::new(Mutex::new(RegistryState::default())),
        }
    }

    /// Spawns a fire-and-forget detached future on `handle`, catching any panic
    /// into a `log::error!` entry and auto-unregistering on finish or abort.
    ///
    /// Invokes `handle.spawn(...)` strictly OUTSIDE `self.state.lock()` so a
    /// shut-down Tokio runtime dropping the future synchronously can never
    /// self-deadlock inside `RegistryEntryGuard::drop`.
    pub(crate) fn spawn_detached<Fut>(&self, handle: &Handle, fut: Fut) -> DetachedHandle
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let spawn_gen = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if st.closed {
                drop(st);
                drop(fut);
                return DetachedHandle::already_finished();
            }
            // Pre-register placeholder BEFORE `handle.spawn()` so `RegistryEntryGuard::drop`
            // can never leak an entry even if the task finishes synchronously or
            // `abort.is_finished()` flips true before the second lock (`RT-B3`).
            st.tasks.insert(id, None);
            st.abort_gen
        };

        let state = Arc::clone(&self.state);

        // Construct the cleanup guard OUTSIDE `async move` so aborting the task
        // before its very first poll (or synchronous drop on a shut-down runtime)
        // still runs cleanup cleanly.
        let cleanup = RegistryEntryGuard { id, state };
        crate::telemetry::detached_task_spawned();
        let join = handle.spawn(async move {
            let _cleanup = cleanup;
            tokio::pin!(fut);
            if let Err(panic_err) = CatchUnwindFuture::new(fut).await {
                log::error!("detached task #{id} panicked: {panic_err}");
            }
        });
        let abort = join.abort_handle();

        self.finalize_spawn(id, spawn_gen, &abort);
        DetachedHandle::new(abort)
    }

    /// Spawns a detached task computing `T` and forwards `Result<T, TaskFailed>`
    /// to `on_complete` (used by `Context::pipe_to_self`).
    #[allow(dead_code)]
    pub(crate) fn spawn_piped<Fut, T, F>(
        &self,
        handle: &Handle,
        fut: Fut,
        on_complete: F,
    ) -> DetachedHandle
    where
        Fut: Future<Output = T> + Send + 'static,
        T: Send + 'static,
        F: FnOnce(Result<T, TaskFailed>) + Send + 'static,
    {
        struct CancelDeliverGuard<T, F: FnOnce(Result<T, TaskFailed>)> {
            id: u64,
            on_complete: Option<F>,
            _marker: std::marker::PhantomData<fn(T)>,
        }
        impl<T, F: FnOnce(Result<T, TaskFailed>)> Drop for CancelDeliverGuard<T, F> {
            fn drop(&mut self) {
                if let Some(cb) = self.on_complete.take()
                    && let Err(payload) =
                        catch_unwind(AssertUnwindSafe(move || cb(Err(TaskFailed::Cancelled))))
                {
                    let panic_err = PanicError::from_panic_payload(&*payload);
                    log::error!(
                        "pipe_to_self cancellation callback #{} panicked: {panic_err}",
                        self.id
                    );
                }
            }
        }

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let spawn_gen = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if st.closed {
                drop(st);
                drop(fut);
                let _deliver = CancelDeliverGuard {
                    id,
                    on_complete: Some(on_complete),
                    _marker: std::marker::PhantomData::<fn(T)>,
                };
                return DetachedHandle::already_finished();
            }
            st.tasks.insert(id, None);
            st.abort_gen
        };

        let state = Arc::clone(&self.state);
        // Construct BOTH RAII guards OUTSIDE `async move` so even an immediate
        // `DetachedHandle::abort()` (or synchronous drop on a shut-down runtime)
        // cleans up `tasks` AND delivers `Err(TaskFailed::Cancelled)`!
        let cleanup = RegistryEntryGuard { id, state };
        crate::telemetry::detached_task_spawned();
        let mut deliver = CancelDeliverGuard {
            id,
            on_complete: Some(on_complete),
            _marker: std::marker::PhantomData,
        };

        let join = handle.spawn(async move {
            let _cleanup = cleanup;
            tokio::pin!(fut);
            let outcome = CatchUnwindFuture::new(fut)
                .await
                .map_err(TaskFailed::Panicked);
            if let Some(cb) = deliver.on_complete.take()
                && let Err(payload) = catch_unwind(AssertUnwindSafe(move || cb(outcome)))
            {
                let panic_err = PanicError::from_panic_payload(&*payload);
                log::error!("pipe_to_self completion callback #{id} panicked: {panic_err}");
            }
        });
        let abort = join.abort_handle();

        self.finalize_spawn(id, spawn_gen, &abort);
        DetachedHandle::new(abort)
    }

    /// Spawns a detached task computing `T`, maps `Result<T, TaskFailed>` into
    /// `M`, and delivers `M` asynchronously via `deliver_async` on completion
    /// or panic, or synchronously via `on_cancel` if the task is aborted before
    /// `fut` completes (`ACT-B1`: prevents `Context::pipe_to_self` from silently
    /// dropping results when the target actor has a full bounded mailbox).
    pub(crate) fn spawn_piped_async<Fut, T, M, Map, Deliver, DeliverFut, OnCancel>(
        &self,
        handle: &Handle,
        fut: Fut,
        map: Map,
        deliver_async: Deliver,
        on_cancel: OnCancel,
    ) -> DetachedHandle
    where
        Fut: Future<Output = T> + Send + 'static,
        T: Send + 'static,
        M: Send + 'static,
        Map: FnOnce(Result<T, TaskFailed>) -> M + Send + 'static,
        Deliver: FnOnce(M) -> DeliverFut + Send + 'static,
        DeliverFut: Future<Output = ()> + Send + 'static,
        OnCancel: FnOnce(M) + Send + 'static,
    {
        struct CancelDeliverGuard<T, M, Map, OnCancel>
        where
            Map: FnOnce(Result<T, TaskFailed>) -> M,
            OnCancel: FnOnce(M),
        {
            id: u64,
            callbacks: Option<(Map, OnCancel)>,
            _marker: std::marker::PhantomData<fn(T) -> M>,
        }
        impl<T, M, Map, OnCancel> Drop for CancelDeliverGuard<T, M, Map, OnCancel>
        where
            Map: FnOnce(Result<T, TaskFailed>) -> M,
            OnCancel: FnOnce(M),
        {
            fn drop(&mut self) {
                if let Some((map, on_cancel)) = self.callbacks.take()
                    && let Err(payload) = catch_unwind(AssertUnwindSafe(move || {
                        let msg = map(Err(TaskFailed::Cancelled));
                        on_cancel(msg);
                    }))
                {
                    let panic_err = PanicError::from_panic_payload(&*payload);
                    log::error!(
                        "pipe_to_self cancellation callback #{} panicked: {panic_err}",
                        self.id
                    );
                }
            }
        }

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let spawn_gen = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if st.closed {
                drop(st);
                drop(fut);
                drop(deliver_async);
                let _deliver = CancelDeliverGuard {
                    id,
                    callbacks: Some((map, on_cancel)),
                    _marker: std::marker::PhantomData::<fn(T) -> M>,
                };
                return DetachedHandle::already_finished();
            }
            st.tasks.insert(id, None);
            st.abort_gen
        };

        let state = Arc::clone(&self.state);
        // Construct BOTH RAII guards OUTSIDE `async move` so even an immediate
        // `DetachedHandle::abort()` (or synchronous drop on a shut-down runtime)
        // cleans up `tasks` AND delivers `Err(TaskFailed::Cancelled)`.
        let cleanup = RegistryEntryGuard { id, state };
        crate::telemetry::detached_task_spawned();
        let mut deliver = CancelDeliverGuard {
            id,
            callbacks: Some((map, on_cancel)),
            _marker: std::marker::PhantomData,
        };

        let join = handle.spawn(async move {
            let _cleanup = cleanup;
            tokio::pin!(fut);
            let outcome = CatchUnwindFuture::new(fut)
                .await
                .map_err(TaskFailed::Panicked);
            if let Some((map, _on_cancel)) = deliver.callbacks.take() {
                match catch_unwind(AssertUnwindSafe(move || map(outcome))) {
                    Ok(msg) => {
                        let dfut = deliver_async(msg);
                        tokio::pin!(dfut);
                        if let Err(panic_err) = CatchUnwindFuture::new(dfut).await {
                            log::error!("pipe_to_self delivery task #{id} panicked: {panic_err}");
                        }
                    }
                    Err(payload) => {
                        let panic_err = PanicError::from_panic_payload(&*payload);
                        log::error!("pipe_to_self completion callback #{id} panicked: {panic_err}");
                    }
                }
            }
        });
        let abort = join.abort_handle();

        self.finalize_spawn(id, spawn_gen, &abort);
        DetachedHandle::new(abort)
    }

    fn finalize_spawn(&self, id: u64, spawn_gen: u64, abort: &AbortHandle) {
        let should_abort = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let superseded = st.closed || st.abort_gen != spawn_gen;
            if let Some(slot) = st.tasks.get_mut(&id) {
                if superseded {
                    true
                } else {
                    *slot = Some(abort.clone());
                    false
                }
            } else {
                // Either `RegistryEntryGuard::drop` already removed `id` (finished),
                // or a concurrent `abort_all` / `close_and_abort_all` drained `tasks`.
                superseded
            }
        };
        if should_abort {
            abort.abort();
        }
    }

    /// Aborts all currently live detached tasks without permanently closing the
    /// registry.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn abort_all(&self) -> usize {
        let handles: Vec<AbortHandle> = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            st.abort_gen = st.abort_gen.wrapping_add(1);
            st.tasks.drain().filter_map(|(_, h)| h).collect()
        };
        let count = handles.len();
        for abort in handles {
            abort.abort();
        }
        count
    }

    /// Permanently closes the registry and aborts all currently live detached
    /// tasks (called during `ActorSystem::shutdown` step 4 and synchronous
    /// fallback teardown).
    pub(crate) fn close_and_abort_all(&self) -> usize {
        let handles: Vec<AbortHandle> = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            st.closed = true;
            st.abort_gen = st.abort_gen.wrapping_add(1);
            st.tasks.drain().filter_map(|(_, h)| h).collect()
        };
        let count = handles.len();
        for abort in handles {
            abort.abort();
        }
        count
    }

    /// Returns the number of currently registered live detached tasks.
    pub(crate) fn active_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .tasks
            .len()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn detached_registry_catches_panic_and_aborts_long_tasks() {
        let reg = DetachedRegistry::new();
        let handle = Handle::current();

        // 1. Panicking detached task does not crash runtime and unregisters itself
        let panic_h = reg.spawn_detached(&handle, async {
            panic!("intentional detached panic");
        });
        while !panic_h.is_finished() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        tokio::task::yield_now().await;
        assert_eq!(reg.active_count(), 0);

        // 2. Long-running task is aborted by `abort_all`
        let long_h = reg.spawn_detached(&handle, async {
            tokio::time::sleep(Duration::from_secs(60)).await;
        });
        assert_eq!(reg.active_count(), 1);
        assert_eq!(reg.abort_all(), 1);
        while !long_h.is_finished() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(reg.active_count(), 0);

        // 3. Piped task forwards panic via TaskFailed::Panicked
        let got_panic = Arc::new(AtomicBool::new(false));
        let gp = Arc::clone(&got_panic);
        let pipe_h = reg.spawn_piped(
            &handle,
            async move {
                panic!("pipe boom");
            },
            move |res: Result<u32, TaskFailed>| {
                assert!(matches!(res, Err(TaskFailed::Panicked(_))));
                gp.store(true, Ordering::SeqCst);
            },
        );
        while !pipe_h.is_finished() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(got_panic.load(Ordering::SeqCst));
        assert_eq!(reg.active_count(), 0);
    }

    #[test]
    fn rt_b3_shutdown_runtime_and_concurrent_abort_all_never_leak_or_escape() {
        // Part 1: Spawning onto an already shut-down Tokio runtime drops the
        // future synchronously before `finalize_spawn` runs; `tasks` must
        // contain 0 entries and both `pipe` variants must invoke cancellation.
        let dead_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let dead_handle = dead_rt.handle().clone();
        dead_rt.shutdown_background();

        let reg = DetachedRegistry::new();
        let h1 = reg.spawn_detached(&dead_handle, async {});
        assert!(h1.is_finished());
        assert_eq!(reg.active_count(), 0);

        let cancelled_sync = Arc::new(AtomicBool::new(false));
        let cs = Arc::clone(&cancelled_sync);
        let h2 = reg.spawn_piped(&dead_handle, async { 1u32 }, move |res| {
            assert!(matches!(res, Err(TaskFailed::Cancelled)));
            cs.store(true, Ordering::SeqCst);
        });
        assert!(h2.is_finished());
        assert!(cancelled_sync.load(Ordering::SeqCst));
        assert_eq!(reg.active_count(), 0);

        let cancelled_async = Arc::new(AtomicBool::new(false));
        let ca = Arc::clone(&cancelled_async);
        let h3 = reg.spawn_piped_async(
            &dead_handle,
            async { 2u32 },
            |res| res,
            |_| async {},
            move |res| {
                assert!(matches!(res, Err(TaskFailed::Cancelled)));
                ca.store(true, Ordering::SeqCst);
            },
        );
        assert!(h3.is_finished());
        assert!(cancelled_async.load(Ordering::SeqCst));
        assert_eq!(reg.active_count(), 0);

        // Part 2: Concurrent spawners racing against `abort_all()` must never
        // leave escaped pending tasks or leaked registry entries.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let handle = rt.handle().clone();
        let reg = Arc::new(DetachedRegistry::new());
        let spawned_handles = Arc::new(Mutex::new(Vec::<DetachedHandle>::new()));
        let stop = Arc::new(AtomicBool::new(false));

        let mut threads = Vec::new();
        for tid in 0..2usize {
            let r = Arc::clone(&reg);
            let h = handle.clone();
            let out = Arc::clone(&spawned_handles);
            threads.push(std::thread::spawn(move || {
                for i in 0..120usize {
                    let dh = match (tid + i) % 3 {
                        0 => r.spawn_detached(&h, std::future::pending::<()>()),
                        1 => r.spawn_piped(&h, std::future::pending::<u32>(), |_| {}),
                        _ => r.spawn_piped_async(
                            &h,
                            std::future::pending::<u32>(),
                            |res| res,
                            |_| async {},
                            |_| {},
                        ),
                    };
                    out.lock().unwrap().push(dh);
                }
            }));
        }
        let aborter_reg = Arc::clone(&reg);
        let aborter_stop = Arc::clone(&stop);
        let aborter = std::thread::spawn(move || {
            while !aborter_stop.load(Ordering::Acquire) {
                let _ = aborter_reg.abort_all();
                std::thread::yield_now();
            }
        });

        for t in threads {
            t.join().unwrap();
        }
        stop.store(true, Ordering::Release);
        aborter.join().unwrap();

        let _ = reg.abort_all();
        let all_handles = std::mem::take(&mut *spawned_handles.lock().unwrap());
        rt.block_on(async {
            for dh in &all_handles {
                let dl = std::time::Instant::now() + Duration::from_secs(5);
                while !dh.is_finished() && std::time::Instant::now() < dl {
                    tokio::task::yield_now().await;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                assert!(
                    dh.is_finished(),
                    "RT-B3: task spawned concurrently with abort_all escaped cancellation"
                );
            }
        });
        assert_eq!(
            reg.active_count(),
            0,
            "RT-B3: registry must hold zero leaked entries after all tasks finish"
        );
    }
}
