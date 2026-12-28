//! Deterministic testing utilities (`feature = "test-util"`):
//! [`TestSystem`], [`MockClock`], and [`Probe<P>`].
//!
//! # Determinism Boundary (SPEC §16.6)
//!
//! `TestSystem` pairs a single-threaded (`current_thread`, `start_paused(true)`)
//! Tokio runtime with an injected [`MockClock`], yielding deterministic
//! single-actor execution, FIFO queue order, and zero-sleep timer progression.
//! As documented in SPEC §16.6, Tokio does not guarantee global total wake order
//! across multiple concurrent tasks; tests asserting strict ordering should
//! assert against a single actor or [`Probe<P>`].

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::runtime::{Builder as TokioRuntimeBuilder, Runtime};

use crate::config::ActorSystemConfig;
use crate::error::{ActorError, ShutdownError};
use crate::protocol::Protocol;
use crate::runtime::ActorSystem;
use crate::runtime::clock::Clock;

pub mod harness;
pub mod mock_clock;
pub mod probe;

pub use harness::TestActorHarness;
pub use mock_clock::MockClock;
pub use probe::{ObservedMessage, Probe};

/// Pre-assembled deterministic test harness pairing a paused single-threaded
/// Tokio runtime with an injected [`MockClock`].
///
/// # Example
///
/// ```
/// use std::sync::Arc;
/// use std::sync::atomic::{AtomicBool, Ordering};
/// use std::time::Duration;
/// use raf::Clock;
/// use raf::test_util::TestSystem;
///
/// let ts = TestSystem::new();
/// let fired = Arc::new(AtomicBool::new(false));
/// let flag = Arc::clone(&fired);
/// let deadline = ts.clock().now() + Duration::from_secs(30);
/// let _sched = ts.clock().schedule(deadline, Box::new(move || {
///     flag.store(true, Ordering::Release);
/// }));
///
/// assert_eq!(ts.advance(Duration::from_secs(30)), 1);
/// assert!(fired.load(Ordering::Acquire));
/// ts.shutdown().unwrap();
/// ```
pub struct TestSystem {
    pub(crate) runtime: Runtime,
    clock: Arc<MockClock>,
    system: ActorSystem,
}

impl TestSystem {
    /// Creates a `TestSystem` with default [`ActorSystemConfig`] and a fresh [`MockClock`].
    pub fn new() -> Self {
        Self::with_config(ActorSystemConfig::default()).expect("default TestSystem config is valid")
    }

    /// Creates a `TestSystem` with custom `config`, injecting a fresh [`MockClock`].
    ///
    /// Returns [`crate::error::ErrorCode::InvalidArgument`] if `config.clock` is already populated,
    /// since `TestSystem::clock()` always controls the test system's injected [`MockClock`].
    pub fn with_config(mut config: ActorSystemConfig) -> Result<Self, ActorError> {
        if config.clock.is_some() {
            return Err(ActorError::with_message(
                crate::error::ErrorCode::InvalidArgument,
                "TestSystem::with_config manages its own MockClock; leave config.clock as None",
            ));
        }
        let runtime = TokioRuntimeBuilder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .map_err(|e| {
                ActorError::with_message(
                    crate::error::ErrorCode::InvalidArgument,
                    format!("failed to build test current_thread runtime: {e}"),
                )
            })?;
        let clock = MockClock::new();
        config.clock = Some(clock.clone());
        let system = ActorSystem::with_handle(runtime.handle().clone(), config)?;
        Ok(Self {
            runtime,
            clock,
            system,
        })
    }

    /// Returns a reference to the underlying [`ActorSystem`].
    #[inline]
    pub fn system(&self) -> &ActorSystem {
        &self.system
    }

    /// Returns the injected [`MockClock`].
    #[inline]
    pub fn clock(&self) -> &Arc<MockClock> {
        &self.clock
    }

    /// Spawns a generic [`Probe<P>`] on this test system.
    pub fn spawn_probe<P: Protocol>(&self) -> Result<Probe<P>, ActorError> {
        Probe::spawn(&self.system)
    }

    /// Drives `future` to completion on the paused `current_thread` runtime.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.runtime.block_on(future)
    }

    /// Advances virtual [`MockClock`] (and paused Tokio time) by `delta` and
    /// pumps the single-threaded runtime so triggered actors process their mail.
    ///
    /// Returns the number of `MockClock` timers fired.
    pub fn advance(&self, delta: Duration) -> usize {
        self.runtime.block_on(self.advance_async(delta))
    }

    /// Async counterpart to [`Self::advance`], callable inside `block_on(async { ... })`.
    pub async fn advance_async(&self, delta: Duration) -> usize {
        advance_clocks_async(&self.clock, delta, 8).await
    }

    /// Deterministically advances virtual time in increments of `step` up to
    /// `max_steps` rounds until `predicate()` returns `true`.
    ///
    /// Returns `true` if `predicate()` became true within the step budget, or
    /// `false` otherwise.
    pub async fn advance_until<Pred>(
        &self,
        step: Duration,
        max_steps: usize,
        mut predicate: Pred,
    ) -> bool
    where
        Pred: FnMut() -> bool,
    {
        for _ in 0..max_steps {
            self.yield_rounds(4).await;
            if predicate() {
                return true;
            }
            let _ = self.advance_async(step).await;
            if predicate() {
                return true;
            }
        }
        predicate()
    }

    /// Pumps the single-threaded executor for `rounds` cooperative yields.
    pub async fn yield_rounds(&self, rounds: usize) {
        for _ in 0..rounds {
            tokio::task::yield_now().await;
        }
    }

    /// Gracefully shuts down the underlying [`ActorSystem`] on the test runtime.
    pub fn shutdown(self) -> Result<(), ShutdownError> {
        self.runtime.block_on(self.system.shutdown())
    }
}

impl Default for TestSystem {
    fn default() -> Self {
        Self::new()
    }
}

/// Clamps `delta` so `tokio::time::Instant::now() + delta` never overflows
/// inside `tokio::time::advance`.
fn clamp_tokio_advance_delta(delta: Duration) -> Duration {
    const FALLBACK_STRIDES: [Duration; 3] = [
        Duration::from_secs(1u64 << 40),
        Duration::from_secs(86_400),
        Duration::from_secs(1),
    ];
    let now = tokio::time::Instant::now();
    if now.checked_add(delta).is_some() {
        return delta;
    }
    for stride in FALLBACK_STRIDES {
        let candidate = delta.min(stride);
        if now.checked_add(candidate).is_some() {
            return candidate;
        }
    }
    Duration::ZERO
}

/// Shared virtual-time advancement routine for [`TestSystem::advance_async`]
/// and [`TestActorHarness::advance_and_drain`].
///
/// Must execute inside the test Tokio runtime so `MockClock` timer callbacks
/// observe an active Tokio context and Tokio's paused clock stays synchronized
/// without overflowing on huge durations (such as `Duration::MAX`).
pub(crate) async fn advance_clocks_async(
    clock: &MockClock,
    delta: Duration,
    yield_rounds: usize,
) -> usize {
    let before = clock.now();
    let mut fired = clock.advance(delta);
    let actual_delta = clock.now().saturating_duration_since(before);
    let tokio_delta = clamp_tokio_advance_delta(actual_delta);
    tokio::time::advance(tokio_delta).await;
    for _ in 0..yield_rounds {
        tokio::task::yield_now().await;
    }
    let extra = clock.trigger_due();
    if extra > 0 {
        fired += extra;
        for _ in 0..yield_rounds {
            tokio::task::yield_now().await;
        }
    }
    fired
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;

    #[test]
    fn tu_b1_test_system_advance_duration_max_and_tokio_context_callback() {
        let ts = TestSystem::new();
        let in_rt = Arc::new(AtomicBool::new(false));
        let in_rt_cb = Arc::clone(&in_rt);
        let dl = ts.clock().now() + Duration::from_secs(3600);
        let _sched = ts.clock().schedule(
            dl,
            Box::new(move || {
                in_rt_cb.store(
                    tokio::runtime::Handle::try_current().is_ok(),
                    Ordering::Release,
                );
            }),
        );

        // Must never panic on `Duration::MAX`, even across repeated calls.
        assert_eq!(ts.advance(Duration::MAX), 1);
        assert!(
            in_rt.load(Ordering::Acquire),
            "MockClock callback inside TestSystem::advance must observe Tokio runtime context"
        );
        assert_eq!(ts.advance(Duration::MAX), 0);

        // A Tokio task woken by `tokio::time::advance` that schedules an
        // immediate `MockClock` timer should also fire in the same `advance_async`.
        let chained = Arc::new(AtomicUsize::new(0));
        let chained_task = Arc::clone(&chained);
        let clock = Arc::clone(ts.clock());
        ts.block_on(async {
            let handle = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let now = clock.now();
                let _ = clock.schedule(
                    now,
                    Box::new(move || {
                        chained_task.fetch_add(1, Ordering::AcqRel);
                    }),
                );
            });
            tokio::task::yield_now().await;
            let fired = ts.advance_async(Duration::from_secs(5)).await;
            handle.await.unwrap();
            assert_eq!(fired, 1);
        });
        assert_eq!(chained.load(Ordering::Acquire), 1);
        ts.shutdown().unwrap();
    }
}
