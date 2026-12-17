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

pub mod harness;
pub mod mock_clock;
pub mod probe;

pub use harness::TestActorHarness;
pub use mock_clock::MockClock;
pub use probe::{ObservedMessage, Probe};

/// Pre-assembled deterministic test harness pairing a paused single-threaded
/// Tokio runtime with an injected [`MockClock`].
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
        let fired = self.clock.advance(delta);
        tokio::time::advance(delta).await;
        self.yield_rounds(8).await;
        fired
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
