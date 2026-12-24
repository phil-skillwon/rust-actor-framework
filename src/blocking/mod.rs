//! Dedicated OS-thread [`BlockingActor`] subsystem.
//!
//! Each spawned `BlockingActor` runs on its own RAF-managed OS thread created
//! via `std::thread::Builder` (default 2 MiB stack, configurable via
//! [`crate::BlockingOptions`]) rather than occupying Tokio's `spawn_blocking` pool.

use std::fmt;

use crate::actor::{Down, Exit, NodeDown};
use crate::error::{ActorError, ExitReason};
use crate::protocol::Protocol;

pub(crate) mod context;
pub(crate) mod handle;
pub(crate) mod runner;

pub use context::BlockingCtx;
pub use handle::{BlockingDelayedMailBuilder, BlockingMailBuilder, BlockingRequestHandle};

/// Error returned by [`BlockingCtx::receive_timeout`] when no message or event
/// arrives before the specified duration elapses.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct ReceiveTimeout;

impl fmt::Display for ReceiveTimeout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("blocking receive timed out")
    }
}

impl std::error::Error for ReceiveTimeout {}

/// Pull-model event stream yielded by [`BlockingCtx::receive`] and
/// [`BlockingCtx::receive_timeout`].
pub enum BlockingEvent<P: Protocol> {
    /// Protocol business message (`P::BlockingMessage`), where request variants
    /// carry `(ReqStruct, ResponsePromise<R>)` and `#[broadcast]` variants carry
    /// zero-copy `Shared<Inner>`.
    Message(P::BlockingMessage),
    /// Termination notification from a monitored actor (default ordered through
    /// the mailbox termination barrier; `monitor_urgent` preempts `Normal`).
    WatchedDown(Down),
    /// Termination notification from a linked actor. Only yielded when
    /// `ctx.set_trap_exit(true)` has been enabled; by default (`trap_exit = false`),
    /// normal exits are ignored and abnormal exits automatically become
    /// [`BlockingEvent::Stop`].
    LinkedDown(Exit),
    /// Disconnect/unreachable notification from a monitored remote node.
    NodeDown(NodeDown),
    /// Terminal stop signal (`Kill`, `Unreachable`, `UserShutdown`, `ctx.quit`,
    /// or untrapped abnormal `LinkedExit`) instructing `run` to break and return
    /// so the runtime can execute [`BlockingActor::on_exit`].
    Stop(ExitReason),
}

impl<P: Protocol> fmt::Debug for BlockingEvent<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(_) => f.write_str("BlockingEvent::Message(..)"),
            Self::WatchedDown(d) => f
                .debug_tuple("BlockingEvent::WatchedDown")
                .field(d)
                .finish(),
            Self::LinkedDown(e) => f.debug_tuple("BlockingEvent::LinkedDown").field(e).finish(),
            Self::NodeDown(n) => f.debug_tuple("BlockingEvent::NodeDown").field(n).finish(),
            Self::Stop(r) => f.debug_tuple("BlockingEvent::Stop").field(r).finish(),
        }
    }
}

/// Three-stage lifecycle trait for dedicated OS-thread blocking actors
/// (`on_start` -> `run` -> `on_exit`).
///
/// Naming and lifecycle guarantees:
/// - `on_start` runs first on the dedicated OS thread; if it returns `Err(err)`,
///   calls `ctx.quit(...)`, panics, or is killed before finishing, `run` is
///   skipped and `on_exit` still runs exactly once.
/// - Once `on_start` returns `Ok(())`, any `spawn_blocking_ready` waiter is
///   woken and `run` executes the actor's pull loop.
/// - Returning normally from `run` without calling `ctx.quit` or receiving
///   `BlockingEvent::Stop` terminates with [`ExitReason::Normal`].
///
/// # Example
///
/// ```
/// # #[cfg(feature = "macros")]
/// # fn main() {
/// use std::time::Duration;
/// use raf::prelude::*;
///
/// #[derive(Debug)]
/// struct Double(i64);
///
/// #[derive(Protocol, Debug)]
/// #[protocol(name = "doctest.blocking.actor")]
/// enum WorkerProto {
///     #[request(reply = i64)]
///     Double(Double),
/// }
///
/// struct Worker;
///
/// impl BlockingActor for Worker {
///     type Protocol = WorkerProto;
///
///     fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
///         loop {
///             match ctx.receive() {
///                 BlockingEvent::Message(WorkerProtoBlockingMessage::Double(req, reply)) => {
///                     reply.deliver(req.0 * 2);
///                 }
///                 BlockingEvent::Stop(_) => break,
///                 _ => {}
///             }
///         }
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// let worker = sys
///     .block_on(sys.spawn_blocking_ready(Worker, BlockingOptions::default()))
///     .unwrap();
/// assert_eq!(sync_request(&worker, Double(21), Duration::from_secs(5)).unwrap(), 42);
/// drop(worker);
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
pub trait BlockingActor: Send + Sized + 'static {
    /// Static message protocol accepted by this blocking actor.
    type Protocol: Protocol;

    /// Synchronous initialization hook executed on the dedicated OS thread
    /// before `run` starts.
    fn on_start(&mut self, _ctx: &mut BlockingCtx<Self>) -> Result<(), ActorError> {
        Ok(())
    }

    /// Main blocking event loop driven by [`BlockingCtx::receive`] /
    /// [`BlockingCtx::receive_timeout`].
    fn run(&mut self, ctx: &mut BlockingCtx<Self>);

    /// Final synchronous cleanup hook invoked **exactly once** during actor exit.
    fn on_exit(&mut self, _ctx: &mut BlockingCtx<Self>, _reason: ExitReason) {}
}
