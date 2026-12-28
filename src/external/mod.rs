//! External interaction endpoints: sharded [`AsyncClient`], zero-thread
//! synchronous [`ScopedActor`], and the 3-argument [`sync_request`] convenience
//! function.

use crate::actor::RequestTarget;
use crate::error::RequestError;
use crate::id::Timeout;

pub(crate) mod async_client;
pub(crate) mod scoped_actor;

pub use async_client::{
    AsyncClient, ClientDelayedMailBuilder, ClientMailBuilder, ClientRequestFuture,
};
pub use scoped_actor::ScopedActor;

/// Low-frequency synchronous request convenience function (3 arguments: target,
/// message, timeout) that extracts the owning [`crate::ActorSystem`] directly
/// from `who` (`ActorRef<P>` or narrowed [`crate::RequestRecipient`]) and runs
/// through a short-lived [`ScopedActor`] on the caller's current OS thread.
///
/// For high-frequency synchronous calls, reuse a [`ScopedActor`] (`system.scoped()`);
/// for asynchronous code, use [`AsyncClient`] (`system.async_client()`).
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
/// struct Double(u32);
///
/// #[derive(Protocol, Debug)]
/// #[protocol(name = "doctest.external.sync_request")]
/// enum MathProto {
///     #[request(reply = u32)]
///     Double(Double),
/// }
///
/// struct MathActor;
/// impl Actor for MathActor { type Protocol = MathProto; }
/// impl MathProtoHandler for MathActor {
///     fn handle_double(&mut self, _ctx: &mut Context<Self>, msg: Double) -> u32 {
///         msg.0 * 2
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// let actor = sys.block_on(sys.spawn_ready(MathActor)).unwrap();
/// assert_eq!(sync_request(&actor, Double(21), Duration::from_secs(5)).unwrap(), 42);
/// drop(actor);
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
///
/// # Panics (Debug Builds)
///
/// Triggers a `debug_assert!` if accidentally called from inside an event-based
/// actor hook or handler (`on_start`, `handle_*`, `on_exit`, etc.), where
/// blocking the Tokio worker thread can deadlock the actor system. Use
/// `ctx.mail(msg).request(who, timeout).await` inside event-based actors.
pub fn sync_request<T, M>(
    who: &T,
    msg: M,
    timeout: impl Into<Timeout>,
) -> Result<T::Reply, RequestError>
where
    M: Send + 'static,
    T: RequestTarget<M>,
{
    debug_assert!(
        !crate::actor::cell::is_in_event_actor_context(),
        "raf::sync_request() must not be called inside an event-based actor handler \
         (blocking a Tokio worker thread can deadlock); use `ctx.mail(msg).request(who, timeout).await` instead"
    );
    let Some(sys) = who.owner_system() else {
        return Err(RequestError::SystemShutdown);
    };
    if sys.is_fully_shutdown() {
        return Err(RequestError::SystemShutdown);
    }
    let scoped = sys.scoped();
    scoped.mail(msg).request(who, timeout).receive()
}
