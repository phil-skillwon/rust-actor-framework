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
    let scoped = sys.scoped();
    scoped.mail(msg).request(who, timeout).receive()
}
