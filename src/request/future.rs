//! Non-escaping [`RequestFuture<'c, R>`] for event-based actors (zero `oneshot`).
//!
//! Borrowing `'c` from `&'c Context<A>` guarantees two key properties at compile time:
//! 1. Multiple `RequestFuture<'c, R>` values can be created concurrently from `&ctx`
//!    and awaited together via `tokio::join!` / `tokio::select!` inside one
//!    `async fn handle_*` (while remaining `Send + Unpin` for multi-thread Tokio).
//! 2. `RequestFuture<'c, R>` cannot escape into `'static` tasks such as
//!    `ctx.spawn_detached(...)` — preventing dangling actor-local pending state.

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::actor::context::LocalRequesterCell;
use crate::error::{ActorError, ErrorCode, RequestError};
use crate::request::message_id::MessageId;

enum RequestFutureState<'c> {
    /// Completed synchronously before polling (e.g. `TooManyPendingRequests`,
    /// `SystemShutdown`, `MailboxFull`, or `ReceiverDown` immediate bounce).
    ImmediateErr(Option<RequestError>),
    /// Awaiting a response envelope in the owning actor's `PendingTable`.
    Pending {
        requester: &'c LocalRequesterCell,
        message_id: MessageId,
    },
    /// Already resolved or cancelled.
    Done,
}

#[cfg(feature = "remote")]
pub(crate) type RemoteReplyDecodeFn<R> =
    fn(&mut &[u8], &mut crate::codec::DecodeCtx<'_>) -> Result<R, ActorError>;

/// Future returned by `ctx.mail(msg).request(&target, timeout)` (and its
/// `.delay()` / `.at()` / `.urgent()` variants) inside an event-based actor.
///
/// - **Zero `oneshot`**: awaits directly against the actor's `PendingTable`.
/// - **Compact & unconditionally `Unpin`**: never stores `R` inline, keeping
///   the future tiny regardless of `size_of::<R>()`.
/// - **Strong keepalive**: keeps the requesting actor alive while in-flight so
///   it cannot exit with `ExitReason::Unreachable` while awaiting a reply.
/// - **Immediate cancellation on `Drop`**: dropping an unfinished `RequestFuture`
///   immediately removes the pending slot, cancels its timeout/delivery timers,
///   and releases quota & keepalive. Any late response is discarded in O(1).
/// - **`Send + Unpin`, non-`'static`**: safe across Tokio worker threads and
///   ergonomic with `tokio::join!`, yet statically prevented from escaping into
///   `ctx.spawn_detached(...)`.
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
/// struct Square(u32);
///
/// #[derive(Protocol, Debug)]
/// #[protocol(name = "doctest.request.future.worker")]
/// enum WorkerProto {
///     #[request(reply = u32)]
///     Square(Square),
/// }
///
/// struct Worker;
/// impl Actor for Worker { type Protocol = WorkerProto; }
/// impl WorkerProtoHandler for Worker {
///     fn handle_square(&mut self, _ctx: &mut Context<Self>, msg: Square) -> u32 {
///         msg.0 * msg.0
///     }
/// }
///
/// #[derive(Debug)]
/// struct AskWorker(ActorRef<WorkerProto>, u32);
///
/// #[derive(Protocol, Debug)]
/// #[protocol(name = "doctest.request.future.caller", async)]
/// enum CallerProto {
///     #[request(reply = u32)]
///     AskWorker(AskWorker),
/// }
///
/// struct Caller;
/// impl Actor for Caller { type Protocol = CallerProto; }
/// impl CallerProtoHandler for Caller {
///     async fn handle_ask_worker(&mut self, ctx: &mut Context<Self>, msg: AskWorker) -> u32 {
///         let fut: raf::RequestFuture<'_, u32> =
///             ctx.mail(Square(msg.1)).request(&msg.0, Duration::from_secs(5));
///         fut.await.unwrap()
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// sys.block_on(async {
///     let worker = sys.spawn_ready(Worker).await.unwrap();
///     let caller = sys.spawn_ready(Caller).await.unwrap();
///     let client = sys.async_client();
///     let ans = client
///         .mail(AskWorker(worker, 9))
///         .request(&caller, Duration::from_secs(5))
///         .await
///         .unwrap();
///     assert_eq!(ans, 81);
/// });
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
pub struct RequestFuture<'c, R: Send + 'static> {
    state: RequestFutureState<'c>,
    #[cfg(feature = "remote")]
    remote_decoder: Option<RemoteReplyDecodeFn<R>>,
    _lifetime: PhantomData<&'c ()>,
    _reply: PhantomData<fn() -> R>,
}

impl<'c, R: Send + 'static> RequestFuture<'c, R> {
    /// Creates an immediately-failed `RequestFuture` without allocating a
    /// pending slot or timer.
    #[inline]
    pub(crate) fn immediate_err(error: RequestError) -> Self {
        Self {
            state: RequestFutureState::ImmediateErr(Some(error)),
            #[cfg(feature = "remote")]
            remote_decoder: None,
            _lifetime: PhantomData,
            _reply: PhantomData,
        }
    }

    /// Creates a pending `RequestFuture` bound to `message_id` in `requester`.
    #[inline]
    pub(crate) fn pending(
        requester: &'c LocalRequesterCell,
        message_id: MessageId,
        #[cfg(feature = "remote")] remote_decoder: RemoteReplyDecodeFn<R>,
    ) -> Self {
        Self {
            state: RequestFutureState::Pending {
                requester,
                message_id,
            },
            #[cfg(feature = "remote")]
            remote_decoder: Some(remote_decoder),
            _lifetime: PhantomData,
            _reply: PhantomData,
        }
    }

    #[inline]
    fn decode_outcome(
        &self,
        res: Result<Box<dyn std::any::Any + Send>, RequestError>,
    ) -> Result<R, RequestError> {
        match res {
            Ok(boxed) => match boxed.downcast::<R>() {
                Ok(val) => Ok(*val),
                Err(_boxed) => {
                    #[cfg(feature = "remote")]
                    if let Ok(wire) = _boxed.downcast::<crate::remote::proxy::WireResponsePayload>()
                        && let Some(decoder) = self.remote_decoder
                    {
                        let mut src: &[u8] = &wire.bytes;
                        let mut dec = crate::codec::DecodeCtx::new(&wire.system)
                            .with_backing_bytes(wire.bytes.clone());
                        return match decoder(&mut src, &mut dec) {
                            Ok(val) if src.is_empty() => Ok(val),
                            Ok(_) => Err(RequestError::Failed(ActorError::with_message(
                                ErrorCode::SerializationFailed,
                                "trailing bytes in remote ResponseOk payload",
                            ))),
                            Err(err) => Err(RequestError::Failed(err)),
                        };
                    }
                    Err(RequestError::Failed(ActorError::with_message(
                        ErrorCode::ProtocolMismatch,
                        "response payload type mismatch",
                    )))
                }
            },
            Err(err) => Err(err),
        }
    }

    /// Harvests the reply immediately if already available without allocating or
    /// registering a [`std::task::Waker`] (`R4-PERF-03`).
    pub(crate) fn try_take_ready(&mut self) -> Option<Result<R, RequestError>> {
        match &mut self.state {
            RequestFutureState::ImmediateErr(slot) => {
                let err = slot.take().expect("RequestFuture polled after completion");
                self.state = RequestFutureState::Done;
                Some(Err(err))
            }
            RequestFutureState::Pending {
                requester,
                message_id,
            } => {
                let res = requester.try_take_ready_slot(*message_id)?;
                self.state = RequestFutureState::Done;
                Some(self.decode_outcome(res))
            }
            RequestFutureState::Done => None,
        }
    }
}

impl<R: Send + 'static> Future for RequestFuture<'_, R> {
    type Output = Result<R, RequestError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        match &mut this.state {
            RequestFutureState::ImmediateErr(slot) => {
                let err = slot.take().expect("RequestFuture polled after completion");
                this.state = RequestFutureState::Done;
                Poll::Ready(Err(err))
            }
            RequestFutureState::Pending {
                requester,
                message_id,
            } => {
                let req_ref = *requester;
                let mid = *message_id;
                match req_ref.poll_slot(mid, cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(res) => {
                        this.state = RequestFutureState::Done;
                        Poll::Ready(this.decode_outcome(res))
                    }
                }
            }
            RequestFutureState::Done => panic!("RequestFuture polled after completion"),
        }
    }
}

impl<R: Send + 'static> Drop for RequestFuture<'_, R> {
    #[inline]
    fn drop(&mut self) {
        if let RequestFutureState::Pending {
            requester,
            message_id,
        } = self.state
        {
            self.state = RequestFutureState::Done;
            requester.cancel(message_id);
        }
    }
}

impl<R: Send + 'static> fmt::Debug for RequestFuture<'_, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.state {
            RequestFutureState::ImmediateErr(_) => f.write_str("RequestFuture(ImmediateErr)"),
            RequestFutureState::Pending { message_id, .. } => f
                .debug_struct("RequestFuture")
                .field("message_id", message_id)
                .finish(),
            RequestFutureState::Done => f.write_str("RequestFuture(Done)"),
        }
    }
}
