//! Shared blocking mail builders ([`BlockingMailBuilder`],
//! [`BlockingDelayedMailBuilder`]) and [`BlockingRequestHandle<'c, R>`].
//!
//! Shared cleanly between [`crate::blocking::BlockingCtx`] (S15) and
//! [`crate::external::ScopedActor`] (S16) with zero `unsafe`.

use std::any::Any;
use std::fmt;
use std::marker::PhantomData;
use std::time::{Duration, Instant};

use crate::actor::context::LocalRequesterCell;
use crate::actor::recipient::RequestTargetSealed;
use crate::actor::{OneWayTarget, RequestTarget};
use crate::error::{ActorError, ErrorCode, RequestError, SendError};
use crate::id::{ActorAddr, Timeout};
use crate::mailbox::Priority;
use crate::request::MessageId;
use crate::request::fan_out::{BlockingFanOutRequest, BlockingFanOutSlot, SmallFanOutIds};
use crate::request::pending::QuotaClass;
use crate::request::promise::RawReplyRoute;
use crate::runtime::control_block::LocalStrongKeepalive;
use crate::runtime::{ActorSystem, Scheduled};

pub(crate) type BlockingAnyResponseOutcome =
    Result<(usize, Result<Box<dyn Any + Send>, RequestError>), RequestError>;

/// Internal trait implemented by blocking endpoints (`BlockingCtx<A>` and
/// `ScopedActor`) to drive request-specific blocking waits while preserving
/// ordinary business messages in the mailbox.
pub(crate) trait BlockingMailEndpoint {
    fn sender_addr(&self) -> ActorAddr;
    fn system_ref(&self) -> &ActorSystem;
    fn is_endpoint_closed(&self) -> bool {
        false
    }
    fn requester_cell(&self) -> &LocalRequesterCell;
    fn acquire_keepalive(&self) -> Option<LocalStrongKeepalive>;
    fn make_reply_route(
        &self,
        message_id: MessageId,
        responder: Option<ActorAddr>,
        priority: Priority,
    ) -> RawReplyRoute;
    fn schedule_timeout(
        &self,
        message_id: MessageId,
        priority: Priority,
        deadline: Instant,
    ) -> Scheduled;
    fn schedule_fan_out_timeout(
        &self,
        message_ids: SmallFanOutIds,
        priority: Priority,
        deadline: Instant,
    ) -> Scheduled;
    fn wait_for_response(&self, message_id: MessageId)
    -> Result<Box<dyn Any + Send>, RequestError>;
    fn wait_for_any_response(&self, message_ids: &[MessageId]) -> BlockingAnyResponseOutcome;
    fn cancel_request(&self, message_id: MessageId);
}

pub(crate) fn decode_blocking_reply<R: Send + 'static>(
    boxed: Box<dyn Any + Send>,
    #[cfg(feature = "remote")] remote_decoder: Option<RemoteReplyDecodeFn<R>>,
) -> Result<R, RequestError> {
    match boxed.downcast::<R>() {
        Ok(val) => Ok(*val),
        Err(_boxed) => {
            #[cfg(feature = "remote")]
            if let Ok(wire) = _boxed.downcast::<crate::remote::proxy::WireResponsePayload>()
                && let Some(decoder) = remote_decoder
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
                "blocking response payload type mismatch",
            )))
        }
    }
}

enum HandleState<'c> {
    ImmediateErr(Option<RequestError>),
    Pending {
        endpoint: &'c dyn BlockingMailEndpoint,
        message_id: MessageId,
    },
    Done,
}

#[cfg(feature = "remote")]
type RemoteReplyDecodeFn<R> =
    fn(&mut &[u8], &mut crate::codec::DecodeCtx<'_>) -> Result<R, ActorError>;

/// Handle to an in-flight request initiated from a [`crate::BlockingCtx`] or
/// `ScopedActor`.
///
/// Supports synchronous concurrent fan-out: issue multiple requests first with
/// `&ctx` / `&scoped`, then call `.receive()` on each handle in any order.
/// Dropping an unconsumed handle immediately cancels its pending slot, timeout
/// timer, quota reservation, and keepalive.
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
/// struct Add { a: i64, b: i64 }
///
/// #[derive(Protocol, Debug)]
/// #[protocol(name = "doctest.blocking.req_handle")]
/// enum CalcProto {
///     #[request(reply = i64)]
///     Add(Add),
/// }
///
/// struct Calc;
/// impl Actor for Calc { type Protocol = CalcProto; }
/// impl CalcProtoHandler for Calc {
///     fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: Add) -> i64 {
///         msg.a + msg.b
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// let calc = sys.block_on(sys.spawn_ready(Calc)).unwrap();
/// {
///     let scoped = sys.scoped();
///     let h1 = scoped.mail(Add { a: 1, b: 2 }).request(&calc, Duration::from_secs(5));
///     let h2 = scoped.mail(Add { a: 10, b: 20 }).request(&calc, Duration::from_secs(5));
///     // Receive handles in any order:
///     assert_eq!(h2.receive().unwrap(), 30);
///     assert_eq!(h1.receive().unwrap(), 3);
/// }
/// drop(calc);
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
#[must_use = "call .receive() to block for the response"]
pub struct BlockingRequestHandle<'c, R: Send + 'static> {
    state: HandleState<'c>,
    #[cfg(feature = "remote")]
    remote_decoder: Option<RemoteReplyDecodeFn<R>>,
    _lifetime: PhantomData<&'c ()>,
    _reply: PhantomData<fn() -> R>,
}

impl<'c, R: Send + 'static> BlockingRequestHandle<'c, R> {
    #[inline]
    pub(crate) fn immediate_err(error: RequestError) -> Self {
        Self {
            state: HandleState::ImmediateErr(Some(error)),
            #[cfg(feature = "remote")]
            remote_decoder: None,
            _lifetime: PhantomData,
            _reply: PhantomData,
        }
    }

    #[inline]
    pub(crate) fn pending(
        endpoint: &'c dyn BlockingMailEndpoint,
        message_id: MessageId,
        #[cfg(feature = "remote")] remote_decoder: RemoteReplyDecodeFn<R>,
    ) -> Self {
        Self {
            state: HandleState::Pending {
                endpoint,
                message_id,
            },
            #[cfg(feature = "remote")]
            remote_decoder: Some(remote_decoder),
            _lifetime: PhantomData,
            _reply: PhantomData,
        }
    }

    /// Blocks the current thread until this request completes, times out, or is
    /// interrupted by `Kill` or an untrapped abnormal linked exit.
    ///
    /// Ordinary business messages arriving while waiting remain queued in the
    /// mailbox for subsequent `ctx.receive()` calls.
    pub fn receive(mut self) -> Result<R, RequestError> {
        let state = std::mem::replace(&mut self.state, HandleState::Done);
        match state {
            HandleState::ImmediateErr(err) => {
                Err(err.expect("BlockingRequestHandle immediate error missing"))
            }
            HandleState::Pending {
                endpoint,
                message_id,
            } => {
                let boxed = endpoint.wait_for_response(message_id)?;
                decode_blocking_reply(
                    boxed,
                    #[cfg(feature = "remote")]
                    self.remote_decoder,
                )
            }
            HandleState::Done => unreachable!("BlockingRequestHandle consumed twice"),
        }
    }
}

impl<R: Send + 'static> Drop for BlockingRequestHandle<'_, R> {
    #[inline]
    fn drop(&mut self) {
        if let HandleState::Pending {
            endpoint,
            message_id,
        } = self.state
        {
            self.state = HandleState::Done;
            endpoint.cancel_request(message_id);
        }
    }
}

impl<R: Send + 'static> fmt::Debug for BlockingRequestHandle<'_, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.state {
            HandleState::ImmediateErr(_) => f.write_str("BlockingRequestHandle(ImmediateErr)"),
            HandleState::Pending { message_id, .. } => f
                .debug_struct("BlockingRequestHandle")
                .field("message_id", message_id)
                .finish(),
            HandleState::Done => f.write_str("BlockingRequestHandle(Done)"),
        }
    }
}

/// Sender-bound mail builder created via `blocking_ctx.mail(msg)` or
/// `scoped.mail(msg)`.
pub struct BlockingMailBuilder<'c, M> {
    endpoint: &'c dyn BlockingMailEndpoint,
    priority: Priority,
    msg: M,
}

impl<'c, M> BlockingMailBuilder<'c, M> {
    #[inline]
    pub(crate) fn new(endpoint: &'c dyn BlockingMailEndpoint, msg: M) -> Self {
        Self {
            endpoint,
            priority: Priority::Normal,
            msg,
        }
    }

    /// Elevates this message to [`Priority::High`].
    #[inline]
    pub fn urgent(mut self) -> Self {
        self.priority = Priority::High;
        self
    }

    /// Converts this builder into a timed [`BlockingDelayedMailBuilder`]
    /// scheduled after `delay` on the system `Clock`.
    #[inline]
    pub fn delay(self, delay: Duration) -> BlockingDelayedMailBuilder<'c, M> {
        let deadline = self.endpoint.system_ref().clock().now().checked_add(delay);
        BlockingDelayedMailBuilder {
            endpoint: self.endpoint,
            priority: self.priority,
            deadline,
            weak_receiver: false,
            weak_self: false,
            msg: self.msg,
        }
    }

    /// Converts this builder into a timed [`BlockingDelayedMailBuilder`]
    /// scheduled at monotonic `deadline` on the system `Clock`.
    #[inline]
    pub fn at(self, deadline: Instant) -> BlockingDelayedMailBuilder<'c, M> {
        BlockingDelayedMailBuilder {
            endpoint: self.endpoint,
            priority: self.priority,
            deadline: Some(deadline),
            weak_receiver: false,
            weak_self: false,
            msg: self.msg,
        }
    }

    /// Synchronously enqueues a one-way (`tell`) message into `target`.
    #[inline]
    pub fn send<T>(self, target: &T) -> Result<(), SendError>
    where
        M: Send + 'static,
        T: OneWayTarget<M>,
    {
        if self.endpoint.system_ref().is_fully_shutdown() {
            return Err(SendError::SystemShutdown);
        }
        target.try_send_one_way(Some(self.endpoint.sender_addr()), self.priority, self.msg)
    }

    /// Synchronously enqueues a one-way (`tell`) message into `target`,
    /// blocking the calling OS thread up to `timeout` if `target`'s bounded
    /// mailbox or remote write queue is full.
    ///
    /// Wakes immediately on space release, target exit (`ActorStopped` /
    /// `ProxyUnreachable`), system shutdown (`SystemShutdown`), or `timeout`
    /// (honoring `MockClock` deterministically when configured).
    pub fn send_blocking_timeout<T>(self, target: &T, timeout: Duration) -> Result<(), SendError>
    where
        M: Send + 'static,
        T: OneWayTarget<M>,
    {
        let sys = self.endpoint.system_ref();
        if sys.is_fully_shutdown() {
            return Err(SendError::SystemShutdown);
        }
        if self.endpoint.is_endpoint_closed() {
            return Err(SendError::ActorStopped);
        }
        target.send_one_way_blocking_timeout(
            Some(self.endpoint.sender_addr()),
            self.priority,
            self.msg,
            sys,
            timeout,
        )
    }

    /// Synchronously dispatches a typed request (`ask`) and returns a
    /// [`BlockingRequestHandle<'c, T::Reply>`]. Call `.receive()` on the handle
    /// to block for the reply.
    pub fn request<T>(
        self,
        target: &T,
        timeout: impl Into<Timeout>,
    ) -> BlockingRequestHandle<'c, T::Reply>
    where
        M: Send + 'static,
        T: RequestTarget<M>,
    {
        let timeout = timeout.into();
        let sys = self.endpoint.system_ref();
        if sys.is_fully_shutdown() || self.endpoint.is_endpoint_closed() {
            return BlockingRequestHandle::immediate_err(RequestError::SystemShutdown);
        }

        let target_addr = target.target_addr();
        let timeout_deadline = match timeout {
            Timeout::Duration(dur) => sys.clock().now().checked_add(dur),
            Timeout::Infinite => None,
        };

        let requester = self.endpoint.requester_cell();
        let keepalive = self.endpoint.acquire_keepalive();
        #[cfg(feature = "remote")]
        let mid_res = {
            let expected_nonce = target
                .try_remote_pcb()
                .and_then(|pcb| pcb.bound_peer_nonce());
            requester.allocate_with_nonce(
                QuotaClass::User,
                Some(target_addr.node_id),
                expected_nonce,
                keepalive,
            )
        };
        #[cfg(not(feature = "remote"))]
        let mid_res = requester.allocate(QuotaClass::User, Some(target_addr.node_id), keepalive);
        let mid = match mid_res {
            Ok(id) => id,
            Err(err) => return BlockingRequestHandle::immediate_err(err),
        };

        let priority = self.priority;
        let reply_route = self
            .endpoint
            .make_reply_route(mid, Some(target_addr), priority);

        struct SingleBlockingSlotGuard<'a> {
            requester: &'a LocalRequesterCell,
            mid: Option<MessageId>,
        }
        impl Drop for SingleBlockingSlotGuard<'_> {
            fn drop(&mut self) {
                if let Some(id) = self.mid.take() {
                    self.requester.cancel(id);
                }
            }
        }
        let mut slot_guard = SingleBlockingSlotGuard {
            requester,
            mid: Some(mid),
        };

        if let Err((req_err, mut unsent_route)) = target.try_push_request(
            Some(self.endpoint.sender_addr()),
            reply_route,
            mid,
            priority,
            self.msg,
        ) {
            if let Some(ref mut route) = unsent_route {
                route.defuse();
            }
            drop(slot_guard);
            return BlockingRequestHandle::immediate_err(req_err);
        }
        if let Some(deadline) = timeout_deadline {
            let sched = self.endpoint.schedule_timeout(mid, priority, deadline);
            requester.attach_timeout(mid, sched);
        }
        let _ = slot_guard.mid.take();

        BlockingRequestHandle::pending(
            self.endpoint,
            mid,
            #[cfg(feature = "remote")]
            target.remote_reply_decoder(),
        )
    }

    /// Synchronous scatter-gather fan-out request across a slice of targets
    /// (`&[ActorRef<P>]` or `&[RequestRecipient<M, R>]`).
    ///
    /// Atomically pre-allocates `targets.len()` pending slots before sending
    /// any message; if quota is insufficient, rolls back every reservation with
    /// zero partial dispatches.
    pub fn fan_out_request<T>(
        self,
        targets: &[T],
        timeout: impl Into<Timeout>,
    ) -> BlockingFanOutRequest<'c, T::Reply>
    where
        M: Clone + Send + 'static,
        T: RequestTarget<M>,
    {
        if targets.is_empty() {
            return BlockingFanOutRequest::empty();
        }
        let timeout = timeout.into();
        let sys = self.endpoint.system_ref();
        if sys.is_fully_shutdown() || self.endpoint.is_endpoint_closed() {
            return BlockingFanOutRequest::immediate_err(RequestError::SystemShutdown);
        }

        let timeout_deadline = match timeout {
            Timeout::Duration(dur) => sys.clock().now().checked_add(dur),
            Timeout::Infinite => None,
        };

        let requester = self.endpoint.requester_cell();

        // RAII guard cancels ALL pre-allocated AND already-dispatched slots if
        // `M::clone()` or `RequestMessage::into_protocol()` panics mid-loop!
        struct BlockingFanOutGuard<'a, R: Send + 'static> {
            requester: &'a crate::actor::context::LocalRequesterCell,
            unassigned: SmallFanOutIds,
            dispatched: Vec<BlockingFanOutSlot<R>>,
            committed: bool,
        }
        impl<R: Send + 'static> Drop for BlockingFanOutGuard<'_, R> {
            fn drop(&mut self) {
                if self.committed {
                    return;
                }
                while let Some(mid) = self.unassigned.pop_front() {
                    self.requester.cancel(mid);
                }
                for slot in self.dispatched.drain(..) {
                    if let BlockingFanOutSlot::Pending { message_id, .. } = slot {
                        self.requester.cancel(message_id);
                    }
                }
            }
        }

        let mut guard = BlockingFanOutGuard::<T::Reply> {
            requester,
            unassigned: SmallFanOutIds::with_capacity(targets.len()),
            dispatched: Vec::with_capacity(targets.len()),
            committed: false,
        };
        for target in targets {
            let target_addr = target.target_addr();
            let keepalive = self.endpoint.acquire_keepalive();
            #[cfg(feature = "remote")]
            let alloc_res = {
                let expected_nonce = target
                    .try_remote_pcb()
                    .and_then(|pcb| pcb.bound_peer_nonce());
                requester.allocate_with_nonce(
                    QuotaClass::User,
                    Some(target_addr.node_id),
                    expected_nonce,
                    keepalive,
                )
            };
            #[cfg(not(feature = "remote"))]
            let alloc_res =
                requester.allocate(QuotaClass::User, Some(target_addr.node_id), keepalive);
            match alloc_res {
                Ok(mid) => guard.unassigned.push_back(mid),
                Err(err) => {
                    drop(guard);
                    return BlockingFanOutRequest::immediate_err(err);
                }
            }
        }

        let priority = self.priority;
        let sender = Some(self.endpoint.sender_addr());
        let last_idx = targets.len() - 1;
        let mut msg_opt = Some(self.msg);
        let mut timeout_mids = if timeout_deadline.is_some() {
            Some(SmallFanOutIds::with_capacity(targets.len()))
        } else {
            None
        };

        for (idx, target) in targets.iter().enumerate() {
            let target_addr = target.target_addr();
            let req_msg = if idx == last_idx {
                msg_opt.take().expect("last target consumes msg")
            } else {
                msg_opt.as_ref().expect("msg still present").clone()
            };
            let mid = guard
                .unassigned
                .pop_front()
                .expect("allocated slot present");
            let reply_route = self
                .endpoint
                .make_reply_route(mid, Some(target_addr), priority);

            struct SingleSlotGuard<'a> {
                requester: &'a crate::actor::context::LocalRequesterCell,
                mid: Option<MessageId>,
            }
            impl Drop for SingleSlotGuard<'_> {
                fn drop(&mut self) {
                    if let Some(id) = self.mid.take() {
                        self.requester.cancel(id);
                    }
                }
            }
            let mut single_guard = SingleSlotGuard {
                requester,
                mid: Some(mid),
            };

            if let Err((req_err, mut unsent_route)) =
                target.try_push_request(sender, reply_route, mid, priority, req_msg)
            {
                if let Some(ref mut route) = unsent_route {
                    route.defuse();
                }
                drop(single_guard);
                guard
                    .dispatched
                    .push(BlockingFanOutSlot::ImmediateErr(Some(req_err)));
                continue;
            }

            let committed_mid = single_guard.mid.take().expect("mid still armed");
            if let Some(ref mut mids) = timeout_mids {
                mids.push_back(committed_mid);
            }
            guard.dispatched.push(BlockingFanOutSlot::Pending {
                message_id: committed_mid,
                #[cfg(feature = "remote")]
                remote_decoder: target.remote_reply_decoder(),
                #[cfg(not(feature = "remote"))]
                _reply: PhantomData,
            });
        }

        // Schedule ONE shared timeout timer across all dispatched slots (`REQ-P2`).
        let shared_timeout = if let Some(deadline) = timeout_deadline
            && let Some(mids) = timeout_mids
            && !mids.is_empty()
        {
            Some(
                self.endpoint
                    .schedule_fan_out_timeout(mids, priority, deadline),
            )
        } else {
            None
        };

        guard.committed = true;
        let slots = std::mem::take(&mut guard.dispatched);
        BlockingFanOutRequest::from_slots(self.endpoint, slots, shared_timeout)
    }
}

/// Timed mail builder for blocking endpoints returned by
/// [`BlockingMailBuilder::delay`] or [`BlockingMailBuilder::at`].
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
/// struct Echo(u32);
///
/// #[derive(Protocol, Debug)]
/// #[protocol(name = "doctest.blocking.delayed")]
/// enum EchoProto {
///     #[request(reply = u32)]
///     Echo(Echo),
/// }
///
/// struct EchoActor;
/// impl Actor for EchoActor { type Protocol = EchoProto; }
/// impl EchoProtoHandler for EchoActor {
///     fn handle_echo(&mut self, _ctx: &mut Context<Self>, msg: Echo) -> u32 {
///         msg.0
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// let target = sys.block_on(sys.spawn_ready(EchoActor)).unwrap();
/// {
///     let scoped = sys.scoped();
///     let req = scoped
///         .mail(Echo(77))
///         .delay(Duration::from_millis(5))
///         .request(&target, Duration::from_secs(5));
///     assert_eq!(req.receive().unwrap(), 77);
/// }
/// drop(target);
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
pub struct BlockingDelayedMailBuilder<'c, M> {
    endpoint: &'c dyn BlockingMailEndpoint,
    priority: Priority,
    deadline: Option<Instant>,
    weak_receiver: bool,
    weak_self: bool,
    msg: M,
}

impl<'c, M> BlockingDelayedMailBuilder<'c, M> {
    /// Elevates this delayed message to [`Priority::High`].
    #[inline]
    pub fn urgent(mut self) -> Self {
        self.priority = Priority::High;
        self
    }

    /// Downgrades the receiver reference to weak until delivery fires.
    #[inline]
    pub fn weak_receiver(mut self) -> Self {
        self.weak_receiver = true;
        self
    }

    /// Downgrades the sender keepalive to weak until delivery fires.
    #[inline]
    pub fn weak_self(mut self) -> Self {
        self.weak_self = true;
        self
    }

    /// Schedules a delayed one-way (`tell`) message on the system `Clock`.
    pub fn send<T>(self, target: &T) -> Result<Scheduled, SendError>
    where
        M: Send + 'static,
        T: OneWayTarget<M>,
    {
        let sys = self.endpoint.system_ref();
        if sys.is_fully_shutdown() {
            return Err(SendError::SystemShutdown);
        }
        let Some(deadline) = self.deadline else {
            return Ok(Scheduled::cancelled());
        };

        let sender_keepalive = if self.weak_self || self.endpoint.is_endpoint_closed() {
            None
        } else {
            self.endpoint.acquire_keepalive()
        };
        let sender = Some(self.endpoint.sender_addr());
        let priority = self.priority;
        let msg = self.msg;
        let target_addr = target.target_addr();
        let clock = sys.clock();

        let sched = if self.weak_receiver {
            let weak_target = target.downgrade_one_way();
            clock.schedule(
                deadline,
                Box::new(move || {
                    let _keep = sender_keepalive;
                    if let Some(strong_target) = weak_target.upgrade() {
                        if let Err(err) = strong_target.try_send_one_way(sender, priority, msg) {
                            log::trace!("blocking delayed dead-letter to {target_addr}: {err}");
                        }
                    } else {
                        log::trace!(
                            "blocking delayed dead-letter to {target_addr}: receiver already gone"
                        );
                    }
                }),
            )
        } else {
            let strong_target = target.clone();
            clock.schedule(
                deadline,
                Box::new(move || {
                    let _keep = sender_keepalive;
                    if let Err(err) = strong_target.try_send_one_way(sender, priority, msg) {
                        log::trace!("blocking delayed dead-letter to {target_addr}: {err}");
                    }
                }),
            )
        };
        Ok(sched)
    }

    /// Schedules a delayed request (`ask`) on the system `Clock` and returns a
    /// [`BlockingRequestHandle<'c, T::Reply>`].
    pub fn request<T>(
        self,
        target: &T,
        timeout: impl Into<Timeout>,
    ) -> BlockingRequestHandle<'c, T::Reply>
    where
        M: Send + 'static,
        T: RequestTarget<M>,
    {
        let timeout = timeout.into();
        let sys = self.endpoint.system_ref();
        if sys.is_fully_shutdown() || self.endpoint.is_endpoint_closed() {
            return BlockingRequestHandle::immediate_err(RequestError::SystemShutdown);
        }
        let Some(deadline) = self.deadline else {
            return BlockingRequestHandle::immediate_err(RequestError::Failed(
                crate::error::ActorError::with_message(
                    crate::error::ErrorCode::InvalidArgument,
                    "delayed request deadline overflowed Instant",
                ),
            ));
        };

        let msg = self.msg;
        let target_addr = target.target_addr();
        let timeout_deadline = match timeout {
            Timeout::Duration(dur) => deadline.checked_add(dur),
            Timeout::Infinite => None,
        };

        let requester = self.endpoint.requester_cell();
        let keepalive = if self.weak_self {
            None
        } else {
            self.endpoint.acquire_keepalive()
        };
        #[cfg(feature = "remote")]
        let mid_res = {
            let expected_nonce = target
                .try_remote_pcb()
                .and_then(|pcb| pcb.bound_peer_nonce());
            requester.allocate_with_nonce(
                QuotaClass::Scheduled,
                Some(target_addr.node_id),
                expected_nonce,
                keepalive,
            )
        };
        #[cfg(not(feature = "remote"))]
        let mid_res =
            requester.allocate(QuotaClass::Scheduled, Some(target_addr.node_id), keepalive);
        let mid = match mid_res {
            Ok(id) => id,
            Err(err) => return BlockingRequestHandle::immediate_err(err),
        };

        // RAII guard ensures `mid` (Scheduled quota, keepalive, and any attached
        // delivery timer) is rolled back if a custom `Clock::schedule` panics (`BLK-B3`).
        struct DelayedBlockingSlotGuard<'a> {
            requester: &'a LocalRequesterCell,
            mid: Option<MessageId>,
        }
        impl Drop for DelayedBlockingSlotGuard<'_> {
            fn drop(&mut self) {
                if let Some(id) = self.mid.take() {
                    self.requester.cancel(id);
                }
            }
        }
        let mut slot_guard = DelayedBlockingSlotGuard {
            requester,
            mid: Some(mid),
        };

        let priority = self.priority;
        let sender = Some(self.endpoint.sender_addr());
        let clock = sys.clock();
        // Keep the reply route dormant until the delivery timer actually fires
        // so early cancel or `ActorSystem::shutdown()` (`clk.stop()`) never
        // bounces a spurious `ReceiverDown` (`REQ-B1`).
        let dormant_route = self
            .endpoint
            .make_reply_route(mid, Some(target_addr), priority)
            .into_dormant();

        let delivery_sched = if self.weak_receiver {
            let weak_target = target.downgrade_request();
            clock.schedule(
                deadline,
                Box::new(move || {
                    let reply_route = dormant_route.arm();
                    if let Some(strong_target) = weak_target.upgrade() {
                        if let Err((req_err, Some(route))) =
                            strong_target.try_push_request(sender, reply_route, mid, priority, msg)
                        {
                            route.fail_request(req_err);
                        }
                    } else {
                        reply_route.fail_request(RequestError::ReceiverDown);
                    }
                }),
            )
        } else {
            let strong_target = target.clone();
            clock.schedule(
                deadline,
                Box::new(move || {
                    let reply_route = dormant_route.arm();
                    if let Err((req_err, Some(route))) =
                        strong_target.try_push_request(sender, reply_route, mid, priority, msg)
                    {
                        route.fail_request(req_err);
                    }
                }),
            )
        };
        requester.attach_delivery_timer(mid, delivery_sched);

        if let Some(timeout_deadline) = timeout_deadline {
            let timeout_sched = self
                .endpoint
                .schedule_timeout(mid, priority, timeout_deadline);
            requester.attach_timeout(mid, timeout_sched);
        }

        // Re-check `is_fully_shutdown()` after attaching timers so a delayed
        // request racing with `clk.stop() + SYS_SHUTDOWN + fail_all_pending`
        // never hangs forever on cancelled timers (`REQ-B1`).
        if sys.is_fully_shutdown() {
            drop(slot_guard);
            return BlockingRequestHandle::immediate_err(RequestError::SystemShutdown);
        }

        let _ = slot_guard.mid.take();
        BlockingRequestHandle::pending(
            self.endpoint,
            mid,
            #[cfg(feature = "remote")]
            target.remote_reply_decoder(),
        )
    }
}
