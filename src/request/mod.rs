//! Zero-oneshot request-response engine, mail builders ([`MailBuilder`],
//! [`DelayedMailBuilder`], [`AnonMailBuilder`], [`anon_mail`]), [`RequestFuture`],
//! and [`ResponsePromise`].

use std::marker::PhantomData;
use std::time::{Duration, Instant};

use crate::actor::context::LocalRequesterCell;
use crate::actor::recipient::RequestTargetSealed;
use crate::actor::{OneWayTarget, RequestTarget};
use crate::error::{RequestError, SendError};
use crate::id::{ActorAddr, Timeout};
use crate::mailbox::{Priority, ResponseEnvelope};
use crate::request::pending::QuotaClass;
use crate::request::promise::{LocalActorReplySink, RawReplyRoute};
use crate::runtime::control_block::{LocalStrongKeepalive, LocalWeakHeader};
use crate::runtime::{ActorSystem, Scheduled};

pub(crate) mod fan_out;
pub(crate) mod future;
pub(crate) mod message_id;
pub(crate) mod pending;
pub(crate) mod promise;

pub use fan_out::{AsyncFanOutRequest, BlockingFanOutRequest};
pub use future::RequestFuture;
pub use message_id::MessageId;
pub use promise::ResponsePromise;

/// Sender-bound mail builder created via `ctx.mail(msg)` (and later
/// `blocking_ctx.mail`, `client.mail`, `scoped.mail`).
///
/// Supports priority selection (`.urgent()`), timed delivery (`.delay(d)` /
/// `.at(tp)` with `.weak_receiver()` / `.weak_self()`), immediate `.send(&who)`,
/// and zero-oneshot `.request(&who, timeout)`.
pub struct MailBuilder<'c, M> {
    sender: Option<ActorAddr>,
    system: Option<&'c ActorSystem>,
    sender_header: Option<&'c LocalWeakHeader>,
    priority: Priority,
    msg: M,
    _lifetime: PhantomData<&'c ()>,
}

impl<'c, M> MailBuilder<'c, M> {
    #[inline]
    pub(crate) fn new(sender: Option<ActorAddr>, system: Option<&'c ActorSystem>, msg: M) -> Self {
        Self {
            sender,
            system,
            sender_header: None,
            priority: Priority::Normal,
            msg,
            _lifetime: PhantomData,
        }
    }

    #[inline]
    pub(crate) fn new_actor(
        sender: ActorAddr,
        system: &'c ActorSystem,
        sender_header: &'c LocalWeakHeader,
        msg: M,
    ) -> Self {
        Self {
            sender: Some(sender),
            system: Some(system),
            sender_header: Some(sender_header),
            priority: Priority::Normal,
            msg,
            _lifetime: PhantomData,
        }
    }

    /// Elevates this message to [`Priority::High`], preempting `Normal` messages
    /// in the receiver's mailbox (responses inherit this priority).
    #[inline]
    pub fn urgent(mut self) -> Self {
        self.priority = Priority::High;
        self
    }

    /// Converts this mail builder into a timed [`DelayedMailBuilder`] scheduled
    /// to enqueue after `delay` according to the system `Clock`.
    ///
    /// By default, both sender and receiver are kept strongly alive until the
    /// timer fires (matching CAF `mailer.delay()`). Use `.weak_receiver()` and
    /// `.weak_self()` to explicitly downgrade either reference.
    #[inline]
    pub fn delay(self, delay: Duration) -> DelayedMailBuilder<'c, M> {
        let sys = self
            .system
            .expect("MailBuilder::delay requires a live ActorSystem context");
        let deadline = sys.clock().now().checked_add(delay);
        DelayedMailBuilder {
            sender: self.sender,
            system: sys,
            sender_header: self.sender_header,
            priority: self.priority,
            deadline,
            weak_receiver: false,
            weak_self: false,
            msg: self.msg,
            _lifetime: PhantomData,
        }
    }

    /// Converts this mail builder into a timed [`DelayedMailBuilder`] scheduled
    /// to enqueue at monotonic `deadline` according to the system `Clock`.
    #[inline]
    pub fn at(self, deadline: Instant) -> DelayedMailBuilder<'c, M> {
        let sys = self
            .system
            .expect("MailBuilder::at requires a live ActorSystem context");
        DelayedMailBuilder {
            sender: self.sender,
            system: sys,
            sender_header: self.sender_header,
            priority: self.priority,
            deadline: Some(deadline),
            weak_receiver: false,
            weak_self: false,
            msg: self.msg,
            _lifetime: PhantomData,
        }
    }

    /// Synchronously enqueues a one-way (`tell`) message into `target`
    /// (`ActorRef<P>` or narrowed [`crate::Recipient<M>`]).
    ///
    /// Only types implementing [`crate::OneWayMessage<P>`] (or matching
    /// [`crate::Recipient<M>`]) compile here — `#[request]` structs
    /// intentionally fail at compile time if passed to `.send()`.
    #[inline]
    pub fn send<T>(self, target: &T) -> Result<(), SendError>
    where
        M: Send + 'static,
        T: OneWayTarget<M>,
    {
        if self.system.is_some_and(ActorSystem::is_fully_shutdown) {
            return Err(SendError::SystemShutdown);
        }
        target.try_send_one_way(self.sender, self.priority, self.msg)
    }

    /// Asynchronously enqueues a one-way (`tell`) message into `target`,
    /// waiting for capacity if `target`'s bounded mailbox or remote write queue
    /// is full.
    ///
    /// - Fast path: zero extra allocations when capacity is immediately available.
    /// - Inside an Event Actor's async handler, awaiting this future stays
    ///   multiplexed by `poll_with_3way_dispatch`, so incoming `Response`
    ///   envelopes and `Kill` signals are never stalled while waiting for space.
    /// - Wakes immediately with `ActorStopped`, `ProxyUnreachable`, or
    ///   `SystemShutdown` if the target stops or the system shuts down.
    pub async fn send_async<T>(self, target: &T) -> Result<(), SendError>
    where
        M: Send + 'static,
        T: OneWayTarget<M>,
    {
        if self.system.is_some_and(ActorSystem::is_fully_shutdown) {
            return Err(SendError::SystemShutdown);
        }
        target
            .send_one_way_timeout(self.sender, self.priority, self.msg, self.system, None)
            .await
    }

    /// Bounded-wait variant of [`Self::send_async`]: returns
    /// `Err(SendError::MailboxFull)` (local) or `Err(SendError::WriteQueueFull)`
    /// (remote) if capacity does not become available within `timeout`
    /// according to the system `Clock`.
    pub async fn send_timeout<T>(self, target: &T, timeout: Duration) -> Result<(), SendError>
    where
        M: Send + 'static,
        T: OneWayTarget<M>,
    {
        if self.system.is_some_and(ActorSystem::is_fully_shutdown) {
            return Err(SendError::SystemShutdown);
        }
        target
            .send_one_way_timeout(
                self.sender,
                self.priority,
                self.msg,
                self.system,
                Some(timeout),
            )
            .await
    }

    /// Synchronously dispatches a typed request (`ask`) into `target`
    /// (`ActorRef<P>` or narrowed [`crate::RequestRecipient<M, R>`]) and returns
    /// a zero-`oneshot`, non-escaping [`RequestFuture<'c, T::Reply>`].
    ///
    /// - Enforces per-endpoint (`1,024`) and system-wide (`65,536`) pending
    ///   quotas before allocating a [`MessageId`].
    /// - Holds a strong keepalive on the requesting actor until the response,
    ///   error, timeout, or `RequestFuture::drop` completes the slot.
    /// - On immediate synchronous enqueue failure (e.g. `ActorStopped`,
    ///   `MailboxFull`, `SystemShutdown`), immediately rolls back the pending
    ///   slot and quota and resolves to the exact mapped [`RequestError`].
    pub fn request<T>(self, target: &T, timeout: impl Into<Timeout>) -> RequestFuture<'c, T::Reply>
    where
        M: Send + 'static,
        T: RequestTarget<M>,
    {
        let timeout = timeout.into();
        let Some(sys) = self.system else {
            return RequestFuture::immediate_err(RequestError::SystemShutdown);
        };
        if sys.is_fully_shutdown() {
            return RequestFuture::immediate_err(RequestError::SystemShutdown);
        }
        let Some(sender_header) = self.sender_header else {
            return RequestFuture::immediate_err(RequestError::SystemShutdown);
        };
        let requester = sender_header.get_or_init_requester(sys);

        let target_addr = target.target_addr();
        let timeout_deadline = match timeout {
            Timeout::Duration(dur) => sys.clock().now().checked_add(dur),
            Timeout::Infinite => None,
        };

        let keepalive = sender_header.acquire_host_strong_keepalive();
        #[cfg(feature = "remote")]
        let mid_res = {
            let expected_nonce = target
                .try_remote_pcb()
                .and_then(|pcb| pcb.bound_peer_nonce());
            requester.allocate_with_nonce(
                QuotaClass::User,
                Some(target_addr.node_id),
                expected_nonce,
                Some(keepalive),
            )
        };
        #[cfg(not(feature = "remote"))]
        let mid_res =
            requester.allocate(QuotaClass::User, Some(target_addr.node_id), Some(keepalive));
        let mid = match mid_res {
            Ok(id) => id,
            Err(err) => return RequestFuture::immediate_err(err),
        };

        let priority = self.priority;
        let reply_route = RawReplyRoute::new(LocalActorReplySink::new(
            sender_header.clone(),
            mid,
            self.sender,
            Some(target_addr),
            priority,
        ));

        struct SingleReqSlotGuard<'a> {
            requester: &'a LocalRequesterCell,
            mid: Option<MessageId>,
        }
        impl Drop for SingleReqSlotGuard<'_> {
            fn drop(&mut self) {
                if let Some(id) = self.mid.take() {
                    self.requester.cancel(id);
                }
            }
        }
        let mut slot_guard = SingleReqSlotGuard {
            requester,
            mid: Some(mid),
        };

        if let Err((req_err, mut unsent_route)) =
            target.try_push_request(self.sender, reply_route, mid, priority, self.msg)
        {
            if let Some(ref mut route) = unsent_route {
                route.defuse();
            }
            drop(slot_guard);
            return RequestFuture::immediate_err(req_err);
        }
        if let Some(deadline) = timeout_deadline {
            let clock = sys.clock();
            let timeout_header = sender_header.clone();
            let sched = clock.schedule(
                deadline,
                Box::new(move || {
                    let _ = timeout_header.push_response_if_open(ResponseEnvelope::new(
                        mid,
                        None,
                        priority,
                        Err(RequestError::Timeout),
                    ));
                }),
            );
            requester.attach_timeout(mid, sched);
        }
        let _ = slot_guard.mid.take();

        RequestFuture::pending(
            requester,
            mid,
            #[cfg(feature = "remote")]
            target.remote_reply_decoder(),
        )
    }

    /// Scatter-gather fan-out request across a slice of targets
    /// (`&[ActorRef<P>]` or `&[RequestRecipient<M, R>]`).
    ///
    /// Atomically pre-allocates `targets.len()` slots in this actor's
    /// `PendingTable` before sending any message; if per-endpoint or
    /// system-wide pending quota is insufficient, rolls back every reservation
    /// with zero partial dispatches and returns
    /// `Err(RequestError::TooManyPendingRequests)` upon awaiting.
    pub fn fan_out_request<T>(
        self,
        targets: &[T],
        timeout: impl Into<Timeout>,
    ) -> AsyncFanOutRequest<'c, T::Reply>
    where
        M: Clone + Send + 'static,
        T: RequestTarget<M>,
    {
        if targets.is_empty() {
            return AsyncFanOutRequest::empty();
        }
        let timeout = timeout.into();
        let Some(sys) = self.system else {
            return AsyncFanOutRequest::immediate_err(RequestError::SystemShutdown);
        };
        if sys.is_fully_shutdown() {
            return AsyncFanOutRequest::immediate_err(RequestError::SystemShutdown);
        }
        let Some(sender_header) = self.sender_header else {
            return AsyncFanOutRequest::immediate_err(RequestError::SystemShutdown);
        };
        let requester = sender_header.get_or_init_requester(sys);

        let timeout_deadline = match timeout {
            Timeout::Duration(dur) => sys.clock().now().checked_add(dur),
            Timeout::Infinite => None,
        };

        // RAII guard ensures any pre-allocated slots are cancelled if `M::clone()`
        // or `RequestMessage::into_protocol()` panics mid-dispatch, using a
        // stack-inline buffer for `<= 16` targets (`REQ-P2`).
        struct AllocatedRollback<'a> {
            requester: &'a crate::actor::context::LocalRequesterCell,
            ids: crate::request::fan_out::SmallFanOutIds,
        }
        impl Drop for AllocatedRollback<'_> {
            fn drop(&mut self) {
                while let Some(mid) = self.ids.pop_front() {
                    self.requester.cancel(mid);
                }
            }
        }

        // 1. Atomic quota pre-allocation: reserve ALL `targets.len()` slots first.
        let mut allocated = AllocatedRollback {
            requester,
            ids: crate::request::fan_out::SmallFanOutIds::with_capacity(targets.len()),
        };
        for target in targets {
            let target_addr = target.target_addr();
            let keepalive = sender_header.acquire_host_strong_keepalive();
            #[cfg(feature = "remote")]
            let alloc_res = {
                let expected_nonce = target
                    .try_remote_pcb()
                    .and_then(|pcb| pcb.bound_peer_nonce());
                requester.allocate_with_nonce(
                    QuotaClass::User,
                    Some(target_addr.node_id),
                    expected_nonce,
                    Some(keepalive),
                )
            };
            #[cfg(not(feature = "remote"))]
            let alloc_res =
                requester.allocate(QuotaClass::User, Some(target_addr.node_id), Some(keepalive));
            match alloc_res {
                Ok(mid) => allocated.ids.push_back(mid),
                Err(err) => {
                    drop(allocated);
                    return AsyncFanOutRequest::immediate_err(err);
                }
            }
        }

        // 2. Dispatch to every target (cloning for 0..N-1 and moving for N-1).
        let priority = self.priority;
        let sender = self.sender;
        let last_idx = targets.len() - 1;
        let mut msg_opt = Some(self.msg);
        let mut fan_out = AsyncFanOutRequest::with_capacity(targets.len());
        let mut timeout_mids = if timeout_deadline.is_some() {
            Some(crate::request::fan_out::SmallFanOutIds::with_capacity(
                targets.len(),
            ))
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
            let mid = allocated.ids.pop_front().expect("allocated slot present");
            let reply_route = RawReplyRoute::new(LocalActorReplySink::new(
                sender_header.clone(),
                mid,
                sender,
                Some(target_addr),
                priority,
            ));

            // Keep `mid` guarded if `try_push_request` (`into_protocol`) panics before returning.
            struct ActiveSlotGuard<'a> {
                requester: &'a LocalRequesterCell,
                mid: Option<MessageId>,
            }
            impl Drop for ActiveSlotGuard<'_> {
                fn drop(&mut self) {
                    if let Some(id) = self.mid.take() {
                        self.requester.cancel(id);
                    }
                }
            }
            let mut slot_guard = ActiveSlotGuard {
                requester,
                mid: Some(mid),
            };

            if let Err((req_err, mut unsent_route)) =
                target.try_push_request(sender, reply_route, mid, priority, req_msg)
            {
                if let Some(ref mut route) = unsent_route {
                    route.defuse();
                }
                drop(slot_guard);
                fan_out.push_actor_slot(RequestFuture::immediate_err(req_err));
                continue;
            }

            let committed_mid = slot_guard.mid.take().expect("mid still armed");
            if let Some(ref mut mids) = timeout_mids {
                mids.push_back(committed_mid);
            }
            fan_out.push_actor_slot(RequestFuture::pending(
                requester,
                committed_mid,
                #[cfg(feature = "remote")]
                target.remote_reply_decoder(),
            ));
        }

        // Schedule ONE shared timeout timer for all dispatched fan-out slots
        // instead of `N` individual timers (`REQ-P2`: cuts `2*(N-1)` heap
        // allocations and `N-1` timing-wheel locks/cancels per fan-out).
        if let Some(deadline) = timeout_deadline
            && let Some(mut mids) = timeout_mids
            && !mids.is_empty()
        {
            let clock = sys.clock();
            let timeout_header = sender_header.clone();
            let sched = clock.schedule(
                deadline,
                Box::new(move || {
                    if timeout_header.is_closed() {
                        return;
                    }
                    let req_opt = timeout_header.requester();
                    while let Some(mid) = mids.pop_front() {
                        if req_opt.is_none_or(|r| r.is_slot_pending(mid)) {
                            let _ = timeout_header.push_response_if_open(ResponseEnvelope::new(
                                mid,
                                None,
                                priority,
                                Err(RequestError::Timeout),
                            ));
                        }
                    }
                }),
            );
            fan_out.set_shared_timeout(sched);
        }

        fan_out
    }
}

/// Timed mail builder returned by [`MailBuilder::delay`] or [`MailBuilder::at`].
///
/// Default retention semantics match CAF: both sender and receiver hold strong
/// keepalive references until the timer fires (or is cancelled). Call
/// [`Self::weak_receiver`] and/or [`Self::weak_self`] to opt into weak retention
/// (e.g. for periodic self-ticks that must not prevent `Unreachable` GC).
pub struct DelayedMailBuilder<'c, M> {
    sender: Option<ActorAddr>,
    system: &'c ActorSystem,
    sender_header: Option<&'c LocalWeakHeader>,
    priority: Priority,
    deadline: Option<Instant>,
    weak_receiver: bool,
    weak_self: bool,
    msg: M,
    _lifetime: PhantomData<&'c ()>,
}

impl<'c, M> DelayedMailBuilder<'c, M> {
    /// Elevates the delayed message to [`Priority::High`].
    #[inline]
    pub fn urgent(mut self) -> Self {
        self.priority = Priority::High;
        self
    }

    /// Downgrades the receiver reference to a weak handle so the pending timer
    /// does not prevent the target from exiting with `ExitReason::Unreachable`.
    #[inline]
    pub fn weak_receiver(mut self) -> Self {
        self.weak_receiver = true;
        self
    }

    /// Downgrades the sender keepalive to weak so this pending timer does not
    /// prevent the sending actor from exiting with `ExitReason::Unreachable`.
    #[inline]
    pub fn weak_self(mut self) -> Self {
        self.weak_self = true;
        self
    }

    /// Schedules this one-way (`tell`) message on the system `Clock`, returning
    /// a cancellable [`Scheduled`] handle.
    pub fn send<T>(self, target: &T) -> Result<Scheduled, SendError>
    where
        M: Send + 'static,
        T: OneWayTarget<M>,
    {
        if self.system.is_fully_shutdown() {
            return Err(SendError::SystemShutdown);
        }
        let Some(deadline) = self.deadline else {
            return Ok(Scheduled::cancelled());
        };

        let sender_keepalive: Option<LocalStrongKeepalive> = if self.weak_self {
            None
        } else {
            self.sender_header
                .filter(|h| !h.is_closed())
                .map(LocalWeakHeader::acquire_host_strong_keepalive)
        };

        let sender = self.sender;
        let priority = self.priority;
        let msg = self.msg;
        let target_addr = target.target_addr();
        let clock = self.system.clock();

        let scheduled = if self.weak_receiver {
            let weak_target = target.downgrade_one_way();
            clock.schedule(
                deadline,
                Box::new(move || {
                    let _keep_sender = sender_keepalive;
                    if let Some(strong_target) = weak_target.upgrade() {
                        if let Err(err) = strong_target.try_send_one_way(sender, priority, msg) {
                            log::trace!("delayed dead-letter to {target_addr}: {err}");
                        }
                    } else {
                        log::trace!("delayed dead-letter to {target_addr}: receiver already gone");
                    }
                }),
            )
        } else {
            let strong_target = target.clone();
            clock.schedule(
                deadline,
                Box::new(move || {
                    let _keep_sender = sender_keepalive;
                    if let Err(err) = strong_target.try_send_one_way(sender, priority, msg) {
                        log::trace!("delayed dead-letter to {target_addr}: {err}");
                    }
                }),
            )
        };

        Ok(scheduled)
    }

    /// Schedules a delayed typed request (`ask`) on the system `Clock` and
    /// returns a non-escaping [`RequestFuture<'c, T::Reply>`].
    ///
    /// - When `.weak_receiver()` is set and `target` has already terminated by
    ///   delivery time, bounces [`RequestError::ReceiverDown`] back immediately
    ///   (matching CAF `actor_clock.cpp`).
    /// - If `timeout` is `Timeout::Duration(d)`, the timeout fires at
    ///   `delivery_deadline + d`.
    /// - Delayed requests are accounted against a dedicated `Scheduled` pending
    ///   quota so far-future scheduled requests cannot starve immediate user
    ///   requests from unrelated actors.
    /// - Dropping the returned `RequestFuture` before delivery cancels both
    ///   the delivery timer and timeout timer immediately.
    pub fn request<T>(self, target: &T, timeout: impl Into<Timeout>) -> RequestFuture<'c, T::Reply>
    where
        M: Send + 'static,
        T: RequestTarget<M>,
    {
        let timeout = timeout.into();
        if self.system.is_fully_shutdown() {
            return RequestFuture::immediate_err(RequestError::SystemShutdown);
        }
        let Some(deadline) = self.deadline else {
            return RequestFuture::immediate_err(RequestError::Failed(
                crate::error::ActorError::with_message(
                    crate::error::ErrorCode::InvalidArgument,
                    "delayed request deadline overflowed Instant",
                ),
            ));
        };
        let Some(sender_header) = self.sender_header else {
            return RequestFuture::immediate_err(RequestError::SystemShutdown);
        };
        let requester = sender_header.get_or_init_requester(self.system);

        // Respect `.weak_self()` on delayed requests (default holds requester strong keepalive).
        let msg = self.msg;
        let target_addr = target.target_addr();
        let timeout_deadline = match timeout {
            Timeout::Duration(dur) => deadline.checked_add(dur),
            Timeout::Infinite => None,
        };
        let keepalive = if self.weak_self {
            None
        } else {
            Some(sender_header.acquire_host_strong_keepalive())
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
            Err(err) => return RequestFuture::immediate_err(err),
        };

        // RAII guard ensures `mid` (Scheduled quota, keepalive, and any attached
        // delivery timer) is cancelled if a custom `Clock::schedule` panics (`BLK-B3`).
        struct DelayedReqSlotGuard<'a> {
            requester: &'a LocalRequesterCell,
            mid: Option<MessageId>,
        }
        impl Drop for DelayedReqSlotGuard<'_> {
            fn drop(&mut self) {
                if let Some(id) = self.mid.take() {
                    self.requester.cancel(id);
                }
            }
        }
        let mut slot_guard = DelayedReqSlotGuard {
            requester,
            mid: Some(mid),
        };

        let priority = self.priority;
        let sender = self.sender;
        let clock = self.system.clock();
        // Construct `RawReplyRoute` lazily INSIDE the timer closure ONLY when
        // delivery actually fires (`REQ-B1`):
        // - Cancelling before `deadline` avoids `Box<LocalActorReplySink>` and
        //   never pushes a spurious `ReceiverDown` envelope or wakes the actor;
        // - `ActorSystem::shutdown()` calling `clk.stop()` before
        //   `fail_all_pending(SystemShutdown)` never overwrites `SystemShutdown`
        //   with a bogus `ReceiverDown`!
        let reply_header = sender_header.clone();

        let delivery_sched = if self.weak_receiver {
            let weak_target = target.downgrade_request();
            clock.schedule(
                deadline,
                Box::new(move || {
                    let reply_route = RawReplyRoute::new(LocalActorReplySink::new(
                        reply_header,
                        mid,
                        sender,
                        Some(target_addr),
                        priority,
                    ));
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
                    let reply_route = RawReplyRoute::new(LocalActorReplySink::new(
                        reply_header,
                        mid,
                        sender,
                        Some(target_addr),
                        priority,
                    ));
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
            let timeout_header = sender_header.clone();
            let timeout_sched = clock.schedule(
                timeout_deadline,
                Box::new(move || {
                    let _ = timeout_header.push_response_if_open(ResponseEnvelope::new(
                        mid,
                        None,
                        priority,
                        Err(RequestError::Timeout),
                    ));
                }),
            );
            requester.attach_timeout(mid, timeout_sched);
        }

        // Re-check `is_fully_shutdown()` AFTER attaching timers so a delayed
        // request racing with `clk.stop() + SYS_SHUTDOWN + fail_all_pending`
        // never hangs forever on cancelled timers (`REQ-B1`).
        if self.system.is_fully_shutdown() {
            drop(slot_guard);
            return RequestFuture::immediate_err(RequestError::SystemShutdown);
        }

        let _ = slot_guard.mid.take();
        RequestFuture::pending(
            requester,
            mid,
            #[cfg(feature = "remote")]
            target.remote_reply_decoder(),
        )
    }
}

/// System-level anonymous one-way mail builder returned by [`anon_mail`].
///
/// Sets `sender = None` and works from any context (including detached Tokio
/// tasks and external threads). Intentionally supports only one-way `.send()`
/// (no `.request()`, since anonymous sends have no reply endpoint).
pub struct AnonMailBuilder<M> {
    priority: Priority,
    msg: M,
}

impl<M> AnonMailBuilder<M> {
    /// Elevates this anonymous message to [`Priority::High`].
    #[inline]
    pub fn urgent(mut self) -> Self {
        self.priority = Priority::High;
        self
    }

    /// Converts this anonymous mail builder into a timed [`AnonDelayedMailBuilder`]
    /// scheduled after `delay` on `system.clock()`.
    ///
    /// By default, the target receiver is kept strongly alive until the timer
    /// fires or is cancelled (matching [`DelayedMailBuilder`]). Call
    /// [`AnonDelayedMailBuilder::weak_receiver`] to opt into weak retention.
    #[inline]
    pub fn delay(self, system: &ActorSystem, delay: Duration) -> AnonDelayedMailBuilder<M> {
        let deadline = system.clock().now().checked_add(delay);
        AnonDelayedMailBuilder {
            system: system.internal_view(),
            priority: self.priority,
            deadline,
            weak_receiver: false,
            msg: self.msg,
        }
    }

    /// Converts this anonymous mail builder into a timed [`AnonDelayedMailBuilder`]
    /// scheduled at monotonic `deadline` on `system.clock()`.
    #[inline]
    pub fn at(self, system: &ActorSystem, deadline: Instant) -> AnonDelayedMailBuilder<M> {
        AnonDelayedMailBuilder {
            system: system.internal_view(),
            priority: self.priority,
            deadline: Some(deadline),
            weak_receiver: false,
            msg: self.msg,
        }
    }

    /// Synchronously enqueues this anonymous one-way message into `target`.
    #[inline]
    pub fn send<T>(self, target: &T) -> Result<(), SendError>
    where
        M: Send + 'static,
        T: OneWayTarget<M>,
    {
        target.try_send_one_way(None, self.priority, self.msg)
    }

    /// Asynchronously enqueues this anonymous one-way message into `target`,
    /// waiting for capacity if `target`'s bounded mailbox or remote write queue
    /// is full.
    pub async fn send_async<T>(self, target: &T) -> Result<(), SendError>
    where
        M: Send + 'static,
        T: OneWayTarget<M>,
    {
        target
            .send_one_way_timeout(None, self.priority, self.msg, None, None)
            .await
    }

    /// Bounded-wait variant of [`Self::send_async`] for anonymous sends.
    pub async fn send_timeout<T>(self, target: &T, timeout: Duration) -> Result<(), SendError>
    where
        M: Send + 'static,
        T: OneWayTarget<M>,
    {
        target
            .send_one_way_timeout(None, self.priority, self.msg, None, Some(timeout))
            .await
    }
}

/// Timed anonymous mail builder returned by [`AnonMailBuilder::delay`] or
/// [`AnonMailBuilder::at`].
///
/// Delivers a one-way message with `sender = None` on the target [`ActorSystem`]'s
/// `Clock`. By default keeps the target strongly alive until the timer fires or
/// is cancelled; call [`Self::weak_receiver`] to downgrade receiver retention.
pub struct AnonDelayedMailBuilder<M> {
    system: ActorSystem,
    priority: Priority,
    deadline: Option<Instant>,
    weak_receiver: bool,
    msg: M,
}

impl<M> AnonDelayedMailBuilder<M> {
    /// Elevates this delayed anonymous message to [`Priority::High`].
    #[inline]
    pub fn urgent(mut self) -> Self {
        self.priority = Priority::High;
        self
    }

    /// Downgrades the target receiver reference to a weak handle so this
    /// pending timer does not prevent `target` from exiting with
    /// [`crate::ExitReason::Unreachable`].
    #[inline]
    pub fn weak_receiver(mut self) -> Self {
        self.weak_receiver = true;
        self
    }

    /// Schedules this anonymous one-way (`tell`) message on `system.clock()`,
    /// returning a cancellable [`Scheduled`] handle.
    pub fn send<T>(self, target: &T) -> Result<Scheduled, SendError>
    where
        M: Send + 'static,
        T: OneWayTarget<M>,
    {
        if self.system.is_fully_shutdown() {
            return Err(SendError::SystemShutdown);
        }
        let Some(deadline) = self.deadline else {
            return Ok(Scheduled::cancelled());
        };

        let priority = self.priority;
        let msg = self.msg;
        let target_addr = target.target_addr();
        let clock = self.system.clock();

        let scheduled = if self.weak_receiver {
            let weak_target = target.downgrade_one_way();
            clock.schedule(
                deadline,
                Box::new(move || {
                    if let Some(strong_target) = weak_target.upgrade() {
                        if let Err(err) = strong_target.try_send_one_way(None, priority, msg) {
                            log::trace!("delayed anonymous dead-letter to {target_addr}: {err}");
                        }
                    } else {
                        log::trace!(
                            "delayed anonymous dead-letter to {target_addr}: receiver already gone"
                        );
                    }
                }),
            )
        } else {
            let strong_target = target.clone();
            clock.schedule(
                deadline,
                Box::new(move || {
                    if let Err(err) = strong_target.try_send_one_way(None, priority, msg) {
                        log::trace!("delayed anonymous dead-letter to {target_addr}: {err}");
                    }
                }),
            )
        };

        Ok(scheduled)
    }
}

/// Creates an anonymous one-way mail builder (`sender = None`), callable from
/// any context (including detached tasks and non-actor threads).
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
/// struct Add(i64);
/// #[derive(Debug)]
/// struct Get;
///
/// #[derive(Protocol, Debug)]
/// #[protocol(name = "doctest.request.anon_mail")]
/// enum CounterProto {
///     Add(Add),
///     #[request(reply = i64)]
///     Get(Get),
/// }
///
/// struct Counter(i64);
/// impl Actor for Counter { type Protocol = CounterProto; }
/// impl CounterProtoHandler for Counter {
///     fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: Add) {
///         self.0 += msg.0;
///     }
///     fn handle_get(&mut self, _ctx: &mut Context<Self>, _msg: Get) -> i64 {
///         self.0
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// sys.block_on(async {
///     let counter = sys.spawn_ready(Counter(0)).await.unwrap();
///     anon_mail(Add(10)).send(&counter).unwrap();
///     let client = sys.async_client();
///     let total = client
///         .mail(Get)
///         .request(&counter, Duration::from_secs(5))
///         .await
///         .unwrap();
///     assert_eq!(total, 10);
/// });
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
#[inline]
pub fn anon_mail<M>(msg: M) -> AnonMailBuilder<M> {
    AnonMailBuilder {
        priority: Priority::Normal,
        msg,
    }
}

#[cfg(all(test, feature = "macros"))]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::sync::{Notify, oneshot};

    use crate::config::ActorSystemConfig;
    use crate::error::{ExitReason, RequestError};
    use crate::id::Timeout;
    use crate::request::{ResponsePromise, anon_mail};
    use crate::runtime::ActorSystem;
    use crate::{Actor, ActorRef, Context, Protocol};

    // ── Sync Responder Protocol ──────────────────────────────────────────────

    #[derive(Debug)]
    struct Double(u32);

    #[derive(Debug)]
    struct PanicReq;

    #[derive(Debug)]
    struct HoldPromise {
        reply_gate: Option<oneshot::Receiver<u32>>,
        hold_slot: Arc<Mutex<Option<ResponsePromise<u32>>>>,
    }

    #[derive(Debug, Protocol)]
    #[protocol(name = "raf.test.req.math")]
    #[allow(dead_code)]
    enum MathProto {
        #[request(reply = u32)]
        Double(Double),
        #[request(reply = u32)]
        PanicReq(PanicReq),
        #[request(reply = u32, deferred)]
        HoldPromise(HoldPromise),
        QuitNow,
    }

    struct MathActor;

    impl Actor for MathActor {
        type Protocol = MathProto;
    }

    impl MathProtoHandler for MathActor {
        fn handle_double(&mut self, _ctx: &mut Context<Self>, msg: Double) -> u32 {
            msg.0 * 2
        }

        fn handle_panic_req(&mut self, _ctx: &mut Context<Self>, _msg: PanicReq) -> u32 {
            panic!("responder boom");
        }

        fn handle_hold_promise(
            &mut self,
            _ctx: &mut Context<Self>,
            mut msg: HoldPromise,
            promise: ResponsePromise<u32>,
        ) {
            if let Some(rx) = msg.reply_gate.take() {
                tokio::spawn(async move {
                    if let Ok(v) = rx.await {
                        promise.deliver(v);
                    }
                });
            } else {
                *msg.hold_slot.lock().unwrap() = Some(promise);
            }
        }

        fn handle_quit_now(&mut self, ctx: &mut Context<Self>) {
            ctx.quit(ExitReason::Normal);
        }
    }

    // ── Async Requester Protocol ─────────────────────────────────────────────

    #[derive(Debug)]
    struct RunFanout {
        target: ActorRef<MathProto>,
        count: u32,
        out: oneshot::Sender<Result<Vec<u32>, RequestError>>,
    }

    #[derive(Debug)]
    struct RunSingle {
        target: ActorRef<MathProto>,
        value: u32,
        timeout: Timeout,
        out: oneshot::Sender<Result<u32, RequestError>>,
    }

    #[derive(Debug)]
    struct RunPanicTarget {
        target: ActorRef<MathProto>,
        out: oneshot::Sender<Result<u32, RequestError>>,
    }

    #[derive(Debug)]
    struct RunQuotaOverflow {
        target: ActorRef<MathProto>,
        hold_slots: Arc<Mutex<Vec<ResponsePromise<u32>>>>,
        out: oneshot::Sender<RequestError>,
    }

    #[derive(Debug)]
    struct RunDropCancel {
        target: ActorRef<MathProto>,
        hold_slot: Arc<Mutex<Option<ResponsePromise<u32>>>>,
        dropped_notify: Arc<Notify>,
    }

    #[derive(Debug)]
    struct RunDelayedReq {
        target: ActorRef<MathProto>,
        delay: Duration,
        timeout: Timeout,
        weak_receiver: bool,
        value: u32,
        out: oneshot::Sender<Result<u32, RequestError>>,
    }

    #[derive(Debug)]
    struct RunHoldInfinite {
        target: ActorRef<MathProto>,
        gate: oneshot::Receiver<u32>,
        out: oneshot::Sender<Result<u32, RequestError>>,
    }

    #[derive(Debug, Protocol)]
    #[protocol(name = "raf.test.req.caller", async)]
    #[allow(dead_code, clippy::enum_variant_names)]
    enum CallerProto {
        RunFanout(RunFanout),
        RunSingle(RunSingle),
        RunPanicTarget(RunPanicTarget),
        RunQuotaOverflow(RunQuotaOverflow),
        RunDropCancel(RunDropCancel),
        RunDelayedReq(RunDelayedReq),
        RunHoldInfinite(RunHoldInfinite),
    }

    struct CallerActor {
        exited: Option<Arc<AtomicBool>>,
        exit_notify: Option<Arc<Notify>>,
    }

    impl Actor for CallerActor {
        type Protocol = CallerProto;

        fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: ExitReason) {
            if let Some(ref flag) = self.exited {
                flag.store(true, Ordering::SeqCst);
            }
            if let Some(ref n) = self.exit_notify {
                n.notify_waiters();
            }
        }
    }

    impl CallerProtoHandler for CallerActor {
        async fn handle_run_fanout(&mut self, ctx: &mut Context<Self>, msg: RunFanout) {
            // Concurrent tokio::join! fan-out using shared `&ctx` (also exercises >16 inline->hashed!).
            let f1 = ctx
                .mail(Double(1))
                .request(&msg.target, Duration::from_secs(5));
            let f2 = ctx
                .mail(Double(2))
                .urgent()
                .request(&msg.target, Duration::from_secs(5));
            let (r1, r2) = tokio::join!(f1, f2);
            let mut results = vec![r1.unwrap(), r2.unwrap()];

            let mut futs = Vec::with_capacity(msg.count as usize);
            for i in 3..(3 + msg.count) {
                futs.push(
                    ctx.mail(Double(i))
                        .request(&msg.target, Duration::from_secs(5)),
                );
            }
            for f in futs {
                match f.await {
                    Ok(v) => results.push(v),
                    Err(e) => {
                        let _ = msg.out.send(Err(e));
                        return;
                    }
                }
            }
            let _ = msg.out.send(Ok(results));
        }

        async fn handle_run_single(&mut self, ctx: &mut Context<Self>, msg: RunSingle) {
            let res = ctx
                .mail(Double(msg.value))
                .request(&msg.target, msg.timeout)
                .await;
            let _ = msg.out.send(res);
        }

        async fn handle_run_panic_target(&mut self, ctx: &mut Context<Self>, msg: RunPanicTarget) {
            let res = ctx
                .mail(PanicReq)
                .request(&msg.target, Duration::from_secs(5))
                .await;
            let _ = msg.out.send(res);
        }

        async fn handle_run_quota_overflow(
            &mut self,
            ctx: &mut Context<Self>,
            msg: RunQuotaOverflow,
        ) {
            // Fire 2 pending requests up to configured endpoint limit = 2, then the 3rd must fail immediately!
            let s1 = Arc::new(Mutex::new(None));
            let s2 = Arc::new(Mutex::new(None));
            let s3 = Arc::new(Mutex::new(None));
            let f1 = ctx
                .mail(HoldPromise {
                    reply_gate: None,
                    hold_slot: Arc::clone(&s1),
                })
                .request(&msg.target, Timeout::Infinite);
            let f2 = ctx
                .mail(HoldPromise {
                    reply_gate: None,
                    hold_slot: Arc::clone(&s2),
                })
                .request(&msg.target, Timeout::Infinite);
            let err = ctx
                .mail(HoldPromise {
                    reply_gate: None,
                    hold_slot: Arc::clone(&s3),
                })
                .request(&msg.target, Timeout::Infinite)
                .await
                .unwrap_err();
            // Drop f1 & f2 -> must immediately cancel slots and release quota!
            drop(f1);
            drop(f2);
            // Collect any held promises cleanly.
            let _ = msg.hold_slots;
            let _ = msg.out.send(err);
        }

        async fn handle_run_drop_cancel(&mut self, ctx: &mut Context<Self>, msg: RunDropCancel) {
            let fut = ctx
                .mail(HoldPromise {
                    reply_gate: None,
                    hold_slot: Arc::clone(&msg.hold_slot),
                })
                .request(&msg.target, Duration::from_secs(60));
            // Drop fut immediately WITHOUT awaiting -> must cancel slot + timer + keepalive!
            drop(fut);
            msg.dropped_notify.notify_one();
        }

        async fn handle_run_delayed_req(&mut self, ctx: &mut Context<Self>, msg: RunDelayedReq) {
            let mut b = ctx.mail(Double(msg.value)).delay(msg.delay);
            if msg.weak_receiver {
                b = b.weak_receiver();
            }
            let res = b.request(&msg.target, msg.timeout).await;
            let _ = msg.out.send(res);
        }

        async fn handle_run_hold_infinite(
            &mut self,
            ctx: &mut Context<Self>,
            msg: RunHoldInfinite,
        ) {
            let res = ctx
                .mail(HoldPromise {
                    reply_gate: Some(msg.gate),
                    hold_slot: Arc::new(Mutex::new(None)),
                })
                .request(&msg.target, Timeout::Infinite)
                .await;
            let _ = msg.out.send(res);
        }
    }

    #[tokio::test]
    async fn concurrent_join_fanout_and_inline_to_hash_transition_release_all_quotas() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let math = sys.spawn_ready(MathActor).await.unwrap();
        let caller = sys
            .spawn_ready(CallerActor {
                exited: None,
                exit_notify: None,
            })
            .await
            .unwrap();

        let (tx, rx) = oneshot::channel();
        anon_mail(RunFanout {
            target: math.clone(),
            count: 32,
            out: tx,
        })
        .send(&caller)
        .unwrap();

        let vals = rx.await.unwrap().unwrap();
        assert_eq!(vals.len(), 34);
        for (idx, val) in vals.iter().enumerate() {
            assert_eq!(*val, ((idx as u32) + 1) * 2);
        }
        assert_eq!(sys.active_pending_requests(), 0);
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn quota_overflow_and_early_drop_cancel_release_all_slots_and_drop_late_replies() {
        let sys = ActorSystem::new(ActorSystemConfig {
            max_user_pending_requests_per_endpoint: 2,
            max_system_pending_requests: 8,
            ..Default::default()
        })
        .unwrap();
        let math = sys.spawn_ready(MathActor).await.unwrap();
        let caller = sys
            .spawn_ready(CallerActor {
                exited: None,
                exit_notify: None,
            })
            .await
            .unwrap();

        // 1. Quota overflow at 3rd concurrent request returns TooManyPendingRequests immediately
        let (tx, rx) = oneshot::channel();
        anon_mail(RunQuotaOverflow {
            target: math.clone(),
            hold_slots: Arc::new(Mutex::new(Vec::new())),
            out: tx,
        })
        .send(&caller)
        .unwrap();
        assert_eq!(rx.await.unwrap(), RequestError::TooManyPendingRequests);
        assert_eq!(sys.active_pending_requests(), 0);

        // 2. Drop-cancelled request frees slot immediately; late promise.deliver() is O(1) ignored!
        let hold_slot = Arc::new(Mutex::new(None));
        let dropped = Arc::new(Notify::new());
        anon_mail(RunDropCancel {
            target: math.clone(),
            hold_slot: Arc::clone(&hold_slot),
            dropped_notify: Arc::clone(&dropped),
        })
        .send(&caller)
        .unwrap();
        dropped.notified().await;
        assert_eq!(sys.active_pending_requests(), 0);

        // Wait briefly for math to receive the HoldPromise and deliver a LATE reply
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while hold_slot.lock().unwrap().is_none() && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        if let Some(promise) = hold_slot.lock().unwrap().take() {
            promise.deliver(999);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(sys.active_pending_requests(), 0);

        // Subsequent request succeeds cleanly (proving quota wasn't corrupted by late reply)
        let (tx2, rx2) = oneshot::channel();
        anon_mail(RunSingle {
            target: math.clone(),
            value: 21,
            timeout: Duration::from_secs(5).into(),
            out: tx2,
        })
        .send(&caller)
        .unwrap();
        assert_eq!(rx2.await.unwrap(), Ok(42));
        assert_eq!(sys.active_pending_requests(), 0);

        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn pending_infinite_request_keeps_requester_alive_until_reply_then_unreachable() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let math = sys.spawn_ready(MathActor).await.unwrap();
        let exited = Arc::new(AtomicBool::new(false));
        let exit_notify = Arc::new(Notify::new());
        let caller = sys
            .spawn_ready(CallerActor {
                exited: Some(Arc::clone(&exited)),
                exit_notify: Some(Arc::clone(&exit_notify)),
            })
            .await
            .unwrap();

        let (gate_tx, gate_rx) = oneshot::channel();
        let (out_tx, out_rx) = oneshot::channel();
        anon_mail(RunHoldInfinite {
            target: math.clone(),
            gate: gate_rx,
            out: out_tx,
        })
        .send(&caller)
        .unwrap();

        // Wait until request is in flight (pending_requests == 1), then DROP the last external ActorRef!
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while sys.active_pending_requests() == 0 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        drop(caller);

        // Caller MUST stay alive while the infinite request is pending!
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(!exited.load(Ordering::SeqCst));

        // Register notified BEFORE sending reply so we never miss a fast Unreachable exit!
        let wait_exit = exit_notify.notified();
        tokio::pin!(wait_exit);
        wait_exit.as_mut().enable();

        // Now deliver the reply -> caller receives Ok(123), drops keepalive, and exits Unreachable!
        gate_tx.send(123).unwrap();
        assert_eq!(out_rx.await.unwrap(), Ok(123));
        if !exited.load(Ordering::SeqCst) {
            tokio::time::timeout(Duration::from_secs(2), wait_exit)
                .await
                .expect("caller should exit Unreachable once pending request completes");
        }
        assert!(exited.load(Ordering::SeqCst));
        assert_eq!(sys.active_pending_requests(), 0);

        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn responder_panic_and_stopped_actor_immediately_bounce_receiver_down() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let math = sys.spawn_ready(MathActor).await.unwrap();
        let caller = sys
            .spawn_ready(CallerActor {
                exited: None,
                exit_notify: None,
            })
            .await
            .unwrap();

        // 1. Panic inside sync request handler immediately bounces ReceiverDown (no timeout wait!)
        let t0 = std::time::Instant::now();
        let (tx1, rx1) = oneshot::channel();
        anon_mail(RunPanicTarget {
            target: math.clone(),
            out: tx1,
        })
        .send(&caller)
        .unwrap();
        assert_eq!(rx1.await.unwrap(), Err(RequestError::ReceiverDown));
        // Request timeout is 5s; `< 3s` still proves immediate bounce without
        // flaking under heavy parallel debug test CPU load (`REQ-TEST-1`).
        assert!(t0.elapsed() < Duration::from_secs(3));

        // Wait for math actor to finish teardown, then send another request -> immediate ActorStopped->ReceiverDown
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while sys.active_actor_count() > 1 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let (tx2, rx2) = oneshot::channel();
        anon_mail(RunSingle {
            target: math.clone(),
            value: 5,
            timeout: Duration::from_secs(5).into(),
            out: tx2,
        })
        .send(&caller)
        .unwrap();
        assert_eq!(rx2.await.unwrap(), Err(RequestError::ReceiverDown));
        assert_eq!(sys.active_pending_requests(), 0);

        sys.shutdown().await.unwrap();
    }

    #[cfg(feature = "test-util")]
    #[test]
    fn mock_clock_drives_request_timeout_and_delayed_request_deterministically() {
        use crate::test_util::TestSystem;

        let wall = std::time::Instant::now();
        let test_sys = TestSystem::new();

        test_sys.block_on(async {
            let math = test_sys.system().spawn_ready(MathActor).await.unwrap();
            let caller = test_sys
                .system()
                .spawn_ready(CallerActor {
                    exited: None,
                    exit_notify: None,
                })
                .await
                .unwrap();

            // 1. 1-hour delayed request fires instantaneously when MockClock advances 3600s!
            let (tx1, mut rx1) = oneshot::channel();
            anon_mail(RunDelayedReq {
                target: math.clone(),
                delay: Duration::from_secs(3600),
                timeout: Duration::from_secs(30).into(),
                weak_receiver: false,
                value: 15,
                out: tx1,
            })
            .send(&caller)
            .unwrap();
            test_sys.yield_rounds(16).await;
            assert!(rx1.try_recv().is_err());

            test_sys.advance_async(Duration::from_secs(3600)).await;
            assert_eq!(rx1.await.unwrap(), Ok(30));

            // 2. Weak-receiver delayed request bounces ReceiverDown when target exits before delivery!
            let ephemeral = test_sys.system().spawn_ready(MathActor).await.unwrap();
            let (tx2, rx2) = oneshot::channel();
            anon_mail(RunDelayedReq {
                target: ephemeral.clone(),
                delay: Duration::from_secs(600),
                timeout: Duration::from_secs(30).into(),
                weak_receiver: true,
                value: 9,
                out: tx2,
            })
            .send(&caller)
            .unwrap();
            test_sys.yield_rounds(16).await;
            anon_mail(MathProto::QuitNow).send(&ephemeral).unwrap();
            drop(ephemeral);
            test_sys.yield_rounds(16).await;
            test_sys.advance_async(Duration::from_secs(600)).await;
            assert_eq!(rx2.await.unwrap(), Err(RequestError::ReceiverDown));

            // 3. Request timeout fires instantaneously on MockClock advance!
            let (tx3, mut rx3) = oneshot::channel();

            // Spawn a small async actor that never replies to test 300s timeout cleanly
            #[derive(Debug)]
            struct NeverReply;
            #[derive(Debug, Protocol)]
            #[protocol(name = "raf.test.req.silent")]
            enum SilentProto {
                #[request(reply = u32, deferred)]
                NeverReply(NeverReply),
            }
            struct SilentActor(Arc<Mutex<Vec<ResponsePromise<u32>>>>);
            impl Actor for SilentActor {
                type Protocol = SilentProto;
            }
            impl SilentProtoHandler for SilentActor {
                fn handle_never_reply(
                    &mut self,
                    _ctx: &mut Context<Self>,
                    _msg: NeverReply,
                    promise: ResponsePromise<u32>,
                ) {
                    self.0.lock().unwrap().push(promise);
                }
            }

            #[derive(Debug, Protocol)]
            #[protocol(name = "raf.test.req.timeout_caller", async)]
            enum TimeoutCallerProto {
                Go(
                    ActorRef<SilentProto>,
                    oneshot::Sender<Result<u32, RequestError>>,
                ),
            }
            struct TimeoutCaller;
            impl Actor for TimeoutCaller {
                type Protocol = TimeoutCallerProto;
            }
            impl TimeoutCallerProtoHandler for TimeoutCaller {
                async fn handle_go(
                    &mut self,
                    ctx: &mut Context<Self>,
                    target: ActorRef<SilentProto>,
                    out: oneshot::Sender<Result<u32, RequestError>>,
                ) {
                    let res = ctx
                        .mail(NeverReply)
                        .request(&target, Duration::from_secs(300))
                        .await;
                    let _ = out.send(res);
                }
            }

            let held = Arc::new(Mutex::new(Vec::new()));
            let silent = test_sys
                .system()
                .spawn_ready(SilentActor(Arc::clone(&held)))
                .await
                .unwrap();
            let tcaller = test_sys.system().spawn_ready(TimeoutCaller).await.unwrap();
            anon_mail(TimeoutCallerProto::Go(silent.clone(), tx3))
                .send(&tcaller)
                .unwrap();
            test_sys.yield_rounds(16).await;
            assert!(rx3.try_recv().is_err());

            test_sys.advance_async(Duration::from_secs(300)).await;
            assert_eq!(rx3.await.unwrap(), Err(RequestError::Timeout));
            assert_eq!(test_sys.system().active_pending_requests(), 0);
        });

        test_sys.shutdown().unwrap();
        assert!(wall.elapsed() < Duration::from_secs(2));
    }

    #[cfg(feature = "test-util")]
    #[test]
    fn s39_anon_delayed_mail_and_client_weak_self_semantics() {
        use crate::error::SendError;
        use crate::test_util::TestSystem;

        #[derive(Debug)]
        struct Tag(u32);

        #[derive(Debug, Protocol)]
        #[protocol(name = "raf.test.s39.delayed_sink")]
        enum SinkProto {
            Tag(Tag),
        }

        type ReceivedLog = Arc<Mutex<Vec<(u32, Option<crate::ActorAddr>)>>>;

        struct SinkActor {
            received: ReceivedLog,
            exited: Arc<AtomicBool>,
        }

        impl Actor for SinkActor {
            type Protocol = SinkProto;
            fn on_exit(&mut self, _ctx: &mut Context<Self>, _reason: ExitReason) {
                self.exited.store(true, Ordering::Release);
            }
        }

        impl SinkProtoHandler for SinkActor {
            fn handle_tag(&mut self, ctx: &mut Context<Self>, msg: Tag) {
                self.received.lock().unwrap().push((msg.0, ctx.sender()));
            }
        }

        let ts = TestSystem::new();
        ts.block_on(async {
            let sys = ts.system();
            let received = Arc::new(Mutex::new(Vec::new()));
            let exited = Arc::new(AtomicBool::new(false));
            let sink = sys
                .spawn_ready(SinkActor {
                    received: Arc::clone(&received),
                    exited: Arc::clone(&exited),
                })
                .await
                .unwrap();

            // 1. Default anon_mail.delay() keeps receiver strongly alive until fired
            let weak_sink = sink.downgrade();
            let _sched = anon_mail(Tag(1))
                .delay(sys, Duration::from_secs(60))
                .send(&sink)
                .unwrap();
            let deadline = sys.clock().now() + Duration::from_secs(60);
            let _sched_urgent = anon_mail(Tag(2))
                .at(sys, deadline)
                .urgent()
                .send(&sink)
                .unwrap();
            let cancel_me = anon_mail(Tag(999))
                .delay(sys, Duration::from_secs(30))
                .send(&sink)
                .unwrap();
            cancel_me.cancel();

            // Drop strong ref: strong delayed timers still keep `sink` alive!
            drop(sink);
            ts.yield_rounds(16).await;
            assert!(!exited.load(Ordering::Acquire));
            assert!(weak_sink.upgrade().is_some());

            // Advance 60s -> both timers deliver with sender == None, then actor becomes Unreachable
            ts.advance_async(Duration::from_secs(60)).await;
            ts.yield_rounds(16).await;
            {
                let mut log = received.lock().unwrap().clone();
                log.sort_by_key(|(v, _)| *v);
                assert_eq!(log, vec![(1, None), (2, None)]);
            }
            assert!(exited.load(Ordering::Acquire));

            // 2. anon_mail.delay().weak_receiver() does NOT block Unreachable GC
            let rec2 = Arc::new(Mutex::new(Vec::new()));
            let exited2 = Arc::new(AtomicBool::new(false));
            let sink2 = sys
                .spawn_ready(SinkActor {
                    received: Arc::clone(&rec2),
                    exited: Arc::clone(&exited2),
                })
                .await
                .unwrap();
            let _weak_sched = anon_mail(Tag(42))
                .delay(sys, Duration::from_secs(120))
                .weak_receiver()
                .send(&sink2)
                .unwrap();
            drop(sink2);
            ts.yield_rounds(16).await;
            assert!(
                exited2.load(Ordering::Acquire),
                "weak_receiver must not prevent Unreachable GC"
            );
            ts.advance_async(Duration::from_secs(120)).await;
            assert!(rec2.lock().unwrap().is_empty());

            // 3. ClientDelayedMailBuilder::weak_self() vs default strong self-keepalive
            let rec3 = Arc::new(Mutex::new(Vec::new()));
            let sink3 = sys
                .spawn_ready(SinkActor {
                    received: Arc::clone(&rec3),
                    exited: Arc::new(AtomicBool::new(false)),
                })
                .await
                .unwrap();

            // 3a. Default strong keepalive keeps client registered until delayed send fires
            let client_strong = sys.async_client();
            let strong_addr = client_strong.addr();
            let _c_sched = client_strong
                .mail(Tag(10))
                .delay(Duration::from_secs(50))
                .send(&sink3)
                .unwrap();
            drop(client_strong);
            ts.yield_rounds(16).await;
            assert!(
                sys.endpoint_dir().contains(strong_addr.actor_id),
                "default delayed client send keeps AsyncClient alive until fire"
            );
            ts.advance_async(Duration::from_secs(50)).await;
            ts.yield_rounds(16).await;
            assert!(
                !sys.endpoint_dir().contains(strong_addr.actor_id),
                "AsyncClient cleans up once delayed send finishes"
            );

            // 3b. `.weak_self()` lets AsyncClient shut down immediately upon drop
            let client_weak = sys.async_client();
            let weak_addr = client_weak.addr();
            let _c_weak_sched = client_weak
                .mail(Tag(20))
                .delay(Duration::from_secs(50))
                .weak_self()
                .send(&sink3)
                .unwrap();
            drop(client_weak);
            ts.yield_rounds(16).await;
            assert!(
                !sys.endpoint_dir().contains(weak_addr.actor_id),
                ".weak_self() must not pin AsyncClient router alive"
            );
            ts.advance_async(Duration::from_secs(50)).await;
            ts.yield_rounds(16).await;
            assert_eq!(
                *rec3.lock().unwrap(),
                vec![(10, Some(strong_addr)), (20, Some(weak_addr))]
            );
            drop(sink3);
        });

        let sys_handle = ts.system().clone();
        ts.shutdown().unwrap();

        // 4. After shutdown, anon_mail.delay().send() fails immediately with SystemShutdown
        let closed_ref = {
            let s2 = ActorSystem::new(ActorSystemConfig::default()).unwrap();
            let r = s2
                .spawn(SinkActor {
                    received: Arc::new(Mutex::new(Vec::new())),
                    exited: Arc::new(AtomicBool::new(false)),
                })
                .unwrap();
            s2.shutdown_blocking().unwrap();
            r
        };
        assert_eq!(
            anon_mail(Tag(7))
                .delay(&sys_handle, Duration::from_secs(1))
                .send(&closed_ref)
                .unwrap_err(),
            SendError::SystemShutdown
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn req_b1_delayed_requests_return_system_shutdown_not_receiver_down_and_cancel_silently()
    {
        let cfg = ActorSystemConfig {
            shutdown_timeout: Duration::from_millis(80),
            ..ActorSystemConfig::default()
        };
        let sys = ActorSystem::new(cfg).unwrap();
        let math = sys.spawn_ready(MathActor).await.unwrap();
        let caller = sys
            .spawn_ready(CallerActor {
                exited: None,
                exit_notify: None,
            })
            .await
            .unwrap();
        let client = sys.async_client();

        // 1. Early cancel of delayed requests across AsyncClient & ScopedActor
        //    leaves zero pending quota and drops the dormant route silently.
        {
            let fut = client
                .mail(Double(1))
                .delay(Duration::from_secs(60))
                .request(&math, Duration::from_secs(10));
            assert_eq!(sys.active_pending_requests(), 1);
            drop(fut);
            assert_eq!(sys.active_pending_requests(), 0);

            let scoped = sys.scoped();
            let h = scoped
                .mail(Double(2))
                .delay(Duration::from_secs(60))
                .request(&math, Duration::from_secs(10));
            assert_eq!(sys.active_pending_requests(), 1);
            drop(h);
            assert_eq!(sys.active_pending_requests(), 0);
            drop(scoped);
        }

        // 2. On `ActorSystem::shutdown()`, `clk.stop()` runs BEFORE
        //    `fail_all_pending(SystemShutdown)`. Delayed requests from ALL
        //    endpoints (`Actor`, `AsyncClient`, `ScopedActor`) MUST resolve
        //    with `Err(RequestError::SystemShutdown)`, NEVER `ReceiverDown`!
        let (actor_tx, actor_rx) = oneshot::channel();
        anon_mail(RunDelayedReq {
            target: math.clone(),
            delay: Duration::from_secs(60),
            timeout: Duration::from_secs(10).into(),
            weak_receiver: false,
            value: 5,
            out: actor_tx,
        })
        .send(&caller)
        .unwrap();

        let client_fut = client
            .mail(Double(6))
            .delay(Duration::from_secs(60))
            .request(&math, Duration::from_secs(10));

        // ScopedActor blocks on a dedicated OS thread waiting for its delayed request.
        let sys_for_scoped = sys.clone();
        let math_for_scoped = math.clone();
        let scoped_armed = Arc::new(Notify::new());
        let scoped_armed_bg = Arc::clone(&scoped_armed);
        let scoped_thread = std::thread::spawn(move || {
            let scoped = sys_for_scoped.scoped();
            let handle = scoped
                .mail(Double(7))
                .delay(Duration::from_secs(60))
                .request(&math_for_scoped, Duration::from_secs(10));
            scoped_armed_bg.notify_one();
            handle.receive()
        });
        scoped_armed.notified().await;

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while sys.active_pending_requests() < 3 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(sys.active_pending_requests(), 3);

        // Shut down the ActorSystem while all 3 delayed requests are pending.
        sys.shutdown().await.unwrap();

        assert_eq!(
            client_fut.await,
            Err(RequestError::SystemShutdown),
            "AsyncClient delayed request must see SystemShutdown, not ReceiverDown"
        );
        assert_eq!(
            scoped_thread.join().unwrap(),
            Err(RequestError::SystemShutdown),
            "ScopedActor delayed request must see SystemShutdown, not ReceiverDown"
        );
        // Actor's async handler is cancelled by shutdown (either SystemShutdown or dropped tx).
        if let Ok(actor_res) = actor_rx.await {
            assert_eq!(
                actor_res,
                Err(RequestError::SystemShutdown),
                "Actor delayed request must never report bogus ReceiverDown on shutdown"
            );
        }

        // 3. Delayed requests issued AFTER shutdown fail immediately with SystemShutdown.
        assert_eq!(
            client
                .mail(Double(8))
                .delay(Duration::from_secs(60))
                .request(&math, Duration::from_secs(10))
                .await,
            Err(RequestError::SystemShutdown)
        );
        let scoped_after = sys.scoped();
        assert_eq!(
            scoped_after
                .mail(Double(9))
                .delay(Duration::from_secs(60))
                .request(&math, Duration::from_secs(10))
                .receive(),
            Err(RequestError::SystemShutdown)
        );
        assert_eq!(sys.active_pending_requests(), 0);
    }

    #[cfg(feature = "test-util")]
    #[test]
    fn req_p2_shared_fan_out_timeout_and_direct_poll_cover_all_endpoints() {
        use crate::test_util::TestSystem;

        #[derive(Clone, Debug)]
        struct EchoOrHold {
            val: u32,
            hold: bool,
        }

        #[derive(Debug, Protocol)]
        #[protocol(name = "raf.test.req.p2.fanout")]
        enum FanProto {
            #[request(reply = u32, deferred)]
            EchoOrHold(EchoOrHold),
        }

        struct FanWorker {
            held: Arc<Mutex<Vec<ResponsePromise<u32>>>>,
            force_hold: bool,
        }
        impl Actor for FanWorker {
            type Protocol = FanProto;
        }
        impl FanProtoHandler for FanWorker {
            fn handle_echo_or_hold(
                &mut self,
                _ctx: &mut Context<Self>,
                msg: EchoOrHold,
                promise: ResponsePromise<u32>,
            ) {
                if self.force_hold || msg.hold {
                    self.held.lock().unwrap().push(promise);
                } else {
                    promise.deliver(msg.val);
                }
            }
        }

        let ts = TestSystem::new();
        ts.block_on(async {
            let sys = ts.system();
            let held = Arc::new(Mutex::new(Vec::new()));
            let mut fast20 = Vec::with_capacity(20);
            for _ in 0..20 {
                fast20.push(
                    sys.spawn_ready(FanWorker {
                        held: Arc::clone(&held),
                        force_hold: false,
                    })
                    .await
                    .unwrap(),
                );
            }
            let slow = sys
                .spawn_ready(FanWorker {
                    held: Arc::clone(&held),
                    force_hold: true,
                })
                .await
                .unwrap();

            let client = sys.async_client();

            // 1. Small direct-poll (`N = 4 <= 8`) select_all & select_any happy paths
            let vals4 = client
                .mail(EchoOrHold {
                    val: 11,
                    hold: false,
                })
                .fan_out_request(&fast20[..4], Duration::from_secs(30))
                .select_all()
                .await
                .unwrap();
            assert_eq!(vals4, vec![11; 4]);
            assert_eq!(sys.active_pending_requests(), 0);

            // 2. Large FanOutWakeSet (`N = 20 > 8`) select_all happy path
            let vals20 = client
                .mail(EchoOrHold {
                    val: 22,
                    hold: false,
                })
                .fan_out_request(&fast20, Duration::from_secs(30))
                .select_all()
                .await
                .unwrap();
            assert_eq!(vals20, vec![22; 20]);
            assert_eq!(sys.active_pending_requests(), 0);

            // 3. Shared timeout fires deterministically when 19 are fast and 1 is slow
            //    (also exercises `remaining == 1` fast path after initial harvest sweep!).
            let mut mixed20 = fast20[..19].to_vec();
            mixed20.push(slow.clone());
            let timeout_fut = tokio::spawn({
                let client_bg = client.clone();
                let targets = mixed20.clone();
                async move {
                    client_bg
                        .mail(EchoOrHold {
                            val: 33,
                            hold: false,
                        })
                        .fan_out_request(&targets, Duration::from_secs(45))
                        .select_all()
                        .await
                }
            });
            ts.yield_rounds(32).await;
            assert_eq!(sys.active_pending_requests(), 1);
            ts.advance_async(Duration::from_secs(45)).await;
            assert_eq!(timeout_fut.await.unwrap(), Err(RequestError::Timeout));
            assert_eq!(sys.active_pending_requests(), 0);

            // 4. `select_any` wins on fast target, cancels slow target + shared timer
            let winner = client
                .mail(EchoOrHold {
                    val: 44,
                    hold: false,
                })
                .fan_out_request(&[slow.clone(), fast20[0].clone()], Duration::from_secs(45))
                .select_any()
                .await
                .unwrap();
            assert_eq!(winner, 44);
            assert_eq!(sys.active_pending_requests(), 0);
            // Advancing past cancelled shared timeout must not cause any error or leak.
            ts.advance_async(Duration::from_secs(60)).await;
            assert_eq!(sys.active_pending_requests(), 0);

            // 5. `BlockingFanOutRequest` `total == 1` and `N = 4` paths on ScopedActor
            let sys_ref = sys.clone();
            let fast1 = fast20[0].clone();
            let fast4 = fast20[..4].to_vec();
            let blk_res = tokio::task::spawn_blocking(move || {
                let scoped = sys_ref.scoped();
                let one = scoped
                    .mail(EchoOrHold {
                        val: 55,
                        hold: false,
                    })
                    .fan_out_request(&[fast1], Duration::from_secs(30))
                    .select_all()
                    .unwrap();
                let four = scoped
                    .mail(EchoOrHold {
                        val: 66,
                        hold: false,
                    })
                    .fan_out_request(&fast4, Duration::from_secs(30))
                    .select_all()
                    .unwrap();
                (one, four)
            })
            .await
            .unwrap();
            assert_eq!(blk_res, (vec![55], vec![66; 4]));
            assert_eq!(sys.active_pending_requests(), 0);

            held.lock().unwrap().clear();
        });
        ts.shutdown().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn req_b4_delegate_delayed_returns_system_shutdown_on_shutdown_and_broken_promise_on_cancel()
     {
        #[derive(Debug)]
        struct RelayDelayed {
            target: ActorRef<MathProto>,
            val: u32,
            delay: Duration,
            cancel_immediately: bool,
            armed: Arc<Notify>,
        }

        #[derive(Debug, Protocol)]
        #[protocol(name = "raf.test.req.b4.relay")]
        enum RelayProto {
            #[request(reply = u32, deferred)]
            RelayDelayed(RelayDelayed),
        }

        struct RelayActor;
        impl Actor for RelayActor {
            type Protocol = RelayProto;
        }
        impl RelayProtoHandler for RelayActor {
            fn handle_relay_delayed(
                &mut self,
                _ctx: &mut Context<Self>,
                msg: RelayDelayed,
                promise: ResponsePromise<u32>,
            ) {
                let sched = promise
                    .delegate_delayed(&msg.target, Double(msg.val), msg.delay)
                    .expect("delegate_delayed should schedule");
                if msg.cancel_immediately {
                    sched.cancel();
                }
                msg.armed.notify_one();
            }
        }

        let cfg = ActorSystemConfig {
            shutdown_timeout: Duration::from_millis(80),
            ..ActorSystemConfig::default()
        };
        let sys = ActorSystem::new(cfg).unwrap();
        let math = sys.spawn_ready(MathActor).await.unwrap();
        let relay = sys.spawn_ready(RelayActor).await.unwrap();
        let client = sys.async_client();

        // 1. Explicit `Scheduled::cancel()` while running MUST still bounce `BrokenPromise`.
        let armed_cancel = Arc::new(Notify::new());
        let cancelled_res = client
            .mail(RelayDelayed {
                target: math.clone(),
                val: 10,
                delay: Duration::from_secs(60),
                cancel_immediately: true,
                armed: Arc::clone(&armed_cancel),
            })
            .request(&relay, Duration::from_secs(5))
            .await;
        assert_eq!(cancelled_res, Err(RequestError::BrokenPromise));

        // 1b. Normalized `ResponsePromise::from_raw_route(Some(RawReplyRoute::empty()))`
        //     must NOT falsely report `SendError::SystemShutdown` on a live system (`REQ-B5`).
        let empty_promise =
            ResponsePromise::<u32>::from_raw_route(Some(super::RawReplyRoute::empty()));
        assert!(!empty_promise.has_route());
        let empty_sched = empty_promise
            .delegate_delayed(&math, Double(1), Duration::from_secs(5))
            .expect("empty route delegate_delayed must return Ok(Scheduled::cancelled())");
        assert!(empty_sched.is_cancelled());

        // 2. Pending `delegate_delayed` timers torn down by `ActorSystem::shutdown()`
        //    (`SYS_SHUTDOWN` + `clk.stop()`) MUST resolve with `SystemShutdown`,
        //    NOT bogus `BrokenPromise` (`REQ-B4`) across both `AsyncClient` and `ScopedActor`.
        let armed_client = Arc::new(Notify::new());
        let client_fut = client
            .mail(RelayDelayed {
                target: math.clone(),
                val: 20,
                delay: Duration::from_secs(60),
                cancel_immediately: false,
                armed: Arc::clone(&armed_client),
            })
            .request(&relay, Duration::from_secs(10));
        armed_client.notified().await;

        let armed_scoped = Arc::new(Notify::new());
        let armed_scoped_bg = Arc::clone(&armed_scoped);
        let sys_bg = sys.clone();
        let math_bg = math.clone();
        let relay_bg = relay.clone();
        let scoped_handle = std::thread::spawn(move || {
            let scoped = sys_bg.scoped();
            let h = scoped
                .mail(RelayDelayed {
                    target: math_bg,
                    val: 30,
                    delay: Duration::from_secs(60),
                    cancel_immediately: false,
                    armed: armed_scoped_bg,
                })
                .request(&relay_bg, Duration::from_secs(10));
            h.receive()
        });
        armed_scoped.notified().await;

        sys.shutdown().await.unwrap();

        assert_eq!(
            client_fut.await,
            Err(RequestError::SystemShutdown),
            "AsyncClient pending delegate_delayed must observe SystemShutdown on shutdown"
        );
        assert_eq!(
            scoped_handle.join().unwrap(),
            Err(RequestError::SystemShutdown),
            "ScopedActor pending delegate_delayed must observe SystemShutdown on shutdown"
        );
        assert_eq!(sys.active_pending_requests(), 0);
    }
}
