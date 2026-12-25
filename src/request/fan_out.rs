//! Scatter-gather fan-out request combinators ([`AsyncFanOutRequest`] and
//! [`BlockingFanOutRequest`]) supporting `select_all` (order-preserving,
//! fail-fast) and `select_any` (first-`Ok` wins) across all 4 RAF request
//! endpoints (`Context`, `AsyncClient`, `BlockingCtx`, `ScopedActor`).
//!
//! Dropping an unconsumed fan-out handle or cancelling an in-flight
//! `select_all` / `select_any` immediately cancels all remaining pending slots,
//! timeout timers, and quota reservations (`active_pending_requests() == 0`).

use std::any::Any;
use std::fmt;
use std::future::{Future, poll_fn};
#[cfg(not(feature = "remote"))]
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll, Wake, Waker};

use crate::blocking::handle::{BlockingMailEndpoint, decode_blocking_reply};
use crate::error::RequestError;
use crate::external::ClientRequestFuture;
use crate::request::{MessageId, RequestFuture};
use crate::runtime::Scheduled;

#[cfg(feature = "remote")]
use crate::actor::recipient::RemoteReplyDecoder;

/// Maximum remaining pending fan-out slots polled directly with the parent
/// task's `Context` (zero `FanOutWakeSet`, zero `Arc<FanOutSlotWaker>`, zero
/// mutex overhead) before switching to the atomic ready-bitmap wake set
/// (`REQ-P2`).
const SMALL_FAN_OUT_DIRECT_POLL_LIMIT: usize = 8;

/// Stack-inline FIFO queue of [`MessageId`]s for `<= 16` fan-out targets,
/// spilling to `VecDeque` for larger fan-outs (`REQ-P2`).
pub(crate) enum SmallFanOutIds {
    Inline {
        buf: [MessageId; 16],
        head: usize,
        len: usize,
    },
    Heap(std::collections::VecDeque<MessageId>),
}

impl SmallFanOutIds {
    #[inline]
    pub(crate) fn with_capacity(cap: usize) -> Self {
        if cap <= 16 {
            Self::Inline {
                buf: [MessageId::NONE; 16],
                head: 0,
                len: 0,
            }
        } else {
            Self::Heap(std::collections::VecDeque::with_capacity(cap))
        }
    }

    #[inline]
    pub(crate) fn push_back(&mut self, id: MessageId) {
        match self {
            Self::Inline { buf, len, .. } => {
                buf[*len] = id;
                *len += 1;
            }
            Self::Heap(q) => q.push_back(id),
        }
    }

    #[inline]
    pub(crate) fn pop_front(&mut self) -> Option<MessageId> {
        match self {
            Self::Inline { buf, head, len } => {
                if *head < *len {
                    let id = buf[*head];
                    *head += 1;
                    Some(id)
                } else {
                    None
                }
            }
            Self::Heap(q) => q.pop_front(),
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Inline { head, len, .. } => *head >= *len,
            Self::Heap(q) => q.is_empty(),
        }
    }
}

// ── AsyncFanOutRequest<'c, R> (Context & AsyncClient) ────────────────────────

enum AsyncSlot<'c, R: Send + 'static> {
    Actor(RequestFuture<'c, R>),
    Client(ClientRequestFuture<R>),
}

impl<R: Send + 'static> AsyncSlot<'_, R> {
    #[inline]
    fn try_take_ready(&mut self) -> Option<Result<R, RequestError>> {
        match self {
            Self::Actor(fut) => fut.try_take_ready(),
            Self::Client(fut) => fut.try_take_ready(),
        }
    }
}

impl<R: Send + 'static> Future for AsyncSlot<'_, R> {
    type Output = Result<R, RequestError>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        match &mut *self {
            Self::Actor(fut) => Pin::new(fut).poll(cx),
            Self::Client(fut) => Pin::new(fut).poll(cx),
        }
    }
}

/// Asynchronous scatter-gather fan-out request handle returned by
/// `ctx.mail(req).fan_out_request(&targets, timeout)` and
/// `client.mail(req).fan_out_request(&targets, timeout)`.
///
/// Supports both `&[ActorRef<P>]` and `&[RequestRecipient<M, R>]`. Dropping
/// this handle or cancelling `.select_all()` / `.select_any()` immediately
/// cancels every remaining pending slot, releasing all quota and timers.
///
/// # Example
///
/// ```
/// # #[cfg(feature = "macros")]
/// # fn main() {
/// use std::time::Duration;
/// use raf::prelude::*;
///
/// #[derive(Clone, Debug)]
/// struct Double(u32);
///
/// #[derive(Protocol, Debug)]
/// #[protocol(name = "doctest.request.async_fanout")]
/// enum DoubleProto {
///     #[request(reply = u32)]
///     Double(Double),
/// }
///
/// struct Doubler(u32);
/// impl Actor for Doubler { type Protocol = DoubleProto; }
/// impl DoubleProtoHandler for Doubler {
///     fn handle_double(&mut self, _ctx: &mut Context<Self>, msg: Double) -> u32 {
///         msg.0 * self.0
///     }
/// }
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// sys.block_on(async {
///     let w1 = sys.spawn_ready(Doubler(2)).await.unwrap();
///     let w2 = sys.spawn_ready(Doubler(3)).await.unwrap();
///     let client = sys.async_client();
///     let vals = client
///         .mail(Double(10))
///         .fan_out_request(&[w1, w2], Duration::from_secs(5))
///         .select_all()
///         .await
///         .unwrap();
///     assert_eq!(vals, vec![20, 30]);
/// });
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
#[must_use = "call .select_all().await or .select_any().await to resolve the fan-out"]
pub struct AsyncFanOutRequest<'c, R: Send + 'static> {
    slots: Vec<Option<AsyncSlot<'c, R>>>,
    immediate_err: Option<RequestError>,
    shared_timeout: Option<Scheduled>,
}

impl<'c, R: Send + 'static> AsyncFanOutRequest<'c, R> {
    #[inline]
    pub(crate) fn empty() -> Self {
        Self {
            slots: Vec::new(),
            immediate_err: None,
            shared_timeout: None,
        }
    }

    #[inline]
    pub(crate) fn immediate_err(err: RequestError) -> Self {
        Self {
            slots: Vec::new(),
            immediate_err: Some(err),
            shared_timeout: None,
        }
    }

    #[inline]
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            slots: Vec::with_capacity(capacity),
            immediate_err: None,
            shared_timeout: None,
        }
    }

    #[inline]
    pub(crate) fn set_shared_timeout(&mut self, timeout: Scheduled) {
        if let Some(prev) = self.shared_timeout.replace(timeout) {
            prev.cancel();
        }
    }

    #[inline]
    pub(crate) fn push_actor_slot(&mut self, fut: RequestFuture<'c, R>) {
        self.slots.push(Some(AsyncSlot::Actor(fut)));
    }

    #[inline]
    pub(crate) fn push_client_slot(&mut self, fut: ClientRequestFuture<R>) {
        self.slots.push(Some(AsyncSlot::Client(fut)));
    }

    #[inline]
    fn cancel_all(&mut self) {
        if let Some(t) = self.shared_timeout.take() {
            t.cancel();
        }
        self.slots.clear();
    }

    /// Awaits **all** targets concurrently, preserving the exact input `targets`
    /// slice order in the returned `Vec<R>`.
    ///
    /// - Empty `targets` immediately resolves to `Ok(Vec::new())`.
    /// - On the **first** `Err(e)`, fails fast and immediately drops/cancels all
    ///   remaining in-flight slots, releasing their pending table entries,
    ///   quotas, keepalives, and timeout timers.
    pub async fn select_all(mut self) -> Result<Vec<R>, RequestError> {
        if let Some(err) = self.immediate_err.take() {
            self.cancel_all();
            return Err(err);
        }
        let total = self.slots.len();
        if total == 0 {
            return Ok(Vec::new());
        }
        // `R4-PERF-03`: Single-target direct fast path (`0` wake-set / waker allocations).
        if total == 1 {
            let single = self.slots[0].take().expect("single fan-out slot present");
            return single.await.map(|v| vec![v]);
        }

        let mut results: Vec<Option<R>> = Vec::with_capacity(total);
        results.resize_with(total, || None);
        let mut completed = 0usize;

        // `R4-PERF-03`: Non-blocking harvest sweep before allocating `FanOutWakeSet`
        // or per-slot `Waker`s.
        for idx in 0..total {
            let ready_res = self.slots[idx].as_mut().and_then(AsyncSlot::try_take_ready);
            if let Some(res) = ready_res {
                self.slots[idx] = None;
                match res {
                    Ok(val) => {
                        results[idx] = Some(val);
                        completed += 1;
                    }
                    Err(err) => {
                        self.cancel_all();
                        return Err(err);
                    }
                }
            }
        }
        if completed == total {
            return Ok(results
                .into_iter()
                .map(|opt| opt.expect("all fan-out results populated"))
                .collect());
        }

        let remaining = total - completed;
        // `REQ-P2`: Single remaining slot directly awaits without any wake-set allocation.
        if remaining == 1 {
            let idx = self
                .slots
                .iter()
                .position(Option::is_some)
                .expect("remaining == 1 implies one live slot");
            let single = self.slots[idx].take().expect("single slot present");
            match single.await {
                Ok(val) => {
                    results[idx] = Some(val);
                    return Ok(results
                        .into_iter()
                        .map(|opt| opt.expect("all fan-out results populated"))
                        .collect());
                }
                Err(err) => {
                    self.cancel_all();
                    return Err(err);
                }
            }
        }

        // `REQ-P2`: Small fan-outs (`<= SMALL_FAN_OUT_DIRECT_POLL_LIMIT`) poll
        // only the surviving slot indices directly on the stack with the parent
        // `Waker` (0 `FanOutWakeSet`, 0 `slot_wakers` `Vec`, 0 `Arc<FanOutSlotWaker>`,
        // 0 `Mutex` ops, and O(remaining) even when `total >> 8`).
        if remaining <= SMALL_FAN_OUT_DIRECT_POLL_LIMIT {
            let mut live_indices = [0usize; SMALL_FAN_OUT_DIRECT_POLL_LIMIT];
            let mut live_len = 0usize;
            for (idx, slot) in self.slots.iter().enumerate() {
                if slot.is_some() {
                    live_indices[live_len] = idx;
                    live_len += 1;
                }
            }
            return poll_fn(|cx| {
                let mut pos = 0usize;
                while pos < live_len {
                    let idx = live_indices[pos];
                    let Some(slot) = self.slots[idx].as_mut() else {
                        live_len -= 1;
                        live_indices[pos] = live_indices[live_len];
                        continue;
                    };
                    match Pin::new(slot).poll(cx) {
                        Poll::Ready(Ok(val)) => {
                            self.slots[idx] = None;
                            results[idx] = Some(val);
                            completed += 1;
                            live_len -= 1;
                            live_indices[pos] = live_indices[live_len];
                            if completed == total {
                                let out = results
                                    .drain(..)
                                    .map(|opt| opt.expect("all fan-out results populated"))
                                    .collect();
                                return Poll::Ready(Ok(out));
                            }
                        }
                        Poll::Ready(Err(err)) => {
                            self.slots[idx] = None;
                            self.cancel_all();
                            return Poll::Ready(Err(err));
                        }
                        Poll::Pending => {
                            pos += 1;
                        }
                    }
                }
                Poll::Pending
            })
            .await;
        }

        let wake_set = FanOutWakeSet::new_for_pending(&self.slots);
        let mut slot_wakers: Vec<Option<Waker>> = Vec::with_capacity(total);
        slot_wakers.resize_with(total, || None);

        poll_fn(|cx| {
            wake_set.register_parent(cx.waker());
            while wake_set.take_any_ready() {
                for word_idx in 0..wake_set.word_count() {
                    let mut bits = wake_set.take_ready_word(word_idx);
                    while bits != 0 {
                        let bit = bits.trailing_zeros() as usize;
                        bits &= bits - 1;
                        let idx = (word_idx << 6) | bit;
                        let Some(slot) = self.slots.get_mut(idx).and_then(Option::as_mut) else {
                            continue;
                        };
                        // Avoid allocating `Arc<FanOutSlotWaker>` if this slot
                        // already completed before its first poll, while avoiding
                        // double-locking once its waker exists (`REQ-P2`).
                        if slot_wakers[idx].is_none()
                            && let Some(ready) = slot.try_take_ready()
                        {
                            self.slots[idx] = None;
                            match ready {
                                Ok(val) => {
                                    results[idx] = Some(val);
                                    completed += 1;
                                    if completed == total {
                                        let out = results
                                            .drain(..)
                                            .map(|opt| opt.expect("all fan-out results populated"))
                                            .collect();
                                        return Poll::Ready(Ok(out));
                                    }
                                }
                                Err(err) => {
                                    self.cancel_all();
                                    return Poll::Ready(Err(err));
                                }
                            }
                            continue;
                        }
                        let waker_ref = slot_wakers[idx].get_or_insert_with(|| {
                            Waker::from(Arc::new(FanOutSlotWaker {
                                shared: Arc::clone(&wake_set),
                                idx,
                            }))
                        });
                        let mut sub_cx = TaskContext::from_waker(waker_ref);
                        match Pin::new(slot).poll(&mut sub_cx) {
                            Poll::Ready(Ok(val)) => {
                                self.slots[idx] = None;
                                results[idx] = Some(val);
                                completed += 1;
                                if completed == total {
                                    let out = results
                                        .drain(..)
                                        .map(|opt| opt.expect("all fan-out results populated"))
                                        .collect();
                                    return Poll::Ready(Ok(out));
                                }
                            }
                            Poll::Ready(Err(err)) => {
                                self.slots[idx] = None;
                                self.cancel_all();
                                return Poll::Ready(Err(err));
                            }
                            Poll::Pending => {}
                        }
                    }
                }
            }
            Poll::Pending
        })
        .await
    }

    /// Races all targets concurrently and resolves as soon as **any** target
    /// replies `Ok(val)`, immediately cancelling and releasing all remaining
    /// in-flight slots.
    ///
    /// - Empty `targets` immediately resolves to `Err(RequestError::ReceiverDown)`.
    /// - Only returns `Err` if **every** target fails (returning the last
    ///   observed [`RequestError`]).
    pub async fn select_any(mut self) -> Result<R, RequestError> {
        if let Some(err) = self.immediate_err.take() {
            self.cancel_all();
            return Err(err);
        }
        let total = self.slots.len();
        if total == 0 {
            return Err(RequestError::ReceiverDown);
        }
        if total == 1 {
            return self.slots[0]
                .take()
                .expect("single fan-out slot present")
                .await;
        }

        let mut remaining = total;
        let mut last_err: Option<RequestError> = None;

        // `R4-PERF-03`: Harvest any already-ready winner before allocating wake state.
        for idx in 0..total {
            let ready_res = self.slots[idx].as_mut().and_then(AsyncSlot::try_take_ready);
            if let Some(res) = ready_res {
                self.slots[idx] = None;
                match res {
                    Ok(val) => {
                        self.cancel_all();
                        return Ok(val);
                    }
                    Err(err) => {
                        last_err = Some(err);
                        remaining -= 1;
                    }
                }
            }
        }
        if remaining == 0 {
            return Err(last_err.unwrap_or(RequestError::ReceiverDown));
        }

        // `REQ-P2`: Single remaining slot directly awaits without any wake-set allocation.
        if remaining == 1 {
            let idx = self
                .slots
                .iter()
                .position(Option::is_some)
                .expect("remaining == 1 implies one live slot");
            return self.slots[idx].take().expect("single slot present").await;
        }

        // `REQ-P2`: Small fan-outs poll only surviving indices directly on the
        // stack with parent `cx` (O(remaining) even when `total >> 8`).
        if remaining <= SMALL_FAN_OUT_DIRECT_POLL_LIMIT {
            let mut live_indices = [0usize; SMALL_FAN_OUT_DIRECT_POLL_LIMIT];
            let mut live_len = 0usize;
            for (idx, slot) in self.slots.iter().enumerate() {
                if slot.is_some() {
                    live_indices[live_len] = idx;
                    live_len += 1;
                }
            }
            return poll_fn(|cx| {
                let mut pos = 0usize;
                while pos < live_len {
                    let idx = live_indices[pos];
                    let Some(slot) = self.slots[idx].as_mut() else {
                        live_len -= 1;
                        live_indices[pos] = live_indices[live_len];
                        continue;
                    };
                    match Pin::new(slot).poll(cx) {
                        Poll::Ready(Ok(val)) => {
                            self.slots[idx] = None;
                            self.cancel_all();
                            return Poll::Ready(Ok(val));
                        }
                        Poll::Ready(Err(err)) => {
                            self.slots[idx] = None;
                            last_err = Some(err);
                            remaining -= 1;
                            live_len -= 1;
                            live_indices[pos] = live_indices[live_len];
                            if remaining == 0 {
                                return Poll::Ready(Err(last_err
                                    .take()
                                    .unwrap_or(RequestError::ReceiverDown)));
                            }
                        }
                        Poll::Pending => {
                            pos += 1;
                        }
                    }
                }
                Poll::Pending
            })
            .await;
        }

        let wake_set = FanOutWakeSet::new_for_pending(&self.slots);
        let mut slot_wakers: Vec<Option<Waker>> = Vec::with_capacity(total);
        slot_wakers.resize_with(total, || None);

        poll_fn(|cx| {
            wake_set.register_parent(cx.waker());
            while wake_set.take_any_ready() {
                for word_idx in 0..wake_set.word_count() {
                    let mut bits = wake_set.take_ready_word(word_idx);
                    while bits != 0 {
                        let bit = bits.trailing_zeros() as usize;
                        bits &= bits - 1;
                        let idx = (word_idx << 6) | bit;
                        let Some(slot) = self.slots.get_mut(idx).and_then(Option::as_mut) else {
                            continue;
                        };
                        if slot_wakers[idx].is_none()
                            && let Some(ready) = slot.try_take_ready()
                        {
                            self.slots[idx] = None;
                            match ready {
                                Ok(val) => {
                                    self.cancel_all();
                                    return Poll::Ready(Ok(val));
                                }
                                Err(err) => {
                                    last_err = Some(err);
                                    remaining -= 1;
                                    if remaining == 0 {
                                        return Poll::Ready(Err(last_err
                                            .take()
                                            .unwrap_or(RequestError::ReceiverDown)));
                                    }
                                }
                            }
                            continue;
                        }
                        let waker_ref = slot_wakers[idx].get_or_insert_with(|| {
                            Waker::from(Arc::new(FanOutSlotWaker {
                                shared: Arc::clone(&wake_set),
                                idx,
                            }))
                        });
                        let mut sub_cx = TaskContext::from_waker(waker_ref);
                        match Pin::new(slot).poll(&mut sub_cx) {
                            Poll::Ready(Ok(val)) => {
                                self.slots[idx] = None;
                                self.cancel_all();
                                return Poll::Ready(Ok(val));
                            }
                            Poll::Ready(Err(err)) => {
                                self.slots[idx] = None;
                                last_err = Some(err);
                                remaining -= 1;
                                if remaining == 0 {
                                    return Poll::Ready(Err(last_err
                                        .take()
                                        .unwrap_or(RequestError::ReceiverDown)));
                                }
                            }
                            Poll::Pending => {}
                        }
                    }
                }
            }
            Poll::Pending
        })
        .await
    }
}

/// Shared atomic ready-slot bitmap eliminating `O(N^2)` linear future scans
/// across large scatter-gather fan-outs (`S3P-05` + `R4-PERF-03` inline 64-slot
/// fast word eliminating `Box<[AtomicU64]>` for `<= 64` targets).
struct FanOutWakeSet {
    word0: AtomicU64,
    extra_words: Option<Box<[AtomicU64]>>,
    any_ready: AtomicBool,
    parent_waker: Mutex<Option<Waker>>,
}

struct FanOutSlotWaker {
    shared: Arc<FanOutWakeSet>,
    idx: usize,
}

impl Wake for FanOutSlotWaker {
    #[inline]
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    #[inline]
    fn wake_by_ref(self: &Arc<Self>) {
        self.shared.mark_ready(self.idx);
    }
}

impl FanOutWakeSet {
    fn new_for_pending<R: Send + 'static>(slots: &[Option<AsyncSlot<'_, R>>]) -> Arc<Self> {
        let total = slots.len();
        let word_count = total.div_ceil(64);
        let mut mask0 = 0u64;
        for (i, s) in slots.iter().take(64).enumerate() {
            if s.is_some() {
                mask0 |= 1u64 << i;
            }
        }
        let extra_words = if word_count > 1 {
            let mut words = Vec::with_capacity(word_count - 1);
            for w in 1..word_count {
                let base = w << 6;
                let mut mask = 0u64;
                for (bit, s) in slots[base..total.min(base + 64)].iter().enumerate() {
                    if s.is_some() {
                        mask |= 1u64 << bit;
                    }
                }
                words.push(AtomicU64::new(mask));
            }
            Some(words.into_boxed_slice())
        } else {
            None
        };
        Arc::new(Self {
            word0: AtomicU64::new(mask0),
            extra_words,
            any_ready: AtomicBool::new(true),
            parent_waker: Mutex::new(None),
        })
    }

    /// Registers the parent task's [`Waker`], cloning the new waker and
    /// dropping any replaced waker strictly **outside** `parent_waker` mutex
    /// so custom `RawWaker` hooks can never self-deadlock (`REQ-B3`).
    #[inline]
    fn register_parent(&self, waker: &Waker) {
        let cloned = waker.clone();
        let old = {
            let mut guard = self
                .parent_waker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if guard.as_ref().is_some_and(|w| w.will_wake(&cloned)) {
                Some(cloned)
            } else {
                guard.replace(cloned)
            }
        };
        drop(old);
    }

    /// Marks slot `idx` ready and wakes the parent task at most once per poll
    /// cycle via `parent_waker.take()` — zero `Waker::clone` inside the mutex
    /// and zero duplicate wake storm on burst replies (`REQ-B3`, `REQ-P2`).
    #[inline]
    fn mark_ready(&self, idx: usize) {
        let word = idx >> 6;
        let mask = 1u64 << (idx & 63);
        if word == 0 {
            self.word0.fetch_or(mask, Ordering::Release);
        } else if let Some(ref extra) = self.extra_words {
            extra[word - 1].fetch_or(mask, Ordering::Release);
        }
        // Use an RMW (`swap`) rather than a plain `store` so concurrent
        // `mark_ready` calls extend the same C++20 release sequence on
        // `any_ready`: when the consumer's `take_any_ready()` (`AcqRel`)
        // observes `true`, it synchronizes-with EVERY preceding `mark_ready`
        // (and thus EVERY `word*.fetch_or(Release)`) in that release sequence,
        // preventing weak-memory lost wakeups (`REQ-B3`).
        self.any_ready.swap(true, Ordering::Release);
        let maybe_waker = self
            .parent_waker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(w) = maybe_waker {
            w.wake();
        }
    }

    #[inline]
    fn take_any_ready(&self) -> bool {
        self.any_ready.swap(false, Ordering::AcqRel)
    }

    #[inline]
    fn word_count(&self) -> usize {
        1 + self.extra_words.as_ref().map_or(0, |w| w.len())
    }

    #[inline]
    fn take_ready_word(&self, word_idx: usize) -> u64 {
        if word_idx == 0 {
            self.word0.swap(0, Ordering::AcqRel)
        } else {
            self.extra_words.as_ref().expect("extra_words present")[word_idx - 1]
                .swap(0, Ordering::AcqRel)
        }
    }
}

impl<R: Send + 'static> Drop for AsyncFanOutRequest<'_, R> {
    #[inline]
    fn drop(&mut self) {
        if let Some(t) = self.shared_timeout.take() {
            t.cancel();
        }
    }
}

impl<R: Send + 'static> fmt::Debug for AsyncFanOutRequest<'_, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncFanOutRequest")
            .field("slots", &self.slots.len())
            .field("has_immediate_err", &self.immediate_err.is_some())
            .finish()
    }
}

// ── BlockingFanOutRequest<'c, R> (BlockingCtx & ScopedActor) ─────────────────

pub(crate) enum BlockingFanOutSlot<R: Send + 'static> {
    Pending {
        message_id: MessageId,
        #[cfg(feature = "remote")]
        remote_decoder: RemoteReplyDecoder<R>,
        #[cfg(not(feature = "remote"))]
        _reply: PhantomData<fn() -> R>,
    },
    ImmediateErr(Option<RequestError>),
    Done,
}

/// Synchronous scatter-gather fan-out request handle returned by
/// `blocking_ctx.mail(req).fan_out_request(&targets, timeout)` and
/// `scoped.mail(req).fan_out_request(&targets, timeout)`.
///
/// Dropping this handle cancels every remaining pending slot immediately.
///
/// # Example
///
/// ```
/// # #[cfg(feature = "macros")]
/// # fn main() {
/// use std::time::Duration;
/// use raf::prelude::*;
///
/// #[derive(Clone, Debug)]
/// struct Echo(u32);
///
/// #[derive(Protocol, Debug)]
/// #[protocol(name = "doctest.request.blocking_fanout")]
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
/// let targets = sys.block_on(async {
///     vec![
///         sys.spawn_ready(EchoActor).await.unwrap(),
///         sys.spawn_ready(EchoActor).await.unwrap(),
///     ]
/// });
/// let scoped = sys.scoped();
/// let winner = scoped
///     .mail(Echo(7))
///     .fan_out_request(&targets, Duration::from_secs(5))
///     .select_any()
///     .unwrap();
/// assert_eq!(winner, 7);
/// drop(scoped);
/// sys.shutdown_blocking().unwrap();
/// # }
/// # #[cfg(not(feature = "macros"))]
/// # fn main() {}
/// ```
#[must_use = "call .select_all() or .select_any() to block for the fan-out result"]
pub struct BlockingFanOutRequest<'c, R: Send + 'static> {
    endpoint: Option<&'c dyn BlockingMailEndpoint>,
    slots: Vec<BlockingFanOutSlot<R>>,
    immediate_err: Option<RequestError>,
    shared_timeout: Option<Scheduled>,
}

impl<'c, R: Send + 'static> BlockingFanOutRequest<'c, R> {
    #[inline]
    pub(crate) fn empty() -> Self {
        Self {
            endpoint: None,
            slots: Vec::new(),
            immediate_err: None,
            shared_timeout: None,
        }
    }

    #[inline]
    pub(crate) fn immediate_err(err: RequestError) -> Self {
        Self {
            endpoint: None,
            slots: Vec::new(),
            immediate_err: Some(err),
            shared_timeout: None,
        }
    }

    #[inline]
    pub(crate) fn from_slots(
        endpoint: &'c dyn BlockingMailEndpoint,
        slots: Vec<BlockingFanOutSlot<R>>,
        shared_timeout: Option<Scheduled>,
    ) -> Self {
        Self {
            endpoint: Some(endpoint),
            slots,
            immediate_err: None,
            shared_timeout,
        }
    }

    fn cancel_remaining(&mut self) {
        if let Some(t) = self.shared_timeout.take() {
            t.cancel();
        }
        if let Some(ep) = self.endpoint {
            for slot in &mut self.slots {
                if let BlockingFanOutSlot::Pending { message_id, .. } = *slot {
                    *slot = BlockingFanOutSlot::Done;
                    ep.cancel_request(message_id);
                }
            }
        }
    }

    #[inline]
    fn decode_slot(
        boxed: Box<dyn Any + Send>,
        #[cfg(feature = "remote")] remote_decoder: Option<RemoteReplyDecoder<R>>,
    ) -> Result<R, RequestError> {
        decode_blocking_reply(
            boxed,
            #[cfg(feature = "remote")]
            remote_decoder,
        )
    }

    /// Blocks until **all** targets reply `Ok`, preserving the exact input
    /// `targets` slice order in the returned `Vec<R>`.
    ///
    /// Fails fast on the first `Err` (or control interruption on `BlockingCtx`),
    /// immediately cancelling all remaining pending slots.
    pub fn select_all(mut self) -> Result<Vec<R>, RequestError> {
        if let Some(err) = self.immediate_err.take() {
            self.cancel_remaining();
            return Err(err);
        }
        let total = self.slots.len();
        if total == 0 {
            return Ok(Vec::new());
        }
        let ep = self.endpoint.expect("non-empty fan-out must have endpoint");

        // `REQ-P2`: Single-target fast path avoids allocating `results`,
        // `active_indices`, and `active_ids` temporary `Vec`s.
        if total == 1 {
            return match self.slots[0] {
                BlockingFanOutSlot::ImmediateErr(ref mut err) => {
                    let e = err.take().expect("immediate error present");
                    self.slots[0] = BlockingFanOutSlot::Done;
                    Err(e)
                }
                BlockingFanOutSlot::Pending {
                    message_id,
                    #[cfg(feature = "remote")]
                    remote_decoder,
                    ..
                } => {
                    let (_, outcome) = match ep.wait_for_any_response(&[message_id]) {
                        Ok(ready) => ready,
                        Err(abort_err) => {
                            self.cancel_remaining();
                            return Err(abort_err);
                        }
                    };
                    self.slots[0] = BlockingFanOutSlot::Done;
                    let val = Self::decode_slot(
                        outcome?,
                        #[cfg(feature = "remote")]
                        Some(remote_decoder),
                    )?;
                    Ok(vec![val])
                }
                BlockingFanOutSlot::Done => Err(RequestError::ReceiverDown),
            };
        }

        // Fail fast if any target already failed synchronously during dispatch.
        for slot in &mut self.slots {
            if let BlockingFanOutSlot::ImmediateErr(err) = slot {
                let err = err.take().expect("immediate error present");
                self.cancel_remaining();
                return Err(err);
            }
        }

        let mut results: Vec<Option<R>> = Vec::with_capacity(total);
        results.resize_with(total, || None);
        let mut active_indices: Vec<usize> = Vec::with_capacity(total);
        let mut active_ids: Vec<MessageId> = Vec::with_capacity(total);
        for (idx, slot) in self.slots.iter().enumerate() {
            if let BlockingFanOutSlot::Pending { message_id, .. } = *slot {
                active_indices.push(idx);
                active_ids.push(message_id);
            }
        }

        while !active_ids.is_empty() {
            let (pos, outcome) = match ep.wait_for_any_response(&active_ids) {
                Ok(ready) => ready,
                Err(abort_err) => {
                    self.cancel_remaining();
                    return Err(abort_err);
                }
            };
            let orig_idx = active_indices.swap_remove(pos);
            let _ = active_ids.swap_remove(pos);

            let prev = std::mem::replace(&mut self.slots[orig_idx], BlockingFanOutSlot::Done);
            #[cfg(feature = "remote")]
            let decoder = match prev {
                BlockingFanOutSlot::Pending { remote_decoder, .. } => Some(remote_decoder),
                _ => None,
            };
            #[cfg(not(feature = "remote"))]
            let _ = prev;

            match outcome {
                Ok(boxed) => match Self::decode_slot(
                    boxed,
                    #[cfg(feature = "remote")]
                    decoder,
                ) {
                    Ok(val) => results[orig_idx] = Some(val),
                    Err(err) => {
                        self.cancel_remaining();
                        return Err(err);
                    }
                },
                Err(err) => {
                    self.cancel_remaining();
                    return Err(err);
                }
            }
        }

        Ok(results
            .into_iter()
            .map(|opt| opt.expect("all fan-out slots populated"))
            .collect())
    }

    /// Blocks until **any** target replies `Ok(val)`, immediately cancelling
    /// all remaining pending slots.
    ///
    /// Empty `targets` returns `Err(RequestError::ReceiverDown)`. Only fails if
    /// every target fails (returning the last error) or if interrupted by a
    /// fatal control signal (`Kill` / untrapped abnormal `LinkedExit`).
    pub fn select_any(mut self) -> Result<R, RequestError> {
        if let Some(err) = self.immediate_err.take() {
            self.cancel_remaining();
            return Err(err);
        }
        let total = self.slots.len();
        if total == 0 {
            return Err(RequestError::ReceiverDown);
        }
        let ep = self.endpoint.expect("non-empty fan-out must have endpoint");

        // `REQ-P2`: Single-target fast path avoids allocating temporary `Vec`s.
        if total == 1 {
            return match self.slots[0] {
                BlockingFanOutSlot::ImmediateErr(ref mut err) => {
                    let e = err.take().unwrap_or(RequestError::ReceiverDown);
                    self.slots[0] = BlockingFanOutSlot::Done;
                    Err(e)
                }
                BlockingFanOutSlot::Pending {
                    message_id,
                    #[cfg(feature = "remote")]
                    remote_decoder,
                    ..
                } => {
                    let (_, outcome) = match ep.wait_for_any_response(&[message_id]) {
                        Ok(ready) => ready,
                        Err(abort_err) => {
                            self.cancel_remaining();
                            return Err(abort_err);
                        }
                    };
                    self.slots[0] = BlockingFanOutSlot::Done;
                    Self::decode_slot(
                        outcome?,
                        #[cfg(feature = "remote")]
                        Some(remote_decoder),
                    )
                }
                BlockingFanOutSlot::Done => Err(RequestError::ReceiverDown),
            };
        }

        let mut last_err: Option<RequestError> = None;
        let mut active_indices: Vec<usize> = Vec::with_capacity(total);
        let mut active_ids: Vec<MessageId> = Vec::with_capacity(total);

        for (idx, slot) in self.slots.iter_mut().enumerate() {
            match slot {
                BlockingFanOutSlot::Pending { message_id, .. } => {
                    active_indices.push(idx);
                    active_ids.push(*message_id);
                }
                BlockingFanOutSlot::ImmediateErr(err) => {
                    last_err = err.take();
                    *slot = BlockingFanOutSlot::Done;
                }
                BlockingFanOutSlot::Done => {}
            }
        }

        while !active_ids.is_empty() {
            let (pos, outcome) = match ep.wait_for_any_response(&active_ids) {
                Ok(ready) => ready,
                Err(abort_err) => {
                    self.cancel_remaining();
                    return Err(abort_err);
                }
            };
            let orig_idx = active_indices.swap_remove(pos);
            let _ = active_ids.swap_remove(pos);

            let prev = std::mem::replace(&mut self.slots[orig_idx], BlockingFanOutSlot::Done);
            #[cfg(feature = "remote")]
            let decoder = match prev {
                BlockingFanOutSlot::Pending { remote_decoder, .. } => Some(remote_decoder),
                _ => None,
            };
            #[cfg(not(feature = "remote"))]
            let _ = prev;

            match outcome {
                Ok(boxed) => match Self::decode_slot(
                    boxed,
                    #[cfg(feature = "remote")]
                    decoder,
                ) {
                    Ok(val) => {
                        self.cancel_remaining();
                        return Ok(val);
                    }
                    Err(err) => {
                        last_err = Some(err);
                    }
                },
                Err(err) => {
                    last_err = Some(err);
                }
            }
        }

        Err(last_err.unwrap_or(RequestError::ReceiverDown))
    }
}

impl<R: Send + 'static> Drop for BlockingFanOutRequest<'_, R> {
    fn drop(&mut self) {
        self.cancel_remaining();
    }
}

impl<R: Send + 'static> fmt::Debug for BlockingFanOutRequest<'_, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockingFanOutRequest")
            .field("slots", &self.slots.len())
            .field("has_immediate_err", &self.immediate_err.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ReentrantDropWaker {
        wake_set: Arc<FanOutWakeSet>,
        idx: usize,
        wakes: Arc<std::sync::atomic::AtomicUsize>,
        dropped_reentered: Arc<AtomicBool>,
    }

    impl Wake for ReentrantDropWaker {
        fn wake(self: Arc<Self>) {
            self.wakes.fetch_add(1, Ordering::AcqRel);
        }
    }

    impl Drop for ReentrantDropWaker {
        fn drop(&mut self) {
            // Re-entering `FanOutWakeSet::mark_ready` from inside `Waker::drop`
            // deadlocked before `REQ-B3` because `register_parent` dropped the
            // replaced waker while still holding `parent_waker` mutex.
            self.wake_set.mark_ready(self.idx);
            self.dropped_reentered.store(true, Ordering::Release);
        }
    }

    #[test]
    fn req_b3_fan_out_wake_set_reentrant_waker_drop_never_deadlocks_miri_safe() {
        let wake_set = Arc::new(FanOutWakeSet {
            word0: AtomicU64::new(0),
            extra_words: None,
            any_ready: AtomicBool::new(false),
            parent_waker: Mutex::new(None),
        });
        let ran = Arc::new(AtomicBool::new(false));
        let wakes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let w1 = Waker::from(Arc::new(ReentrantDropWaker {
            wake_set: Arc::clone(&wake_set),
            idx: 3,
            wakes: Arc::clone(&wakes),
            dropped_reentered: Arc::clone(&ran),
        }));
        wake_set.register_parent(&w1);
        drop(w1);
        assert!(!ran.load(Ordering::Acquire));

        // Replacing `w1` with `Waker::noop()` drops the last `Arc<ReentrantDropWaker>`
        // strictly outside `parent_waker` mutex, so `Drop -> mark_ready(3)` succeeds!
        wake_set.register_parent(Waker::noop());
        assert!(ran.load(Ordering::Acquire));
        assert_eq!(wakes.load(Ordering::Acquire), 0);
        assert!(wake_set.take_any_ready());
        assert_eq!(wake_set.take_ready_word(0), 1u64 << 3);

        // Verify `parent_waker.take()` wakes at most once across a burst of ready slots.
        let wakes2 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ran2 = Arc::new(AtomicBool::new(false));
        let w2 = Waker::from(Arc::new(ReentrantDropWaker {
            wake_set: Arc::clone(&wake_set),
            idx: 7,
            wakes: Arc::clone(&wakes2),
            dropped_reentered: Arc::clone(&ran2),
        }));
        wake_set.register_parent(&w2);
        drop(w2);
        wake_set.mark_ready(1);
        wake_set.mark_ready(2);
        assert_eq!(wakes2.load(Ordering::Acquire), 1);
        assert!(ran2.load(Ordering::Acquire));
        assert!(wake_set.take_any_ready());
        assert_eq!(
            wake_set.take_ready_word(0),
            (1u64 << 1) | (1u64 << 2) | (1u64 << 7)
        );
    }
}
