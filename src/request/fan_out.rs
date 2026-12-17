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

#[cfg(feature = "remote")]
use crate::actor::recipient::RemoteReplyDecoder;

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
#[must_use = "call .select_all().await or .select_any().await to resolve the fan-out"]
pub struct AsyncFanOutRequest<'c, R: Send + 'static> {
    slots: Vec<Option<AsyncSlot<'c, R>>>,
    immediate_err: Option<RequestError>,
}

impl<'c, R: Send + 'static> AsyncFanOutRequest<'c, R> {
    #[inline]
    pub(crate) fn empty() -> Self {
        Self {
            slots: Vec::new(),
            immediate_err: None,
        }
    }

    #[inline]
    pub(crate) fn immediate_err(err: RequestError) -> Self {
        Self {
            slots: Vec::new(),
            immediate_err: Some(err),
        }
    }

    #[inline]
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            slots: Vec::with_capacity(capacity),
            immediate_err: None,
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
                        if let Some(ready) = slot.try_take_ready() {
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
                        if let Some(ready) = slot.try_take_ready() {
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

    #[inline]
    fn register_parent(&self, waker: &Waker) {
        let mut guard = self
            .parent_waker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !guard.as_ref().is_some_and(|w| w.will_wake(waker)) {
            *guard = Some(waker.clone());
        }
    }

    #[inline]
    fn mark_ready(&self, idx: usize) {
        let word = idx >> 6;
        let mask = 1u64 << (idx & 63);
        if word == 0 {
            self.word0.fetch_or(mask, Ordering::Release);
        } else if let Some(ref extra) = self.extra_words {
            extra[word - 1].fetch_or(mask, Ordering::Release);
        }
        self.any_ready.store(true, Ordering::Release);
        let maybe_waker = self
            .parent_waker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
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
#[must_use = "call .select_all() or .select_any() to block for the fan-out result"]
pub struct BlockingFanOutRequest<'c, R: Send + 'static> {
    endpoint: Option<&'c dyn BlockingMailEndpoint>,
    slots: Vec<BlockingFanOutSlot<R>>,
    immediate_err: Option<RequestError>,
}

impl<'c, R: Send + 'static> BlockingFanOutRequest<'c, R> {
    #[inline]
    pub(crate) fn empty() -> Self {
        Self {
            endpoint: None,
            slots: Vec::new(),
            immediate_err: None,
        }
    }

    #[inline]
    pub(crate) fn immediate_err(err: RequestError) -> Self {
        Self {
            endpoint: None,
            slots: Vec::new(),
            immediate_err: Some(err),
        }
    }

    #[inline]
    pub(crate) fn from_slots(
        endpoint: &'c dyn BlockingMailEndpoint,
        slots: Vec<BlockingFanOutSlot<R>>,
    ) -> Self {
        Self {
            endpoint: Some(endpoint),
            slots,
            immediate_err: None,
        }
    }

    fn cancel_remaining(&mut self) {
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

        // Fail fast if any target already failed synchronously during dispatch.
        for slot in &mut self.slots {
            if let BlockingFanOutSlot::ImmediateErr(err) = slot {
                let err = err.take().expect("immediate error present");
                self.cancel_remaining();
                return Err(err);
            }
        }

        let mut results: Vec<Option<R>> = (0..total).map(|_| None).collect();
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
