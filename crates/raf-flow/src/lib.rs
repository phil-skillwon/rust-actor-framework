#![forbid(unsafe_code)]
//! Demand-driven reactive backpressure stream combinators (`Flow<T>`) built on
//! [`raf::lockfree::SpscRing`], [`futures_core::Stream`], and
//! [`raf::Context::consume_stream`].
//!
//! # Invariants
//!
//! - **100% Safe Rust** (`#![forbid(unsafe_code)]`).
//! - **Zero busy-wait polling**: operators park on real `Waker` notifications and
//!   timers (`Waker` / `tokio::sync::Notify` / `tokio::time::Sleep`) without
//!   spin-waking idle executors.
//! - **Strict bounded memory (`O(batch_credits)`)**: upstream sources are only
//!   polled when downstream has available credit or bounded buffer capacity.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll, Waker};
use std::time::Duration;

use futures_core::Stream;
use raf::lockfree::{PushError, SpscConsumer, SpscProducer, SpscRing};
use raf::{Actor, Context, StreamSubscription};
use tokio::sync::Notify;
use tokio::time::{Instant as TokioInstant, Sleep};

/// Maximum synchronous filter rejections processed in one `poll_next` turn before
/// cooperatively yielding back to the async runtime scheduler.
pub const FILTER_COOP_BUDGET: usize = 1024;

/// Composable, demand-driven asynchronous stream pipeline (`Send + 'static + Unpin`)
/// bridging directly into RAF actors via [`Flow::consume_on`].
pub struct Flow<T: Send + 'static> {
    inner: Pin<Box<dyn Stream<Item = T> + Send + 'static>>,
}

impl<T: Send + 'static> fmt::Debug for Flow<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Flow").finish_non_exhaustive()
    }
}

impl<T: Send + 'static> Stream for Flow<T> {
    type Item = T;

    #[inline]
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<T: Send + 'static> Flow<T> {
    /// Wraps any `futures_core::Stream<Item = T> + Send + 'static` into a [`Flow<T>`].
    pub fn from_stream<S>(stream: S) -> Self
    where
        S: Stream<Item = T> + Send + 'static,
    {
        Self {
            inner: Box::pin(stream),
        }
    }

    /// Creates a finite [`Flow<T>`] yielding items from any `Send + 'static` iterator.
    #[allow(clippy::should_implement_trait)]
    pub fn from_iter<I>(iter: I) -> Self
    where
        I: IntoIterator<Item = T>,
        I::IntoIter: Send + 'static,
    {
        Self::from_stream(IterStream {
            iter: iter.into_iter(),
        })
    }

    /// Creates a [`Flow<T>`] draining a wait-free [`raf::lockfree::SpscConsumer<T>`].
    ///
    /// Drains all items currently queued in `consumer` in strict FIFO order and
    /// finishes cleanly (`Poll::Ready(None)`) once empty, with zero busy-wait polling.
    /// For live cross-task streaming with async wakeup and backpressure, see
    /// [`Self::spsc_channel`].
    pub fn from_spsc(consumer: SpscConsumer<T>) -> Self {
        Self::from_stream(RawSpscDrainStream { rx: consumer })
    }

    /// Creates a paired async-notified wait-free [`SpscRing`] producer and [`Flow<T>`]
    /// consumer with capacity rounded up to a power of two (`>= 2`).
    ///
    /// - Zero busy-wait on both producer ([`FlowSpscProducer::push_async`]) and
    ///   consumer (`Stream::poll_next`).
    /// - Automatically signals stream EOF when [`FlowSpscProducer`] is closed or dropped,
    ///   and wakes any parked producer if the downstream [`Flow<T>`] is cancelled/dropped.
    pub fn spsc_channel(min_capacity: usize) -> (FlowSpscProducer<T>, Self) {
        let (tx, rx) = SpscRing::channel(min_capacity.max(2));
        let signal = Arc::new(SpscFlowSignal {
            consumer_waker: Mutex::new(None),
            push_drop_gate: Mutex::new(()),
            space_ready: Notify::new(),
            producer_closed: AtomicBool::new(false),
            consumer_closed: AtomicBool::new(false),
        });
        let producer = FlowSpscProducer {
            tx,
            signal: Arc::clone(&signal),
        };
        let flow = Self::from_stream(NotifiedSpscStream { rx, signal });
        (producer, flow)
    }

    /// Transforms each element synchronously on demand (`1 -> 1`, zero extra buffering).
    pub fn map<U: Send + 'static>(self, f: impl FnMut(T) -> U + Send + 'static) -> Flow<U> {
        Flow::from_stream(MapStream {
            upstream: self.inner,
            map_fn: f,
        })
    }

    /// Retains only elements satisfying `predicate` on demand (cooperatively yielding
    /// after [`FILTER_COOP_BUDGET`] consecutive synchronous rejections).
    pub fn filter(self, predicate: impl FnMut(&T) -> bool + Send + 'static) -> Self {
        Self::from_stream(FilterStream {
            upstream: self.inner,
            predicate,
        })
    }

    /// Groups elements into `Vec<T>` batches of up to `max_items` (`>= 1`), flushing
    /// partial non-empty batches once `max_wait` elapses since the batch's first item
    /// arrived (or when upstream reaches EOF).
    ///
    /// Zero idle timer wakeups: the flush timer is only armed while a partial batch is
    /// buffered.
    pub fn batch(self, max_items: usize, max_wait: Duration) -> Flow<Vec<T>> {
        let cap = max_items.max(1);
        Flow::from_stream(BatchStream {
            upstream: self.inner,
            upstream_done: false,
            max_items: cap,
            max_wait,
            buffer: Vec::new(),
            deadline_sleep: None,
        })
    }

    /// Buffers at most `capacity` (`>= 1`) prefetched items inside an inline wait-free
    /// [`SpscRing<T>`], smoothing upstream bursts while strictly bounding peak buffered
    /// items to `<= capacity` with zero background tasks and zero busy-wait.
    pub fn buffer_bounded(self, capacity: usize) -> Self {
        let limit = capacity.max(1);
        let (tx, rx) = SpscRing::channel(limit);
        Self::from_stream(BufferBoundedStream {
            upstream: self.inner,
            upstream_done: false,
            limit,
            count: 0,
            tx,
            rx,
        })
    }

    /// Rate-limits emission to at most `max_per_interval` (`>= 1`) items per `interval`.
    ///
    /// Enforces rate-limit tokens **before** polling upstream so backpressure propagates
    /// directly to upstream producers with zero unbounded intermediate buffering.
    pub fn throttle(self, max_per_interval: usize, interval: Duration) -> Self {
        if interval.is_zero() {
            return self;
        }
        Self::from_stream(ThrottleStream {
            upstream: self.inner,
            max_per_interval: max_per_interval.max(1),
            interval,
            window_end: None,
            emitted_in_window: 0,
            sleep: None,
        })
    }

    /// Multiplexes `self` and `other` with fair round-robin polling so neither branch
    /// can starve the other under sustained load. Completes once both branches reach EOF.
    pub fn merge(self, other: Self) -> Self {
        Self::from_stream(MergeStream {
            a: self.inner,
            b: other.inner,
            a_done: false,
            b_done: false,
            a_first: true,
        })
    }

    /// Bridges this [`Flow<T>`] directly into an event-based RAF [`Actor`] via
    /// [`Context::consume_stream`], enforcing strict `O(batch_credits)` demand-driven
    /// pull backpressure.
    pub fn consume_on<A: Actor>(
        self,
        ctx: &Context<A>,
        batch_credits: usize,
        map_item: impl FnMut(T) -> A::Protocol + Send + 'static,
        on_done: impl FnOnce() -> Option<A::Protocol> + Send + 'static,
    ) -> StreamSubscription {
        ctx.consume_stream(self, batch_credits, map_item, on_done)
    }

    /// Same as [`Self::consume_on`], while holding a strong actor keepalive until the
    /// flow completes, is cancelled via [`StreamSubscription::cancel`], or the actor quits.
    pub fn consume_on_with_keepalive<A: Actor>(
        self,
        ctx: &Context<A>,
        batch_credits: usize,
        map_item: impl FnMut(T) -> A::Protocol + Send + 'static,
        on_done: impl FnOnce() -> Option<A::Protocol> + Send + 'static,
    ) -> StreamSubscription {
        ctx.consume_stream_with_keepalive(self, batch_credits, map_item, on_done)
    }
}

// ── Async-Notified SPSC Channel (`Flow::spsc_channel`) ──────────────────────

struct SpscFlowSignal {
    consumer_waker: Mutex<Option<Waker>>,
    /// Uncontended single-producer / consumer-`Drop`-only gate guaranteeing
    /// strict linearizability between `try_push` (`Ok(())` vs `Closed(item)`)
    /// and `NotifiedSpscStream::drop` (`GLM-BUG-07`; never touched by `poll_next`).
    push_drop_gate: Mutex<()>,
    space_ready: Notify,
    producer_closed: AtomicBool,
    consumer_closed: AtomicBool,
}

impl SpscFlowSignal {
    #[inline]
    fn register_consumer_waker(&self, waker: &Waker) {
        let mut guard = self
            .consumer_waker
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let should_update = guard.as_ref().is_none_or(|prev| !prev.will_wake(waker));
        if should_update {
            let old = guard.replace(waker.clone());
            drop(guard);
            drop(old);
        }
    }

    #[inline]
    fn clear_consumer_waker(&self) {
        let old = self
            .consumer_waker
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        drop(old);
    }

    #[inline]
    fn wake_consumer(&self) {
        let waker = self
            .consumer_waker
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(w) = waker {
            w.wake();
        }
    }
}

/// Async-aware single-producer handle paired with a [`Flow<T>`] via [`Flow::spsc_channel`].
pub struct FlowSpscProducer<T: Send + 'static> {
    tx: SpscProducer<T>,
    signal: Arc<SpscFlowSignal>,
}

impl<T: Send + 'static> fmt::Debug for FlowSpscProducer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlowSpscProducer")
            .field("capacity", &self.tx.capacity())
            .field("len", &self.tx.len())
            .field(
                "closed",
                &(self.signal.producer_closed.load(Ordering::Acquire)
                    || self.signal.consumer_closed.load(Ordering::Acquire)),
            )
            .finish()
    }
}

impl<T: Send + 'static> FlowSpscProducer<T> {
    #[inline]
    fn push_checked_parts(
        tx: &mut raf::lockfree::SpscProducer<T>,
        signal: &SpscFlowSignal,
        item: T,
    ) -> Result<(), PushError<T>> {
        if signal.producer_closed.load(Ordering::Acquire)
            || signal.consumer_closed.load(Ordering::Acquire)
        {
            return Err(PushError::Closed(item));
        }
        let res = {
            let _gate = signal
                .push_drop_gate
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if signal.producer_closed.load(Ordering::Acquire)
                || signal.consumer_closed.load(Ordering::Acquire)
            {
                return Err(PushError::Closed(item));
            }
            tx.push(item)
        };
        if res.is_ok() {
            signal.wake_consumer();
        }
        res
    }

    /// Attempts a non-blocking push into the underlying [`SpscRing`].
    pub fn try_push(&mut self, item: T) -> Result<(), PushError<T>> {
        Self::push_checked_parts(&mut self.tx, &self.signal, item)
    }

    /// Asynchronously pushes `item`, parking without busy-waiting whenever the
    /// bounded [`SpscRing`] is full until the consumer drains space or drops.
    pub async fn push_async(&mut self, mut item: T) -> Result<(), PushError<T>> {
        let Self { tx, signal } = self;
        loop {
            if signal.producer_closed.load(Ordering::Acquire)
                || signal.consumer_closed.load(Ordering::Acquire)
            {
                return Err(PushError::Closed(item));
            }
            let notified = signal.space_ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match Self::push_checked_parts(tx, signal, item) {
                Ok(()) => return Ok(()),
                Err(PushError::Full(returned)) => {
                    if signal.producer_closed.load(Ordering::Acquire)
                        || signal.consumer_closed.load(Ordering::Acquire)
                    {
                        return Err(PushError::Closed(returned));
                    }
                    item = returned;
                    notified.await;
                }
                Err(PushError::Closed(returned)) => return Err(PushError::Closed(returned)),
            }
        }
    }

    /// Marks the SPSC stream closed so the downstream [`Flow<T>`] observes EOF
    /// after draining all remaining buffered items.
    pub fn close(&self) {
        if !self.signal.producer_closed.swap(true, Ordering::AcqRel) {
            self.signal.wake_consumer();
            self.signal.space_ready.notify_waiters();
        }
    }

    /// Returns the fixed capacity of the underlying [`SpscRing`].
    #[inline]
    pub fn capacity(&self) -> usize {
        self.tx.capacity()
    }
}

impl<T: Send + 'static> Drop for FlowSpscProducer<T> {
    fn drop(&mut self) {
        self.close();
    }
}

// ── Concrete Stream Operator State Machines (Zero Busy-Wait) ────────────────

struct IterStream<I> {
    iter: I,
}

impl<I: Iterator> Unpin for IterStream<I> {}

impl<I: Iterator> Stream for IterStream<I> {
    type Item = I::Item;

    #[inline]
    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.iter.next())
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.iter.size_hint()
    }
}

struct RawSpscDrainStream<T> {
    rx: SpscConsumer<T>,
}

impl<T> Unpin for RawSpscDrainStream<T> {}

impl<T> Stream for RawSpscDrainStream<T> {
    type Item = T;

    #[inline]
    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.rx.pop())
    }
}

struct NotifiedSpscStream<T: Send + 'static> {
    rx: SpscConsumer<T>,
    signal: Arc<SpscFlowSignal>,
}

impl<T: Send + 'static> Unpin for NotifiedSpscStream<T> {}

impl<T: Send + 'static> Stream for NotifiedSpscStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        if let Some(item) = self.rx.pop() {
            self.signal.space_ready.notify_one();
            return Poll::Ready(Some(item));
        }
        if self.signal.producer_closed.load(Ordering::Acquire) {
            if let Some(item) = self.rx.pop() {
                self.signal.space_ready.notify_one();
                return Poll::Ready(Some(item));
            }
            return Poll::Ready(None);
        }
        self.signal.register_consumer_waker(cx.waker());
        if let Some(item) = self.rx.pop() {
            self.signal.clear_consumer_waker();
            self.signal.space_ready.notify_one();
            return Poll::Ready(Some(item));
        }
        if self.signal.producer_closed.load(Ordering::Acquire) {
            self.signal.clear_consumer_waker();
            if let Some(item) = self.rx.pop() {
                self.signal.space_ready.notify_one();
                return Poll::Ready(Some(item));
            }
            return Poll::Ready(None);
        }
        Poll::Pending
    }
}

impl<T: Send + 'static> Drop for NotifiedSpscStream<T> {
    fn drop(&mut self) {
        // Hold `push_drop_gate` ONLY across setting `consumer_closed = true` so
        // every subsequent `try_push` observes `Closed` strictly linearizably,
        // then release the mutex BEFORE waking blocked producers or running
        // arbitrary `T::drop` (preventing re-entrant / AB-BA deadlocks and
        // ensuring a panicking `T::drop` never skips `space_ready.notify_waiters()`).
        {
            let _gate = self
                .signal
                .push_drop_gate
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            self.signal.consumer_closed.store(true, Ordering::Release);
        }
        self.signal.clear_consumer_waker();
        self.signal.space_ready.notify_waiters();
        while self.rx.pop().is_some() {}
    }
}

struct MapStream<T, F> {
    upstream: Pin<Box<dyn Stream<Item = T> + Send + 'static>>,
    map_fn: F,
}

impl<T, F> Unpin for MapStream<T, F> {}

impl<T, U, F> Stream for MapStream<T, F>
where
    F: FnMut(T) -> U,
{
    type Item = U;

    #[inline]
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        match this.upstream.as_mut().poll_next(cx) {
            Poll::Ready(Some(item)) => Poll::Ready(Some((this.map_fn)(item))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.upstream.size_hint()
    }
}

struct FilterStream<T, F> {
    upstream: Pin<Box<dyn Stream<Item = T> + Send + 'static>>,
    predicate: F,
}

impl<T, F> Unpin for FilterStream<T, F> {}

impl<T, F> Stream for FilterStream<T, F>
where
    F: FnMut(&T) -> bool,
{
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        let mut rejected = 0usize;
        loop {
            match this.upstream.as_mut().poll_next(cx) {
                Poll::Ready(Some(item)) => {
                    if (this.predicate)(&item) {
                        return Poll::Ready(Some(item));
                    }
                    rejected += 1;
                    if rejected >= FILTER_COOP_BUDGET {
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                }
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

struct BatchStream<T> {
    upstream: Pin<Box<dyn Stream<Item = T> + Send + 'static>>,
    upstream_done: bool,
    max_items: usize,
    max_wait: Duration,
    buffer: Vec<T>,
    deadline_sleep: Option<Pin<Box<Sleep>>>,
}

impl<T> Unpin for BatchStream<T> {}

impl<T> BatchStream<T> {
    #[inline]
    fn flush_buffer(&mut self) -> Vec<T> {
        self.deadline_sleep = None;
        std::mem::take(&mut self.buffer)
    }
}

impl<T> Stream for BatchStream<T> {
    type Item = Vec<T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        if this.upstream_done {
            return if this.buffer.is_empty() {
                Poll::Ready(None)
            } else {
                Poll::Ready(Some(this.flush_buffer()))
            };
        }

        while this.buffer.len() < this.max_items {
            // A timer and new input can become ready in the same turn.
            // Flush first so new arrivals cannot enter an expired batch.
            if let Some(sleep) = &this.deadline_sleep
                && TokioInstant::now() >= sleep.deadline()
            {
                return Poll::Ready(Some(this.flush_buffer()));
            }
            match this.upstream.as_mut().poll_next(cx) {
                Poll::Ready(Some(item)) => {
                    if this.buffer.is_empty() {
                        this.buffer.reserve(this.max_items.min(64));
                        if this.max_items > 1 && !this.max_wait.is_zero() {
                            this.deadline_sleep = Some(Box::pin(tokio::time::sleep(this.max_wait)));
                        }
                    }
                    this.buffer.push(item);
                    if this.buffer.len() >= this.max_items {
                        return Poll::Ready(Some(this.flush_buffer()));
                    }
                }
                Poll::Ready(None) => {
                    this.upstream_done = true;
                    return if this.buffer.is_empty() {
                        this.deadline_sleep = None;
                        Poll::Ready(None)
                    } else {
                        Poll::Ready(Some(this.flush_buffer()))
                    };
                }
                Poll::Pending => break,
            }
        }

        if this.buffer.is_empty() {
            return Poll::Pending;
        }
        if this.max_wait.is_zero() {
            return Poll::Ready(Some(this.flush_buffer()));
        }
        if let Some(ref mut sleep) = this.deadline_sleep
            && sleep.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(Some(this.flush_buffer()));
        }
        Poll::Pending
    }
}

struct BufferBoundedStream<T> {
    upstream: Pin<Box<dyn Stream<Item = T> + Send + 'static>>,
    upstream_done: bool,
    limit: usize,
    count: usize,
    tx: SpscProducer<T>,
    rx: SpscConsumer<T>,
}

impl<T> Unpin for BufferBoundedStream<T> {}

impl<T> Stream for BufferBoundedStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        while !this.upstream_done && this.count < this.limit {
            match this.upstream.as_mut().poll_next(cx) {
                Poll::Ready(Some(item)) => {
                    if this.tx.push(item).is_ok() {
                        this.count += 1;
                    } else {
                        break;
                    }
                }
                Poll::Ready(None) => {
                    this.upstream_done = true;
                    break;
                }
                Poll::Pending => break,
            }
        }

        if let Some(item) = this.rx.pop() {
            this.count = this.count.saturating_sub(1);
            return Poll::Ready(Some(item));
        }
        if this.upstream_done {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

struct ThrottleStream<T> {
    upstream: Pin<Box<dyn Stream<Item = T> + Send + 'static>>,
    max_per_interval: usize,
    interval: Duration,
    window_end: Option<TokioInstant>,
    emitted_in_window: usize,
    sleep: Option<Pin<Box<Sleep>>>,
}

impl<T> Unpin for ThrottleStream<T> {}

impl<T> Stream for ThrottleStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();

        // Enforce rate-limit gate BEFORE polling upstream so backpressure reaches
        // upstream producers without buffering an extra unauthorized item.
        if this.emitted_in_window >= this.max_per_interval {
            if let Some(end) = this.window_end {
                let now = TokioInstant::now();
                if now < end {
                    let sleep = this
                        .sleep
                        .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(end)));
                    if sleep.as_mut().poll(cx).is_pending() {
                        return Poll::Pending;
                    }
                }
            }
            this.sleep = None;
            this.window_end = None;
            this.emitted_in_window = 0;
        }

        match this.upstream.as_mut().poll_next(cx) {
            Poll::Ready(Some(item)) => {
                let now = TokioInstant::now();
                if let Some(end) = this.window_end
                    && now >= end
                {
                    this.window_end = None;
                    this.emitted_in_window = 0;
                }
                if this.window_end.is_none() {
                    const MAX_THROTTLE_WINDOW: Duration = Duration::from_secs(365 * 24 * 3600);
                    let clamped = this.interval.min(MAX_THROTTLE_WINDOW);
                    this.window_end = now
                        .checked_add(clamped)
                        .or_else(|| now.checked_add(Duration::from_secs(3600)));
                }
                this.emitted_in_window += 1;
                Poll::Ready(Some(item))
            }
            Poll::Ready(None) => {
                this.sleep = None;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

struct MergeStream<T> {
    a: Pin<Box<dyn Stream<Item = T> + Send + 'static>>,
    b: Pin<Box<dyn Stream<Item = T> + Send + 'static>>,
    a_done: bool,
    b_done: bool,
    a_first: bool,
}

impl<T> Unpin for MergeStream<T> {}

impl<T> MergeStream<T> {
    fn poll_branch_a(&mut self, cx: &mut TaskContext<'_>) -> Option<T> {
        if self.a_done {
            return None;
        }
        match self.a.as_mut().poll_next(cx) {
            Poll::Ready(Some(v)) => Some(v),
            Poll::Ready(None) => {
                self.a_done = true;
                None
            }
            Poll::Pending => None,
        }
    }

    fn poll_branch_b(&mut self, cx: &mut TaskContext<'_>) -> Option<T> {
        if self.b_done {
            return None;
        }
        match self.b.as_mut().poll_next(cx) {
            Poll::Ready(Some(v)) => Some(v),
            Poll::Ready(None) => {
                self.b_done = true;
                None
            }
            Poll::Pending => None,
        }
    }
}

impl<T> Stream for MergeStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        let favor_a = this.a_first;
        this.a_first = !favor_a;

        let item = if favor_a {
            this.poll_branch_a(cx).or_else(|| this.poll_branch_b(cx))
        } else {
            this.poll_branch_b(cx).or_else(|| this.poll_branch_a(cx))
        };

        if let Some(val) = item {
            Poll::Ready(Some(val))
        } else if this.a_done && this.b_done {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::Wake;
    use std::time::Instant;

    use raf::prelude::*;

    use super::*;

    struct LeadTrackingStream {
        next: usize,
        total: usize,
        pulled: Arc<AtomicUsize>,
        consumed: Arc<AtomicUsize>,
        max_lead: Arc<AtomicUsize>,
    }

    impl Stream for LeadTrackingStream {
        type Item = usize;

        fn poll_next(
            mut self: Pin<&mut Self>,
            _cx: &mut TaskContext<'_>,
        ) -> Poll<Option<Self::Item>> {
            if self.next >= self.total {
                return Poll::Ready(None);
            }
            let val = self.next;
            self.next += 1;
            let p = self.pulled.fetch_add(1, Ordering::Relaxed) + 1;
            let c = self.consumed.load(Ordering::Acquire);
            let lead = p.saturating_sub(c);
            self.max_lead.fetch_max(lead, Ordering::Relaxed);
            Poll::Ready(Some(val))
        }
    }

    #[derive(Debug)]
    struct StartMillionMsg {
        total: usize,
        buf_cap: usize,
        credits: usize,
        pulled: Arc<AtomicUsize>,
        max_lead: Arc<AtomicUsize>,
    }

    #[derive(Debug)]
    struct FlowItemMsg(usize);

    #[derive(Debug)]
    struct FlowDoneMsg;

    #[derive(Protocol, Debug)]
    #[protocol(name = "raf.flow.test.slow_sink")]
    enum SlowSinkProto {
        Start(StartMillionMsg),
        #[variant(async)]
        Item(FlowItemMsg),
        Done(FlowDoneMsg),
    }

    struct SlowSinkConfig {
        yield_every: usize,
        consumed: Arc<AtomicUsize>,
        checksum: Arc<AtomicUsize>,
        done: Arc<AtomicBool>,
    }

    struct SlowSinkActor {
        yield_every: usize,
        consumed: Arc<AtomicUsize>,
        checksum: Arc<AtomicUsize>,
        done: Arc<AtomicBool>,
        sub: Option<StreamSubscription>,
    }

    impl SlowSinkActor {
        #[inline]
        fn new(cfg: SlowSinkConfig) -> Self {
            Self {
                yield_every: cfg.yield_every,
                consumed: cfg.consumed,
                checksum: cfg.checksum,
                done: cfg.done,
                sub: None,
            }
        }
    }

    impl Actor for SlowSinkActor {
        type Protocol = SlowSinkProto;
    }

    impl SlowSinkProtoHandler for SlowSinkActor {
        fn handle_start(&mut self, ctx: &mut Context<Self>, msg: StartMillionMsg) {
            let source = LeadTrackingStream {
                next: 0,
                total: msg.total,
                pulled: msg.pulled,
                consumed: Arc::clone(&self.consumed),
                max_lead: msg.max_lead,
            };
            let sub = Flow::from_stream(source)
                .map(|x| x + 1)
                .buffer_bounded(msg.buf_cap)
                .consume_on(
                    ctx,
                    msg.credits,
                    |v| SlowSinkProto::Item(FlowItemMsg(v)),
                    || Some(SlowSinkProto::Done(FlowDoneMsg)),
                );
            self.sub = Some(sub);
        }

        async fn handle_item(&mut self, _ctx: &mut Context<Self>, msg: FlowItemMsg) {
            let c = self.consumed.fetch_add(1, Ordering::Release) + 1;
            self.checksum.fetch_add(msg.0, Ordering::Relaxed);
            if self.yield_every > 0 && c.is_multiple_of(self.yield_every) {
                tokio::task::yield_now().await;
            }
        }

        fn handle_done(&mut self, _ctx: &mut Context<Self>, _msg: FlowDoneMsg) {
            self.done.store(true, Ordering::Release);
        }
    }

    #[tokio::test]
    async fn s63_one_million_elements_slow_consumer_holds_constant_o_batch_credits_memory() {
        const TOTAL: usize = 1_000_000;
        const BUF_CAP: usize = 16;
        const CREDITS: usize = 32;

        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let consumed = Arc::new(AtomicUsize::new(0));
        let checksum = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let pulled = Arc::new(AtomicUsize::new(0));
        let max_lead = Arc::new(AtomicUsize::new(0));

        // Tiny mailbox_capacity = 2 + periodic async yields across 1,000,000 items!
        let sink = sys
            .spawner()
            .mailbox_capacity(2)
            .spawn_ready(SlowSinkActor::new(SlowSinkConfig {
                yield_every: 4096,
                consumed: Arc::clone(&consumed),
                checksum: Arc::clone(&checksum),
                done: Arc::clone(&done),
            }))
            .await
            .unwrap();

        anon_mail(StartMillionMsg {
            total: TOTAL,
            buf_cap: BUF_CAP,
            credits: CREDITS,
            pulled: Arc::clone(&pulled),
            max_lead: Arc::clone(&max_lead),
        })
        .send(&sink)
        .unwrap();

        let deadline = Instant::now() + Duration::from_secs(20);
        while !done.load(Ordering::Acquire) && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(done.load(Ordering::Acquire), "1M stream must finish");
        assert_eq!(consumed.load(Ordering::Acquire), TOTAL);
        assert_eq!(pulled.load(Ordering::Acquire), TOTAL);

        let expected_sum = TOTAL * (TOTAL + 1) / 2;
        assert_eq!(checksum.load(Ordering::Relaxed), expected_sum);

        let observed_lead = max_lead.load(Ordering::Relaxed);
        let theoretical_bound = BUF_CAP + CREDITS;
        assert!(
            observed_lead <= theoretical_bound,
            "1M stream violated O(batch_credits) memory bound: max_lead={observed_lead} > {theoretical_bound}"
        );

        drop(sink);
        sys.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn s63_pending_flow_pipeline_never_busy_polls_waker() {
        struct CountingWake(AtomicUsize);
        impl Wake for CountingWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        struct AlwaysPendingStream(Arc<AtomicUsize>);
        impl Stream for AlwaysPendingStream {
            type Item = u64;
            fn poll_next(
                self: Pin<&mut Self>,
                _cx: &mut TaskContext<'_>,
            ) -> Poll<Option<Self::Item>> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Poll::Pending
            }
        }

        let wake_counter = Arc::new(CountingWake(AtomicUsize::new(0)));
        let polls_a = Arc::new(AtomicUsize::new(0));
        let polls_b = Arc::new(AtomicUsize::new(0));

        let (_tx, spsc_flow) = Flow::<u64>::spsc_channel(8);
        let mut flow = Flow::from_stream(AlwaysPendingStream(Arc::clone(&polls_a)))
            .merge(Flow::from_stream(AlwaysPendingStream(Arc::clone(&polls_b))))
            .merge(spsc_flow)
            .filter(|v| v.is_multiple_of(2))
            .map(|v| v * 10)
            .buffer_bounded(8)
            .throttle(4, Duration::from_millis(50))
            .batch(4, Duration::from_millis(50));

        let waker = Waker::from(Arc::clone(&wake_counter));
        let mut cx = TaskContext::from_waker(&waker);
        assert!(Pin::new(&mut flow).poll_next(&mut cx).is_pending());
        assert_eq!(polls_a.load(Ordering::SeqCst), 1);
        assert_eq!(polls_b.load(Ordering::SeqCst), 1);
        assert_eq!(wake_counter.0.load(Ordering::SeqCst), 0);
    }

    #[derive(Debug)]
    struct BatchMsg(Vec<u64>);

    #[derive(Debug)]
    struct TakeAllReq;

    #[derive(Protocol, Debug)]
    #[protocol(name = "raf.flow.test.collector")]
    enum CollectorProto {
        Batch(BatchMsg),
        Done,
        #[request(reply = Vec<Vec<u64>>)]
        TakeAll(TakeAllReq),
    }

    struct CollectorActor {
        batches: Vec<Vec<u64>>,
        finished: Arc<AtomicBool>,
    }

    impl Actor for CollectorActor {
        type Protocol = CollectorProto;
    }

    impl CollectorProtoHandler for CollectorActor {
        fn handle_batch(&mut self, _ctx: &mut Context<Self>, msg: BatchMsg) {
            self.batches.push(msg.0);
        }

        fn handle_done(&mut self, _ctx: &mut Context<Self>) {
            self.finished.store(true, Ordering::Release);
        }

        fn handle_take_all(&mut self, _ctx: &mut Context<Self>, _msg: TakeAllReq) -> Vec<Vec<u64>> {
            std::mem::take(&mut self.batches)
        }
    }

    #[tokio::test]
    async fn s63_spsc_merge_filter_throttle_and_batch_operators() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let finished = Arc::new(AtomicBool::new(false));
        let finished_cl = Arc::clone(&finished);

        // 1. Pre-filled raw `SpscRing` via `Flow::from_spsc`
        let (mut raw_tx, raw_rx) = SpscRing::channel(16);
        assert_eq!(raw_tx.push_bulk(1u64..=6), 6);
        drop(raw_tx);
        let flow_a = Flow::from_spsc(raw_rx);

        // 2. Live cross-task `Flow::spsc_channel` with async backpressure
        let (mut live_tx, flow_b) = Flow::spsc_channel(4);
        tokio::spawn(async move {
            for v in 7u64..=12 {
                live_tx.push_async(v).await.unwrap();
            }
            live_tx.close();
        });

        let pipeline = flow_a
            .merge(flow_b)
            .filter(|v| v.is_multiple_of(2)) // keeps {2, 4, 6, 8, 10, 12} (6 items)
            .map(|v| v * 10)
            .throttle(4, Duration::from_millis(15))
            .buffer_bounded(4)
            .batch(4, Duration::from_millis(10));

        let collector = sys
            .spawn_ready_with(move |ctx| async move {
                let _sub = pipeline.consume_on(
                    &ctx,
                    4,
                    |b| CollectorProto::Batch(BatchMsg(b)),
                    || Some(CollectorProto::Done),
                );
                Ok(CollectorActor {
                    batches: Vec::new(),
                    finished: finished_cl,
                })
            })
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(3);
        while !finished.load(Ordering::Acquire) && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(3)).await;
        }
        assert!(finished.load(Ordering::Acquire));

        let client = sys.async_client();
        let batches = client
            .mail(TakeAllReq)
            .request(&collector, Duration::from_secs(1))
            .await
            .unwrap();
        let mut flat: Vec<u64> = batches.into_iter().flatten().collect();
        flat.sort_unstable();
        assert_eq!(flat, vec![20, 40, 60, 80, 100, 120]);

        drop(collector);
        sys.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn batch_deadline_precedes_newly_ready_input() {
        let (mut tx, flow) = Flow::<u64>::spsc_channel(4);
        let mut batches = flow.batch(2, Duration::from_secs(1));
        let mut cx = TaskContext::from_waker(Waker::noop());
        tx.try_push(1).unwrap();
        assert!(Pin::new(&mut batches).poll_next(&mut cx).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        tx.try_push(2).unwrap();
        assert_eq!(
            Pin::new(&mut batches).poll_next(&mut cx),
            Poll::Ready(Some(vec![1]))
        );
        assert!(Pin::new(&mut batches).poll_next(&mut cx).is_pending());
        tx.close();
        assert_eq!(
            Pin::new(&mut batches).poll_next(&mut cx),
            Poll::Ready(Some(vec![2]))
        );
        assert_eq!(Pin::new(&mut batches).poll_next(&mut cx), Poll::Ready(None));
    }

    #[tokio::test]
    async fn audit_spsc_push_close_race_and_throttle_duration_max_saturation() {
        let mut cx = TaskContext::from_waker(Waker::noop());

        // 1. Push + close immediately after consumer parks MUST still deliver final item.
        let (mut tx, mut flow) = Flow::<u64>::spsc_channel(4);
        assert!(Pin::new(&mut flow).poll_next(&mut cx).is_pending());
        tx.try_push(777).unwrap();
        tx.close();
        assert_eq!(
            Pin::new(&mut flow).poll_next(&mut cx),
            Poll::Ready(Some(777))
        );
        assert_eq!(Pin::new(&mut flow).poll_next(&mut cx), Poll::Ready(None));

        // 2. `ThrottleStream` with `Duration::MAX` saturates cleanly instead of disabling throttling.
        let mut throttled = Flow::from_iter([1u64, 2]).throttle(1, Duration::MAX);
        assert_eq!(
            Pin::new(&mut throttled).poll_next(&mut cx),
            Poll::Ready(Some(1))
        );
        assert!(
            Pin::new(&mut throttled).poll_next(&mut cx).is_pending(),
            "Duration::MAX throttle window must not silently disable rate limiting"
        );
    }

    #[test]
    fn r4_bug09_spsc_concurrent_push_and_consumer_drop_never_strands_items() {
        struct DropTracker(Arc<AtomicUsize>);
        impl Drop for DropTracker {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }

        let live = Arc::new(AtomicUsize::new(0));
        for _ in 0..200 {
            let (mut tx, flow) = Flow::<DropTracker>::spsc_channel(8);
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let b_cons = Arc::clone(&barrier);
            let cons_thread = std::thread::spawn(move || {
                b_cons.wait();
                drop(flow);
            });

            barrier.wait();
            for _ in 0..12 {
                live.fetch_add(1, Ordering::AcqRel);
                let token = DropTracker(Arc::clone(&live));
                let _ = tx.try_push(token);
            }
            cons_thread.join().unwrap();

            // After consumer drop completes, every further push MUST return `Err(PushError::Closed)`.
            live.fetch_add(1, Ordering::AcqRel);
            let post = tx.try_push(DropTracker(Arc::clone(&live)));
            assert!(matches!(post, Err(PushError::Closed(_))));
            drop(post);
            drop(tx);
            assert_eq!(
                live.load(Ordering::Acquire),
                0,
                "every pushed or rejected token must be dropped cleanly with zero stranded ring slots"
            );
        }
    }

    #[test]
    fn glm_bug07_spsc_try_push_linearizable_against_consumer_drop() {
        use std::sync::atomic::AtomicUsize;
        struct Tracked(Arc<AtomicUsize>);
        impl Drop for Tracked {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        for _ in 0..200 {
            let alive = Arc::new(AtomicUsize::new(0));
            let (mut tx, rx) = Flow::<Tracked>::spsc_channel(64);
            let alive_prod = Arc::clone(&alive);
            let prod = std::thread::spawn(move || {
                let mut saw_closed = false;
                for _ in 0..128 {
                    alive_prod.fetch_add(1, Ordering::SeqCst);
                    match tx.try_push(Tracked(Arc::clone(&alive_prod))) {
                        Ok(()) => assert!(!saw_closed),
                        Err(PushError::Closed(_)) => saw_closed = true,
                        Err(PushError::Full(_)) => {}
                    }
                }
            });
            std::thread::yield_now();
            drop(rx);
            prod.join().unwrap();
            assert_eq!(alive.load(Ordering::SeqCst), 0);
        }
    }

    #[test]
    fn audit_bug07_reentrant_drop_calling_try_push_never_deadlocks() {
        struct ReentrantItem {
            tx: Option<FlowSpscProducer<ReentrantItem>>,
            saw_closed: Arc<AtomicBool>,
        }
        impl Drop for ReentrantItem {
            fn drop(&mut self) {
                if let Some(mut tx) = self.tx.take() {
                    let probe = ReentrantItem {
                        tx: None,
                        saw_closed: Arc::clone(&self.saw_closed),
                    };
                    if matches!(tx.try_push(probe), Err(PushError::Closed(_))) {
                        self.saw_closed.store(true, Ordering::SeqCst);
                    }
                }
            }
        }

        let saw_closed = Arc::new(AtomicBool::new(false));
        let (mut tx, rx) = Flow::<ReentrantItem>::spsc_channel(4);
        // Move a dummy item first, then move `tx` into the item itself so dropping
        // `rx` invokes `ReentrantItem::drop` -> `tx.try_push(...)` on the same thread!
        let item = ReentrantItem {
            tx: None,
            saw_closed: Arc::clone(&saw_closed),
        };
        tx.try_push(item).unwrap();
        let tx_holder = Arc::new(std::sync::Mutex::new(Some(tx)));
        struct MutexReentrant {
            holder: Arc<std::sync::Mutex<Option<FlowSpscProducer<MutexReentrant>>>>,
            saw_closed: Arc<AtomicBool>,
        }
        impl Drop for MutexReentrant {
            fn drop(&mut self) {
                if let Some(mut tx) = self.holder.lock().unwrap().take() {
                    let probe = MutexReentrant {
                        holder: Arc::new(std::sync::Mutex::new(None)),
                        saw_closed: Arc::clone(&self.saw_closed),
                    };
                    if matches!(tx.try_push(probe), Err(PushError::Closed(_))) {
                        self.saw_closed.store(true, Ordering::SeqCst);
                    }
                }
            }
        }
        drop(rx);
        drop(tx_holder);

        let (mut tx2, rx2) = Flow::<MutexReentrant>::spsc_channel(4);
        let holder2 = Arc::new(std::sync::Mutex::new(None));
        tx2.try_push(MutexReentrant {
            holder: Arc::clone(&holder2),
            saw_closed: Arc::clone(&saw_closed),
        })
        .unwrap();
        *holder2.lock().unwrap() = Some(tx2);
        // Must NOT self-deadlock on `push_drop_gate`!
        drop(rx2);
        assert!(saw_closed.load(Ordering::SeqCst));
    }
}
