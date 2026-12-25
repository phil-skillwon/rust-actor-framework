#![cfg(loom)]

//! Exhaustive `loom` concurrency model checks for RAF's `RefCountCore`
//! (`strong_keepalive` / `weak_count` / `ACTIVE_BIT` / `CLOSED_BIT` / `Unreachable`).
//!
//! Run with:
//!   RUSTFLAGS="--cfg loom" cargo test --release --test loom_primitives

use loom::sync::Arc;
use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use loom::thread;

use raf::SendError;
use raf::internal::{DecStrongOutcome, ParkDecision, RefCountCore, SingleConsumerWaker};

/// Helper simulating a single merged control block + queue + host anchor under `loom`.
struct LoomActorModel {
    core: RefCountCore,
    queued_msgs: AtomicUsize,
    inbox_closed: AtomicBool,
    unreachable_triggers: AtomicUsize,
    deallocated: AtomicBool,
}

impl LoomActorModel {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            core: RefCountCore::new(),
            queued_msgs: AtomicUsize::new(0),
            inbox_closed: AtomicBool::new(false),
            unreachable_triggers: AtomicUsize::new(0),
            deallocated: AtomicBool::new(false),
        })
    }

    fn push_msg(&self) -> bool {
        if self.core.is_closed() || self.inbox_closed.load(Ordering::Acquire) {
            return false;
        }
        self.queued_msgs.fetch_add(1, Ordering::SeqCst);
        let _woke = self.core.mark_active();
        true
    }

    fn pop_msg(&self) -> bool {
        let mut cur = self.queued_msgs.load(Ordering::SeqCst);
        while cur > 0 {
            match self.queued_msgs.compare_exchange_weak(
                cur,
                cur - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
        false
    }

    fn drop_strong(&self) {
        match self.core.dec_strong() {
            DecStrongOutcome::Normal => {}
            DecStrongOutcome::ReleaseWeak => {
                self.drop_weak();
            }
            DecStrongOutcome::TriggeredUnreachableAndReleaseWeak => {
                self.inbox_closed.store(true, Ordering::SeqCst);
                self.unreachable_triggers.fetch_add(1, Ordering::SeqCst);
                self.drop_weak();
            }
        }
    }

    fn drop_weak(&self) {
        if self.core.dec_weak() {
            let was = self.deallocated.swap(true, Ordering::SeqCst);
            assert!(!was, "double deallocation detected!");
        }
    }
}

#[test]
fn loom_upgrade_vs_last_strong_drop_never_resurrects_after_unreachable() {
    loom::model(|| {
        let model = LoomActorModel::new();
        // Start with 1 strong ref + 1 weak ref + 1 host anchor (weak_count = 2)
        model.core.inc_weak();

        // Host parks while external strong ref exists -> Park
        let park = model
            .core
            .try_park_or_unreachable(|| model.queued_msgs.load(Ordering::SeqCst) > 0);
        assert_eq!(park, ParkDecision::Park);

        let m_drop = Arc::clone(&model);
        let m_upg = Arc::clone(&model);

        let t_drop = thread::spawn(move || {
            m_drop.drop_strong();
        });

        let t_upg = thread::spawn(move || {
            if m_upg.core.try_upgrade_strong() {
                // Upgrade succeeded BEFORE Unreachable sealed CLOSED_BIT -> drop the upgraded strong ref
                m_upg.drop_strong();
            }
            // Regardless of outcome, once both finish, check no resurrection if already closed
            m_upg.drop_weak();
        });

        t_drop.join().unwrap();
        t_upg.join().unwrap();

        // In EVERY interleaving:
        // 1. Unreachable triggered EXACTLY ONCE.
        assert_eq!(model.unreachable_triggers.load(Ordering::SeqCst), 1);
        // 2. CLOSED_BIT is set and subsequent upgrade MUST permanently return false.
        assert!(model.core.is_closed());
        assert!(!model.core.try_upgrade_strong());
        // 3. Control block NOT deallocated yet because host anchor still holds weak_count == 1.
        assert!(!model.deallocated.load(Ordering::SeqCst));
        assert_eq!(model.core.weak_ref_count(), 1);

        // Host drops its anchor -> deallocates exactly once!
        model.drop_weak();
        assert!(model.deallocated.load(Ordering::SeqCst));
    });
}

#[test]
fn loom_push_then_drop_vs_host_park_never_loses_message_and_triggers_unreachable_after_consume() {
    loom::model(|| {
        let model = LoomActorModel::new();
        let m_prod = Arc::clone(&model);

        let t_prod = thread::spawn(move || {
            assert!(m_prod.push_msg());
            m_prod.drop_strong();
        });

        // Host loops draining until closed/unreachable
        let mut consumed = 0usize;
        loop {
            while model.pop_msg() {
                consumed += 1;
            }
            match model
                .core
                .try_park_or_unreachable(|| model.queued_msgs.load(Ordering::SeqCst) > 0)
            {
                ParkDecision::Continue => continue,
                ParkDecision::Park => {
                    // Yield until producer either wakes us or triggers unreachable
                    thread::yield_now();
                }
                ParkDecision::Unreachable => {
                    model.inbox_closed.store(true, Ordering::SeqCst);
                    model.unreachable_triggers.fetch_add(1, Ordering::SeqCst);
                    break;
                }
                ParkDecision::AlreadyClosed => {
                    // Drain any message that could have arrived before close
                    while model.pop_msg() {
                        consumed += 1;
                    }
                    break;
                }
            }
        }

        t_prod.join().unwrap();

        // In EVERY interleaving:
        // 1. The pushed message was NEVER lost!
        assert_eq!(consumed, 1);
        assert_eq!(model.queued_msgs.load(Ordering::SeqCst), 0);
        // 2. Actor terminated via Unreachable exactly once!
        assert_eq!(model.unreachable_triggers.load(Ordering::SeqCst), 1);
        assert!(model.core.is_closed());
        assert!(!model.core.try_upgrade_strong());

        // Host releases its anchor -> deallocated cleanly.
        model.drop_weak();
        assert!(model.deallocated.load(Ordering::SeqCst));
    });
}

#[test]
fn loom_concurrent_kill_close_vs_drop_and_upgrade_is_race_free() {
    // 3 concurrent threads with CAS loops: bound preemptions to 3 (standard Tokio/loom practice)
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(3);
    builder.check(|| {
        let model = LoomActorModel::new();
        model.core.inc_weak(); // weak ref

        assert_eq!(
            model
                .core
                .try_park_or_unreachable(|| model.queued_msgs.load(Ordering::SeqCst) > 0),
            ParkDecision::Park
        );

        let m_kill = Arc::clone(&model);
        let m_drop = Arc::clone(&model);
        let m_upg = Arc::clone(&model);

        let t_kill = thread::spawn(move || {
            let _ = m_kill.core.mark_closed();
        });
        let t_drop = thread::spawn(move || {
            m_drop.drop_strong();
        });
        let t_upg = thread::spawn(move || {
            if m_upg.core.try_upgrade_strong() {
                m_upg.drop_strong();
            }
            m_upg.drop_weak();
        });

        t_kill.join().unwrap();
        t_drop.join().unwrap();
        t_upg.join().unwrap();

        assert!(model.core.is_closed());
        assert!(!model.core.try_upgrade_strong());
        assert_eq!(model.core.strong_ref_count(), 0);
        assert_eq!(model.core.weak_ref_count(), 1);
        model.drop_weak();
        assert!(model.deallocated.load(Ordering::SeqCst));
    });
}

#[test]
fn loom_host_exits_before_strong_ref_drops_deallocates_exactly_once_on_last_drop() {
    loom::model(|| {
        let model = LoomActorModel::new();
        let m_host = Arc::clone(&model);
        let m_ext = Arc::clone(&model);

        // Host marks closed (e.g. Kill/quit/on_start Err) and drops its anchor concurrently
        // with external Strong ref dropping!
        let t_host = thread::spawn(move || {
            m_host.core.mark_closed();
            m_host.drop_weak();
        });
        let t_ext = thread::spawn(move || {
            m_ext.drop_strong();
        });

        t_host.join().unwrap();
        t_ext.join().unwrap();

        // Must deallocate EXACTLY ONCE after BOTH host anchor and strong ref drop!
        assert!(model.deallocated.load(Ordering::SeqCst));
        assert_eq!(model.core.weak_ref_count(), 0);
        assert_eq!(model.core.strong_ref_count(), 0);
    });
}

#[test]
fn loom_active_zero_refs_upgrade_never_causes_aba_message_loss() {
    loom::model(|| {
        let model = LoomActorModel::new();
        model.core.inc_weak(); // extra weak ref held by t_upg

        // Drop the initial strong ref while actor is ACTIVE (`state_and_refs == ACTIVE_BIT`).
        model.drop_strong();
        assert!(!model.core.is_closed());

        let m_upg = Arc::clone(&model);
        let t_upg = thread::spawn(move || {
            let mut accepted = false;
            if m_upg.core.try_upgrade_strong() {
                assert!(m_upg.push_msg());
                accepted = true;
                m_upg.drop_strong();
            }
            m_upg.drop_weak();
            accepted
        });

        let mut consumed = 0usize;
        loop {
            while model.pop_msg() {
                consumed += 1;
            }
            match model
                .core
                .try_park_or_unreachable(|| model.queued_msgs.load(Ordering::SeqCst) > 0)
            {
                ParkDecision::Continue => continue,
                ParkDecision::Unreachable => {
                    model.inbox_closed.store(true, Ordering::SeqCst);
                    break;
                }
                ParkDecision::AlreadyClosed => break,
                ParkDecision::Park => thread::yield_now(),
            }
        }

        let accepted = t_upg.join().unwrap();
        assert!(!accepted, "0 -> 1 external weak upgrade must never succeed");
        assert_eq!(consumed, 0);
        assert_eq!(model.queued_msgs.load(Ordering::SeqCst), 0);
        assert!(model.core.is_closed());
        model.drop_weak();
        assert!(model.deallocated.load(Ordering::SeqCst));
    });
}

#[test]
fn loom_try_park_after_drain_never_loses_message_or_races_unreachable() {
    loom::model(|| {
        let model = LoomActorModel::new();
        let m_prod = Arc::clone(&model);

        let t_prod = thread::spawn(move || {
            assert!(m_prod.push_msg());
            m_prod.drop_strong();
        });

        let mut consumed = 0usize;
        loop {
            while model.pop_msg() {
                consumed += 1;
            }
            match model.core.try_park_or_unreachable_after_drain(|| {
                model.queued_msgs.load(Ordering::SeqCst) > 0
            }) {
                ParkDecision::Continue => continue,
                ParkDecision::Park => thread::yield_now(),
                ParkDecision::Unreachable => {
                    model.inbox_closed.store(true, Ordering::SeqCst);
                    model.unreachable_triggers.fetch_add(1, Ordering::SeqCst);
                    break;
                }
                ParkDecision::AlreadyClosed => {
                    while model.pop_msg() {
                        consumed += 1;
                    }
                    break;
                }
            }
        }

        t_prod.join().unwrap();
        assert_eq!(consumed, 1);
        assert_eq!(model.queued_msgs.load(Ordering::SeqCst), 0);
        assert_eq!(model.unreachable_triggers.load(Ordering::SeqCst), 1);
        assert!(model.core.is_closed());
        model.drop_weak();
        assert!(model.deallocated.load(Ordering::SeqCst));
    });
}

#[test]
fn loom_single_consumer_waker_concurrent_wake_park_and_rewake() {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Wake, Waker};

    struct LoomExecutorWaker {
        notify: loom::sync::Notify,
    }
    impl Wake for LoomExecutorWaker {
        fn wake(self: std::sync::Arc<Self>) {
            self.notify.notify();
        }
        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.notify.notify();
        }
    }

    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(3);
    builder.check(|| {
        let slot = Arc::new(SingleConsumerWaker::new());
        let data = Arc::new(AtomicUsize::new(0));

        let s1 = Arc::clone(&slot);
        let d1 = Arc::clone(&data);
        let t1 = thread::spawn(move || {
            d1.fetch_add(1, Ordering::SeqCst);
            s1.wake();
        });

        let s2 = Arc::clone(&slot);
        let d2 = Arc::clone(&data);
        let t2 = thread::spawn(move || {
            d2.fetch_add(1, Ordering::SeqCst);
            s2.wake();
        });

        // Drive `SingleConsumerWaker::notified()` through a real blocking Loom
        // `Notify`-backed Waker. Any lost wakeup immediately triggers an
        // exhaustive Loom deadlock; any `WakerCell` race panics inside
        // `loom::cell::UnsafeCell`.
        let exec = std::sync::Arc::new(LoomExecutorWaker {
            notify: loom::sync::Notify::new(),
        });
        let waker = Waker::from(std::sync::Arc::clone(&exec));
        let mut cx = Context::from_waker(&waker);

        while data.load(Ordering::SeqCst) < 2 {
            let mut fut = pin!(slot.notified());
            loop {
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(()) => break,
                    Poll::Pending => {
                        if data.load(Ordering::SeqCst) >= 2 {
                            break;
                        }
                        exec.notify.wait();
                    }
                }
            }
        }

        t1.join().unwrap();
        t2.join().unwrap();
        assert_eq!(data.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn loom_single_consumer_waker_waker_swap_races_with_active_wake() {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Wake, Waker};

    struct NoopFlag(AtomicBool);
    impl Wake for NoopFlag {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    loom::model(|| {
        let slot = Arc::new(SingleConsumerWaker::new());
        let f1 = std::sync::Arc::new(NoopFlag(AtomicBool::new(false)));
        let f2 = std::sync::Arc::new(NoopFlag(AtomicBool::new(false)));
        let w1 = Waker::from(std::sync::Arc::clone(&f1));
        let w2 = Waker::from(std::sync::Arc::clone(&f2));
        let mut cx1 = Context::from_waker(&w1);
        let mut cx2 = Context::from_waker(&w2);

        // Consumer parks with w1, then races waker-swap/re-park with producer wake().
        let mut fut1 = pin!(slot.notified());
        assert_eq!(fut1.as_mut().poll(&mut cx1), Poll::Pending);

        let s_prod = Arc::clone(&slot);
        let t_prod = thread::spawn(move || {
            s_prod.wake();
        });

        // Poll with w2 while producer may concurrently transition PARKED -> WAKING
        // and call `w1.wake_by_ref()`! Verifies `WakerCell` never has a data race
        // between producer's `with()` and consumer's `with_mut()`.
        let _ = fut1.as_mut().poll(&mut cx2);
        drop(fut1);

        t_prod.join().unwrap();
    });
}

#[test]
fn loom_single_consumer_waker_three_slot_double_swap_and_rewake_zero_race() {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Wake, Waker};

    struct CountWake(AtomicUsize);
    impl Wake for CountWake {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(2);
    builder.check(|| {
        let slot = Arc::new(SingleConsumerWaker::new());
        let c1 = std::sync::Arc::new(CountWake(AtomicUsize::new(0)));
        let c2 = std::sync::Arc::new(CountWake(AtomicUsize::new(0)));
        let c3 = std::sync::Arc::new(CountWake(AtomicUsize::new(0)));
        let w1 = Waker::from(std::sync::Arc::clone(&c1));
        let w2 = Waker::from(std::sync::Arc::clone(&c2));
        let w3 = Waker::from(std::sync::Arc::clone(&c3));
        let mut cx1 = Context::from_waker(&w1);
        let mut cx2 = Context::from_waker(&w2);
        let mut cx3 = Context::from_waker(&w3);

        let mut fut = pin!(slot.notified());
        assert_eq!(fut.as_mut().poll(&mut cx1), Poll::Pending);

        let s1 = Arc::clone(&slot);
        let s2 = Arc::clone(&slot);
        let t1 = thread::spawn(move || s1.wake());
        let t2 = thread::spawn(move || s2.wake());

        // Consumer swaps `w1 -> w2 -> w3` concurrently with two waking producers
        // (exercising 3-slot pigeonhole selection + `WAKE_REWAKE` handoff).
        let _ = fut.as_mut().poll(&mut cx2);
        let _ = fut.as_mut().poll(&mut cx3);
        drop(fut);

        t1.join().unwrap();
        t2.join().unwrap();
    });
}

#[test]
fn loom_mark_system_shutting_down_preserves_unreachable_and_push_reject_reason() {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(2);
    builder.check(|| {
        let model = LoomActorModel::new();
        model.core.inc_weak(); // extra weak ref held by t_upg

        let m_shut = Arc::clone(&model);
        let m_drop = Arc::clone(&model);
        let m_upg = Arc::clone(&model);

        let t_shut = thread::spawn(move || {
            assert!(m_shut.core.mark_system_shutting_down());
            assert_eq!(
                m_shut.core.push_reject_reason(),
                Some(SendError::SystemShutdown)
            );
        });

        let t_drop = thread::spawn(move || {
            m_drop.drop_strong();
        });

        let t_upg = thread::spawn(move || {
            if m_upg.core.try_upgrade_strong() {
                let reason = m_upg.core.push_reject_reason();
                assert!(
                    matches!(reason, None | Some(SendError::SystemShutdown)),
                    "closed bit cannot be set while upgraded strong ref is held: {reason:?}"
                );
                m_upg.drop_strong();
            }
            m_upg.drop_weak();
        });

        // Host races single-shot try_park_or_unreachable concurrently against shutdown, drop, and upgrade.
        match model.core.try_park_or_unreachable(|| false) {
            ParkDecision::Continue => unreachable!("has_any_work is always false"),
            ParkDecision::Unreachable => {
                model.inbox_closed.store(true, Ordering::SeqCst);
                model.unreachable_triggers.fetch_add(1, Ordering::SeqCst);
            }
            ParkDecision::Park | ParkDecision::AlreadyClosed => {}
        }

        t_shut.join().unwrap();
        t_drop.join().unwrap();
        t_upg.join().unwrap();

        // In EVERY interleaving:
        // 1. Unreachable triggered EXACTLY ONCE and CLOSED_BIT is set.
        assert_eq!(model.unreachable_triggers.load(Ordering::SeqCst), 1);
        assert!(model.core.is_closed());
        // 2. SYSTEM_SHUTDOWN_BIT is preserved across Unreachable / Park / dec_strong / upgrade.
        assert!(model.core.is_system_shutting_down());
        // 3. SystemShutdown takes precedence over ActorStopped once both bits are set.
        assert_eq!(
            model.core.push_reject_reason(),
            Some(SendError::SystemShutdown)
        );
        // 4. No post-close resurrection and clean single deallocation.
        assert!(!model.core.try_upgrade_strong());
        assert_eq!(model.core.strong_ref_count(), 0);
        assert_eq!(model.core.weak_ref_count(), 1);
        model.drop_weak();
        assert!(model.deallocated.load(Ordering::SeqCst));
    });
}

#[test]
fn loom_single_consumer_waker_release_push_vs_coalesced_notified_no_lost_wakeup() {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Wake, Waker};

    struct LoomExecutorWaker {
        notify: loom::sync::Notify,
    }
    impl Wake for LoomExecutorWaker {
        fn wake(self: std::sync::Arc<Self>) {
            self.notify.notify();
        }
        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.notify.notify();
        }
    }

    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(2);
    builder.check(|| {
        let slot = Arc::new(SingleConsumerWaker::new());
        let item_ready = Arc::new(AtomicBool::new(false));

        // Pre-seed WAKE_NOTIFIED = 1 (simulating an earlier Producer 1 whose item
        // was already drained by the consumer before Producer 2 pushes).
        slot.wake();

        let s_prod = Arc::clone(&slot);
        let ready_prod = Arc::clone(&item_ready);
        let t_prod = thread::spawn(move || {
            // Release store simulating ShardedMpsc::push (non-SeqCst tail publish).
            ready_prod.store(true, Ordering::Release);
            s_prod.wake();
        });

        let exec = std::sync::Arc::new(LoomExecutorWaker {
            notify: loom::sync::Notify::new(),
        });
        let waker = Waker::from(std::sync::Arc::clone(&exec));
        let mut cx = Context::from_waker(&waker);

        // Exact `AsyncClient::run_response_router` loop (`Acquire` pop then `notified().await`).
        while !item_ready.load(Ordering::Acquire) {
            let mut fut = pin!(slot.notified());
            loop {
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(()) => break,
                    Poll::Pending => exec.notify.wait(),
                }
            }
        }

        t_prod.join().unwrap();
    });
}

#[test]
fn loom_single_consumer_waker_repark_during_active_waking_preserves_park_and_handles_rewake() {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Wake, Waker};

    struct GatedCountingWaker {
        wakes: AtomicUsize,
        consumer_reparked: AtomicBool,
    }
    impl Wake for GatedCountingWaker {
        fn wake(self: std::sync::Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            let prev = self.wakes.fetch_add(1, Ordering::SeqCst);
            if prev == 0 {
                // Hold `WAKE_WAKING` open until the consumer has consumed `fut1`
                // and re-parked `fut2` on the cached-waker fast path.
                while !self.consumer_reparked.load(Ordering::SeqCst) {
                    thread::yield_now();
                }
            }
        }
    }

    // Regression test 1 for `R2-BUG-01`:
    // If no second producer arrives while the consumer drains its message and
    // re-parks `fut2` during `WAKE_WAKING`, Producer 1 MUST preserve
    // `WAKE_PARKED` and exit with `wakes == 1` (preventing spurious re-wake
    // storms and inline-waker infinite livelocks), and a subsequent Producer 2
    // MUST still wake `fut2` cleanly.
    loom::model(|| {
        let slot = Arc::new(SingleConsumerWaker::new());
        let counter = std::sync::Arc::new(GatedCountingWaker {
            wakes: AtomicUsize::new(0),
            consumer_reparked: AtomicBool::new(false),
        });
        let waker = Waker::from(std::sync::Arc::clone(&counter));
        let mut cx = Context::from_waker(&waker);

        let mut fut1 = pin!(slot.notified());
        assert_eq!(fut1.as_mut().poll(&mut cx), Poll::Pending);

        let s_prod = Arc::clone(&slot);
        let t_prod = thread::spawn(move || {
            s_prod.wake();
        });

        while counter.wakes.load(Ordering::SeqCst) == 0 {
            thread::yield_now();
        }
        // Properly consume `fut1`'s wake permit before re-parking `fut2`.
        assert_eq!(fut1.as_mut().poll(&mut cx), Poll::Ready(()));

        let mut fut2 = pin!(slot.notified());
        assert_eq!(fut2.as_mut().poll(&mut cx), Poll::Pending);
        counter.consumer_reparked.store(true, Ordering::SeqCst);

        t_prod.join().unwrap();

        assert_eq!(
            counter.wakes.load(Ordering::SeqCst),
            1,
            "re-parking without a new producer must not cause a spurious second wake_by_ref()"
        );
        assert_eq!(
            fut2.as_mut().poll(&mut cx),
            Poll::Pending,
            "fut2 must remain parked until a real second producer calls wake()"
        );

        // Now a second producer arrives and MUST wake `fut2`.
        slot.wake();
        assert_eq!(counter.wakes.load(Ordering::SeqCst), 2);
        assert_eq!(fut2.as_mut().poll(&mut cx), Poll::Ready(()));
    });

    // Regression test 2 for `R2-BUG-01`:
    // If Producer 2 DOES call `wake()` while Producer 1 still holds
    // `WAKE_WAKING` and `fut2` has re-parked (`WAKE_WAKING | WAKE_PARKED`),
    // Producer 2 sets `WAKE_REWAKE`, causing Producer 1 to loop and wake `fut2`.
    loom::model(|| {
        let slot = Arc::new(SingleConsumerWaker::new());
        let counter = std::sync::Arc::new(GatedCountingWaker {
            wakes: AtomicUsize::new(0),
            consumer_reparked: AtomicBool::new(false),
        });
        let waker = Waker::from(std::sync::Arc::clone(&counter));
        let mut cx = Context::from_waker(&waker);

        let mut fut1 = pin!(slot.notified());
        assert_eq!(fut1.as_mut().poll(&mut cx), Poll::Pending);

        let s_p1 = Arc::clone(&slot);
        let t_p1 = thread::spawn(move || {
            s_p1.wake();
        });

        while counter.wakes.load(Ordering::SeqCst) == 0 {
            thread::yield_now();
        }
        assert_eq!(fut1.as_mut().poll(&mut cx), Poll::Ready(()));

        let mut fut2 = pin!(slot.notified());
        assert_eq!(fut2.as_mut().poll(&mut cx), Poll::Pending);

        // Producer 2 wakes concurrently while Producer 1 still holds `WAKE_WAKING`!
        let s_p2 = Arc::clone(&slot);
        let t_p2 = thread::spawn(move || {
            s_p2.wake();
        });
        counter.consumer_reparked.store(true, Ordering::SeqCst);

        t_p1.join().unwrap();
        t_p2.join().unwrap();

        assert_eq!(
            counter.wakes.load(Ordering::SeqCst),
            2,
            "concurrent WAKE_REWAKE during WAKE_WAKING | WAKE_PARKED must deliver 2nd wake"
        );
        assert_eq!(fut2.as_mut().poll(&mut cx), Poll::Ready(()));
    });
}

#[test]
fn loom_s3p03_sharded_mpsc_acqrel_push_and_concurrent_registration_never_strand_items_on_close() {
    use raf::internal::LoomMpscQueue;

    // Exhaustive `S3P-03` weak-memory proof:
    // Thread 1 holds an already-registered subqueue and pushes using `AcqRel` (0 `SeqCst`).
    // Thread 2 registers a brand-new subqueue concurrently with `close_and_drain()` and pushes.
    // Every accepted push (`Ok`) MUST be drained by `close_and_drain()`, and `remaining_items() == 0`!
    loom::model(|| {
        let q = Arc::new(LoomMpscQueue::new());
        let pre_sub = q.register_subqueue() as usize;

        let q1 = Arc::clone(&q);
        let t1 = thread::spawn(move || {
            // SAFETY: `pre_sub` belongs to `q1`.
            usize::from(unsafe { q1.try_push(pre_sub as *mut _) })
        });

        let q2 = Arc::clone(&q);
        let t2 = thread::spawn(move || {
            let new_sub = q2.register_subqueue();
            // SAFETY: `new_sub` belongs to `q2`.
            usize::from(unsafe { q2.try_push(new_sub) })
        });

        let drained = q.close_and_drain();
        let a1 = t1.join().unwrap();
        let a2 = t2.join().unwrap();
        let accepted = a1 + a2;
        if drained != accepted {
            panic!(
                "drained={drained}, a1={a1}, a2={a2}, rem={}",
                q.remaining_items()
            );
        }

        assert_eq!(
            drained, accepted,
            "every accepted AcqRel push must be observed by close_and_drain"
        );
        assert_eq!(
            q.remaining_items(),
            0,
            "zero items may ever be stranded after close_and_drain"
        );
    });
}

#[test]
fn loom_b17_work_pulling_sideband_dekker_no_lost_wakeup() {
    use loom::sync::Mutex;
    use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};

    // Exhaustive `G17-BUG-17` weak-memory proof modeling `CoordinatorSideband`
    // (`crates/raf-patterns/src/lib.rs`) paired with bounded `PriorityQueueBackend`
    // (`src/mailbox/queue_backend.rs`, `cap = 1`):
    // - Initially mailbox holds 1 business message (`queued_len == 1 == cap`).
    // - Consumer pops that message (`queued_len.fetch_sub(1, SeqCst)`), runs the
    //   handler, and calls `drain_sideband()` (`fence(SeqCst)` + `has_pending.load(Acquire)`).
    // - Producer pushes an op under `queue` mutex (`has_pending.store(true, SeqCst)`),
    //   executes `fence(SeqCst)`, then probes `queued_len.load(Relaxed)` in
    //   `push_for_control_block`: if `< 1`, enqueues `WakeSidebandMsg`; if `>= 1`,
    //   observes `MailboxFull` and relies on the consumer's `drain_sideband()`.
    // Under symmetric Dekker fences (`[atomics.order]` p4.5), in EVERY possible
    // weak-memory interleaving, EITHER the consumer drains the sideband op OR
    // the producer successfully enqueues `WakeSidebandMsg`!
    loom::model(|| {
        let queued_len = Arc::new(AtomicUsize::new(1));
        let has_pending = Arc::new(AtomicBool::new(false));
        let sideband_q = Arc::new(Mutex::new(0usize));
        let wake_enqueued = Arc::new(AtomicBool::new(false));

        let q_prod = Arc::clone(&queued_len);
        let p_prod = Arc::clone(&has_pending);
        let s_prod = Arc::clone(&sideband_q);
        let w_prod = Arc::clone(&wake_enqueued);

        let producer = thread::spawn(move || {
            {
                let mut g = s_prod.lock().unwrap();
                *g += 1;
                p_prod.store(true, Ordering::SeqCst);
            }
            fence(Ordering::SeqCst);
            // Models `PriorityQueueBackend::push_for_control_block` bounded cap=1 check.
            let cur = q_prod.load(Ordering::Relaxed);
            if cur < 1
                && q_prod
                    .compare_exchange(cur, cur + 1, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
            {
                w_prod.store(true, Ordering::Release);
            }
        });

        // Consumer: pop business message (`SeqCst` decrement) -> `drain_sideband`
        // (`fence(SeqCst)` + `has_pending.load(Acquire)`).
        queued_len.fetch_sub(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        let drained = if has_pending.load(Ordering::Acquire) {
            let mut g = sideband_q.lock().unwrap();
            has_pending.store(false, Ordering::Release);
            let n = *g;
            *g = 0;
            n
        } else {
            0
        };

        producer.join().unwrap();
        let producer_woke = wake_enqueued.load(Ordering::Acquire);

        assert!(
            drained == 1 || producer_woke,
            "G17-BUG-17 Dekker violation: consumer missed sideband (drained={drained}) AND producer observed MailboxFull!"
        );
    });
}

#[test]
fn loom_blk_p1_blocking_parker_concurrent_wakes_and_wait_never_lose_wakeup() {
    use raf::internal::BlockingParker;

    // Exhaustive `BLK-P1` weak-memory proof for the 3-state lock-free
    // `BlockingParker` (`EMPTY` / `NOTIFIED` / `PARKED`):
    // Two concurrent producers publish independent flags and call `wake()`;
    // the consumer waits across rounds until both flags are observed.
    loom::model(|| {
        let parker = Arc::new(BlockingParker::new());
        let done1 = Arc::new(AtomicBool::new(false));
        let done2 = Arc::new(AtomicBool::new(false));

        let p1 = Arc::clone(&parker);
        let d1 = Arc::clone(&done1);
        let t1 = thread::spawn(move || {
            d1.store(true, Ordering::Release);
            p1.wake();
        });

        let p2 = Arc::clone(&parker);
        let d2 = Arc::clone(&done2);
        let t2 = thread::spawn(move || {
            d2.store(true, Ordering::Release);
            p2.wake();
        });

        while !(done1.load(Ordering::Acquire) && done2.load(Ordering::Acquire)) {
            parker.wait();
        }

        t1.join().unwrap();
        t2.join().unwrap();
        assert!(done1.load(Ordering::Acquire));
        assert!(done2.load(Ordering::Acquire));
    });
}

#[test]
fn loom_blk_p1_blocking_parker_clear_permit_with_dekker_refcount_never_loses_wakeup() {
    use raf::internal::{BlockingParker, DecStrongOutcome, ParkDecision, RefCountCore};

    // Exhaustive `BLK-P1` Dekker proof matching `BlockingCtx::receive_inner`:
    // Starts with a stale `NOTIFIED` permit (e.g. from a fast local RPC reply).
    // Consumer clears the stale permit strictly BEFORE calling
    // `RefCountCore::try_park_or_unreachable_after_drain()`, then parks on
    // `BlockingParker::wait()`, while a concurrent producer pushes a message,
    // calls `mark_active() -> parker.wake()`, and then drops the final external
    // strong reference (`dec_strong()`).
    //
    // In EVERY possible weak-memory interleaving:
    // - Consumer never deadlocks in `parker.wait()`;
    // - Consumer observes the pushed item;
    // - Consumer reaches `Unreachable` or `AlreadyClosed` after the ref drops.
    loom::model(|| {
        let rc = Arc::new(RefCountCore::new());
        let parker = Arc::new(BlockingParker::new());
        let item_ready = Arc::new(AtomicBool::new(false));
        let item_consumed = Arc::new(AtomicBool::new(false));
        let unreachable_pushed = Arc::new(AtomicBool::new(false));

        // Seed a stale wake permit before the idle transition.
        parker.wake();

        let rc_p = Arc::clone(&rc);
        let pk_p = Arc::clone(&parker);
        let ir_p = Arc::clone(&item_ready);
        let un_p = Arc::clone(&unreachable_pushed);

        let producer = thread::spawn(move || {
            ir_p.store(true, Ordering::Release);
            if rc_p.mark_active() {
                pk_p.wake();
            }
            if rc_p.dec_strong() == DecStrongOutcome::TriggeredUnreachableAndReleaseWeak {
                un_p.store(true, Ordering::Release);
                pk_p.wake();
            }
        });

        let try_pop_item = || {
            item_ready
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        };

        loop {
            if try_pop_item() {
                item_consumed.store(true, Ordering::Relaxed);
                continue;
            }
            if unreachable_pushed.load(Ordering::Acquire) {
                // Drain any item pushed strictly before `Unreachable` (send-then-drop).
                if try_pop_item() {
                    item_consumed.store(true, Ordering::Relaxed);
                }
                break;
            }
            parker.clear_permit();
            match rc.try_park_or_unreachable_after_drain(|| {
                item_ready.load(Ordering::Acquire) || unreachable_pushed.load(Ordering::Acquire)
            }) {
                ParkDecision::Continue => continue,
                ParkDecision::Unreachable | ParkDecision::AlreadyClosed => {
                    if try_pop_item() {
                        item_consumed.store(true, Ordering::Relaxed);
                    }
                    break;
                }
                ParkDecision::Park => {
                    parker.wait();
                    rc.ensure_active_on_wake();
                }
            }
        }

        producer.join().unwrap();
        assert!(
            item_consumed.load(Ordering::Relaxed),
            "consumer must never miss the pushed item before exiting Unreachable"
        );
    });
}

#[test]
fn loom_lf_b2_free_list_concurrent_fresh_add_and_try_get_acquire_edge() {
    use loom::cell::UnsafeCell;
    use raf::internal::{FreeList, FreeListHeader, FreeListNode};

    struct LoomNode {
        header: FreeListHeader<Self>,
        payload: UnsafeCell<usize>,
    }

    // SAFETY: Every `LoomNode` is kept alive in `Arena` until strictly after the
    // `FreeList` and all threads referencing it have finished.
    unsafe impl FreeListNode for LoomNode {
        fn free_list_header(&self) -> &FreeListHeader<Self> {
            &self.header
        }
    }

    // Exhaustive `LF-B2` weak-memory proof against the production `FreeList`:
    // - Node A starts on the free-list (`payload = 10`).
    // - Thread 1 initializes a brand-new Node B (`payload = 20`) and pushes it
    //   via `FreeList::add`.
    // - Threads 2 & 3 race `FreeList::try_get()`: one may fail the `head` CAS
    //   on Node A and receive `actual = node_b` via the CAS failure branch.
    //   With `Ordering::Acquire` on CAS failure (`LF-B2`), dereferencing
    //   `node_b`'s `FreeListHeader` and non-atomic `UnsafeCell` payload is
    //   strictly synchronized; with `Ordering::Relaxed`, Loom flags a race.
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(2);
    builder.check(|| {
        let list = Arc::new(FreeList::<LoomNode>::new());
        let node_a = Box::into_raw(Box::new(LoomNode {
            header: FreeListHeader::new(),
            payload: UnsafeCell::new(10),
        }));
        // SAFETY: `node_a` is uniquely owned and stays allocated until model end.
        unsafe { list.add(node_a) };

        let node_b_slot = Arc::new(loom::sync::atomic::AtomicPtr::new(std::ptr::null_mut()));

        let l1 = Arc::clone(&list);
        let nb = Arc::clone(&node_b_slot);
        let t1 = thread::spawn(move || {
            let node_b = Box::into_raw(Box::new(LoomNode {
                header: FreeListHeader::new(),
                payload: UnsafeCell::new(20),
            }));
            nb.store(node_b, Ordering::Release);
            // SAFETY: `node_b` is uniquely owned and freed only after all threads join.
            unsafe { l1.add(node_b) };
        });

        let l2 = Arc::clone(&list);
        let t2 = thread::spawn(move || {
            let p = l2.try_get();
            if p.is_null() {
                None
            } else {
                // SAFETY: Exclusive pop from `FreeList` synchronizes with `add()`.
                let v = unsafe { (*p).payload.with(|ptr| *ptr) };
                Some((p as usize, v))
            }
        });

        let l3 = Arc::clone(&list);
        let t3 = thread::spawn(move || {
            let p = l3.try_get();
            if p.is_null() {
                None
            } else {
                // SAFETY: Exclusive pop from `FreeList` synchronizes with `add()`.
                let v = unsafe { (*p).payload.with(|ptr| *ptr) };
                Some((p as usize, v))
            }
        });

        t1.join().unwrap();
        let r2 = t2.join().unwrap();
        let r3 = t3.join().unwrap();

        let mut popped = Vec::new();
        if let Some(x) = r2 {
            popped.push(x);
        }
        if let Some(x) = r3 {
            popped.push(x);
        }
        loop {
            let p = list.try_get();
            if p.is_null() {
                break;
            }
            // SAFETY: All threads have joined; exclusive ownership of popped node.
            let v = unsafe { (*p).payload.with(|ptr| *ptr) };
            popped.push((p as usize, v));
        }

        let node_b = node_b_slot.load(Ordering::Acquire);
        assert_eq!(popped.len(), 2, "must pop both A and B with zero loss");
        popped.sort_unstable_by_key(|&(_, v)| v);
        assert_eq!(popped, vec![(node_a as usize, 10), (node_b as usize, 20)]);

        // SAFETY: All threads joined and `list` is drained.
        unsafe {
            drop(Box::from_raw(node_a));
            drop(Box::from_raw(node_b));
        }
    });
}

#[test]
fn loom_lf_b2_free_list_aba_pop_reinsert_pop_never_corrupts_or_loses_nodes() {
    use loom::cell::UnsafeCell;
    use raf::internal::{FreeList, FreeListHeader, FreeListNode};

    struct AbaNode {
        header: FreeListHeader<Self>,
        id: UnsafeCell<usize>,
    }

    // SAFETY: Nodes live until strictly after all threads join.
    unsafe impl FreeListNode for AbaNode {
        fn free_list_header(&self) -> &FreeListHeader<Self> {
            &self.header
        }
    }

    // Classic ABA + `SHOULD_BE_ON_FREELIST` handoff proof on production `FreeList`:
    // Start with `head -> A -> B`. Thread 1 calls `try_get()` while Thread 2
    // pops A (and optionally B), mutates payload, and re-adds A while Thread 1
    // may still hold a temporary ref on A!
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(2);
    builder.check(|| {
        let list = Arc::new(FreeList::<AbaNode>::new());
        let node_a = Box::into_raw(Box::new(AbaNode {
            header: FreeListHeader::new(),
            id: UnsafeCell::new(1),
        }));
        let node_b = Box::into_raw(Box::new(AbaNode {
            header: FreeListHeader::new(),
            id: UnsafeCell::new(2),
        }));
        // SAFETY: Nodes live until after threads join.
        unsafe {
            list.add(node_b);
            list.add(node_a);
        }

        let l1 = Arc::clone(&list);
        let t1 = thread::spawn(move || l1.try_get() as usize);

        let l2 = Arc::clone(&list);
        let t2 = thread::spawn(move || {
            let p1 = l2.try_get();
            if !p1.is_null() {
                // Mutate payload while exclusively owned, then return to `FreeList`
                // (potentially triggering `SHOULD_BE_ON_FREELIST` handoff to `t1`).
                // SAFETY: Exclusive pop guarantees sole ownership until `add()`.
                unsafe {
                    (*p1).id.with_mut(|v| *v += 10);
                    l2.add(p1);
                }
            }
            l2.try_get() as usize
        });

        let g1 = t1.join().unwrap();
        let g2 = t2.join().unwrap();

        let mut seen = Vec::new();
        if g1 != 0 {
            seen.push(g1);
        }
        if g2 != 0 {
            seen.push(g2);
        }
        loop {
            let p = list.try_get();
            if p.is_null() {
                break;
            }
            seen.push(p as usize);
        }
        seen.sort_unstable();
        let mut expected = vec![node_a as usize, node_b as usize];
        expected.sort_unstable();
        assert_eq!(
            seen, expected,
            "ABA + SHOULD_BE_ON_FREELIST handoff must recover every node exactly once"
        );

        // SAFETY: All threads joined.
        unsafe {
            drop(Box::from_raw(node_a));
            drop(Box::from_raw(node_b));
        }
    });
}

#[test]
fn loom_reg_b4_sharded_requester_count_dekker_never_misses_active_requester() {
    use loom::sync::Mutex;
    use loom::sync::atomic::fence;

    // Exhaustive weak-memory Dekker proof for `EndpointDirectory` (`REG-P1` + `REG-B4`):
    // - Thread 1 (`register_external` / `register_active_requester`): inserts an
    //   active requester under `shard.state` mutex, publishes `requester_count = 1`
    //   (`Release`), releases the shard lock, executes `fence(SeqCst)`, and then
    //   checks `closed_or_shutdown.load(Acquire)` (modeling `is_shutting_down()` /
    //   `conn.is_closed()` before committing a pending request).
    // - Thread 2 (`shutdown` Step 5 / disconnect teardown): publishes
    //   `closed_or_shutdown.store(true, Release)`, then enters
    //   `snapshot_active_requesters()`: executes `fence(SeqCst)`, skips the shard
    //   only if `requester_count.load(Acquire) == 0`, otherwise locks `shard.state`
    //   and fails all active requesters in that shard.
    //
    // In EVERY possible C++20/Rust weak-memory interleaving:
    // EITHER Thread 1 observes `closed_or_shutdown == true` (rejects request)
    // OR Thread 2 observes `requester_count > 0` AND sees the registered requester
    // under `shard.state` (fails its pending request). Neither can both miss!
    loom::model(|| {
        let shard_state = Arc::new(Mutex::new(0usize));
        let requester_count = Arc::new(AtomicUsize::new(0));
        let closed_or_shutdown = Arc::new(AtomicBool::new(false));
        let requester_saw_closed = Arc::new(AtomicBool::new(false));

        let st_reg = Arc::clone(&shard_state);
        let rc_reg = Arc::clone(&requester_count);
        let cs_reg = Arc::clone(&closed_or_shutdown);
        let saw_reg = Arc::clone(&requester_saw_closed);

        let reg_thread = thread::spawn(move || {
            {
                let mut g = st_reg.lock().unwrap();
                *g = 1;
                rc_reg.store(1, Ordering::Release);
            }
            fence(Ordering::SeqCst);
            if cs_reg.load(Ordering::Acquire) {
                saw_reg.store(true, Ordering::Release);
            }
        });

        closed_or_shutdown.store(true, Ordering::Release);
        fence(Ordering::SeqCst);
        let sweep_failed = if requester_count.load(Ordering::Acquire) == 0 {
            0
        } else {
            *shard_state.lock().unwrap()
        };

        reg_thread.join().unwrap();
        let saw_closed = requester_saw_closed.load(Ordering::Acquire);

        assert!(
            saw_closed || sweep_failed == 1,
            "REG-B4 Dekker violation: requester missed close/shutdown AND sweep skipped shard!"
        );
    });
}

#[test]
fn loom_req_b3_fan_out_wake_set_take_parent_waker_never_loses_wakeup() {
    use loom::sync::Mutex;

    // Exhaustive weak-memory proof for `FanOutWakeSet` (`REQ-B3`, `REQ-P2`):
    // - Consumer (`poll_fn`): installs parent wake flag under `parent_waker`
    //   mutex (`register_parent`), then drains `while any_ready.swap(false, AcqRel)`
    //   and `word0.swap(0, AcqRel)`.
    // - Two concurrent producers (`mark_ready(0)` and `mark_ready(1)`): set
    //   their bit in `word0` (`Release`), set `any_ready` via RMW
    //   `swap(true, Release)` (forming a C++20 release sequence so a single
    //   consumer `any_ready.swap(false, AcqRel)` synchronizes-with EVERY
    //   concurrent producer's `word0.fetch_or(Release)`), and `take()` the
    //   parent waker under `parent_waker` mutex, waking the consumer at most
    //   once per poll cycle (eliminating lock-held Waker::clone and duplicate
    //   wakeup storms).
    //
    // In EVERY possible weak-memory interleaving, the consumer harvests BOTH
    // bits (`seen == 0b11`) without ever losing a wakeup!
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(3);
    builder.check(|| {
        let word0 = Arc::new(AtomicUsize::new(0));
        let any_ready = Arc::new(AtomicBool::new(false));
        let parent_waker = Arc::new(Mutex::new(false));
        let woken = Arc::new(AtomicBool::new(false));

        let spawn_marker = |bit: usize| {
            let w0 = Arc::clone(&word0);
            let ar = Arc::clone(&any_ready);
            let pw = Arc::clone(&parent_waker);
            let wk = Arc::clone(&woken);
            thread::spawn(move || {
                w0.fetch_or(1usize << bit, Ordering::Release);
                ar.swap(true, Ordering::Release);
                let took = {
                    let mut g = pw.lock().unwrap();
                    let prev = *g;
                    *g = false;
                    prev
                };
                if took {
                    wk.swap(true, Ordering::Release);
                }
            })
        };

        let t0 = spawn_marker(0);
        let t1 = spawn_marker(1);

        let mut seen = 0usize;
        let poll_once = |seen: &mut usize| {
            // `register_parent`
            {
                let mut g = parent_waker.lock().unwrap();
                *g = true;
            }
            while any_ready.swap(false, Ordering::AcqRel) {
                *seen |= word0.swap(0, Ordering::AcqRel);
            }
        };

        // Poll #1 runs concurrently with producers `t0` and `t1`.
        poll_once(&mut seen);
        // If woken during Poll #1, executor runs Poll #2 concurrently.
        if woken.swap(false, Ordering::AcqRel) {
            poll_once(&mut seen);
        }

        t0.join().unwrap();
        t1.join().unwrap();

        // After all producers complete, executor only polls again if woken!
        if woken.swap(false, Ordering::AcqRel) {
            poll_once(&mut seen);
        }

        assert_eq!(
            seen, 0b11,
            "REQ-B3 FanOutWakeSet lost a ready slot wakeup (seen={seen:#b})"
        );
    });
}

#[test]
fn loom_rem_p2_writer_sleeping_dekker_never_loses_wakeup() {
    use loom::sync::atomic::fence;

    // Exhaustive weak-memory Dekker proof for `ConnectionHandle`'s
    // `writer_sleeping` handshake (`REM-P2`):
    // - Two concurrent producers each push an outbound frame (`queued.fetch_add(1, Release)`),
    //   execute `fence(SeqCst)`, and only call `writer_wake.notify_one()` if
    //   `writer_sleeping.load(Acquire) && writer_sleeping.compare_exchange(true, false, AcqRel, Relaxed).is_ok()`.
    // - Single writer loop drains `queued`, then before sleeping:
    //   1. enables its `Notify` registration,
    //   2. publishes `writer_sleeping.swap(true, AcqRel)`,
    //   3. executes `fence(SeqCst)`,
    //   4. re-checks `queued.load(Acquire) > 0`; if non-empty, clears
    //      `writer_sleeping.swap(false, AcqRel)` and loops; otherwise parks
    //      until woken by `notify_one()` (modeled via atomic RMW permit).
    //
    // In EVERY possible weak-memory interleaving, the writer drains BOTH items
    // (`drained == 2`) without ever parking permanently with an unread item!
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(3);
    builder.check(|| {
        let queued = Arc::new(AtomicUsize::new(0));
        let writer_sleeping = Arc::new(AtomicBool::new(false));
        let notify_permit = Arc::new(AtomicBool::new(false));

        let spawn_producer = || {
            let q = Arc::clone(&queued);
            let ws = Arc::clone(&writer_sleeping);
            let np = Arc::clone(&notify_permit);
            thread::spawn(move || {
                q.fetch_add(1, Ordering::Release);
                fence(Ordering::SeqCst);
                if ws.load(Ordering::Acquire)
                    && ws
                        .compare_exchange(true, false, Ordering::AcqRel, Ordering::Relaxed)
                        .is_ok()
                {
                    np.swap(true, Ordering::AcqRel);
                }
            })
        };

        let p0 = spawn_producer();
        let p1 = spawn_producer();

        let mut drained = 0usize;
        let drain_step = |drained: &mut usize| -> bool {
            let n = queued.swap(0, Ordering::AcqRel);
            *drained += n;
            writer_sleeping.swap(true, Ordering::AcqRel);
            fence(Ordering::SeqCst);
            if queued.load(Ordering::Acquire) > 0 {
                writer_sleeping.swap(false, Ordering::AcqRel);
                let more = queued.swap(0, Ordering::AcqRel);
                *drained += more;
                return true;
            }
            if notify_permit.swap(false, Ordering::AcqRel) {
                writer_sleeping.swap(false, Ordering::AcqRel);
                true
            } else {
                false
            }
        };

        let mut parked = false;
        for _ in 0..4 {
            if !drain_step(&mut drained) {
                parked = true;
                break;
            }
        }

        p0.join().unwrap();
        p1.join().unwrap();

        if !parked || notify_permit.swap(false, Ordering::AcqRel) {
            writer_sleeping.swap(false, Ordering::AcqRel);
            drained += queued.swap(0, Ordering::AcqRel);
        }

        assert_eq!(
            drained,
            2,
            "REM-P2 writer_sleeping Dekker lost a wakeup (drained={drained}, rem={})",
            queued.load(Ordering::Acquire)
        );
    });
}
