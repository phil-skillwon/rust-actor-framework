#![forbid(unsafe_code)]

//! Single-actor deterministic step-by-step state inspection using
//! [`raf::test_util::TestActorHarness`]
//! (`examples/testing/02_single_actor_harness.rs`, Stage 3 `S57`).
//!
//! Demonstrates:
//! - Driving an actor synchronously on the test thread without spawning a
//!   background Tokio task (`TestActorHarness::start`).
//! - Enqueueing messages via `harness.push(...)` (and `harness.actor_ref()`) and
//!   stepping **one envelope at a time** via `harness.step_one()`, inspecting
//!   private actor fields (`harness.actor()`) after every single transition!
//! - Verifying `Stash<P>` buffering & `unstash_all` replay with `drain_idle`,
//!   advancing virtual timers with `advance_and_drain`, and stopping cleanly
//!   with `harness.stop(ExitReason::Normal)`.
//!
//! Run with:
//! ```bash
//! cargo run --features "macros,test-util" --example testing_02_single_actor_harness
//! ```

use std::time::Duration;

use raf::prelude::*;
use raf::test_util::TestActorHarness;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SagaPhase {
    AwaitingInventory,
    Active,
    Expired,
}

#[derive(Clone, Debug)]
struct ReserveStock {
    units: u32,
}

#[derive(Clone, Debug)]
struct AddLineItem {
    cents: u64,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.testing.single_actor_harness")]
enum OrderSagaProto {
    InventoryReady(ReserveStock),
    AddItem(AddLineItem),
}

struct OrderSagaConfig {
    reservation_ttl: Duration,
    stash_capacity: usize,
}

impl Default for OrderSagaConfig {
    fn default() -> Self {
        Self {
            reservation_ttl: Duration::from_secs(60),
            stash_capacity: 32,
        }
    }
}

struct OrderSagaActor {
    phase: SagaPhase,
    reserved_units: u32,
    subtotal_cents: u64,
    reservation_ttl: Duration,
    stash: Stash<OrderSagaProto>,
}

impl OrderSagaActor {
    #[inline]
    fn new(cfg: OrderSagaConfig) -> Self {
        Self {
            phase: SagaPhase::AwaitingInventory,
            reserved_units: 0,
            subtotal_cents: 0,
            reservation_ttl: cfg.reservation_ttl,
            stash: Stash::new(cfg.stash_capacity),
        }
    }
}

impl Actor for OrderSagaActor {
    type Protocol = OrderSagaProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        let ttl = self.reservation_ttl;
        let _timer = ctx.run_delayed_weak(ttl, |actor, _c| {
            actor.phase = SagaPhase::Expired;
        });
        Ok(())
    }
}

impl OrderSagaProtoHandler for OrderSagaActor {
    fn handle_inventory_ready(&mut self, ctx: &mut Context<Self>, msg: ReserveStock) {
        if self.phase == SagaPhase::AwaitingInventory {
            self.phase = SagaPhase::Active;
            self.reserved_units = msg.units;
            self.stash.unstash_all(ctx);
        }
    }

    fn handle_add_item(&mut self, ctx: &mut Context<Self>, item: AddLineItem) {
        match self.phase {
            SagaPhase::AwaitingInventory => {
                self.stash
                    .push(ctx, item)
                    .expect("stash capacity available");
            }
            SagaPhase::Active => {
                self.subtotal_cents += item.cents;
            }
            SagaPhase::Expired => {}
        }
    }
}

fn main() {
    let test_sys = TestSystem::new();

    // 1. Initialize actor synchronously via `on_start` without background task races.
    let mut harness =
        TestActorHarness::start(&test_sys, OrderSagaActor::new(OrderSagaConfig::default()))
            .expect("start TestActorHarness");
    assert_eq!(harness.actor().phase, SagaPhase::AwaitingInventory);

    // 2. Push two out-of-order `AddItem` messages before `InventoryReady`, plus
    //    one message via the real `ActorRef` returned by `harness.actor_ref()`.
    harness.push(AddLineItem { cents: 1_500 }).unwrap();
    anon_mail(AddLineItem { cents: 2_500 })
        .send(harness.actor_ref())
        .unwrap();
    harness.push(ReserveStock { units: 10 }).unwrap();

    // Step message #1 -> stashed while still `AwaitingInventory`!
    assert!(harness.step_one());
    assert_eq!(harness.actor().phase, SagaPhase::AwaitingInventory);
    assert_eq!(harness.actor().stash.len(), 1);
    assert_eq!(harness.actor().subtotal_cents, 0);

    // Step message #2 -> second item also stashed!
    assert!(harness.step_one());
    assert_eq!(harness.actor().stash.len(), 2);

    // Step message #3 (`InventoryReady`) -> transitions to `Active` and unstashes!
    assert!(harness.step_one());
    assert_eq!(harness.actor().phase, SagaPhase::Active);
    assert_eq!(harness.actor().reserved_units, 10);

    // 3. `drain_idle` processes the two unstashed `AddItem` envelopes to idle.
    let replayed = harness.drain_idle(16);
    assert_eq!(replayed, 2);
    assert!(!harness.step_one());
    assert_eq!(harness.actor().subtotal_cents, 4_000);
    println!(
        "[harness] after step_one + drain_idle: phase={:?}, subtotal_cents={}",
        harness.actor().phase,
        harness.actor().subtotal_cents
    );

    // 4. Advance virtual clock by 60s and drain due `run_delayed_weak` expiry action!
    let timer_steps = harness.advance_and_drain(Duration::from_secs(60), 16);
    assert!(timer_steps >= 1);
    assert_eq!(harness.actor().phase, SagaPhase::Expired);
    println!(
        "[harness] after advance_and_drain(60s): phase={:?}",
        harness.actor().phase
    );

    // 5. Graceful exit via `stop` and clean `TestSystem` shutdown.
    let exit_reason = harness.stop(ExitReason::Normal);
    assert_eq!(exit_reason, ExitReason::Normal);

    test_sys.block_on(async {
        test_sys
            .system()
            .shutdown()
            .await
            .expect("graceful shutdown");
    });
}
