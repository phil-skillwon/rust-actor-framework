//! Stateful FSM with explicit bounded `Stash<P>` and `IdleTimeout` (`v0.2.0`).
//!
//! Demonstrates RAF's zero-overhead Rust alternative to CAF's dynamic `become` /
//! `unbecome`:
//! 1. Follows the recommended **`XxxConfig + XxxActor::new(cfg)`** construction
//!    pattern (zero runtime overhead under `--release`).
//! 2. Uses a plain Rust `enum` (`VaultState`) to model actor phases with zero
//!    closure allocation or dynamic dispatch indirection.
//! 3. Buffers out-of-order one-way commands (`Deposit`) and deferred requests
//!    (`Balance`) in `Stash<VaultProto>` while `Locked`, then replays them in
//!    exact arrival order ahead of new traffic via `self.stash.unstash_all(ctx)`
//!    upon `Unlock`.
//! 4. Automatically shuts itself down cleanly via `ctx.set_idle_timeout`.
//!
//! Run with:
//! ```bash
//! cargo run --example basics_06_state_machine_stash
//! ```

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct Unlock {
    pin: &'static str,
}

#[derive(Clone, Debug)]
struct Deposit {
    amount: i64,
}

#[derive(Clone, Debug)]
struct GetBalance;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.vault_stash")]
enum VaultProto {
    Unlock(Unlock),
    Deposit(Deposit),
    #[request(reply = i64, deferred)]
    GetBalance(GetBalance),
}

/// Configuration for [`VaultActor`] following RAF's `XxxConfig + new(cfg)` pattern.
#[derive(Clone, Debug)]
struct VaultActorConfig {
    expected_pin: &'static str,
    initial_balance: i64,
    stash_capacity: usize,
    idle_timeout: Duration,
}

impl Default for VaultActorConfig {
    fn default() -> Self {
        Self {
            expected_pin: "2026",
            initial_balance: 0,
            stash_capacity: 64,
            idle_timeout: Duration::from_millis(80),
        }
    }
}

enum VaultState {
    Locked,
    Open,
}

struct VaultActor {
    expected_pin: &'static str,
    state: VaultState,
    balance: i64,
    stash: Stash<VaultProto>,
    idle_timeout: Duration,
}

impl VaultActor {
    /// Constructs a [`VaultActor`] from its typed configuration (inlined to zero overhead).
    #[inline]
    fn new(cfg: VaultActorConfig) -> Self {
        Self {
            expected_pin: cfg.expected_pin,
            state: VaultState::Locked,
            balance: cfg.initial_balance,
            stash: Stash::new(cfg.stash_capacity),
            idle_timeout: cfg.idle_timeout,
        }
    }
}

impl Actor for VaultActor {
    type Protocol = VaultProto;

    async fn on_start(&mut self, ctx: &mut Context<Self>) -> Result<(), ActorError> {
        // Automatically terminate cleanly once no traffic arrives for `idle_timeout`.
        ctx.set_idle_timeout(
            self.idle_timeout,
            IdleRefMode::Strong,
            IdleRepeat::Once,
            |_actor, c| {
                println!("[vault] idle timeout reached -> quitting cleanly");
                c.quit(ExitReason::Normal);
            },
        );
        Ok(())
    }

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        println!(
            "[vault] exited with {reason:?} (final balance={})",
            self.balance
        );
    }
}

impl VaultProtoHandler for VaultActor {
    fn handle_unlock(&mut self, ctx: &mut Context<Self>, msg: Unlock) {
        if matches!(self.state, VaultState::Locked) && msg.pin == self.expected_pin {
            println!(
                "[vault] unlocked! replaying {} stashed message(s)",
                self.stash.len()
            );
            self.state = VaultState::Open;
            self.stash.unstash_all(ctx);
        }
    }

    fn handle_deposit(&mut self, ctx: &mut Context<Self>, msg: Deposit) {
        match self.state {
            VaultState::Locked => {
                println!(
                    "[vault] locked -> stashing Deposit({}) for later replay",
                    msg.amount
                );
                self.stash
                    .push(ctx, msg)
                    .expect("stash capacity should not be exceeded");
            }
            VaultState::Open => {
                self.balance += msg.amount;
                println!(
                    "[vault] deposited {} -> balance={}",
                    msg.amount, self.balance
                );
            }
        }
    }

    fn handle_get_balance(
        &mut self,
        ctx: &mut Context<Self>,
        req: GetBalance,
        promise: ResponsePromise<i64>,
    ) {
        match self.state {
            VaultState::Locked => {
                println!("[vault] locked -> stashing deferred GetBalance request");
                self.stash
                    .push_request(ctx, req, promise)
                    .expect("stash capacity should not be exceeded");
            }
            VaultState::Open => {
                promise.deliver(self.balance);
            }
        }
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("start ActorSystem");

    sys.block_on(async {
        let cfg = VaultActorConfig {
            expected_pin: "4242",
            initial_balance: 100,
            ..VaultActorConfig::default()
        };
        let vault = sys
            .spawn_ready(VaultActor::new(cfg))
            .await
            .expect("spawn VaultActor");
        let client = sys.async_client();
        let mon = client.monitor(&vault);

        // Send messages while the vault is still Locked -> all stashed in arrival order!
        anon_mail(Deposit { amount: 25 }).send(&vault).unwrap();
        anon_mail(Deposit { amount: 75 }).send(&vault).unwrap();
        let balance_fut = client
            .mail(GetBalance)
            .request(&vault, Duration::from_secs(5));

        // Now unlock -> deposits (+25, +75) replay BEFORE GetBalance resolves to 200!
        anon_mail(Unlock { pin: "4242" }).send(&vault).unwrap();
        let balance = balance_fut.await.expect("balance reply");
        assert_eq!(balance, 200);
        println!("[client] observed unstashed balance = {balance}");

        // Wait for the actor's IdleTimeout to terminate it gracefully.
        let down = client.wait_down(mon).await.expect("wait_down");
        assert_eq!(down.reason, ExitReason::Normal);
    });

    sys.shutdown_blocking().expect("shutdown ActorSystem");
}
