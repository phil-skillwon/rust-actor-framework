#![forbid(unsafe_code)]

//! Static `#[derive(Protocol)]` stateful calculator with mixed synchronous and
//! `#[variant(async)]` / `#[request(..., async)]` handlers (`examples/basics/02_calculator_protocol.rs`).
//!
//! Demonstrates:
//! - `DispatchMode::Mixed`: hot arithmetic variants (`Add`, `Multiply`, `Reset`)
//!   run on the zero-Future synchronous fast path, while cold `AuditSnapshot`
//!   uses native AFIT `async fn` without polluting sync variants.
//! - `CalculatorConfig + CalculatorActor::new(cfg)` (`const fn`, zero overhead).
//! - Explicit `ActorSystemConfig` customization.
//!
//! Run with:
//! ```bash
//! cargo run --example basics_02_calculator_protocol
//! ```

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct Add {
    a: i64,
    b: i64,
}

#[derive(Clone, Debug)]
struct Multiply {
    a: i64,
    b: i64,
}

#[derive(Clone, Debug)]
struct AuditSnapshot {
    tag: String,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.calculator")]
enum CalcProto {
    #[request(reply = i64)]
    Add(Add),
    #[request(reply = i64)]
    Multiply(Multiply),
    Reset,
    #[request(reply = String, async)]
    Audit(AuditSnapshot),
    #[variant(async)]
    AsyncLog(String),
}

#[derive(Clone, Copy, Debug, Default)]
struct CalculatorConfig {
    initial_accumulator: i64,
}

struct CalculatorActor {
    accumulator: i64,
    ops: u64,
}

impl CalculatorActor {
    #[inline]
    const fn new(cfg: CalculatorConfig) -> Self {
        Self {
            accumulator: cfg.initial_accumulator,
            ops: 0,
        }
    }
}

impl Actor for CalculatorActor {
    type Protocol = CalcProto;
}

impl CalcProtoHandler for CalculatorActor {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: Add) -> i64 {
        let val = msg.a + msg.b;
        self.accumulator += val;
        self.ops += 1;
        self.accumulator
    }

    fn handle_multiply(&mut self, _ctx: &mut Context<Self>, msg: Multiply) -> i64 {
        let val = msg.a * msg.b;
        self.accumulator += val;
        self.ops += 1;
        self.accumulator
    }

    fn handle_reset(&mut self, _ctx: &mut Context<Self>) {
        self.accumulator = 0;
    }

    async fn handle_audit(&mut self, _ctx: &mut Context<Self>, req: AuditSnapshot) -> String {
        tokio::task::yield_now().await;
        format!(
            "[{}] total={} after {} ops",
            req.tag, self.accumulator, self.ops
        )
    }

    async fn handle_async_log(&mut self, _ctx: &mut Context<Self>, note: String) {
        tokio::task::yield_now().await;
        println!("[calc-async-log] {note} (acc={})", self.accumulator);
    }
}

#[tokio::main]
async fn main() {
    assert_eq!(
        <CalcProto as ProtocolDispatch<CalculatorActor>>::MODE,
        DispatchMode::Mixed
    );

    let config = ActorSystemConfig {
        node_name: Some("calc-demo-node".to_owned()),
        batch_size: 64,
        ..ActorSystemConfig::default()
    };
    let sys = ActorSystem::new(config).expect("create ActorSystem");

    let calc = sys
        .spawn_ready(CalculatorActor::new(CalculatorConfig {
            initial_accumulator: 10,
        }))
        .await
        .expect("spawn CalculatorActor");

    let client = sys.async_client();

    // 10 + (12 + 8) = 30
    let after_add = client
        .mail(Add { a: 12, b: 8 })
        .request(&calc, Duration::from_secs(5))
        .await
        .expect("Add reply");
    assert_eq!(after_add, 30);

    // 30 + (6 * 7) = 72
    let after_mul = client
        .mail(Multiply { a: 6, b: 7 })
        .request(&calc, Duration::from_secs(5))
        .await
        .expect("Multiply reply");
    assert_eq!(after_mul, 72);

    client
        .mail("checkpoint reached".to_owned())
        .send(&calc)
        .expect("send AsyncLog");

    let report = client
        .mail(AuditSnapshot {
            tag: "batch-1".to_owned(),
        })
        .request(&calc, Duration::from_secs(5))
        .await
        .expect("Audit reply");
    println!("[main] audit report: {report}");
    assert_eq!(report, "[batch-1] total=72 after 2 ops");

    // Reset back to 0 via one-way unit variant.
    client.mail(CalcProto::Reset).send(&calc).unwrap();
    let after_reset = client
        .mail(Add { a: 5, b: 0 })
        .request(&calc, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(after_reset, 5);

    sys.shutdown().await.expect("graceful shutdown");
}
