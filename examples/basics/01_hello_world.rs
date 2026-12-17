#![forbid(unsafe_code)]

//! Minimal `ActorSystem` hello-world tutorial (`examples/basics/01_hello_world.rs`).
//!
//! Demonstrates:
//! - Starting an [`ActorSystem`] and spawning actors via `spawn_ready`.
//! - Standard `XxxConfig + XxxActor::new(cfg)` zero-overhead actor construction.
//! - Fire-and-forget messaging with [`anon_mail`] / `ctx.mail(msg).send(&who)`
//!   and typed zero-`oneshot` request-response via `client.mail(msg).request(&who, timeout)`.
//! - Graceful asynchronous shutdown via `sys.shutdown().await`.
//!
//! Run with:
//! ```bash
//! cargo run --example basics_01_hello_world
//! ```

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct SayHello {
    visitor: String,
}

#[derive(Clone, Debug)]
struct GreetAndMirror {
    phrase: String,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.hello_world")]
enum GreeterProto {
    SayHello(SayHello),
    #[request(reply = String)]
    GreetAndMirror(GreetAndMirror),
}

struct GreeterConfig {
    prefix: &'static str,
}

impl Default for GreeterConfig {
    fn default() -> Self {
        Self { prefix: "Hello" }
    }
}

struct GreeterActor {
    prefix: &'static str,
    greeted_count: usize,
}

impl GreeterActor {
    #[inline]
    const fn new(cfg: GreeterConfig) -> Self {
        Self {
            prefix: cfg.prefix,
            greeted_count: 0,
        }
    }
}

impl Actor for GreeterActor {
    type Protocol = GreeterProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        println!(
            "[greeter] exited ({reason:?}) after greeting {} caller(s)",
            self.greeted_count
        );
    }
}

impl GreeterProtoHandler for GreeterActor {
    fn handle_say_hello(&mut self, ctx: &mut Context<Self>, msg: SayHello) {
        self.greeted_count += 1;
        println!(
            "[greeter] {}, {}! (from={:?}, count={})",
            self.prefix,
            msg.visitor,
            ctx.sender(),
            self.greeted_count
        );
    }

    fn handle_greet_and_mirror(&mut self, _ctx: &mut Context<Self>, req: GreetAndMirror) -> String {
        self.greeted_count += 1;
        let mirrored: String = req.phrase.chars().rev().collect();
        format!("{}! [mirror: {mirrored}]", self.prefix)
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");

    let greeter = sys
        .spawn_ready(GreeterActor::new(GreeterConfig {
            prefix: "Welcome to RAF",
        }))
        .await
        .expect("spawn GreeterActor");

    // 1. Anonymous one-way message (`anon_mail(...).send(&greeter)`).
    anon_mail(SayHello {
        visitor: "Rustacean".to_owned(),
    })
    .send(&greeter)
    .expect("send SayHello");

    // 2. Typed zero-oneshot request-response via `AsyncClient`.
    let client = sys.async_client();
    let reply = client
        .mail(GreetAndMirror {
            phrase: "Hello World".to_owned(),
        })
        .request(&greeter, Duration::from_secs(5))
        .await
        .expect("receive GreetAndMirror reply");

    println!("[main] received reply: {reply}");
    assert_eq!(reply, "Welcome to RAF! [mirror: dlroW olleH]");

    sys.shutdown().await.expect("graceful shutdown");
}
