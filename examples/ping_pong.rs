//! Basic event-based actor ping-pong, sync & native AFIT async handlers,
//! concurrent `tokio::join!` zero-`oneshot` request fan-out, and graceful shutdown.
//!
//! Run with:
//!   cargo run --example ping_pong

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug)]
struct Ping(u64);

#[derive(Clone, Debug)]
struct StartMatch {
    peer: ActorRef<PongProto>,
    rounds: u64,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.example.pong")]
enum PongProto {
    #[request(reply = u64)]
    Ping(Ping),
    Note(String),
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.example.player", async)]
enum PlayerProto {
    #[request(reply = u64)]
    Play(StartMatch),
}

struct PongActor {
    served: u64,
}

impl Actor for PongActor {
    type Protocol = PongProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        println!(
            "[PongActor] exiting ({reason:?}) after serving {} pings",
            self.served
        );
    }
}

impl PongProtoHandler for PongActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>, msg: Ping) -> u64 {
        self.served += 1;
        msg.0 + 1
    }

    fn handle_note(&mut self, _ctx: &mut Context<Self>, note: String) {
        println!("[PongActor] note: {note}");
    }
}

struct PlayerActor;

impl Actor for PlayerActor {
    type Protocol = PlayerProto;
}

impl PlayerProtoHandler for PlayerActor {
    async fn handle_play(&mut self, ctx: &mut Context<Self>, req: StartMatch) -> u64 {
        ctx.mail("match starting".to_owned())
            .send(&req.peer)
            .expect("send one-way note");

        // Concurrent zero-oneshot fan-out inside a single AFIT async handler!
        let (a, b) = tokio::join!(
            ctx.mail(Ping(100))
                .request(&req.peer, Duration::from_secs(5)),
            ctx.mail(Ping(200))
                .request(&req.peer, Duration::from_secs(5)),
        );
        let mut total = a.unwrap() + b.unwrap();

        for seq in 0..req.rounds {
            let pong = ctx
                .mail(Ping(seq))
                .request(&req.peer, Duration::from_secs(5))
                .await
                .expect("ping-pong reply");
            total += pong;
        }
        total
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");

    sys.block_on(async {
        let pong = sys.spawn_ready(PongActor { served: 0 }).await.unwrap();
        let player = sys.spawn_ready(PlayerActor).await.unwrap();

        let client = sys.async_client();
        let total = client
            .mail(StartMatch {
                peer: pong.clone(),
                rounds: 10,
            })
            .request(&player, Duration::from_secs(5))
            .await
            .expect("match completed");

        println!("Ping-pong finished cleanly! Aggregate score = {total}");
    });

    sys.shutdown_blocking().expect("graceful shutdown");
}
