use std::time::Duration;

use raf::{Actor, ActorRef, Context, Protocol};

#[derive(Debug)]
struct PingReq;

#[derive(Debug, Protocol)]
#[protocol(name = "compile_fail.escape.target")]
enum TargetProto {
    #[request(reply = u32)]
    Ping(PingReq),
}

#[derive(Debug, Protocol)]
#[protocol(name = "compile_fail.escape.caller", async)]
enum CallerProto {
    Escape(ActorRef<TargetProto>),
}

struct BadCaller;

impl Actor for BadCaller {
    type Protocol = CallerProto;
}

impl CallerProtoHandler for BadCaller {
    async fn handle_escape(&mut self, ctx: &mut Context<Self>, target: ActorRef<TargetProto>) {
        // ERROR: `RequestFuture<'c, u32>` borrows `'c` from `&ctx` and MUST NOT
        // escape into `'static` `ctx.spawn_detached(...)`!
        let fut = ctx.mail(PingReq).request(&target, Duration::from_secs(5));
        ctx.spawn_detached(async move {
            let _ = fut.await;
        });
    }
}

fn main() {}
