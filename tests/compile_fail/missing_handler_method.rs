use raf::{Actor, Context, Protocol};

struct Ping;

#[derive(Protocol)]
enum SimpleProtocol {
    Ping(Ping),
    Reset,
}

struct MyActor;

impl Actor for MyActor {
    type Protocol = SimpleProtocol;
}

impl SimpleProtocolHandler for MyActor {
    fn handle_ping(&mut self, _ctx: &mut Context<Self>, _msg: Ping) {}
    // Deliberately missing `handle_reset`!
}

fn main() {}
