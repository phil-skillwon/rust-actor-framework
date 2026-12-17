use raf::{OneWayMessage, Protocol};

struct GetBalance;

#[derive(Protocol)]
enum BankProtocol {
    #[request(reply = u64)]
    GetBalance(GetBalance),
    Reset,
}

fn require_one_way<P: Protocol, M: OneWayMessage<P>>(_msg: M) {}

fn main() {
    // Request structs intentionally do NOT implement OneWayMessage<P>.
    require_one_way::<BankProtocol, _>(GetBalance);
}
