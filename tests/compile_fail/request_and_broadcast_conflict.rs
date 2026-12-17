use raf::Protocol;

struct ConflictMsg;

#[derive(Protocol)]
enum BadProtocol {
    #[request(reply = u32)]
    #[broadcast]
    Both(ConflictMsg),
}

fn main() {}
