use raf::Protocol;

struct SharedReq;

#[derive(Protocol)]
enum DupReqProtocol {
    #[request(reply = u32)]
    First(SharedReq),
    #[request(reply = u64)]
    Second(SharedReq),
}

fn main() {}
