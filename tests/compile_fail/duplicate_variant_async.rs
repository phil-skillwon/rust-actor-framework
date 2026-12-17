use raf::Protocol;

#[derive(Debug)]
struct Ping;

#[derive(Debug, Protocol)]
#[protocol(name = "test.dup_async")]
enum DupAsyncProto {
    #[variant(async)]
    #[request(reply = u32, async)]
    Ping(Ping),
}

fn main() {}
