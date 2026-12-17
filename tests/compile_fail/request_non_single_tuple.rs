use raf::Protocol;

#[derive(Protocol)]
enum BadRequestShape {
    #[request(reply = u32)]
    Inline { a: u32, b: u32 },
}

fn main() {}
