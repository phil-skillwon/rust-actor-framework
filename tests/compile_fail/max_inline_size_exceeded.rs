use raf::Protocol;

#[derive(Protocol)]
#[protocol(max_inline_size = 8)]
enum TooLargeProtocol {
    Big([u8; 64]),
}

fn main() {}
