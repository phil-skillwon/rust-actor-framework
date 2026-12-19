#![forbid(unsafe_code)]

#[path = "support/codec_compare.rs"]
mod compare;

const INSTRUMENTED: bool = false;
fn allocations() -> usize {
    0
}

fn main() {
    compare::run();
}
