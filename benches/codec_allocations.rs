#![forbid(unsafe_code)]

#[path = "support/codec_compare.rs"]
mod compare;

const INSTRUMENTED: bool = true;
#[global_allocator]
static ALLOCATOR: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;

fn allocations() -> usize {
    let stats = ALLOCATOR.stats();
    stats.allocations + stats.reallocations
}

fn main() {
    compare::run();
}
