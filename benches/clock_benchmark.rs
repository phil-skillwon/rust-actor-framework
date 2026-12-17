//! System Clock Benchmark: RAF `TokioClock` (single-task `BinaryHeap` + lazy
//! cancellation compaction) vs `per-entry tokio::time::Sleep` (SPEC §2.9).
//!
//! Workloads:
//! 1. `schedule_cancel_1t`: single-threaded RPC-timeout schedule + cancel churn.
//! 2. `schedule_cancel_4t`: 4 concurrent threads churning RPC timeouts.
//! 3. `buried_backlog_churn`: long-lived head timers burying cancelled timeouts
//!    (exercises heap compaction & steady-state memory).
//! 4. `fire_due_timers`: batch timer firing throughput & delivery latency.
//!
//! Run full benchmark & record raw JSON:
//!   cargo bench --bench clock_benchmark -- --record
//!
//! Fast CI smoke mode:
//!   cargo bench --bench clock_benchmark -- --test

use std::env;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use raf::{ActorSystem, ActorSystemConfig, Clock};

fn read_rss_kib() -> usize {
    fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse::<usize>().ok())
        })
        .unwrap_or(0)
}

fn bench_raf_clock_schedule_cancel_1t(clock: &Arc<dyn Clock>, count: usize) -> f64 {
    let dl = clock.now() + Duration::from_secs(30);
    let t0 = Instant::now();
    for _ in 0..count {
        let sched = clock.schedule(dl, Box::new(|| {}));
        sched.cancel();
    }
    count as f64 / t0.elapsed().as_secs_f64() / 1_000.0
}

fn bench_tokio_sleep_schedule_cancel_1t(rt: &tokio::runtime::Runtime, count: usize) -> f64 {
    rt.block_on(async {
        let dl = tokio::time::Instant::now() + Duration::from_secs(30);
        let t0 = Instant::now();
        for _ in 0..count {
            let h = tokio::spawn(async move {
                tokio::time::sleep_until(dl).await;
            });
            h.abort();
        }
        // Cooperative yield so aborted tasks are reclaimed.
        tokio::task::yield_now().await;
        count as f64 / t0.elapsed().as_secs_f64() / 1_000.0
    })
}

fn bench_raf_clock_schedule_cancel_4t(clock: &Arc<dyn Clock>, total: usize) -> f64 {
    let per_t = total / 4;
    let bar = Arc::new(Barrier::new(5));
    let mut handles = Vec::with_capacity(4);
    for _ in 0..4 {
        let c = Arc::clone(clock);
        let b = Arc::clone(&bar);
        handles.push(thread::spawn(move || {
            let dl = c.now() + Duration::from_secs(30);
            b.wait();
            for _ in 0..per_t {
                let s = c.schedule(dl, Box::new(|| {}));
                s.cancel();
            }
        }));
    }
    bar.wait();
    let t0 = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    (per_t * 4) as f64 / t0.elapsed().as_secs_f64() / 1_000.0
}

fn bench_tokio_sleep_schedule_cancel_4t(rt: &tokio::runtime::Runtime, total: usize) -> f64 {
    let per_t = total / 4;
    let handle = rt.handle().clone();
    let bar = Arc::new(Barrier::new(5));
    let mut handles = Vec::with_capacity(4);
    for _ in 0..4 {
        let h_rt = handle.clone();
        let b = Arc::clone(&bar);
        handles.push(thread::spawn(move || {
            let dl = tokio::time::Instant::now() + Duration::from_secs(30);
            b.wait();
            for _ in 0..per_t {
                let j = h_rt.spawn(async move {
                    tokio::time::sleep_until(dl).await;
                });
                j.abort();
            }
        }));
    }
    bar.wait();
    let t0 = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    (per_t * 4) as f64 / t0.elapsed().as_secs_f64() / 1_000.0
}

fn bench_raf_clock_buried_backlog(
    clock: &Arc<dyn Clock>,
    backlog: usize,
    churn: usize,
) -> (f64, usize) {
    let base = clock.now();
    let mut anchors = Vec::with_capacity(backlog);
    for i in 0..backlog {
        anchors.push(clock.schedule(
            base + Duration::from_secs(10) + Duration::from_micros(i as u64),
            Box::new(|| {}),
        ));
    }
    let rss0 = read_rss_kib();
    let dl = base + Duration::from_secs(60);
    let t0 = Instant::now();
    for _ in 0..churn {
        let s = clock.schedule(dl, Box::new(|| {}));
        s.cancel();
    }
    let kops = churn as f64 / t0.elapsed().as_secs_f64() / 1_000.0;
    let rss1 = read_rss_kib();
    for a in anchors {
        a.cancel();
    }
    (kops, rss1.saturating_sub(rss0))
}

fn bench_raf_clock_fire_due(clock: &Arc<dyn Clock>, count: usize) -> f64 {
    let fired = Arc::new(AtomicUsize::new(0));
    let dl = clock.now() + Duration::from_millis(2);
    let t0 = Instant::now();
    for _ in 0..count {
        let f = Arc::clone(&fired);
        let _ = clock.schedule(
            dl,
            Box::new(move || {
                f.fetch_add(1, Ordering::Relaxed);
            }),
        );
    }
    while fired.load(Ordering::Acquire) < count {
        thread::yield_now();
    }
    count as f64 / t0.elapsed().as_secs_f64() / 1_000.0
}

fn bench_tokio_sleep_fire_due(rt: &tokio::runtime::Runtime, count: usize) -> f64 {
    rt.block_on(async {
        let fired = Arc::new(AtomicUsize::new(0));
        let dl = tokio::time::Instant::now() + Duration::from_millis(2);
        let t0 = Instant::now();
        for _ in 0..count {
            let f = Arc::clone(&fired);
            tokio::spawn(async move {
                tokio::time::sleep_until(dl).await;
                f.fetch_add(1, Ordering::Relaxed);
            });
        }
        while fired.load(Ordering::Acquire) < count {
            tokio::task::yield_now().await;
        }
        count as f64 / t0.elapsed().as_secs_f64() / 1_000.0
    })
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let is_test = args.iter().any(|a| a == "--test");
    let should_record = args.iter().any(|a| a == "--record");

    let n_1t = if is_test { 1_000 } else { 20_000 };
    let n_4t = if is_test { 1_000 } else { 20_000 };
    let backlog = if is_test { 500 } else { 10_000 };
    let churn = if is_test { 1_000 } else { 20_000 };
    let fire_n = if is_test { 500 } else { 5_000 };

    let sys = ActorSystem::new(ActorSystemConfig {
        worker_threads: Some(4),
        ..Default::default()
    })
    .unwrap();
    let clock = sys.clock();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();

    // Warmup
    let _ = bench_raf_clock_schedule_cancel_1t(clock, 500);
    let _ = bench_tokio_sleep_schedule_cancel_1t(&rt, 500);

    let raf_1t = bench_raf_clock_schedule_cancel_1t(clock, n_1t);
    let tok_1t = bench_tokio_sleep_schedule_cancel_1t(&rt, n_1t);

    let raf_4t = bench_raf_clock_schedule_cancel_4t(clock, n_4t);
    let tok_4t = bench_tokio_sleep_schedule_cancel_4t(&rt, n_4t);

    let (raf_buried_kops, raf_buried_rss_delta) =
        bench_raf_clock_buried_backlog(clock, backlog, churn);

    let raf_fire = bench_raf_clock_fire_due(clock, fire_n);
    let tok_fire = bench_tokio_sleep_fire_due(&rt, fire_n);

    println!(
        "=== Clock Benchmark: RAF TokioClock (BinaryHeap) vs Per-Entry tokio::time::Sleep ==="
    );
    println!(
        "schedule+cancel 1t ({n_1t}):    RAF TokioClock={raf_1t:>8.1} kops/s | per-entry Sleep={tok_1t:>8.1} kops/s ({:+.1}%)",
        (raf_1t - tok_1t) / tok_1t * 100.0
    );
    println!(
        "schedule+cancel 4t ({n_4t}):    RAF TokioClock={raf_4t:>8.1} kops/s | per-entry Sleep={tok_4t:>8.1} kops/s ({:+.1}%)",
        (raf_4t - tok_4t) / tok_4t * 100.0
    );
    println!(
        "buried {backlog} backlog + {churn} churn: RAF TokioClock={raf_buried_kops:>8.1} kops/s (RSS delta={raf_buried_rss_delta}KiB)"
    );
    println!(
        "fire {fire_n} due timers:         RAF TokioClock={raf_fire:>8.1} kops/s | per-entry Sleep={tok_fire:>8.1} kops/s ({:+.1}%)",
        (raf_fire - tok_fire) / tok_fire * 100.0
    );

    sys.shutdown_blocking().unwrap();

    if should_record {
        let out_dir = Path::new("performance/s27_results");
        fs::create_dir_all(out_dir).expect("create performance/s27_results");
        let json = format!(
            "{{\n  \"suite\": \"clock_benchmark\",\n  \"schedule_cancel_1t_kops\": {{\"raf_tokio_clock\": {raf_1t:.2}, \"per_entry_sleep\": {tok_1t:.2}}},\n  \"schedule_cancel_4t_kops\": {{\"raf_tokio_clock\": {raf_4t:.2}, \"per_entry_sleep\": {tok_4t:.2}}},\n  \"buried_backlog_churn\": {{\"raf_tokio_clock_kops\": {raf_buried_kops:.2}, \"rss_delta_kib\": {raf_buried_rss_delta}}},\n  \"fire_due_kops\": {{\"raf_tokio_clock\": {raf_fire:.2}, \"per_entry_sleep\": {tok_fire:.2}}}\n}}\n"
        );
        fs::write(out_dir.join("clock_benchmark_raw.json"), json)
            .expect("write clock_benchmark_raw.json");
    }
}
