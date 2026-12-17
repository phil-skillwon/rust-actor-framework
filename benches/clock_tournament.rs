//! S35 High-Concurrency Clock 10% Performance Tournament:
//! `ShardedWheelClock` (16-shard 4-level hierarchical wheel) vs `TokioClock`
//! (single-mutex `BinaryHeap` + lazy compaction).
//!
//! Decision rule (Stage2/01 §3.2):
//! - Benchmark `1 / 4 / 16 / 64` threads under `99% early-cancel RPC timeout`,
//!   `buried_backlog_16t`, and `fire_batch` + firing accuracy (`<= 1ms` wheel
//!   resolution, zero early fires).
//! - If `ShardedWheelClock` leads `TokioClock` in geometric-mean throughput by
//!   `>= 10%` with zero early fires and acceptable fire accuracy, promote
//!   `ShardedWheelClock` as the default production `Clock`.
//!
//! Usage:
//!   cargo bench --bench clock_tournament -- --quick
//!   cargo bench --bench clock_tournament -- --record

use std::env;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use raf::Clock;
use raf::internal::{ShardedWheelClock, TokioClock};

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

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(|a, b| a.total_cmp(b));
    let n = values.len();
    if n == 0 {
        0.0
    } else if n % 2 == 1 {
        values[n / 2]
    } else {
        (values[n / 2 - 1] + values[n / 2]) * 0.5
    }
}

fn geom_mean(vals: &[f64]) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    let sum_ln: f64 = vals.iter().map(|&v| v.max(1e-9).ln()).sum();
    (sum_ln / vals.len() as f64).exp()
}

fn bench_rpc_99pct_cancel(clock: &Arc<dyn Clock>, threads: usize, total_ops: usize) -> f64 {
    let per_t = (total_ops / threads).max(100);
    let bar = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);

    for tid in 0..threads {
        let c = Arc::clone(clock);
        let b = Arc::clone(&bar);
        handles.push(thread::spawn(move || {
            let base = c.now();
            // Spread deadlines slightly across 5s..30s like real heterogeneous RPC timeouts.
            let mut live_keep = Vec::with_capacity(per_t / 100 + 4);
            b.wait();
            for i in 0..per_t {
                let offset_ms = 5_000 + (((i + tid * 97) & 0x3FFF) as u64);
                let dl = base + Duration::from_millis(offset_ms);
                let s = c.schedule(dl, Box::new(|| {}));
                if i % 100 != 0 {
                    s.cancel();
                } else {
                    live_keep.push(s);
                }
            }
            live_keep
        }));
    }

    bar.wait();
    let t0 = Instant::now();
    let mut all_live = Vec::new();
    for h in handles {
        all_live.push(h.join().unwrap());
    }
    let elapsed = t0.elapsed().as_secs_f64();
    // Clean up the 1% live timers outside the timed window.
    for v in all_live {
        for s in v {
            s.cancel();
        }
    }
    (per_t * threads) as f64 / elapsed / 1_000_000.0
}

fn bench_buried_backlog_16t(
    clock: &Arc<dyn Clock>,
    anchors_n: usize,
    total_ops: usize,
) -> (f64, usize) {
    let base = clock.now();
    let mut anchors = Vec::with_capacity(anchors_n);
    for i in 0..anchors_n {
        anchors.push(clock.schedule(
            base + Duration::from_secs(10) + Duration::from_millis((i % 200) as u64),
            Box::new(|| {}),
        ));
    }
    let rss0 = read_rss_kib();
    let mops = bench_rpc_99pct_cancel(clock, 16, total_ops);
    let rss1 = read_rss_kib();
    for a in anchors {
        a.cancel();
    }
    (mops, rss1.saturating_sub(rss0))
}

struct FireAccuracyReport {
    mops: f64,
    early_fires: u64,
    p50_late_us: f64,
    p99_late_us: f64,
}

fn bench_fire_batch_and_accuracy(clock: &Arc<dyn Clock>, count: usize) -> FireAccuracyReport {
    let fired = Arc::new(AtomicUsize::new(0));
    let early = Arc::new(AtomicU64::new(0));
    let lates = Arc::new(Mutex::new(Vec::<f64>::with_capacity(count)));
    let base = clock.now();

    let t0 = Instant::now();
    for i in 0..count {
        // Stagger across 5ms..25ms so L0 slots fire cleanly across multiple ticks.
        let dl = base + Duration::from_millis(5 + (i % 20) as u64);
        let f = Arc::clone(&fired);
        let e = Arc::clone(&early);
        let l = Arc::clone(&lates);
        let record_sample = (i & 7) == 0;
        let _ = clock.schedule(
            dl,
            Box::new(move || {
                let now = Instant::now();
                if now < dl {
                    e.fetch_add(1, Ordering::Relaxed);
                } else if record_sample {
                    let late_us = now.saturating_duration_since(dl).as_secs_f64() * 1_000_000.0;
                    l.lock().unwrap().push(late_us);
                }
                f.fetch_add(1, Ordering::Release);
            }),
        );
    }

    while fired.load(Ordering::Acquire) < count {
        thread::yield_now();
    }
    let elapsed = t0.elapsed().as_secs_f64();
    let mut samples = lates.lock().unwrap().clone();
    samples.sort_by(|a, b| a.total_cmp(b));
    let p50 = if samples.is_empty() {
        0.0
    } else {
        samples[samples.len() / 2]
    };
    let p99 = if samples.is_empty() {
        0.0
    } else {
        samples[((samples.len() as f64) * 0.99) as usize % samples.len()]
    };
    FireAccuracyReport {
        mops: count as f64 / elapsed / 1_000_000.0,
        early_fires: early.load(Ordering::Acquire),
        p50_late_us: p50,
        p99_late_us: p99,
    }
}

struct CandidateResult {
    name: &'static str,
    rpc_1t: f64,
    rpc_4t: f64,
    rpc_16t: f64,
    rpc_64t: f64,
    buried_16t: f64,
    buried_rss_delta_kib: usize,
    fire_mops: f64,
    early_fires: u64,
    p50_late_us: f64,
    p99_late_us: f64,
    geomean_mops: f64,
}

fn run_candidate<F>(
    name: &'static str,
    rounds: usize,
    scale: usize,
    make_clock: F,
) -> CandidateResult
where
    F: Fn(&tokio::runtime::Handle) -> (Arc<dyn Clock>, Box<dyn FnOnce()>),
{
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let mut r1 = Vec::with_capacity(rounds);
    let mut r4 = Vec::with_capacity(rounds);
    let mut r16 = Vec::with_capacity(rounds);
    let mut r64 = Vec::with_capacity(rounds);
    let mut rb = Vec::with_capacity(rounds);
    let mut rss_max = 0usize;

    let (clk, stop) = make_clock(rt.handle());
    // Warmup
    let _ = bench_rpc_99pct_cancel(&clk, 4, 4_000);

    for _ in 0..rounds {
        r1.push(bench_rpc_99pct_cancel(&clk, 1, 100_000 / scale));
        r4.push(bench_rpc_99pct_cancel(&clk, 4, 200_000 / scale));
        r16.push(bench_rpc_99pct_cancel(&clk, 16, 320_000 / scale));
        r64.push(bench_rpc_99pct_cancel(&clk, 64, 320_000 / scale));
        let (bm, rss_d) = bench_buried_backlog_16t(&clk, 512 / scale.max(1), 240_000 / scale);
        rb.push(bm);
        rss_max = rss_max.max(rss_d);
    }

    let fire = bench_fire_batch_and_accuracy(&clk, 10_000 / scale);
    stop();
    drop(rt);

    let rpc_1t = median(&mut r1);
    let rpc_4t = median(&mut r4);
    let rpc_16t = median(&mut r16);
    let rpc_64t = median(&mut r64);
    let buried_16t = median(&mut rb);
    let geomean_mops = geom_mean(&[rpc_1t, rpc_4t, rpc_16t, rpc_64t, buried_16t]);

    CandidateResult {
        name,
        rpc_1t,
        rpc_4t,
        rpc_16t,
        rpc_64t,
        buried_16t,
        buried_rss_delta_kib: rss_max,
        fire_mops: fire.mops,
        early_fires: fire.early_fires,
        p50_late_us: fire.p50_late_us,
        p99_late_us: fire.p99_late_us,
        geomean_mops,
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let quick = args.iter().any(|a| a == "--quick" || a == "--test");
    let record = args.iter().any(|a| a == "--record");

    let (rounds, scale) = if quick { (1, 10) } else { (5, 1) };

    println!(
        "=== RAF S35 High-Concurrency Clock 10% Tournament (rounds={rounds}, scale=1/{scale}) ==="
    );

    let tokio_res = run_candidate("TokioClock", rounds, scale, |h| {
        let c = TokioClock::start(h);
        let c_stop = Arc::clone(&c);
        let dyn_c: Arc<dyn Clock> = c;
        (dyn_c, Box::new(move || c_stop.stop()))
    });

    let wheel_res = run_candidate("ShardedWheelClock", rounds, scale, |h| {
        let c = ShardedWheelClock::start(h);
        let c_stop = Arc::clone(&c);
        let dyn_c: Arc<dyn Clock> = c;
        (dyn_c, Box::new(move || c_stop.stop()))
    });

    for res in [&tokio_res, &wheel_res] {
        println!(
            "\n[{}]\n  rpc_99pct_cancel_1t  = {:.3} Mops/s\n  rpc_99pct_cancel_4t  = {:.3} Mops/s\n  rpc_99pct_cancel_16t = {:.3} Mops/s\n  rpc_99pct_cancel_64t = {:.3} Mops/s\n  buried_backlog_16t   = {:.3} Mops/s (rss_delta={} KiB)\n  geomean_concurrent   = {:.3} Mops/s\n  fire_batch           = {:.3} Mops/s (early={}, p50={:.0} us, p99={:.0} us)",
            res.name,
            res.rpc_1t,
            res.rpc_4t,
            res.rpc_16t,
            res.rpc_64t,
            res.buried_16t,
            res.buried_rss_delta_kib,
            res.geomean_mops,
            res.fire_mops,
            res.early_fires,
            res.p50_late_us,
            res.p99_late_us,
        );
    }

    let pct_diff = (wheel_res.geomean_mops / tokio_res.geomean_mops - 1.0) * 100.0;
    let winner = if pct_diff >= 10.0 && wheel_res.early_fires == 0 {
        "ShardedWheelClock"
    } else {
        "TokioClock"
    };

    println!(
        "\n>>> VERDICT: ShardedWheelClock vs TokioClock geomean = {:+.2}% -> WINNER: {} <<<",
        pct_diff, winner
    );

    assert_eq!(wheel_res.early_fires, 0, "ShardedWheelClock fired early!");
    assert_eq!(tokio_res.early_fires, 0, "TokioClock fired early!");

    if record {
        let dir = Path::new("performance/s35_clock_results");
        fs::create_dir_all(dir).expect("create performance/s35_clock_results");

        let json = format!(
            concat!(
                "{{\n",
                "  \"tournament\": \"S35_clock_10pct\",\n",
                "  \"rounds\": {},\n",
                "  \"geomean_gain_pct\": {:.2},\n",
                "  \"winner\": \"{}\",\n",
                "  \"candidates\": {{\n",
                "    \"TokioClock\": {{\n",
                "      \"rpc_99pct_cancel_1t_mops\": {:.4},\n",
                "      \"rpc_99pct_cancel_4t_mops\": {:.4},\n",
                "      \"rpc_99pct_cancel_16t_mops\": {:.4},\n",
                "      \"rpc_99pct_cancel_64t_mops\": {:.4},\n",
                "      \"buried_backlog_16t_mops\": {:.4},\n",
                "      \"buried_rss_delta_kib\": {},\n",
                "      \"geomean_mops\": {:.4},\n",
                "      \"fire_batch_mops\": {:.4},\n",
                "      \"early_fires\": {},\n",
                "      \"fire_p50_late_us\": {:.1},\n",
                "      \"fire_p99_late_us\": {:.1}\n",
                "    }},\n",
                "    \"ShardedWheelClock\": {{\n",
                "      \"rpc_99pct_cancel_1t_mops\": {:.4},\n",
                "      \"rpc_99pct_cancel_4t_mops\": {:.4},\n",
                "      \"rpc_99pct_cancel_16t_mops\": {:.4},\n",
                "      \"rpc_99pct_cancel_64t_mops\": {:.4},\n",
                "      \"buried_backlog_16t_mops\": {:.4},\n",
                "      \"buried_rss_delta_kib\": {},\n",
                "      \"geomean_mops\": {:.4},\n",
                "      \"fire_batch_mops\": {:.4},\n",
                "      \"early_fires\": {},\n",
                "      \"fire_p50_late_us\": {:.1},\n",
                "      \"fire_p99_late_us\": {:.1}\n",
                "    }}\n",
                "  }}\n",
                "}}\n"
            ),
            rounds,
            pct_diff,
            winner,
            tokio_res.rpc_1t,
            tokio_res.rpc_4t,
            tokio_res.rpc_16t,
            tokio_res.rpc_64t,
            tokio_res.buried_16t,
            tokio_res.buried_rss_delta_kib,
            tokio_res.geomean_mops,
            tokio_res.fire_mops,
            tokio_res.early_fires,
            tokio_res.p50_late_us,
            tokio_res.p99_late_us,
            wheel_res.rpc_1t,
            wheel_res.rpc_4t,
            wheel_res.rpc_16t,
            wheel_res.rpc_64t,
            wheel_res.buried_16t,
            wheel_res.buried_rss_delta_kib,
            wheel_res.geomean_mops,
            wheel_res.fire_mops,
            wheel_res.early_fires,
            wheel_res.p50_late_us,
            wheel_res.p99_late_us,
        );
        fs::write(dir.join("clock_tournament_raw.json"), json)
            .expect("write clock_tournament_raw.json");

        let summary = format!(
            concat!(
                "# S35 High-Concurrency Clock 10% Tournament Summary\n\n",
                "- **Decision Rule**: `ShardedWheelClock` must beat `TokioClock` by `>= 10%` geometric-mean throughput with `0` early fires.\n",
                "- **Result**: `ShardedWheelClock` vs `TokioClock` geometric mean = **`{:+.2}%`** → **LOCKED WINNER: `{}`**\n\n",
                "| Scenario | TokioClock | ShardedWheelClock | Speedup |\n",
                "|---|---:|---:|---:|\n",
                "| `rpc_99pct_cancel_1t` (Mops/s) | {:.3} | {:.3} | {:.2}× |\n",
                "| `rpc_99pct_cancel_4t` (Mops/s) | {:.3} | {:.3} | {:.2}× |\n",
                "| `rpc_99pct_cancel_16t` (Mops/s) | {:.3} | {:.3} | {:.2}× |\n",
                "| `rpc_99pct_cancel_64t` (Mops/s) | {:.3} | {:.3} | {:.2}× |\n",
                "| `buried_backlog_16t` (Mops/s) | {:.3} | {:.3} | {:.2}× |\n",
                "| **Geometric Mean (Mops/s)** | **{:.3}** | **{:.3}** | **{:.2}×** |\n",
                "| `fire_batch` (Mops/s, early=0) | {:.3} (p50 {:.0} µs / p99 {:.0} µs) | {:.3} (p50 {:.0} µs / p99 {:.0} µs) | {:.2}× |\n",
                "| `buried_rss_delta` (KiB) | {} | {} | - |\n"
            ),
            pct_diff,
            winner,
            tokio_res.rpc_1t,
            wheel_res.rpc_1t,
            wheel_res.rpc_1t / tokio_res.rpc_1t.max(1e-9),
            tokio_res.rpc_4t,
            wheel_res.rpc_4t,
            wheel_res.rpc_4t / tokio_res.rpc_4t.max(1e-9),
            tokio_res.rpc_16t,
            wheel_res.rpc_16t,
            wheel_res.rpc_16t / tokio_res.rpc_16t.max(1e-9),
            tokio_res.rpc_64t,
            wheel_res.rpc_64t,
            wheel_res.rpc_64t / tokio_res.rpc_64t.max(1e-9),
            tokio_res.buried_16t,
            wheel_res.buried_16t,
            wheel_res.buried_16t / tokio_res.buried_16t.max(1e-9),
            tokio_res.geomean_mops,
            wheel_res.geomean_mops,
            wheel_res.geomean_mops / tokio_res.geomean_mops.max(1e-9),
            tokio_res.fire_mops,
            tokio_res.p50_late_us,
            tokio_res.p99_late_us,
            wheel_res.fire_mops,
            wheel_res.p50_late_us,
            wheel_res.p99_late_us,
            wheel_res.fire_mops / tokio_res.fire_mops.max(1e-9),
            tokio_res.buried_rss_delta_kib,
            wheel_res.buried_rss_delta_kib,
        );
        fs::write(dir.join("SUMMARY.md"), summary).expect("write SUMMARY.md");
        println!(
            "Recorded results to performance/s35_clock_results/{{clock_tournament_raw.json,SUMMARY.md}}"
        );
    }
}
