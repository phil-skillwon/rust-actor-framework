#!/usr/bin/env python3
"""RAF performance regression gate and baseline generator (SPEC §17.1).

Regression gates:
  - Throughput drop > 5.0%  -> FAIL (exit 1)
  - p99 latency rise > 10.0% -> FAIL (exit 1)
  - Peak RSS rise > 10.0%    -> REVIEW WARNING (exit 1 with --strict-rss)

Usage:
  # Generate/refresh performance/baseline.json from recorded bench JSONs:
  python3 scripts/check_perf_regression.py --generate performance/baseline.json

  # Compare measured JSON against performance/baseline.json:
  python3 scripts/check_perf_regression.py --baseline performance/baseline.json --current <file.json>

  # Run built-in self-test verifying regression detection:
  python3 scripts/check_perf_regression.py --self-test
"""

import argparse
import json
import os
import platform
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Tuple

THROUGHPUT_DROP_LIMIT_PCT = 5.0
P99_RISE_LIMIT_PCT = 10.0
RSS_RISE_LIMIT_PCT = 10.0


def load_json(path: Path) -> Dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def collect_metrics_from_results(perf_dir: Path) -> Dict[str, Any]:
    """Aggregates raw benchmark JSONs under performance/{b0,s27,s28}_results into baseline schema."""
    metrics: Dict[str, Dict[str, float]] = {}

    b0_path = perf_dir / "b0_results" / "b0_tournament_raw.json"
    if b0_path.exists():
        b0 = load_json(b0_path)
        for entry in b0.get("results", []):
            cand = entry.get("candidate")
            if cand in ("concurrent_queue", "bounded_mpmc_ring", "sharded_mpsc"):
                scen = entry["scenario"]
                prefix = "b0_mailbox" if cand == "concurrent_queue" else f"b0_{cand}"
                metrics[f"{prefix}.{scen}"] = {
                    "throughput_ops_s": round(float(entry["median_mops"]) * 1_000_000.0, 2),
                }
                if "cons_p99_ns" in entry and entry["cons_p99_ns"]:
                    metrics[f"{prefix}.{scen}"]["p99_ns"] = float(entry["cons_p99_ns"])

    s27_hd = perf_dir / "s27_results" / "handler_dispatch_raw.json"
    if s27_hd.exists():
        hd = load_json(s27_hd)
        for entry in hd.get("results", []):
            scen = entry["scenario"]
            if "raf_production_mops" in entry:
                metrics[f"handler_dispatch.allsync_{scen}"] = {
                    "throughput_ops_s": round(float(entry["raf_production_mops"]) * 1_000_000.0, 2),
                }
            if "raf_mixed_sync_mops" in entry:
                metrics[f"handler_dispatch.mixed_sync_{scen}"] = {
                    "throughput_ops_s": round(float(entry["raf_mixed_sync_mops"]) * 1_000_000.0, 2),
                }

    s27_mid = perf_dir / "s27_results" / "message_id_tournament_raw.json"
    if s27_mid.exists():
        mid = load_json(s27_mid)
        for entry in mid.get("results", []):
            if entry.get("candidate") == "A_slot_gen_64":
                scen = entry["scenario"]
                metrics[f"message_id_slot_gen64.{scen}"] = {
                    "throughput_ops_s": round(float(entry["median_mops"]) * 1_000_000.0, 2),
                }

    s27_local = perf_dir / "s27_results" / "local_messaging_raw.json"
    if s27_local.exists():
        loc = load_json(s27_local)
        if "tell_1v1_pingpong" in loc:
            tpp = loc["tell_1v1_pingpong"]
            metrics["local.tell_1v1_pingpong"] = {
                "throughput_ops_s": round(float(tpp["throughput_mmsg_s"]) * 1_000_000.0, 2),
                "p50_ns": float(tpp["p50_ns"]),
                "p95_ns": float(tpp["p95_ns"]),
                "p99_ns": float(tpp["p99_ns"]),
            }
        ask = loc["actor_to_actor_ask"]
        metrics["local.actor_to_actor_ask"] = {
            "throughput_ops_s": round(float(ask["throughput_mops"]) * 1_000_000.0, 2),
            "p50_ns": float(ask["p50_ns"]),
            "p95_ns": float(ask["p95_ns"]),
            "p99_ns": float(ask["p99_ns"]),
        }
        metrics["local.unicast_4p1c_normal"] = {
            "throughput_ops_s": round(float(loc["unicast_4p1c_normal_mops"]) * 1_000_000.0, 2),
        }
        if "unicast_4p1c_bounded_ring_mops" in loc:
            metrics["local.unicast_4p1c_bounded_ring"] = {
                "throughput_ops_s": round(float(loc["unicast_4p1c_bounded_ring_mops"]) * 1_000_000.0, 2),
            }
        if "unicast_4p1c_sharded_mops" in loc:
            metrics["local.unicast_4p1c_sharded"] = {
                "throughput_ops_s": round(float(loc["unicast_4p1c_sharded_mops"]) * 1_000_000.0, 2),
            }
        if "unicast_16p1c_bounded_ring_mops" in loc:
            metrics["local.unicast_16p1c_bounded_ring"] = {
                "throughput_ops_s": round(float(loc["unicast_16p1c_bounded_ring_mops"]) * 1_000_000.0, 2),
            }
        if "unicast_16p1c_sharded_mops" in loc:
            metrics["local.unicast_16p1c_sharded"] = {
                "throughput_ops_s": round(float(loc["unicast_16p1c_sharded_mops"]) * 1_000_000.0, 2),
            }
        metrics["local.unicast_4p1c_mixed_high"] = {
            "throughput_ops_s": round(float(loc["unicast_4p1c_mixed_10pct_high_mops"]) * 1_000_000.0, 2),
        }
        if "actor_fairness_8x" in loc:
            fair = loc["actor_fairness_8x"]
            metrics["local.actor_fairness_8x"] = {
                "throughput_ops_s": round(float(fair["throughput_mmsg_s"]) * 1_000_000.0, 2),
                "min_max_ratio": float(fair["min_max_ratio"]),
            }
        metrics["local.fanout_shared_1kib_n8"] = {
            "throughput_ops_s": round(float(loc["fanout_1kib_n8"]["shared_mops"]) * 1_000_000.0, 2),
        }
        metrics["local.fanout_shared_1kib_n64"] = {
            "throughput_ops_s": round(float(loc["fanout_1kib_n64"]["shared_mops"]) * 1_000_000.0, 2),
        }
        metrics["local.actor_spawn_stop"] = {
            "throughput_ops_s": round(float(loc["actor_spawn_stop"]["actors_per_sec"]), 2),
        }
        if "registry_lifecycle_rss" in loc:
            reg = loc["registry_lifecycle_rss"]
            metrics["local.registry_lifecycle_rss"] = {
                "throughput_ops_s": round(float(reg["actors_per_sec"]), 2),
                "peak_rss_kib": float(reg["rss_after_kib"]),
            }

    s27_clock = perf_dir / "s27_results" / "clock_benchmark_raw.json"
    if s27_clock.exists():
        clk = load_json(s27_clock)
        for key_name, metric_prefix in (
            ("raf_tokio_clock", "clock.raf_tokio_clock"),
            ("sharded_wheel_clock", "clock.sharded_wheel_clock"),
            ("raf_sharded_wheel", "clock.sharded_wheel_clock"),
        ):
            sc1 = clk.get("schedule_cancel_1t_kops", {})
            if key_name in sc1:
                metrics[f"{metric_prefix}_schedule_cancel_1t"] = {
                    "throughput_ops_s": round(float(sc1[key_name]) * 1_000.0, 2),
                }
            sc4 = clk.get("schedule_cancel_4t_kops", {})
            if key_name in sc4:
                metrics[f"{metric_prefix}_schedule_cancel_4t"] = {
                    "throughput_ops_s": round(float(sc4[key_name]) * 1_000.0, 2),
                }
            buried = clk.get("buried_backlog_churn", {})
            if f"{key_name}_kops" in buried:
                metrics[f"{metric_prefix}_buried_churn"] = {
                    "throughput_ops_s": round(float(buried[f"{key_name}_kops"]) * 1_000.0, 2),
                }
            fire = clk.get("fire_due_kops", {})
            if key_name in fire:
                metrics[f"{metric_prefix}_fire_due"] = {
                    "throughput_ops_s": round(float(fire[key_name]) * 1_000.0, 2),
                }

    s35_clock = perf_dir / "s35_clock_results" / "clock_tournament_raw.json"
    if s35_clock.exists():
        s35 = load_json(s35_clock)
        sw = s35.get("candidates", {}).get("ShardedWheelClock", {})
        for raw_key, metric_name in (
            ("rpc_99pct_cancel_1t_mops", "clock.sharded_wheel_rpc_99pct_cancel_1t"),
            ("rpc_99pct_cancel_4t_mops", "clock.sharded_wheel_rpc_99pct_cancel_4t"),
            ("rpc_99pct_cancel_16t_mops", "clock.sharded_wheel_rpc_99pct_cancel_16t"),
            ("rpc_99pct_cancel_64t_mops", "clock.sharded_wheel_rpc_99pct_cancel_64t"),
            ("buried_backlog_16t_mops", "clock.sharded_wheel_buried_backlog_16t"),
        ):
            if raw_key in sw:
                metrics[metric_name] = {
                    "throughput_ops_s": round(float(sw[raw_key]) * 1_000_000.0, 2),
                }
        if "fire_batch_mops" in sw:
            fire_entry: Dict[str, float] = {
                "throughput_ops_s": round(float(sw["fire_batch_mops"]) * 1_000_000.0, 2),
            }
            if "fire_p50_late_us" in sw:
                fire_entry["p50_ns"] = round(float(sw["fire_p50_late_us"]) * 1_000.0, 2)
            if "fire_p99_late_us" in sw:
                fire_entry["p99_ns"] = round(float(sw["fire_p99_late_us"]) * 1_000.0, 2)
            metrics["clock.sharded_wheel_fire_batch"] = fire_entry

    s28_codec = perf_dir / "s28_results" / "codec_tournament_raw.json"
    if s28_codec.exists():
        c = load_json(s28_codec)
        for entry in c.get("micro", []):
            p = entry["payload"]
            metrics[f"codec_raf_binary.micro_{p}"] = {
                "throughput_ops_s": round(1_000_000_000.0 / float(entry["raf_binary_ns"]), 2),
            }
        for entry in c.get("e2e_tcp", []):
            p = entry["payload"]
            m: Dict[str, float] = {
                "throughput_ops_s": round(float(entry["raf_binary_ops"]), 2),
                "p50_ns": round(float(entry["raf_binary_p50_us"]) * 1_000.0, 2),
                "p99_ns": round(float(entry["raf_binary_p99_us"]) * 1_000.0, 2),
            }
            if "raf_binary_allocs" in entry:
                m["allocs_per_op"] = round(float(entry["raf_binary_allocs"]), 2)
            metrics[f"remote_tcp.raf_binary_{p}"] = m
        for entry in c.get("e2e_tls", []):
            p = entry["payload"]
            m = {
                "throughput_ops_s": round(float(entry["raf_binary_ops"]), 2),
                "p50_ns": round(float(entry["raf_binary_p50_us"]) * 1_000.0, 2),
                "p99_ns": round(float(entry["raf_binary_p99_us"]) * 1_000.0, 2),
            }
            if "raf_binary_allocs" in entry:
                m["allocs_per_op"] = round(float(entry["raf_binary_allocs"]), 2)
            metrics[f"remote_mtls.raf_binary_{p}"] = m

    rustc_ver = "unknown"
    try:
        rustc_ver = subprocess.check_output(["rustc", "--version"], text=True).strip()
    except Exception:
        pass

    return {
        "schema_version": 1,
        "thresholds": {
            "throughput_drop_fail_pct": THROUGHPUT_DROP_LIMIT_PCT,
            "p99_rise_fail_pct": P99_RISE_LIMIT_PCT,
            "rss_rise_review_pct": RSS_RISE_LIMIT_PCT,
        },
        "environment": {
            "os": platform.system(),
            "arch": platform.machine(),
            "logical_cpus": os.cpu_count(),
            "rustc": rustc_ver,
        },
        "metrics": metrics,
    }


def compare_baselines(
    baseline: Dict[str, Any],
    current: Dict[str, Any],
    strict_rss: bool = False,
    allow_partial: bool = False,
) -> Tuple[List[str], List[str], int]:
    failures: List[str] = []
    warnings: List[str] = []

    if not isinstance(baseline.get("metrics"), dict) or not baseline["metrics"]:
        failures.append("SCHEMA ERROR: baseline JSON is missing a non-empty 'metrics' object")
        return failures, warnings, 0
    if not isinstance(current.get("metrics"), dict) or not current["metrics"]:
        failures.append("SCHEMA ERROR: current JSON is missing a non-empty 'metrics' object")
        return failures, warnings, 0

    base_metrics = baseline["metrics"]
    curr_metrics = current["metrics"]
    checked = 0

    for name, bvals in base_metrics.items():
        if name not in curr_metrics:
            if allow_partial:
                warnings.append(f"MISSING METRIC [{name}] skipped (--allow-partial)")
            else:
                failures.append(f"MISSING METRIC [{name}] present in baseline but absent in current")
            continue
        cvals = curr_metrics[name]
        if not isinstance(cvals, dict):
            failures.append(f"SCHEMA ERROR [{name}] current entry must be a JSON object")
            continue
        checked += 1

        if "throughput_ops_s" in bvals:
            if "throughput_ops_s" not in cvals or cvals["throughput_ops_s"] is None:
                failures.append(
                    f"SCHEMA ERROR [{name}] missing required sub-metric 'throughput_ops_s'"
                )
            else:
                b_tp = float(bvals["throughput_ops_s"])
                c_tp = float(cvals["throughput_ops_s"])
                if b_tp > 0:
                    drop_pct = (b_tp - c_tp) / b_tp * 100.0
                    if drop_pct > THROUGHPUT_DROP_LIMIT_PCT:
                        failures.append(
                            f"REGRESSION [{name}] throughput dropped {drop_pct:.2f}% "
                            f"(baseline={b_tp:.1f}, current={c_tp:.1f}, limit=-{THROUGHPUT_DROP_LIMIT_PCT}%)"
                        )

        if "p99_ns" in bvals:
            if "p99_ns" not in cvals or cvals["p99_ns"] is None:
                failures.append(
                    f"SCHEMA ERROR [{name}] missing required sub-metric 'p99_ns'"
                )
            else:
                b_p99 = float(bvals["p99_ns"])
                c_p99 = float(cvals["p99_ns"])
                if b_p99 > 0:
                    rise_pct = (c_p99 - b_p99) / b_p99 * 100.0
                    if rise_pct > P99_RISE_LIMIT_PCT:
                        failures.append(
                            f"REGRESSION [{name}] p99 latency rose +{rise_pct:.2f}% "
                            f"(baseline={b_p99:.1f}ns, current={c_p99:.1f}ns, limit=+{P99_RISE_LIMIT_PCT}%)"
                        )

        if "peak_rss_kib" in bvals:
            if "peak_rss_kib" not in cvals or cvals["peak_rss_kib"] is None:
                failures.append(
                    f"SCHEMA ERROR [{name}] missing required sub-metric 'peak_rss_kib'"
                )
            else:
                b_rss = float(bvals["peak_rss_kib"])
                c_rss = float(cvals["peak_rss_kib"])
                if b_rss > 0:
                    rise_pct = (c_rss - b_rss) / b_rss * 100.0
                    if rise_pct > RSS_RISE_LIMIT_PCT:
                        msg = (
                            f"RSS REVIEW [{name}] peak RSS rose +{rise_pct:.2f}% "
                            f"(baseline={b_rss:.0f}KiB, current={c_rss:.0f}KiB, limit=+{RSS_RISE_LIMIT_PCT}%)"
                        )
                        if strict_rss:
                            failures.append(msg)
                        else:
                            warnings.append(msg)

    if checked == 0:
        failures.append("SCHEMA ERROR: zero baseline metrics were matched and checked")

    return failures, warnings, checked


def run_self_test() -> None:
    base = {
        "metrics": {
            "local.ask": {"throughput_ops_s": 100_000.0, "p99_ns": 10_000.0, "peak_rss_kib": 20_000.0}
        }
    }
    # 1. Within thresholds (-3% throughput, +5% p99, +5% RSS) -> pass
    ok_curr = {
        "metrics": {
            "local.ask": {"throughput_ops_s": 97_000.0, "p99_ns": 10_500.0, "peak_rss_kib": 21_000.0}
        }
    }
    f, w, n = compare_baselines(base, ok_curr)
    assert not f and not w and n == 1, f"expected clean pass, got {f}, {w}, {n}"

    # 2. Throughput drop -8% & p99 +15% & RSS +12% -> 2 hard failures + 1 RSS warning
    bad_curr = {
        "metrics": {
            "local.ask": {"throughput_ops_s": 92_000.0, "p99_ns": 11_500.0, "peak_rss_kib": 22_400.0}
        }
    }
    f, w, n = compare_baselines(base, bad_curr)
    assert len(f) == 2 and len(w) == 1 and n == 1, f"expected 2 fails + 1 warn, got {f}, {w}, {n}"

    # 3. Missing metrics or raw schema without "metrics" MUST fail (V02-M20)!
    f_raw, _, n_raw = compare_baselines(base, {"raw_only": 123})
    assert f_raw and n_raw == 0, f"raw JSON without metrics must fail, got {f_raw}"
    f_miss, _, n_miss = compare_baselines(base, {"metrics": {"other": {"throughput_ops_s": 1.0}}})
    assert f_miss and n_miss == 0, f"missing baseline metric must fail, got {f_miss}"

    # 4. Empty metric object or omitted required sub-metrics MUST fail (`R4-BUG-12`)!
    f_empty_sub, _, _ = compare_baselines(base, {"metrics": {"local.ask": {}}})
    assert len(f_empty_sub) == 3, f"omitted sub-metrics must fail all 3 sub-keys, got {f_empty_sub}"
    print("PASS: check_perf_regression.py self-test verified all gates (-5% throughput, +10% p99, +10% RSS, schema & sub-key completeness).")


def main() -> int:
    parser = argparse.ArgumentParser(description="RAF performance regression gate")
    parser.add_argument("--generate", type=Path, help="Generate baseline.json from performance/*_results")
    parser.add_argument("--baseline", type=Path, help="Path to baseline.json")
    parser.add_argument("--current", type=Path, help="Path to current measured JSON")
    parser.add_argument("--perf-dir", type=Path, default=Path("performance"))
    parser.add_argument("--strict-rss", action="store_true")
    parser.add_argument("--allow-partial", action="store_true", help="Allow current JSON to omit some baseline metrics")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return 0

    if args.generate:
        data = collect_metrics_from_results(args.perf_dir)
        args.generate.parent.mkdir(parents=True, exist_ok=True)
        with args.generate.open("w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2, sort_keys=True)
            fh.write("\n")
        print(f"Generated {args.generate} with {len(data['metrics'])} metrics.")
        return 0

    if not args.baseline or not args.current:
        parser.error("provide either --self-test, --generate <out>, or --baseline <file> --current <file>")

    baseline = load_json(args.baseline)
    current = load_json(args.current)
    failures, warnings, checked = compare_baselines(
        baseline,
        current,
        strict_rss=args.strict_rss,
        allow_partial=args.allow_partial,
    )

    for w in warnings:
        print(f"WARNING: {w}")
    if failures:
        for f in failures:
            print(f"ERROR: {f}", file=sys.stderr)
        return 1

    print(f"PASS: all {checked} checked baseline performance metrics within regression gates.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
