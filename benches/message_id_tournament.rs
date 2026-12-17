//! S27 `MessageId` Representation & PendingTable 10% Performance Tournament (SPEC §5.2).
//!
//! Compares the 3 candidate `MessageId` + `PendingTable` architectures under
//! identical pending-request workloads (1 / 8 / 256 / 1,024 in-flight, burst
//! churn, out-of-order completion, stale-response rejection, and remote peer
//! verification):
//! - **Candidate A (`slot_gen_64`)**: 64-bit `(gen: u32 << 32) | slot: u32` Slab.
//! - **Candidate D (`adaptive_monotonic_64`)**: 64-bit CAF-style monotonic counter
//!   + adaptive inline array (`<= 16`) promoting to `HashMap` (`> 16`, demoting `<= 8`).
//! - **Candidate E (`composite_128`)**: 128-bit `(seq: u64, gen: u32, slot: u32)`
//!   preserving monotonic ordering AND O(1) Slab indexing (+8 B per Envelope/frame).
//!
//! Decision rule (SPEC §5.2):
//! - If performance is within 10%, keep CAF-style monotonic semantics (D).
//! - If a candidate is stably > 10% faster, adopt the faster candidate.
//!
//! Run full tournament & archive JSON:
//!   cargo bench --bench message_id_tournament -- --record
//!
//! Fast smoke / CI test mode:
//!   cargo bench --bench message_id_tournament -- --test

use std::collections::HashMap;
use std::env;
use std::fs;
use std::hint::black_box;
use std::mem::size_of;
use std::path::Path;
use std::task::Waker;
use std::time::Instant;

use raf::{NodeId, RequestError};

// ── Shared Realistic Pending Slot Payload ────────────────────────────────────

struct SlotState {
    expected_peer: Option<NodeId>,
    result: Option<Result<u64, RequestError>>,
    waker: Option<Waker>,
}

impl SlotState {
    #[inline]
    fn new(expected_peer: Option<NodeId>) -> Self {
        Self {
            expected_peer,
            result: None,
            waker: None,
        }
    }
}

// ── Common Candidate Interface ───────────────────────────────────────────────

trait PendingCandidate: Default {
    type Id: Copy + Eq + std::fmt::Debug;

    fn name() -> &'static str;
    fn id_bytes() -> usize {
        size_of::<Self::Id>()
    }
    fn wire_overhead_bytes() -> usize {
        size_of::<Self::Id>()
    }

    fn insert(&mut self, expected_peer: Option<NodeId>) -> Self::Id;
    fn complete(&mut self, id: Self::Id, peer: Option<NodeId>, val: u64) -> bool;
    fn take(&mut self, id: Self::Id) -> Option<Result<u64, RequestError>>;
    fn cancel(&mut self, id: Self::Id) -> bool;
    fn len(&self) -> usize;
}

// ── Candidate A: 64-bit (gen: u32, slot: u32) Slab ───────────────────────────

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct SlotGen64(u64);

impl SlotGen64 {
    #[inline]
    const fn pack(slot: u32, generation: u32) -> Self {
        Self(((generation as u64) << 32) | (slot as u64))
    }

    #[inline]
    const fn slot(self) -> usize {
        (self.0 & 0xFFFF_FFFF) as usize
    }

    #[inline]
    const fn generation(self) -> u32 {
        (self.0 >> 32) as u32
    }
}

struct SlabCellA {
    generation: u32,
    next_free: u32,
    occupied: Option<SlotState>,
}

#[derive(Default)]
struct CandidateA {
    slots: Vec<SlabCellA>,
    free_head: u32,
    active: usize,
}

const FREE_SENTINEL: u32 = u32::MAX;

impl CandidateA {
    fn new_empty() -> Self {
        Self {
            slots: Vec::with_capacity(32),
            free_head: FREE_SENTINEL,
            active: 0,
        }
    }
}

impl PendingCandidate for CandidateA {
    type Id = SlotGen64;

    fn name() -> &'static str {
        "A_slot_gen_64"
    }

    #[inline]
    fn insert(&mut self, expected_peer: Option<NodeId>) -> Self::Id {
        if self.free_head != FREE_SENTINEL {
            let idx = self.free_head as usize;
            let cell = &mut self.slots[idx];
            self.free_head = cell.next_free;
            cell.occupied = Some(SlotState::new(expected_peer));
            self.active += 1;
            SlotGen64::pack(idx as u32, cell.generation)
        } else {
            let idx = self.slots.len() as u32;
            self.slots.push(SlabCellA {
                generation: 1,
                next_free: FREE_SENTINEL,
                occupied: Some(SlotState::new(expected_peer)),
            });
            self.active += 1;
            SlotGen64::pack(idx, 1)
        }
    }

    #[inline]
    fn complete(&mut self, id: Self::Id, peer: Option<NodeId>, val: u64) -> bool {
        let Some(cell) = self.slots.get_mut(id.slot()) else {
            return false;
        };
        if cell.generation != id.generation() {
            return false;
        }
        let Some(slot) = cell.occupied.as_mut() else {
            return false;
        };
        if slot.expected_peer.is_some() && slot.expected_peer != peer {
            return false;
        }
        if slot.result.is_some() {
            return false;
        }
        slot.result = Some(Ok(val));
        let _ = slot.waker.take();
        true
    }

    #[inline]
    fn take(&mut self, id: Self::Id) -> Option<Result<u64, RequestError>> {
        let cell = self.slots.get_mut(id.slot())?;
        if cell.generation != id.generation() {
            return None;
        }
        let slot = cell.occupied.take()?;
        cell.generation = cell.generation.wrapping_add(1).max(1);
        cell.next_free = self.free_head;
        self.free_head = id.slot() as u32;
        self.active -= 1;
        slot.result
    }

    #[inline]
    fn cancel(&mut self, id: Self::Id) -> bool {
        let Some(cell) = self.slots.get_mut(id.slot()) else {
            return false;
        };
        if cell.generation != id.generation() || cell.occupied.is_none() {
            return false;
        }
        cell.occupied = None;
        cell.generation = cell.generation.wrapping_add(1).max(1);
        cell.next_free = self.free_head;
        self.free_head = id.slot() as u32;
        self.active -= 1;
        true
    }

    #[inline]
    fn len(&self) -> usize {
        self.active
    }
}

// ── Candidate D: CAF-Style Monotonic u64 + Adaptive Inline/HashMap Table ─────

const INLINE_PROMOTE: usize = 16;
const HASH_DEMOTE: usize = 8;

enum AdaptiveStorage {
    Inline(Vec<(u64, SlotState)>),
    Hashed(HashMap<u64, SlotState>),
}

impl Default for AdaptiveStorage {
    fn default() -> Self {
        Self::Inline(Vec::with_capacity(INLINE_PROMOTE))
    }
}

#[derive(Default)]
struct CandidateD {
    next_id: u64,
    storage: AdaptiveStorage,
}

impl PendingCandidate for CandidateD {
    type Id = u64;

    fn name() -> &'static str {
        "D_adaptive_monotonic_64"
    }

    #[inline]
    fn insert(&mut self, expected_peer: Option<NodeId>) -> Self::Id {
        self.next_id = self.next_id.wrapping_add(1).max(1);
        let id = self.next_id;
        let slot = SlotState::new(expected_peer);
        match &mut self.storage {
            AdaptiveStorage::Inline(vec) => {
                if vec.len() < INLINE_PROMOTE {
                    vec.push((id, slot));
                } else {
                    let mut map = HashMap::with_capacity(INLINE_PROMOTE * 2);
                    for (k, v) in vec.drain(..) {
                        map.insert(k, v);
                    }
                    map.insert(id, slot);
                    self.storage = AdaptiveStorage::Hashed(map);
                }
            }
            AdaptiveStorage::Hashed(map) => {
                map.insert(id, slot);
            }
        }
        id
    }

    #[inline]
    fn complete(&mut self, id: Self::Id, peer: Option<NodeId>, val: u64) -> bool {
        let slot = match &mut self.storage {
            AdaptiveStorage::Inline(vec) => vec
                .iter_mut()
                .find_map(|(k, v)| if *k == id { Some(v) } else { None }),
            AdaptiveStorage::Hashed(map) => map.get_mut(&id),
        };
        let Some(slot) = slot else {
            return false;
        };
        if slot.expected_peer.is_some() && slot.expected_peer != peer {
            return false;
        }
        if slot.result.is_some() {
            return false;
        }
        slot.result = Some(Ok(val));
        let _ = slot.waker.take();
        true
    }

    #[inline]
    fn take(&mut self, id: Self::Id) -> Option<Result<u64, RequestError>> {
        match &mut self.storage {
            AdaptiveStorage::Inline(vec) => {
                let pos = vec.iter().position(|(k, _)| *k == id)?;
                vec.swap_remove(pos).1.result
            }
            AdaptiveStorage::Hashed(map) => {
                let slot = map.remove(&id)?;
                if map.len() <= HASH_DEMOTE {
                    let mut vec = Vec::with_capacity(INLINE_PROMOTE);
                    for entry in map.drain() {
                        vec.push(entry);
                    }
                    self.storage = AdaptiveStorage::Inline(vec);
                }
                slot.result
            }
        }
    }

    #[inline]
    fn cancel(&mut self, id: Self::Id) -> bool {
        match &mut self.storage {
            AdaptiveStorage::Inline(vec) => {
                if let Some(pos) = vec.iter().position(|(k, _)| *k == id) {
                    vec.swap_remove(pos);
                    true
                } else {
                    false
                }
            }
            AdaptiveStorage::Hashed(map) => {
                let removed = map.remove(&id).is_some();
                if removed && map.len() <= HASH_DEMOTE {
                    let mut vec = Vec::with_capacity(INLINE_PROMOTE);
                    for entry in map.drain() {
                        vec.push(entry);
                    }
                    self.storage = AdaptiveStorage::Inline(vec);
                }
                removed
            }
        }
    }

    #[inline]
    fn len(&self) -> usize {
        match &self.storage {
            AdaptiveStorage::Inline(v) => v.len(),
            AdaptiveStorage::Hashed(m) => m.len(),
        }
    }
}

// ── Candidate E: 128-bit Composite (seq: u64, gen: u32, slot: u32) ───────────

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(C)]
struct Composite128 {
    seq: u64,
    generation: u32,
    slot: u32,
}

struct SlabCellE {
    seq: u64,
    generation: u32,
    next_free: u32,
    occupied: Option<SlotState>,
}

#[derive(Default)]
struct CandidateE {
    next_seq: u64,
    slots: Vec<SlabCellE>,
    free_head: u32,
    active: usize,
}

impl CandidateE {
    fn new_empty() -> Self {
        Self {
            next_seq: 0,
            slots: Vec::with_capacity(32),
            free_head: FREE_SENTINEL,
            active: 0,
        }
    }
}

impl PendingCandidate for CandidateE {
    type Id = Composite128;

    fn name() -> &'static str {
        "E_composite_128"
    }

    #[inline]
    fn insert(&mut self, expected_peer: Option<NodeId>) -> Self::Id {
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        let seq = self.next_seq;
        if self.free_head != FREE_SENTINEL {
            let idx = self.free_head as usize;
            let cell = &mut self.slots[idx];
            self.free_head = cell.next_free;
            cell.seq = seq;
            cell.occupied = Some(SlotState::new(expected_peer));
            self.active += 1;
            Composite128 {
                seq,
                generation: cell.generation,
                slot: idx as u32,
            }
        } else {
            let idx = self.slots.len() as u32;
            self.slots.push(SlabCellE {
                seq,
                generation: 1,
                next_free: FREE_SENTINEL,
                occupied: Some(SlotState::new(expected_peer)),
            });
            self.active += 1;
            Composite128 {
                seq,
                generation: 1,
                slot: idx,
            }
        }
    }

    #[inline]
    fn complete(&mut self, id: Self::Id, peer: Option<NodeId>, val: u64) -> bool {
        let Some(cell) = self.slots.get_mut(id.slot as usize) else {
            return false;
        };
        if cell.generation != id.generation || cell.seq != id.seq {
            return false;
        }
        let Some(slot) = cell.occupied.as_mut() else {
            return false;
        };
        if slot.expected_peer.is_some() && slot.expected_peer != peer {
            return false;
        }
        if slot.result.is_some() {
            return false;
        }
        slot.result = Some(Ok(val));
        let _ = slot.waker.take();
        true
    }

    #[inline]
    fn take(&mut self, id: Self::Id) -> Option<Result<u64, RequestError>> {
        let cell = self.slots.get_mut(id.slot as usize)?;
        if cell.generation != id.generation || cell.seq != id.seq {
            return None;
        }
        let slot = cell.occupied.take()?;
        cell.generation = cell.generation.wrapping_add(1).max(1);
        cell.next_free = self.free_head;
        self.free_head = id.slot;
        self.active -= 1;
        slot.result
    }

    #[inline]
    fn cancel(&mut self, id: Self::Id) -> bool {
        let Some(cell) = self.slots.get_mut(id.slot as usize) else {
            return false;
        };
        if cell.generation != id.generation || cell.seq != id.seq || cell.occupied.is_none() {
            return false;
        }
        cell.occupied = None;
        cell.generation = cell.generation.wrapping_add(1).max(1);
        cell.next_free = self.free_head;
        self.free_head = id.slot;
        self.active -= 1;
        true
    }

    #[inline]
    fn len(&self) -> usize {
        self.active
    }
}

// ── Phase 1: Correctness Gate ────────────────────────────────────────────────

fn verify_correctness<C: PendingCandidate>(mut table: C) {
    let peer_a = Some(NodeId::new(100));
    let peer_b = Some(NodeId::new(200));

    // 1. Basic insert -> spoofed peer reject -> valid peer complete -> take
    let id1 = table.insert(peer_a);
    assert!(!table.complete(id1, peer_b, 999), "spoofed peer rejected");
    assert!(table.complete(id1, peer_a, 42));
    assert!(!table.complete(id1, peer_a, 43), "duplicate reply rejected");
    assert_eq!(table.take(id1), Some(Ok(42)));
    assert_eq!(table.len(), 0);

    // 2. Stale response after slot reuse MUST be rejected
    let id2 = table.insert(peer_a);
    assert!(!table.complete(id1, peer_a, 777), "stale id1 rejected");
    assert!(table.cancel(id2));
    assert_eq!(table.len(), 0);

    // 3. 1,024 in-flight out-of-order completion + demotion
    let mut ids = Vec::with_capacity(1024);
    for _ in 0..1024 {
        ids.push(table.insert(peer_a));
    }
    assert_eq!(table.len(), 1024);
    for (i, &id) in ids.iter().rev().enumerate() {
        assert!(table.complete(id, peer_a, i as u64));
    }
    for (i, &id) in ids.iter().rev().enumerate() {
        assert_eq!(table.take(id), Some(Ok(i as u64)));
    }
    assert_eq!(table.len(), 0);
}

// ── Phase 2: Benchmark Scenarios ─────────────────────────────────────────────

#[derive(Clone, Debug)]
struct ScenarioResult {
    scenario: &'static str,
    candidate: &'static str,
    median_mops: f64,
    ns_per_op: f64,
}

fn bench_window<C: PendingCandidate>(
    make_table: fn() -> C,
    window: usize,
    total_ops: usize,
    remote_peer: Option<NodeId>,
    include_stale_probe: bool,
) -> (f64, f64) {
    let mut table = make_table();
    let mut ring: Vec<C::Id> = Vec::with_capacity(window);
    let mut stale_id = table.insert(remote_peer);
    let _ = table.cancel(stale_id);

    let start = Instant::now();
    let rounds = total_ops / window.max(1);
    let mut sum = 0u64;

    for r in 0..rounds {
        ring.clear();
        for _ in 0..window {
            ring.push(table.insert(remote_peer));
        }
        // Complete out-of-order (stride by odd coprime or reverse)
        for i in (0..window).rev() {
            let id = ring[i];
            if include_stale_probe && (i & 7) == 0 {
                let _ = black_box(table.complete(stale_id, remote_peer, 0));
            }
            let ok = table.complete(id, remote_peer, (r + i) as u64);
            debug_assert!(ok);
        }
        for (i, &id) in ring.iter().enumerate() {
            if let Some(Ok(v)) = table.take(id) {
                sum = sum.wrapping_add(v);
            }
            if i == 0 {
                stale_id = id;
            }
        }
    }
    black_box(sum);
    let elapsed = start.elapsed();
    let actual_ops = (rounds * window) as f64;
    let mops = actual_ops / elapsed.as_secs_f64() / 1_000_000.0;
    let ns_op = elapsed.as_nanos() as f64 / actual_ops;
    (mops, ns_op)
}

fn bench_burst_churn<C: PendingCandidate>(make_table: fn() -> C, total_ops: usize) -> (f64, f64) {
    let mut table = make_table();
    let mut ids: Vec<C::Id> = Vec::with_capacity(64);
    let start = Instant::now();
    let mut done = 0usize;
    let mut sum = 0u64;
    let mut phase = 0usize;
    while done < total_ops {
        let burst = if (phase & 1) == 0 { 4 } else { 48 };
        ids.clear();
        for _ in 0..burst {
            ids.push(table.insert(None));
        }
        for (i, &id) in ids.iter().rev().enumerate() {
            let _ = table.complete(id, None, i as u64);
        }
        for &id in &ids {
            if let Some(Ok(v)) = table.take(id) {
                sum = sum.wrapping_add(v);
            }
        }
        done += burst;
        phase += 1;
    }
    black_box(sum);
    let elapsed = start.elapsed();
    let mops = done as f64 / elapsed.as_secs_f64() / 1_000_000.0;
    let ns_op = elapsed.as_nanos() as f64 / done as f64;
    (mops, ns_op)
}

fn median(mut vals: Vec<f64>) -> f64 {
    vals.sort_by(|a, b| a.total_cmp(b));
    vals[vals.len() / 2]
}

fn run_trials<F: Fn() -> (f64, f64)>(trials: usize, f: F) -> (f64, f64) {
    // 1 warmup
    let _ = f();
    let mut mops_list = Vec::with_capacity(trials);
    let mut ns_list = Vec::with_capacity(trials);
    for _ in 0..trials {
        let (m, n) = f();
        mops_list.push(m);
        ns_list.push(n);
    }
    (median(mops_list), median(ns_list))
}

fn geomean(vals: &[f64]) -> f64 {
    let prod_ln: f64 = vals.iter().map(|v| v.ln()).sum();
    (prod_ln / vals.len() as f64).exp()
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let is_test = args.iter().any(|a| a == "--test");
    let should_record = args.iter().any(|a| a == "--record");

    // Phase 1: Mandatory correctness gate for all 3 candidates
    verify_correctness(CandidateA::new_empty());
    verify_correctness(CandidateD::default());
    verify_correctness(CandidateE::new_empty());

    let trials = if is_test { 1 } else { 5 };
    let ops = if is_test { 4_096 } else { 200_000 };

    let mut results = Vec::new();
    type ScenarioRunner = Box<dyn Fn(&str) -> (f64, f64)>;
    let scenarios: Vec<(&'static str, ScenarioRunner)> = vec![
        (
            "seq_1_inflight_local",
            Box::new(move |c| match c {
                "A" => run_trials(trials, || {
                    bench_window(CandidateA::new_empty, 1, ops, None, false)
                }),
                "D" => run_trials(trials, || {
                    bench_window(CandidateD::default, 1, ops, None, false)
                }),
                _ => run_trials(trials, || {
                    bench_window(CandidateE::new_empty, 1, ops, None, false)
                }),
            }),
        ),
        (
            "fanout_8_inflight_local",
            Box::new(move |c| match c {
                "A" => run_trials(trials, || {
                    bench_window(CandidateA::new_empty, 8, ops, None, false)
                }),
                "D" => run_trials(trials, || {
                    bench_window(CandidateD::default, 8, ops, None, false)
                }),
                _ => run_trials(trials, || {
                    bench_window(CandidateE::new_empty, 8, ops, None, false)
                }),
            }),
        ),
        (
            "high_256_inflight_ooo_stale",
            Box::new(move |c| match c {
                "A" => run_trials(trials, || {
                    bench_window(CandidateA::new_empty, 256, ops, None, true)
                }),
                "D" => run_trials(trials, || {
                    bench_window(CandidateD::default, 256, ops, None, true)
                }),
                _ => run_trials(trials, || {
                    bench_window(CandidateE::new_empty, 256, ops, None, true)
                }),
            }),
        ),
        (
            "quota_1024_inflight_remote_verify",
            Box::new(move |c| match c {
                "A" => run_trials(trials, || {
                    bench_window(
                        CandidateA::new_empty,
                        1024,
                        ops,
                        Some(NodeId::new(42)),
                        true,
                    )
                }),
                "D" => run_trials(trials, || {
                    bench_window(CandidateD::default, 1024, ops, Some(NodeId::new(42)), true)
                }),
                _ => run_trials(trials, || {
                    bench_window(
                        CandidateE::new_empty,
                        1024,
                        ops,
                        Some(NodeId::new(42)),
                        true,
                    )
                }),
            }),
        ),
        (
            "mixed_burst_churn_4_vs_48",
            Box::new(move |c| match c {
                "A" => run_trials(trials, || bench_burst_churn(CandidateA::new_empty, ops)),
                "D" => run_trials(trials, || bench_burst_churn(CandidateD::default, ops)),
                _ => run_trials(trials, || bench_burst_churn(CandidateE::new_empty, ops)),
            }),
        ),
    ];

    let mut a_mops = Vec::new();
    let mut d_mops = Vec::new();
    let mut e_mops = Vec::new();

    println!("=== S27 MessageId A/D/E 10% Tournament (trials={trials}, ops={ops}) ===");
    println!(
        "Sizeof: A={}B, D={}B, E={}B (wire diff E vs A/D = +{}B/frame)",
        CandidateA::id_bytes(),
        CandidateD::id_bytes(),
        CandidateE::id_bytes(),
        CandidateE::wire_overhead_bytes() - CandidateA::wire_overhead_bytes()
    );
    println!(
        "{:<36} | {:>14} | {:>14} | {:>14}",
        "Scenario", "A (SlotGen64)", "D (AdaptMono)", "E (Comp128)"
    );
    println!("{:-<88}", "");

    for (scen, runner) in &scenarios {
        let (ma, na) = runner("A");
        let (md, nd) = runner("D");
        let (me, ne) = runner("E");
        a_mops.push(ma);
        d_mops.push(md);
        e_mops.push(me);
        println!(
            "{:<36} | {:>6.2}M ({:>4.1}ns) | {:>6.2}M ({:>4.1}ns) | {:>6.2}M ({:>4.1}ns)",
            scen, ma, na, md, nd, me, ne
        );
        results.push(ScenarioResult {
            scenario: scen,
            candidate: CandidateA::name(),
            median_mops: ma,
            ns_per_op: na,
        });
        results.push(ScenarioResult {
            scenario: scen,
            candidate: CandidateD::name(),
            median_mops: md,
            ns_per_op: nd,
        });
        results.push(ScenarioResult {
            scenario: scen,
            candidate: CandidateE::name(),
            median_mops: me,
            ns_per_op: ne,
        });
    }

    let gm_a = geomean(&a_mops);
    let gm_d = geomean(&d_mops);
    let gm_e = geomean(&e_mops);
    let delta_a_vs_d = (gm_a - gm_d) / gm_d * 100.0;
    let delta_e_vs_d = (gm_e - gm_d) / gm_d * 100.0;
    let delta_a_vs_e = (gm_a - gm_e) / gm_e * 100.0;

    println!("{:-<88}", "");
    println!(
        "Geomean Mops/s: A={gm_a:.2} ({delta_a_vs_d:+.1}% vs D), D={gm_d:.2}, E={gm_e:.2} ({delta_e_vs_d:+.1}% vs D), A vs E={delta_a_vs_e:+.1}%"
    );

    if should_record {
        let out_dir = Path::new("performance/s27_results");
        fs::create_dir_all(out_dir).expect("create performance/s27_results");
        let mut json = String::from("{\n  \"tournament\": \"message_id_a_d_e\",\n  \"trials\": ");
        json.push_str(&format!("{trials},\n  \"ops_per_trial\": {ops},\n"));
        json.push_str(&format!(
            "  \"id_sizes_bytes\": {{\"A\": {}, \"D\": {}, \"E\": {}}},\n",
            CandidateA::id_bytes(),
            CandidateD::id_bytes(),
            CandidateE::id_bytes()
        ));
        json.push_str(&format!(
            "  \"geomean_mops\": {{\"A\": {gm_a:.4}, \"D\": {gm_d:.4}, \"E\": {gm_e:.4}}},\n"
        ));
        json.push_str(&format!(
            "  \"delta_pct\": {{\"A_vs_D\": {delta_a_vs_d:.2}, \"E_vs_D\": {delta_e_vs_d:.2}, \"A_vs_E\": {delta_a_vs_e:.2}}},\n"
        ));
        json.push_str("  \"results\": [\n");
        for (idx, r) in results.iter().enumerate() {
            let comma = if idx + 1 < results.len() { "," } else { "" };
            json.push_str(&format!(
                "    {{\"scenario\": \"{}\", \"candidate\": \"{}\", \"median_mops\": {:.4}, \"ns_per_op\": {:.2}}}{comma}\n",
                r.scenario, r.candidate, r.median_mops, r.ns_per_op
            ));
        }
        json.push_str("  ]\n}\n");
        fs::write(out_dir.join("message_id_tournament_raw.json"), json)
            .expect("write message_id_tournament_raw.json");
    }
}
