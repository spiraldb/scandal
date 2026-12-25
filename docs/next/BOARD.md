# Board

Working notes for `ngates/scandal-next`. Newest entries at the bottom of each section. Agents append under their own task; the orchestrator owns status and decisions.

## Working rules

- Worktree `/mnt/nvme/scandal-next`. Do not touch other checkouts. Do not push.
- No formatting, clippy or doc polish yet. It must compile and its tests must pass.
- Small files, few types. Prefer deleting an idea to adding a flag for it.
- If the design does not fit, stop and write it under Findings instead of adding an escape hatch.
- Report what was run and what was not.

## Tasks

| Id | Task | Owner | Status |
|---|---|---|---|
| T0 | Adversarial design review | Fable, high | done: proceed after changes, all applied |
| T1 | Predicate seam: conjuncts, zone proofs and exact filters over `scandal::compile` | Opus, low | done |
| T2 | Core loop: `scan.rs`, `reads.rs`, `policy.rs`, `ledger.rs` | Opus, medium | done; lookahead gate missed, 14 of 20 cells |
| T3 | Simulator, toy format, oracle | Opus, low | done |
| T4 | Link prior, batch sequence, held-out multi-seed study, resident scaling on real threads | Opus, medium | running |
| T5 | Independent code review of the core at the T2 commit | Opus, high | running |
| T6 | Parquet flat reader on the new types, compared with the current engine | Opus, medium | running |

## Decisions

- D1. New crate beside the old engine; no adapters.
- D2. Shared values are cells owned by the plan, not entries in a keyed table.
- D3. A coarse leaf plus `refine` replaces a separate byte-extent hint.
- D4. T0 blocking changes B1 to B6 accepted. Dynamic conditions are advisory, so generations leave the lattice.
- D5. `Shape::Dict`, `Keep`, `Role`, `Pending` and `Open` removed. Dictionary filtering returns at M3 only if codes-only reads are measured to matter.
- D6. One `Step` convention for parsers and codecs.
- D7. The lookahead target is a bandwidth-delay product, not CPU rate x average latency. The first study showed 102 MB of lookahead on a link that needs 1.5 MB.
- D8. M1 is not passed. The remaining misses are tuning and cold start, not structure, so Parquet starts in parallel. M1 is judged on seeds not used for tuning.
- D9. The host may supply a starting estimate of the link, since it knows whether a store is local or remote. Measurements replace it.

## Findings

### T0

Verdict: proceed after the five blocking changes. Read: next/DESIGN.md, old DESIGN.md sections 3, 4, 6, SCAN_TESTING.md, performance/{declarative-lowering, predicate-work, predicate-locality, overlap, dispatch, pulls, ranges}.md, WORKER_PERFORMANCE.md, `scandal-parquet` `chunk/leaf.rs`, `chunk.rs` and module docs of `pages/*` and `shredded_pack/*`, `scandal/src/compile` for nullable ancestors and fallibility. Vortex layout shape, lock contention, runway dynamics and host dynamic-filter semantics are reasoning only.

Blocking

- B1. Decode unit. `Codec::decode` is stateless and per leaf, so a compressed page that straddles two morsels is decompressed twice, and a morsel over N pages costs N calls, N arrays and a concat. Cutting cannot fix it: columns have different page cuts (predicate-work.md: 140 repeats remained on the wide layout; the old engine added `pages/boundary_cache.rs` and a decoded-segment cache). The same gap hits chunks with no offset index and Vortex flat chunks larger than a morsel. Change: `Leaf { reads: Vec<Input>, codec, part: u32 }`; `Codec::open(part, inputs) -> Step<Opened>` and `Codec::decode(run: &[(&Opened, Selection)]) -> ArrayRef`. The scan holds each `Opened` with a weight, refcounted by the morsels of a region, which are cut together.
- B2. Cells. `Loading(waiters)` and `Failed` live in a plan-owned cell shared by scans. Scan A registers a load as speculative and is cancelled or never polled; scan B waits forever. A transient error in A poisons later scans. Completion wakes cross scan locks. Change: a cell is a memo only (`Empty | Ready`); in-flight and failed state belong to the scan, keyed by cell pointer; failures are never stored. Rule: `Children::get` and `Zones(Fn)` must return the same cells each call, and the engine resolves a child once per live region and shares the `Arc`.
- B3. Cell memory. `Keep::Plan` values accumulate for the life of the plan with nobody to charge, and a value sliced from a coalesced read pins the whole buffer (old R4). Change: the plan holds cells weakly; strong references sit in a host-supplied weighted retainer; values are detached before retention. `Keep` goes away.
- B4. Resident path and lock. Every stage is register, `take_reads`, `complete`, run again: about four lock acquisitions and a pump handoff per stage per morsel even with bytes in memory. Rule: a need that is resident is satisfied inside the same `step`; a claimed task belongs to that `step` call through every stage that needs no I/O; at most two lock acquisitions per task per I/O wave, none per leaf; the read registry has its own lock. Add to the M1 gate: resident scan at 1, 8 and 32 workers against a direct decode.
- B5. Runway. "Window grows when a worker idles waiting for I/O" grows without bound when the transport is the bottleneck, which is when waste under a tightening TopK costs most. The old engine removed stall-driven growth (overlap.md). Wall-clock consumption rate also collapses when starved. Rule: grow only if the worker idled while nothing was registered and unissued and the last `take_reads` left host capacity unused; rate is bytes per busy CPU second. Add a bandwidth-limited profile with a tightening TopK to the simulator.
- B6. Lattice rules missing. (a) Output says every condition must hold and true expires per generation, so a fast-tightening TopK re-evaluates forever; state that dynamic conditions are advisory, or name the generation output must satisfy. (b) Evidence on a field under a nullable struct: `s.a IS NULL` with `null_count(a) = 0` proves false for rows where `s` is null, which are true. Rule: crossing struct validity drops true proofs and keeps false proofs only for null-rejecting conditions (`compile/program/mod.rs` `path_has_nullable_ancestor` already computes this). (c) A fallible condition runs only on rows where all earlier conditions are proven true, and is never pushed to dictionary values (old R14).

Non-blocking

- `Position` cannot be child ordinals: a Vortex struct root has no common `Concat`, and morsels inside a row group are row cuts. Use row start where rows are exact, ordinal otherwise; `refine` then renumbers nothing.
- Explore must peel a prefix and leave one remainder task, not replace itself with all children (million-child prefix test).
- Parquet dictionary: the current code reads the prefix before the first page in the same wave (`chunk/leaf.rs` `planned_ranges`). Discovery from the page header adds a round trip. Give `Leaf.reads` a likely role.
- Parquet lists cannot be `Shape::List`: element-domain page rows are unknown (old R5). They lower to a pack leaf in parent rows over several columns' pages; straddling pages are shared holds from B1.
- Reads belong to needs, refcounted by waiting tasks, with priority the maximum of the waiters. A read error surfaces only to a required consumer.
- "Earliest task may always proceed" makes the budget soft by one head task, which can be a whole row group.
- `tighten(bound: Scalar)` is too narrow for DataFusion dynamic filters; monotonic tightening is a host contract.
- Checklist omissions: detach on retain (R4); probe, sorted probe, merge and split parity before M5; dictionary pushdown fallibility (R14); O(visited) on a million children; `take_reads` cost with thousands of objects (dispatch.md, ranges.md); metadata read counts (Q1 1,584 against 639 before coalescing); output batch caps (R11, R16).
- Locality: carry a last-position hint in `ExecutionCtx` so an unordered worker prefers the adjacent task. A hint, not ownership.
- Idle with nothing in flight and nothing registered must be an error, which also catches cell cycles.

Simplifications

- Delete `Generation` if dynamic conditions are advisory: they only shrink candidates.
- Delete `Keep` (B3) and the cell's `Loading` and `Failed` states (B2).
- Delete `Role::Optional(FieldId)`: the column index is its own pending evidence cell that needs `Need::Cell(offset index)`; both are visible from the footer and go in one wave.
- Merge window into runway: one byte target.
- `Shape::Open` is a node with `refine` and no readable shape; one resolution path.
- `Codec::decode` re-runs with more inputs; `Pending::parse` is for cells only.
- Candidate: replace `Shape::Dict` with `Need::Cell(values)` plus an `Index` over the values. Keep it if codes-only reads are measured to matter.

### T1

- Built `crates/scandal-next/src/condition.rs`: `Conditions`, `Condition::{prove, filter, must_follow}`, `ZoneTable`, `Proof`. The old compile module works without `Plan` or scan state.
- Old entry points: `ScanProgram::{split_conjuncts, snapshot_dynamic_expr}`, `prepare_membership`, `EvidenceEvaluator::compile_{falsify,satisfy}_with_session`, `CompiledProof::{compile, evaluate_bound}`, `ZoneStats::bind_stat_array` (counts only), `ScanMasks::referenced_field_masks`, `DictPushdownCompiler::is_infallible_expr`, `apply_bound_rebound`.
- Made public in `scandal::compile`: `ScanProgram` (and its re-export), `ScanProgram::split_conjuncts`, `CompiledProof::evaluate_bound`. Four `ScanProgram` methods that return private types went from `pub` to `pub(crate)`.
- The old engine computes `is_infallible` but uses it only to decide whether to evaluate dead rows. `order_by_inputs` in `morsel/runner.rs` reorders by cost without checking it, so a guard may run late (from reading, not reproduced). The new rule: a condition that can fail follows every condition written before it. A guard inside one `OR` branch is not covered, because both sides are evaluated.
- The split fuses ranges on one column and hoists common `OR` terms, so ids index the split conjuncts, not the written ones.
- `ZoneTable` also needs an optional NaN count; without it no float comparison is proven true.
- An inexact string maximum with no minimum is dropped. The old `ZoneStats::upper_bound` keeps it, and the random test found a wrong proof from an unrounded truncated maximum.
- `Proof` carries the generation, and dynamic conditions also get `proven_true` at that generation. The old engine proves only false for them.
- Under a nullable root struct null counts are ignored, so `is_null` and most true proofs are lost there.
- A condition that reads no field, such as `false`, gets no proof because there is no zone table to give it rows.

### T3

- Built `crates/scandal-next/tests/sim.rs` and `tests/sim/{table,toy,driver,naive,oracle,study}.rs`. `naive.rs` is a reader with no policy that runs under the same simulator and oracle. No `src/` changes.
- Run: `cargo test -p scandal-next --test sim`. Oracle seeds: `SIM_SEED=236 SIM_CASES=1 ... -- --nocapture oracle::oracle` prints the case. Study: `... -- --nocapture --ignored study`.
- An intermediate T2 snapshot lost all rows on seeds 236, 2444 and 4162, each with a limit and one byte of memory. The snapshot at the end of T3 passes them. See the T3 report for the counts.
- M1 gate not met. Adaptive is within 15% of the best fixed window on full scans and small files, but takes 4.1 times as long on the selective filter on NVMe, 4.9 times on the tightening bound on the slow link, 4.7 times on NVMe, and 2.0 times on the ordered limit on the slow link. One seed per cell, still-moving engine.
- About half the oracle cases read some bytes twice, although no leaf is opened and no metadata is parsed twice. Probably gap bytes of coalesced reads that are needed later. Not investigated.
- API gaps. (a) `Batch` has no sequence number, so a host with several threads cannot tell in which order `step` returned ordered batches; the simulator uses return order. (b) Nothing tells a pump that reads were registered; the simulator calls `take_reads` after every step and completion. (c) `Stats` does not say whether a failed read counts; the oracle expects only successful ones.
- Simulator limits: a step takes effect at its start and then occupies its worker, so the clock can run back by one step between workers. Filter evaluation is not charged. The device is one shared pipe. Real threads are not exercised.
- Not covered: `Evidence::Index`, reuse of a plan by a second scan, nested data, nullable root.

### T2

- Built in `crates/scandal-next/src`: `scan` (742 lines: state, claiming, delivery, limits), `explore` (477), `resolve` (341), `reads` (322), `batch` (306), `evidence` (196), `known` (142), `policy` (141), `ledger` (138), `tests` (405). Public signatures unchanged.
- Run: `--lib` 14 pass; the four-thread test 30 more times; oracle 30,000 seeds pass. Study run once per variant, always seed 1.
- **Lookahead gate not met.** 14 of 20 cells are within 1.15 of the best fixed window. Outside: ordered limit on object 1.87, tightening top k on slow 1.20, object 1.18 and NVMe 1.16, selective filter on NVMe 1.18, many small files on object 1.17. The worst cell before the new rule was 4.9.
- Five variants of the new rule were run and this one was picked on the same cells, so the ratios are optimistic. Another seed or workload has not been tried.
- The gain of 2 with a minimum base latency underfills a link whose latency varies by half: full scan 1.42 on slow and 2.00 on object. The code uses a mean over reads issued with little else on the way instead. That still includes a coalesced read's own transfer: the first top k read on slow is 4.2 MB and measured 105 ms on a 30 ms link, which makes the target about four times too large. Removing transfer time (latency less bytes delivered meanwhile over bandwidth) fixed that cell (1.00 to 1.10) but gave 2.12 to 2.25 on the object full scan. A host that reports time to first byte would settle it.
- Ordered limit on object: the scan starts at one region per worker and only learns the link after a round trip, so it takes two where the best window takes one.
- Bytes read twice: gap bytes. With `MAX_GAP` zero, 19 of 3,000 cases reread instead of 1,351, for 25% more reads. The 19 are not explained.
- `Batch` needs a gapless sequence number: `start` ascends, but a host with several threads cannot tell whether an earlier batch is still in another thread's hands. Not added, because `tests/sim/driver.rs` builds `Batch` by its fields and T2 may not edit it.
- Deviations: two pools instead of one runway sum, since what tasks are still exploring for reaches the link a round trip later; speculative bytes do not count against exploring; under a limit exploring also stops when expected survivors exceed what is missing by a quarter; the target no longer shrinks when bytes are discarded; bandwidth is a lifetime maximum, not a windowed one.
- Limits: no worker position hint. Conditions over two fields are proven only by evidence that covers both. The memory limit uses compressed sizes until a leaf is opened, and excludes cells. `take_reads` evaluates zone tables when a bound tightens. `leaves_reopened` counts in debug builds only.

### T4

**M1 gate: still missed on held-out seeds without a link estimate (16 of 20 cells, as before). With a correct estimate, 19 of 20.** Resident scans do not scale past 8 threads.

Study

- Tuning seeds 1 to 12, held-out seeds 1001 to 1024. A seed picks both data and jitter. The best window is one window per cell, by median over seeds. Picking it per seed moves no baseline cell by more than 0.06 and changes no verdict.
- The baseline was measured on both sets before any policy change. The held-out set was run three times on the new code: before, during and after the choice about windowed bandwidth below. The tuning set gives the same answer for that choice.
- Held-out, median ratio to the best fixed window, worst seed in brackets. Cells not shown are within 1.15 by median in every column.

| Cell | Before | No estimate | Correct | Latency x10 | Latency /10 | Bytes/s x10 | Bytes/s /10 |
|---|---|---|---|---|---|---|---|
| ordered limit, object | 1.77 (2.19) | 1.77 (2.18) | 1.05 (1.18) | 1.07 (1.26) | 1.82 (2.11) | 1.07 (1.26) | 1.81 (2.07) |
| top k, NVMe | 1.35 (1.60) | 1.24 (1.75) | 1.24 (1.75) | 1.35 (1.60) | 1.24 (1.75) | 1.35 (2.75) | 1.24 (1.75) |
| top k, object | 1.20 (1.38) | 1.32 (1.81) | 0.97 (1.22) | 1.85 (2.13) | 1.18 (1.82) | 1.85 (2.13) | 1.22 (1.83) |
| top k, slow | 1.19 (1.50) | 1.08 (1.33) | 1.08 (1.33) | 1.82 (2.40) | 1.08 (1.33) | 1.85 (4.48) | 1.08 (1.33) |
| small files, object | 1.13 (1.41) | 1.28 (1.84) | 1.01 (1.05) | 1.05 (1.11) | 1.03 (1.10) | 1.05 (1.14) | 1.24 (1.50) |
| selective filter, slow | 1.00 (1.02) | 0.99 (1.09) | 0.99 (1.09) | 1.28 (1.44) | 0.86 (0.92) | 1.28 (1.44) | 0.86 (0.92) |
| full scan, object | 1.09 (1.16) | 1.14 (1.68) | 1.01 (1.13) | 1.00 (1.00) | 1.12 (1.68) | 1.00 (1.00) | 1.14 (1.68) |
| cells within 1.15, by median | 16 | 16 | 19 | 16 | 17 | 16 | 16 |
| cells within 1.15, by worst seed | 10 | 10 | 14 | 12 | 13 | 12 | 12 |

- Without an estimate the new rule is a trade, not a gain: top k on slow and NVMe improve, top k and small files on object get worse, and small files on object leaves the gate. A low first latency sample makes the full scan on object slow to grow (worst seed 1.68).
- The object store misses are structural without an estimate: the scan starts at one region per worker and needs three to four round trips to learn a link that the best window fills at once. The estimate removes them. Top k on NVMe is tuning: the first wave, one region per worker, is about 4.6 MB on a link that holds 0.3 MB.
- A wrong estimate recovers. Ten times too high costs about one oversized wave, which hurts only where waste competes for the link. Ten times too low is no worse than none, to within 0.05.
- Tried on the tuning set and dropped: gains of 2.5, 3 and 4, a larger gain at the start only, other queue thresholds, a consumption prior, a smaller first goal. Each traded top k cells for object store cells.

Bandwidth stays a lifetime maximum

- Tested on links that become 10 or 50 times slower, or 10 times faster, 6 to 300 ms into the scan (`changing_link_study`). A maximum that expires after 8 round trips on a full link, against the lifetime maximum, no estimate, held-out: top k NVMe/10 1.41 to 1.17, object/50 1.24 to 1.00, object/10 1.25 to 1.19; small files NVMe/10 1.01 to 1.24, object/50 1.17 to 1.25. Cells within 1.15: 16 of 25 either way without an estimate, and 19 to 18 with one. The tuning set agrees. Not kept.
- So after a permanent slowdown the scan reads too far ahead for its whole life. That costs most under a tightening top k.

Resident scaling

- `tests/scaling.rs`: 16M rows, four columns, 4-byte values widened to `i64`, against a loop that opens and decodes the same leaves with the same threads. Median of 9 runs in ms, unordered. The host has 16 physical cores and was shared: load 9 before, 10 to 17 after. Ordered output is similar. Direct times are those of the run after.

| Group, page rows | Threads | Before | After (least, most) | Direct | After / direct |
|---|---|---|---|---|---|
| 128K, 16K | 1 | 104 | 104 (102, 119) | 73 | 1.4 |
| | 8 | 24 | 34 (32, 35) | 11 | 3.0 |
| | 32 | 51 | 56 (55, 57) | 7.4 | 7.7 |
| 128K, 1K | 1 | 232 | 236 (233, 239) | 88 | 2.7 |
| | 8 | 222 | 222 (164, 237) | 15 | 15 |
| | 32 | 515 | 294 (258, 296) | 8.0 | 35 |
| 8K, 8K | 1 | 106 | 115 (114, 122) | 82 | 1.4 |
| | 8 | 54 | 61 (57, 63) | 12 | 5.3 |
| | 32 | 296 | 83 (80, 85) | 5.8 | 14 |
| 1K, 1K | 1 | 315 | 314 (311, 316) | 105 | 3.0 |
| | 8 | 443 | 319 (305, 336) | 17 | 19 |
| | 32 | 2564 | 493 (440, 580) | 13 | 41 |

- Fixed, the main cause of the collapse at 32 threads: every change woke every idle worker. A scan now calls the wake once for each idle worker it has work for. On 1K groups with 32 threads scan lock acquisitions fell from 49 to 11 per batch and registry acquisitions from 142 to 12.
- Fixed: leaves are published together up to 256 KB of input, and the inputs are released under the same lock. Registry acquisitions per batch of 64 small leaves fell from 142 to 9. Measured link and pending completions are atomics, so a claim no longer waits for the registry inside the scan lock.
- Remaining, structural: one registry lock. It is held about 1 us for each leaf on one thread and 3 to 4 us with 8 or more, because the maps move between cores. At 32 threads that is 22 us for a batch of 4 leaves and 240 us for one of 64, close to the whole wall time. 4 to 6 of the 9 to 12 acquisitions per batch find it taken. A resident leaf should not go through a global registry: either resolve resident bytes without registering them, or register one run of leaves instead of each, or shard it.
- 128K groups with 16K pages on 8 threads got slower (24 to 34 ms) because the smaller target now cuts 16K-row batches where it cut 32K before.
- Counts come from a temporary wrapper around the locks, since removed, on a build that differs from the final one in how many workers are woken for exploring and in the windowed bandwidth. Instructions were not counted: `perf_event_paranoid` is 4. CPU time is in the test output.
- Letting one exploring step go on into the next small region did not measurably help and broke the one-byte memory test. Dropped. Skipping the registry in `take_reads` when nothing is queued gave about 10% on the small layouts only. Not kept.

Bytes read twice without a gap

- A bug, small. Bytes read for a shared value, usually a dictionary read as `likely`, were dropped if the batch was rejected before anyone parsed them, and read again for the next batch of the chunk. They are now kept like a parsed cell. With `MAX_GAP` zero 1 of 10,000 cases still rereads (seed 7993, 80 bytes, not explained). With the normal gap 4,425 of 10,000 do, which is the known cost of coalescing.

Changes to the API

- `Config.link: Option<LinkEstimate>`: a `Config` literal needs one more line, `link: None`. `Batch.sequence` counts from zero without gaps in output order. `set_wake` calls once per worker to wake; a host that wakes all of them on each call stays correct. `plan.rs` is unchanged.

Commands, with `CARGO_NET_OFFLINE=true CARGO_TARGET_DIR=/mnt/nvme/scandal-next/target`. Study and scaling used `--release` with `CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16`.

```text
cargo test -p scandal-next
SIM_SEED=0 SIM_CASES=10000 cargo test -p scandal-next --test sim -- --nocapture oracle::oracle
SIM_SEED=1000000 SIM_CASES=20000 cargo test --release -p scandal-next --test sim -- --nocapture oracle::oracle
cargo test --release -p scandal-next --test sim -- --nocapture --ignored study
STUDY_SET=held-out cargo test --release -p scandal-next --test sim -- --nocapture --ignored study
MALLOC_MMAP_THRESHOLD_=1000000000 MALLOC_TRIM_THRESHOLD_=100000000000 cargo test --release -p scandal-next --test scaling -- --nocapture --ignored
```

- After the last change: crate tests pass (14 and 5), the oracle passes on 10,000 seeds in the debug build and 20,000 others in release, `four_threads_agree` passes 30 more times. No Loom model covers the wake.
