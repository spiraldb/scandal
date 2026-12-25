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
| T2 | Core loop: `scan.rs`, `reads.rs`, `policy.rs`, `ledger.rs` | Opus, medium | running |
| T3 | Simulator, toy format, oracle | Opus, low | running |

## Decisions

- D1. New crate beside the old engine; no adapters.
- D2. Shared values are cells owned by the plan, not entries in a keyed table.
- D3. A coarse leaf plus `refine` replaces a separate byte-extent hint.
- D4. T0 blocking changes B1 to B6 accepted. Dynamic conditions are advisory, so generations leave the lattice.
- D5. `Shape::Dict`, `Keep`, `Role`, `Pending` and `Open` removed. Dictionary filtering returns at M3 only if codes-only reads are measured to matter.
- D6. One `Step` convention for parsers and codecs.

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
