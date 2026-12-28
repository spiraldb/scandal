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
| T4 | Link prior, batch sequence, held-out multi-seed study, resident scaling on real threads | Opus, medium | done; gate met in 19 of 20 cells with a link estimate, 16 without; resident scans do not scale past 8 threads |
| T5 | Independent code review of the core at the T2 commit | Opus, high | done; 12 findings |
| T6 | Parquet flat reader on the new types, compared with the current engine | Opus, medium | done; rows equal, gate missed on bytes and on wall time of large row groups |
| T7 | Fix the T5 findings and the T6 core problems | Opus, medium | done; M2 still open |
| T8 | Design for the type gaps and for resident leaves outside the global registry | Fable, high | done, accepted: [T8.md](T8.md) |
| T9 | T8 steps 1 to 3: bytes stated once, `Evidence::Values`, field paths and constructors | Opus, medium | done |
| T10 | T8 step 4: sharded-registry experiment, then the slot rewrite if it holds | Opus, high | done; scales when the host lends resident bytes |
| T11 | Fix the `cb_user` regression, trace `li_full` and `hits_full`, let go of finished dictionaries | Opus, medium | running |
| T12 | DuckDB reader on the new types (M3) | Opus, medium | see Findings |
| T13 | Vortex reader on the new types (M3) | Opus, medium | see Findings |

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
- D10. M2 stays open. It is measured again on the same 21 cases after T7. Bytes added by bridging a gap between reads are reported separately from all other excess: the first are a trade for fewer reads, the second must be zero or explained by a dictionary read twice until T8 is applied.
- D12. T8 accepted. Steps 1 to 4 run now because they touch the format API or a gate. `split` follows, then DuckDB and Vortex readers (M3), which test the claim that formats need no hidden state.
- D22. An item's scope is the plan node that declares it, and its lifetime is handles held by exploring tasks and batches. Scope as a row range was dropped after the critique. See [reviews/primitives-design.md](reviews/primitives-design.md) and [reviews/primitives-critique.md](reviews/primitives-critique.md).
- D23. A batch reserves memory for a stage when it asks for that stage's bytes, with the surviving rows known, and not for all its columns when it is cut. Noting reads apart from issuing them was measured and dropped: it helped no case, and exploring further ahead made top k worse. See [rounds/dispatch.md](rounds/dispatch.md). Output columns that must be opened to learn their structure still have to wait for the filter, which is not built.
- D24. The core has no futures, async functions or wakers. Every wait is a named state, so that each frontier and its stock can be read, counted and tested.
- D25. Bytes in flight or unopened have a target: the rate at which they drain times the time to refill them. A target for ready tasks computed the same way changed no case by more than 0.03, so that limit stays a multiple of the workers.
- D26. Policy is pure functions and can change cost only, never rows. What is optional (evidence, advisory conditions) and what is required (deletes, required conditions) are different types.
- D27. Deletes belong to rows, not to a column. A plan can't express a delete on a leaf or a field, because a query that doesn't read that field would miss it.
- D28. A split has exactly one boundary, shared by the rows of both tasks and by what is known about them.
- D29. The host is given a read as an owned token that completes once, on the scan that issued it, and that settles as failed if dropped. Conditions are bound to the scan's schema when it opens. See [reviews/codex-host-api.md](reviews/codex-host-api.md).
- D30. Formats write no keys. Bytes are identified by object revision and range, and a derived value by its cell, which the plan node that declares it owns. Hand-written keys gave one identity to different values in three readers, which is wrong rows without an error.
- D31. The engine visits a child once and shares the visit, its refinement and its leaf slots when a task splits. `Children` stays stateless: a weak memo of children would still read a dictionary twice, once as evidence and once to decode.
- D32. A value is charged for as long as any part of the engine keeps its bytes alive, once for each backing allocation. No fixed share of memory is set aside for shared values.
- D33. Finished evidence is applied at once and does not wait for the other evidence of its node.
- D34. A host drives a scan with one call on a worker's handle, `step(now_ns, max_reads)`, which returns output, up to that many owned reads that one task waits for, or that there is nothing to do. The clock is a closure, because the start and the end of the work are both timed. Progress is announced to every waiting worker, which registers before it steps. The engine does not count idle workers or choose whom to wake: a worker that is woken and never comes back would hold up the rest.
- D35. The first required failure ends the scan, and every later call on any worker returns it. Nobody sees a normal end after a failure.
- D36. A condition that is only advice may not fail, may not be combined with a hard limit, and offers no evidence before it has a bound. Reading evidence for it is allowed when the ledger expects it to pay, contrary to the review, because pruning a top k by its zone maps is the point.
- D37. A worker keeps one hint, the batch after its last one, and takes it if it is ready, else the earliest ready one. Off for ordered, limited and tightening scans. No roles, no preference for exploring, no handover, no stealing queues: all were measured and lost (`rounds/roles.md`). Dedicated readers belong to hosts whose threads do blocking I/O.
- D38. Planned, each step with a measurement that stops it (`reviews/codex-registry.md`). A run, contiguous bytes of one column in one batch, is what is registered, delivered, waited for and accounted; a leaf is a position in it. A leaf lives in its batch and only the worker that holds the batch changes it. A slot with a lock exists only where two batches need the same leaf, and for cells. One dispatch queue, not sharded. Bytes lent from memory do not compete for the byte target of the link: exploring them is bounded by ready work, workers and memory. Neighbouring small groups go into one batch directly.
- D39. Planned. A list whose elements can be read on their own is a shape: a mapping (offsets, or offsets and sizes), validity, and an ordinary plan of its elements. The scan has one space of rows, for order, limits, deletes and cancelling. A batch turns its surviving rows into element rows once the mapping is there, and keeps these to itself. What is proven of elements never leaves the batch, except through an explicit step from "some element matches" to its parent. Formats that store lists and values together (Parquet, Lance) have a leaf that makes whole lists, refined at rows. `Plan::selected` is not taken over. After D38. Design in `reviews/codex-lists.md`, first experiment in `rounds/lists.md`. Pages shared at cuts: each walk that has not learned its offsets keeps two page handles per field, the lowest and the highest page it can still share, and whoever learns its own tells the others. That is all the shared state, and it doesn't grow with rows or pages (`rounds/listcuts.md`, a model with 20,000 random cases). It holds for offsets that only grow, not for views in any order.
- D40. What format code asks for arrives as arguments of the function that uses it, with its type: a span gives bytes, a cell gives its value, an optional or a list gives the same. No positions, no casts. A codec names the types of its inputs and of what it opens. A reader without joint or selective decoding gives one function that returns the array of a leaf, and the engine cuts and filters it. About 350 lines in the core for 100 fewer in six readers, taken because a mix-up no longer compiles (`rounds/arrowfmt.md`, `rounds/handles.md`).
- D41. The link's rate is the highest between overlapping deliveries of the last rounds, so that a faster past is forgotten, and its delay a bounded mean, not the minimum: with reads that overlap, the bytes to keep under way are the rate times the mean delay (`rounds/link.md`).
- D42. Planned, on top of D33. Waiting for evidence costs a round trip, bytes cost their transfer, and the engine takes what is cheaper (`reviews/codex-depth.md`, measured in `rounds/objstore.md`). In three steps, each measured alone: (1) a host gives `step` only the reads that it can start at that moment, so that a queued read can still be withdrawn, joined or overtaken; (2) evidence travels together with the bytes it guards when the wait is exposed and the guarded bytes are likely enough to be used, `p > x / (rL + x)` for `x` bytes, one request's rate `r` and latency `L`; (3) gaps are bridged, cheapest first, only while more reads are queued than can start. No prediction of the whole schedule unless these three fall short. A full pipe is not the test: small reads run out of requests while most of the bandwidth is idle.
- D43. Planned (`rounds/tail16.md`). Two causes of idle workers. (1) A batch that nothing cuts can be larger than a worker's share of the scan, and the last one is then decoded alone. When the work left makes fewer batches than keep all workers busy, a batch is cut at the usual target, at page ends if there are any. (2) An exploration that waits for evidence keeps its whole grant, so with one worker the next group waits for it. It keeps what it has asked for and no more.
- D43 (1) is dropped (`rounds/cuts.md`, `rounds/pqonce.md`). Even with each page decompressed once and each dictionary built once per scan, cutting costs 14 to 28% more CPU on unpaged strings for at most 1.9 ms. Batches end at natural boundaries. The Parquet change that shares pages and dictionaries stays, and goes in without the cuts.
- D44. Planned (`reviews/codex-grant.md`). Scans stay independent and share two things a host hands them: a memory account and a device (request slots and the link estimate, measured over all scans). A charge is a value that returns its bytes when dropped. A scan that can't go on for lack of memory says so (`NeedMemory`) instead of sleeping, since what frees the memory may be a sibling that waits for it. The host then lets one scan, the one it needs next, exceed the limit for that call. This replaces the rule that the first task of every scan is always exempt. No reserved minimum per scan. The merge that peaks at 5,264 of 3,072 bytes is written as a simulator case first.
- D45. A format states a bound only as a promise: `InclusiveUpper` says that no value is larger, and a maximum that may be cut short is left out. The engine checks what it can see of a format: row count and type of every child (`rounds/huntfix.md`), and the length and type of a whole decoded array (`Plan::array`, in work).
- D46. An outside reviewer reads every core change before it is merged. The reviews of the host interface, evidence and typed inputs each found defects that 10,000 simulated scans had not, so each fix also widens the simulator until it would have found the defect.
- D47. Planned (`reviews/codex-late.md`), and it replaces the evidence step of D42 and the open half of D23. A batch may hold the unfinished descent of a column. The same code descends before the filter and after it, and every stage (first filter, later filter, output, deletes that no fallible condition needs) is the same thing. One price decides how far to go now: expected extra bytes plus rate times the wait that is really exposed. It comes after the lifetimes of wants, reads and charges are settled. The price is first tested alone in a model, against always early and always late (job `price`). Tested in a model (`rounds/price.md`): resuming after the filter holds up, the price does not. The rule is two running means, the share of groups that evidence leaves alive and the share of pages touched, and a piece is bought early if mean x half a round trip's bytes at the rate of one request exceeds what would be wasted. It takes as long as the fastest simple rule (1.12 times the oracle), and at the 95th percentile it reads 7 times the needed bytes instead of 57. A budget that grows like a congestion window brings that to 3, but costs 7% time and a round trip on every short scan, so there is none. To be confirmed on the Lance lookup, Q6 and the object store cases.
- D48. Accepted, in work ([lifetimes.md](lifetimes.md)). Five reviews found some thirty defects of one family, and patches left their causes. A slot or run owns its inputs and its charge. Demand is a list of asks. A wake is only a hint, never counted, and each parked derivation has a fresh waiter. A required failure goes into the inbox of each task that required it, and inboxes are read before anything is dispatched. A task derives its needs again whenever it runs. The first version was refuted on paper (`reviews/codex-lifetimes.md`); in this one the wait protocol is proven in a Loom model before code is ported. It comes before D39, D42, D44 and D47. Section 8 says what would end it.
- D49. In design ([one-owner-brief.md](one-owner-brief.md)). Replaces the protocol of D48. Bugs of one family mean that the architecture allows them. All shared state of a scan has one owner and changes in `&mut self` transitions, work is a pure function of what it owns, waiting and failure are data, and one small shell holds the only lock. Kept from D48: charges that travel with what they pay for. Its model's scenarios become tests. First the cost of one lock is measured, since that could end it.
- D50. Accepted (`reviews/codex-contracts.md`, `reviews/defects.md`), the other half of D49: types for the mistakes that one thread can make too. `Region` owns everything that is cut at a row (candidates, facts, deletes, walks, decoded values) and has one split, which conserves rows. A dictionary's proof is kept as an implication (which rows pass unless null), so later knowledge finishes it without running it again. `Plan`'s fields become private and each edge is checked in one place. The query is bound once, with one meaning of a field for filter, projection and proof. Charges live in the backing allocation. Built on the present core as pure modules with a brute force model each, and kept by the new one.
  Not taken: hiding the constructors of evidence inside a shared library of importers. Anybody must be able to write a format. Instead an audit in the test harness decodes the rows of any format and checks every claim its evidence makes. Advice stays general until the loss of pruning is measured.
- D16. D2 is reversed. All three readers built keyed tables of cells to keep addresses stable, so a cell gets a `Key` and metadata values live in a weighed `Store` that the host may own. See [reviews/design.md](reviews/design.md) sections 1 and 3.
- D17. `Step::More` may carry a state and name likely needs, unless DuckDB metadata can be opened in linear work without it (design.md section 2).
- D18. The core picks, by measured cost per condition and batch, whether a condition sees surviving rows or the whole encoded batch (design.md section 4).
- D19. `Codec::split`, `Leaf.likely`, `Cell::with_likely` and the path without a link estimate go. A concept stays only if a measurement paid for it.
- D20. After this round every branch merges, then the behaviour-neutral moves of [reviews/simplicity.md](reviews/simplicity.md) come before any new feature.
- D21. Builds use the `ohm` toolchain (`cargo +ohm`).
- D14. The host always supplies a link estimate. Without one the object store misses are structural (T4). M1 is judged with the estimate: 18 of 20 cells on held-out seeds, so it is not met in full. Work goes on because the misses are small and known.
- D15. `Codec::split` waits. No Parquet file at hand has many pages and no offset index (T9). DuckDB overflow strings may bring it back (T12).
- D13. Wall times are compared with glibc trimming off (`MALLOC_MMAP_THRESHOLD_=1000000000 MALLOC_TRIM_THRESHOLD_=100000000000`), with the default reported beside it. li_full shows why: by default both engines vary by 70% between sessions, and with trimming off they are equal at 1 worker and 9% apart at 8.
- D11. The scan fails, never hangs or drops rows, when a plan is malformed or a codec panics.

## Findings

### Orchestrator checks on the merge of T9 and T10

At a71ee5ec: 20,000 simulated and 20,000 threaded oracle cases pass, as do all crate tests but `a_chunk_that_describes_itself`. 21 cases, new against old, medians with glibc trimming off:

- 8 workers: faster or within 4% on 17. Slower: li_full 13%, hits_counter.p 8%, hits_full.p 7%, q1 4%. 1 worker: slower only on li_full 14%, hits_full.p 6%, hits_counter.p 5%, q6 4%.
- Reads equal or lower on all but cb_range (10 against 8).
- **Regression:** cb_user reads 724,394 bytes more than the old engine in every run with 1 worker, against 64,066 before the merge.
- The slowdown of `one` that T9 saw is gone.
- Script: `target/bench21.py`.

### Orchestrator checks on the merge of T4 and T6

- T4's `settle` publishes outcomes under the registry lock, which fixes the race of T5 finding 1 and T6 problem 1. `a_leaf_opened_between_the_two_passes_of_drive` passes 300 of 300 and `oracle_on_threads` passes 20,000 cases.
- That test hung at first, because its host took 8 reads and slept while more were queued. A completion used to wake everybody and now wakes only for ready work. The host contract has to say this or the API has to rule it out.
- Still failing on the merge: `review_bugs` 8 of 12, `review_cost` 3 of 5. They are the regression tests for T7, except `a_chunk_that_describes_itself`, which waits for T8.
- `scandal-next-parquet` differential test passes on the merged core.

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
### T6

Built `crates/scandal-next-parquet` (1,020 lines in `src`), a random differential test against parquet-rs, and `crates/scandal-next-compare`, which runs one query on either engine over real files. `crates/scandal-next/src` is unchanged.

**Gate as written: not met.** Rows are identical. Instructions are lower or within 1.4%. Reads are lower or equal except on four point lookups and narrow ranges. Bytes are worse on 15 of 21 cases, by up to 29%, all explained below. With several workers the core sometimes fails a correct scan, and it is up to twice as slow in wall time on chunks of 1M rows. Both have a tested change of one or two lines, in a scratch copy only.

#### Results

Old / new. Suffix `.p` is `hits_paged.parquet`, which has a page index; `hits_*` without it is `hits_0.parquet`, which has none. `li`, `q1`, `q6` and `one` read lineitem, `cb` reads `clickbench_10m`. Reads and bytes: one worker that also does the reads, footer included; repeats differ by a few reads at most because lookahead follows the clock. Instructions: callgrind, millions. Milliseconds: median [quartiles] of 15, warm cache, with 4 reader threads for 1 worker and 8 for 8.

| Case | Reads | Bytes | | Instructions | | ms, 1 worker | ms, 8 workers |
|---|---|---|---|---|---|---|---|
| one | 148 / 100 | 41,410,551 / 41,416,012 | +0.01% | 1013.5 / 910.3 | -10.2% | 145.9 [144.3-147.2] / 141.0 [137.5-145.2] | 25.0 [23.6-25.7] / 23.9 [22.2-24.6] |
| q6 | 344 / 218 | 48,581,835 / 48,589,956 | +0.02% | 1122.7 / 1066.9 | -5.0% | 177.8 [176.2-179.2] / 176.8 [173.4-178.7] | 32.2 [31.5-33.3] / 29.8 [28.6-31.4] |
| q1 | 491 / 100 | 52,756,993 / 52,762,454 | +0.01% | 2085.7 / 1652.4 | -20.8% | 462.5 [448.7-516.0] / 449.0 [442.3-474.1] | 73.2 [70.3-74.8] / 74.4 [72.2-76.6] |
| li_full | 148 / 148 | 43,981,998 / 43,981,998 | +0.00% | 1177.2 / 1179.3 | +0.2% | 258.6 [245.6-265.7] / 294.1 [275.7-301.7] | 38.9 [36.5-41.4] / 45.2 [43.1-46.3] |
| li_point | 6 / 7 | 1,066,758 / 1,361,703 | +27.65% | 36.3 / 29.2 | -19.7% | 5.6 [5.4-5.9] / 5.3 [5.1-5.4] | 5.8 [5.6-6.1] / 5.8 [5.6-6.0] |
| cb_range | 8 / 9 | 677,590 / 685,965 | +1.24% | 35.2 / 27.4 | -22.1% | 5.3 [5.2-5.6] / 4.8 [4.6-5.0] | 4.5 [4.3-5.1] / 4.3 [4.2-4.5] |
| cb_user | 331 / 298 | 6,849,759 / 7,172,503 | +4.71% | 791.0 / 760.7 | -3.8% | 104.7 [102.9-106.6] / 96.5 [94.3-97.7] | 17.9 [17.4-18.5] / 16.7 [16.2-17.5] |
| cb_like | 151 / 20 | 18,549,428 / 17,297,468 | -6.75% | 5042.7 / 5037.2 | -0.1% | 573.9 [566.6-584.8] / 602.7 [595.0-618.1] | 89.4 [87.1-91.9] / 133.2 [129.4-141.1] |
| cb_full | 252 / 27 | 22,354,519 / 22,349,127 | -0.02% | 2763.1 / 2741.8 | -0.8% | 289.2 [282.7-297.7] / 338.9 [326.5-347.0] | 44.4 [43.3-46.4] / 92.0 [86.0-94.0] |
| hits_counter | 22 / 20 | 19,109,849 / 19,151,846 | +0.22% | 363.2 / 331.4 | -8.8% | 72.1 [70.8-73.6] / 68.2 [66.9-68.6] | 25.4 [24.5-27.2] / 23.1 [22.7-24.2] |
| hits_counter.p | 96 / 61 | 22,299,994 / 22,901,757 | +2.70% | 702.4 / 667.2 | -5.0% | 106.0 [98.9-108.1] / 110.3 [102.8-110.9] | 20.7 [20.2-21.1] / 22.9 [22.4-24.8] |
| hits_user | 6 / 7 | 1,859,429 / 2,404,520 | +29.31% | 30.3 / 23.5 | -22.4% | 5.3 [5.1-5.4] / 4.9 [4.8-5.1] | 4.6 [4.4-4.8] / 4.3 [4.2-4.4] |
| hits_user.p | 24 / 38 | 5,670,205 / 6,280,567 | +10.76% | 33.5 / 34.0 | +1.4% | 7.5 [7.2-8.1] / 10.1 [9.7-10.6] | 4.3 [4.3-4.6] / 9.7 [8.8-10.2] |
| hits_like | 18 / 17 | 19,976,111 / 19,990,577 | +0.07% | 440.9 / 421.9 | -4.3% | 87.6 [86.0-94.3] / 87.9 [86.3-93.9] | 22.1 [21.2-23.0] / 21.9 [20.7-22.5] |
| hits_like.p | 196 / 75 | 92,677,686 / 93,014,346 | +0.36% | 3419.0 / 3424.3 | +0.2% | 497.8 [488.6-533.5] / 534.5 [485.7-542.6] | 76.1 [75.0-79.4] / 78.6 [78.1-81.4] |
| hits_phrase | 19 / 19 | 2,407,308 / 2,407,308 | +0.00% | 79.1 / 54.0 | -31.7% | 14.3 [14.0-14.6] / 11.8 [11.4-12.2] | 4.7 [4.5-5.2] / 3.9 [3.8-4.1] |
| hits_phrase.p | 91 / 68 | 30,856,698 / 31,030,006 | +0.56% | 1088.0 / 1031.5 | -5.2% | 160.4 [158.8-163.4] / 153.6 [151.1-154.9] | 29.7 [28.4-30.5] / 31.7 [31.0-33.8] |
| hits_adv | 19 / 19 | 1,140,558 / 1,140,558 | +0.00% | 36.1 / 28.6 | -20.7% | 7.8 [7.5-8.2] / 6.7 [6.6-6.9] | 3.2 [3.1-3.4] / 3.0 [2.8-3.2] |
| hits_adv.p | 164 / 75 | 1,861,074 / 2,251,955 | +21.00% | 108.3 / 66.4 | -38.7% | 20.0 [19.9-20.5] / 15.8 [15.5-16.0] | 6.1 [5.7-6.3] / 6.5 [6.4-6.9] |
| hits_full | 37 / 36 | 27,601,853 / 27,634,018 | +0.12% | 395.5 / 385.6 | -2.5% | 82.6 [74.0-84.8] / 84.6 [74.1-86.8] | 20.6 [20.1-22.1] / 20.7 [20.1-22.2] |
| hits_full.p | 295 / 102 | 144,507,570 / 122,717,703 | -15.08% | 2956.5 / 2948.3 | -0.3% | 430.8 [422.7-433.4] / 451.6 [440.4-461.1] | 63.8 [63.1-65.2] / 70.6 [70.2-75.0] |

Wall times come from a scratch build with the race fix below, since the unfixed core aborts. Load average was about 3 on 32 cores.

`clickbench_10m.parquet` is synthetic. It has no CounterID or EventDate and no URL containing `google`, so those queries run on real ClickBench partitions.

#### Same work on both sides

- One binary, allocator, session, host loop, reader pool and `LocalFileDriver::read_at`. Reads and bytes are counted at the pread.
- The same bound filter and the same projected columns in file order. Every batch of either engine is executed to `RecursiveCanonical` inside the measured region, so output encodings do not matter.
- The old engine is configured as the DataFusion integration does: `IoLimits::nvme`, `expected_workers`, predicate timing, unordered.
- Rows: an order-independent hash of every row, equal for old, new and parquet-rs on all 21 cases with one worker, and for old and the race-fixed new engine with 8. The differential test compares ordered rows exactly: 4,000 files and 16,000 queries (6,298 selective, 404 refined to pages, 1,516 on other encodings).

#### Where the new engine is worse

Checked by comparing the read traces range by range (`target/logs/overlap.log`).

| Case | Excess | Cause | Where |
|---|---|---|---|
| hits_user, li_point | 545,091 and 294,945 bytes, one read each | Output column read before the filter finished. Before anything is measured `useful` is one half and a round trip is worth 4 MiB, so the first speculation is always taken | Core, policy stage 6 |
| cb_user, cb_range, hits_counter, hits_like, hits_full | 8 to 323 KB | Equal to `bytes_wasted`: gaps bridged under `MAX_GAP`, and speculation. Reads mostly fall | Core, coalescing |
| hits_counter.p, hits_adv.p | 602 and 382 KB | Bridged gaps for 36% and 54% fewer reads; on hits_counter.p also 70 KB read twice | Core, coalescing |
| hits_user.p | 14 reads, 610 KB, 1.4% instructions | The old engine reads a dictionary, finds the key absent and stops. Without that proof the new one was at 43 reads and +10% instructions. `membership.rs` supplies it, but the core declines it for many row groups | Design and core, see below |
| hits_like.p, hits_phrase.p, one, q1, q6 | 5 to 337 KB | A dictionary read as evidence is read again inside the whole-chunk leaf. Without `membership.rs`, q1, q6 and `one` read exactly the old bytes | Design |
| cb_full, cb_like (wall time) | 107% and 49% at 8 workers | 10 batches of up to 1M rows instead of 70 to 140. Instructions are equal | Core, `explore.rs` |
| li_full (wall time) | 14 to 16% | Same reads, bytes, batches and instructions. 30K page faults a run against 7K, and twice the peak memory. Not traced further | Probably core, lookahead memory |
| hits_user.p (wall time) | 123% at 8 workers, 5 ms | 1,382 voluntary switches a run against 300, and more dependent reads | Core, wakeups |

#### Core problems

1. **A race fails correct scans.** `Shared::run` in `resolve.rs` sets `slot.outcome` before it takes the reads lock. `drive` first sees the slot running elsewhere, then on its second pass sees it done, subscribes to nothing and returns "a cell needs its own value". `hits_adv` on the paged file with 8 workers failed after 1, 14 and 2 runs. Setting the outcome under the lock gave 4,500 runs without a failure.
2. **Batches ignore rows when a leaf is large.** A refine that costs nothing is declined unless the chunk exceeds `BATCH_BYTES` compressed, and a batch is never cut inside a leaf. Also refining chunks of more than 131,072 rows brought cb_full at 8 workers from +99% to +2% and cb_like from +44% to -2%. It also raised reads from 24 to 621 and from 19 to 741, against 437 and 301 for the old engine, so neighbouring pages then need coalescing. A chunk without a page index still cannot be split.
3. **Peak memory.** cb_full at 8 workers: 454 MB resident against 67 MB, from the same large batches.
4. **Evidence is charged in full** even when the same cell is an input of the leaves it guards, so dictionary evidence is declined when it would cost only a round trip.

#### Where the types do not fit

- **`Evidence::Index` cannot express "all values are in this set" without copying core rules.** `probe` returns a cell whose parser has no `ExecutionCtx` and no owned `Condition`, and `Condition` does not say whether it can fail. `membership.rs` therefore evaluates the expression itself, with its own null and fallibility handling. An `Evidence::Values(field -> Cell<ArrayRef>)` evaluated by the core would remove that.
- A whole-chunk leaf contains the dictionary's bytes, and nothing says that the two overlap.
- A scan needs the dtype and compiled conditions before it opens, so the host must resolve the footer cell. The core has no resolver outside a scan; the harness has its own.
- `decode` is not told whether it decodes for a filter or for output. The reader returns a `DictArray` when the dictionary is no longer than the selection. Expanding instead cost 27% more instructions on q1.
- A cell can say "no value" only by failing.
- As T3 found, nothing tells a pump that reads were registered.

#### Lines of code

1,020 lines, against about 8,950 non-test lines in the parts of `scandal-parquet` that do the same job: builder, lazy format, refinement, leaves, page streams, caches, statistics. That part also covers nested columns, sorted probes and shredded data, so the ratio flatters the new reader. Page decoding is shared and not counted. The core is 3,612 lines.

#### Changes to `scandal-parquet`

Wider visibility in `chunk.rs`, `pages/array_reader.rs`, `pages/dict.rs`, `pages/vortex_page/{mod,decode}.rs` and `stats/mod.rs`. New `FastPageDecompressor::page_head`. `append_dict_codes` in `dict_array.rs` takes a slice and a mask instead of a plan. Its tests and those of `scandal-next` pass.

#### Commands

```sh
export CARGO_NET_OFFLINE=true CARGO_TARGET_DIR=/mnt/nvme/scandal-next-parquet/target
SCANDAL_SEED=5000 SCANDAL_CASE_COUNT=4000 cargo test -p scandal-next-parquet --test differential -- --nocapture
CARGO_PROFILE_RELEASE_DEBUG=line-tables-only cargo build --release -p scandal-next-parquet -p scandal-next-compare --examples --bins
H=/mnt/nvme/clickbench_partitioned/parquet
target/release/examples/rewrite target/data/hits_paged.parquet 8192 index WatchID,EventTime,EventDate,CounterID,RegionID,UserID,URL,IsRefresh,SearchPhrase,AdvEngineID $H/hits_0.parquet $H/hits_1.parquet $H/hits_42.parquet $H/hits_57.parquet
C=target/release/compare
$C FILE CASE --engine old,new,arrow --check       # rows
$C FILE CASE --engine new --trace                 # reads and bytes
$C FILE CASE --workers 8 --io 8 --reps 15         # wall time, engines alternate
valgrind --tool=callgrind --collect-atstart=no --toggle-collect='compare::once' $C FILE CASE --engine new
$C target/data/hits_paged.parquet hits_adv --engine new --workers 8 --io 8 --reps 1500   # the race
```

Files and cases are in `target/tools/list`, logs in `target/logs`, the scratch copy with the two trial changes in `target/race/src` (`BY_ROWS=1` enables the second).

#### Not run

- `perf stat`: `perf_event_paranoid` is 4. Callgrind counts user instructions of one run and takes the AVX2 paths, not AVX-512.
- Bloom filters: not implemented, and no file at hand has any. Object storage, cold cache, ordered output, limits and dynamic conditions on real files.
- The random test drives the scan from one thread, so it cannot find races.
- Nested columns, deletes and aggregates are out of scope. Reading a nested column fails with an error that names it, which is tested.

### T5

Twelve findings. 1: race in `resolve.rs` (fixed by T4). 2: `Recheck::excluded` is not clipped to its node, which loses rows. 3: deletes shifted for the whole file per batch, quadratic. 4: `open_conditions` subtracts the full proven set per child, quadratic. 5: resident zone tables are ignored when another field's table is not worth reading. 6: columns whose conditions are proven are still opened. 7: resident deletes do not avoid reads. 8: cells are outside the memory limit, with a fixed 64 MiB cache. 9: a codec panic strands the other workers. 10: deletes on a field are ignored and a short field panics. 11: a full `take_reads` can leave idle workers asleep. 12: the frontier is ordered by position only, not best bound first.

Type gaps: a chunk that describes its own pages; reads that depend on the surviving rows (DuckDB overflow strings); statistics and projection below a root field; plans whose row count is not known yet.

Simplify: delete `Proof.generation`; one retention policy instead of the cell cache and `Retainer`; one clipped path for exclusions.

### T7

Fixed T5 findings 2, 5, 6, 7, 8, 9, 10 and 11, the quadratic costs 3 and 4, and the T6 core problems 2, 3 and 4 and the early speculation. `a_chunk_that_describes_itself` still fails, for T8. T5 finding 12, frontier order, was not in scope.

**Gate as written (D10): not met.** Rows are equal on 21 of 21. Reads are equal or lower on 20 of 21 (cb_range 9 against 8). Excess bytes other than bridged gaps are zero or a dictionary read twice, except 31 KB on cb_user. Wall time of `li_full` is still 45% worse at 8 workers and 77% worse at 1.

#### What changed

- **Exclusions** (2, 3, 4, 7, 10). `Known::exclude` and `root_rows` are the only path from any evidence or delete to root rows. Deletes travel with a region and are clipped as it advances. Resident ones narrow before any column is read.
- **Memory** (8). The cell cache and `Retainer` are gone. Cells count against `Config.memory` and are evicted when the next task needs the room. The cost: a host can no longer keep parsed metadata between scans. That needs an owner at M4.
- **Panics** (9). The scan closes, wakes the others, and the next step returns the error.
- **Host contract** (11). `set_wake` takes `Fn(Wake)`, with `Wake::Step` and `Wake::Reads`. `Reads` is repeated while `take_reads` leaves some behind. The threaded oracle runs with 0 to 4 dedicated readers and hands out one token per wake, so a missing wake hangs it.
- **Batches.** Bounded by rows as well as bytes. A large leaf is divided on candidate rows, opened once, and all batches of a region register their reads in one wave. On cb_full that is 150 batches of at most 66,667 rows from 31 reads. `Codec::open` of the Parquet reader leaves a page compressed when one batch covers it.
- **Speculation.** One rule for output columns and for what a format calls likely, using the link estimate, then measurements, else 1 MiB for a round trip in place of 4 MiB. The prior share is reduced by what evidence already excluded.
- **Evidence** is charged only what it adds to the leaves it guards. Evidence bytes no longer count as runway.
- **Tests.** `tests/review*` are deleted. What was worth keeping is in `src/tests/{pruning,faults,host,cost}.rs`. The oracle has one implementation with three hosts: simulator, real threads and the naive reader.

Lines in `src` without tests: core 4,171 to 4,347 (+176), Parquet reader 1,020 to 1,033 (+13). Tests and examples included, about 1,900 fewer.

#### Correctness

| Check | Before | After |
|---|---|---|
| T5 regression tests | 5 of 17 | all but `a_chunk_that_describes_itself` |
| Unit tests, release and debug | | 32 pass, 1 fails (the same) |
| Oracle, simulator, 2 x 20,000 seeds | pass | pass |
| Oracle, real threads, 2 x 20,000 seeds | pass | pass |
| Parquet differential, 4,000 files | pass | pass; 6,304 selective queries, 401 refined to pages |
| 21 cases at 8 workers against parquet-rs | equal | equal |

Doubling, 1 worker: deletes 57, 242, 972 ms at 1M, 4M, 16M rows (16M was 6,934 ms). Groups 9, 37.5, 77, 336 ms at 4k, 16k, 32k, 128k.

Under a small memory limit the engine now drops and parses metadata again (3,501 of 20,000 cases, which use random limits). With 1 GiB it never does, which the oracle asserts.

#### 21 cases

Order in each cell: old engine / new before / new after. Bytes and gap are for one worker. "Other" is the excess after T7 that is not a bridged gap. Instructions are against the old engine. Milliseconds are median [quartiles], 9 runs at 1 worker and 15 at 8, warm cache. "Before" is 6259f78f with its host.

| Case | Reads | Old bytes | Excess before / after | Gap | Other | Instructions | ms, 1 worker | ms, 8 workers |
|---|---|---|---|---|---|---|---|---|
| one | 148 / 100 / 100 | 41,410,551 | +5,461 / +5,461 | 0 | +5,461 | -10.2% / -10.2% | 147.8 [145.0-149.3] / 141.3 [139.3-142.7] / 137.9 [135.5-139.1] | 26.1 [24.5-26.5] / 23.0 [22.6-23.8] / 23.2 [22.3-24.3] |
| q6 | 344 / 216 / 212 | 48,581,835 | +7,866 / +8,123 | 0 | +8,123 | -5.0% / -5.1% | 185.9 [180.8-188.0] / 181.5 [179.3-184.4] / 172.9 [167.1-177.7] | 31.9 [30.8-33.3] / 30.8 [29.9-31.6] / 28.8 [27.4-30.6] |
| q1 | 491 / 100 / 100 | 52,756,993 | +5,461 / +5,461 | 0 | +5,461 | -21.5% / -22.0% | 536.4 [533.3-561.0] / 532.8 [515.0-536.6] / 518.9 [500.0-523.8] | 77.9 [76.2-80.8] / 75.0 [73.3-80.8] / 74.0 [72.3-74.7] |
| li_full | 148 / 148 / 148 | 43,981,998 | +0 / +0 | 0 | +0 | +0.2% / +0.3% | 171.4 [165.7-178.5] / 307.8 [305.1-310.4] / 303.0 [300.3-307.9] | 33.6 [31.4-34.1] / 47.1 [45.6-49.4] / 48.7 [46.5-49.4] |
| li_point | 6 / 7 / 6 | 1,066,758 | +294,945 / +0 | 0 | +0 | -19.7% / -20.3% | 6.0 [5.8-6.7] / 5.8 [5.5-6.3] / 5.7 [5.4-6.5] | 6.2 [5.8-6.7] / 6.2 [5.9-6.6] / 6.2 [5.9-6.6] |
| cb_range | 8 / 9 / 9 | 677,590 | +8,375 / +34,008 | 34,008 | +0 | -22.1% / -22.0% | 5.7 [5.4-6.0] / 5.2 [4.8-5.5] / 5.2 [4.6-5.4] | 4.9 [4.6-5.2] / 4.6 [4.3-4.8] / 4.6 [4.4-4.9] |
| cb_user | 331 / 300 / 327 | 6,849,759 | +64,066 / +64,066 | 32,944 | +31,122 | -3.8% / -3.7% | 105.8 [105.1-108.1] / 96.7 [95.3-98.7] / 96.4 [93.5-99.2] | 18.3 [17.9-19.2] / 16.7 [15.7-17.5] / 16.6 [16.1-17.9] |
| cb_like | 151 / 20 / 21 | 18,549,428 | -1,251,960 / -1,251,960 | 0 | -1,251,960 | -0.1% / +2.2% | 618.4 [585.0-633.2] / 604.0 [596.0-638.3] / 581.7 [566.3-594.2] | 90.6 [89.6-91.8] / 137.7 [132.4-147.5] / 81.8 [79.3-85.3] |
| cb_full | 252 / 27 / 31 | 22,354,519 | -5,392 / -5,392 | 0 | -5,392 | -0.8% / +0.5% | 306.7 [303.5-313.3] / 347.3 [342.1-367.4] / 292.5 [290.0-296.6] | 46.1 [45.5-46.9] / 83.9 [76.9-94.1] / 45.5 [44.5-46.3] |
| hits_counter | 22 / 20 / 20 | 19,109,849 | +41,997 / +41,997 | 41,997 | +0 | -8.8% / -8.8% | 80.0 [76.5-81.0] / 77.6 [75.4-80.7] / 73.7 [69.1-77.6] | 27.6 [25.6-28.5] / 24.1 [22.9-25.2] / 24.4 [23.2-25.8] |
| hits_counter.p | 96 / 61 / 57 | 22,299,994 | +601,763 / +342,256 | 342,163 | +93 | -4.9% / -5.4% | 113.1 [108.4-114.5] / 118.1 [116.3-119.5] / 111.9 [110.9-114.7] | 20.7 [20.0-21.6] / 24.6 [23.1-25.6] / 24.2 [23.0-25.1] |
| hits_user | 6 / 7 / 6 | 1,859,429 | +545,942 / +0 | 0 | +0 | -22.5% / -22.8% | 6.2 [5.7-6.3] / 5.5 [5.2-5.9] / 5.2 [5.0-5.5] | 4.5 [4.3-4.6] / 4.2 [4.0-4.4] / 4.2 [3.8-4.6] |
| hits_user.p | 24 / 37 / 24 | 5,670,205 | +610,362 / +0 | 0 | +0 | +0.5% / -22.5% | 8.7 [8.5-9.0] / 11.6 [10.8-12.9] / 9.9 [9.3-10.8] | 4.5 [4.1-4.8] / 9.5 [8.0-10.3] / 4.6 [4.3-5.0] |
| hits_like | 18 / 17 / 17 | 19,976,111 | +14,466 / +14,466 | 14,466 | +0 | -4.3% / -4.3% | 98.9 [90.6-99.7] / 91.7 [86.7-94.2] / 87.0 [84.0-93.2] | 22.6 [21.4-25.9] / 27.5 [26.7-36.7] / 26.2 [25.2-35.7] |
| hits_like.p | 196 / 75 / 78 | 92,677,686 | +336,660 / +345,543 | 38,837 | +306,706 | +0.2% / +0.2% | 533.5 [531.8-551.9] / 562.4 [544.8-569.5] / 531.1 [518.2-557.7] | 78.4 [77.8-82.5] / 83.1 [80.4-86.0] / 80.9 [79.8-83.3] |
| hits_phrase | 19 / 19 / 19 | 2,407,308 | +0 / +0 | 0 | +0 | -31.6% / -32.0% | 15.1 [13.6-15.5] / 12.4 [11.8-12.7] / 12.0 [11.6-12.4] | 5.3 [4.7-5.9] / 3.9 [3.7-4.2] / 4.1 [3.9-4.3] |
| hits_phrase.p | 91 / 68 / 68 | 30,856,698 | +173,308 / +173,308 | 0 | +173,308 | -5.1% / -5.2% | 166.3 [158.2-175.2] / 157.5 [152.3-160.4] / 160.4 [156.1-162.9] | 29.6 [28.7-30.9] / 35.9 [35.7-36.6] / 35.1 [34.5-35.4] |
| hits_adv | 19 / 19 / 19 | 1,140,558 | +0 / +0 | 0 | +0 | -20.7% / -20.7% | 8.1 [7.8-8.4] / 7.4 [7.0-7.9] / 7.1 [7.0-7.5] | 3.1 [3.0-3.3] / 2.8 [2.7-3.3] / 3.1 [3.0-3.4] |
| hits_adv.p | 164 / 73 / 78 | 1,861,074 | +382,373 / +382,172 | 279,155 | +103,017 | -38.5% / -38.4% | 22.1 [21.9-23.1] / 17.1 [16.5-17.5] / 16.6 [16.1-16.8] | 6.1 [5.8-6.3] / 6.4 [6.0-6.8] / 6.1 [5.8-6.3] |
| hits_full | 37 / 36 / 36 | 27,601,853 | +32,165 / +32,165 | 32,165 | +0 | -2.5% / -2.5% | 87.8 [82.7-90.2] / 86.8 [85.5-95.5] / 86.7 [85.0-97.3] | 22.3 [21.1-23.8] / 24.5 [21.6-25.6] / 21.3 [19.6-23.5] |
| hits_full.p | 295 / 101 / 104 | 144,507,570 | -21,772,440 / -21,789,867 | 0 | -21,789,867 | -0.3% / -0.3% | 455.1 [451.4-469.5] / 516.1 [502.2-528.0] / 478.0 [474.5-492.6] | 69.9 [68.2-73.2] / 72.7 [71.7-77.4] / 71.8 [68.7-75.7] |

Peak resident at 8 workers, median of 3, old / before / after: cb_full 61 / 315 / 65 MB, li_full 87 / 82 / 83 MB.

- **Other excess.** one, q6, q1, hits_like.p, hits_phrase.p and hits_adv.p: a dictionary read as evidence and again inside its leaf (T8). cb_user: four speculative reads of about 10 KB each in the first regions, before the filter has shown that it is selective. Each is far below the worth of a round trip, so the rule takes them.
- **li_full.** Same reads, bytes, batches and instructions. Most of it is glibc giving memory back and faulting it in again. With `MALLOC_MMAP_THRESHOLD_=1000000000 MALLOC_TRIM_THRESHOLD_=100000000000` it is +15% at both 1 and 8 workers. The remaining 15% was not traced.
- **Also slower than the old engine at 8 workers:** hits_phrase.p +19%, hits_counter.p +17%, hits_like +16%. All three were 19 to 22% before.
- **Instructions** rose 2.3% on cb_like and 1.3% on cb_full, for 15 times as many batches.

#### Lookahead study, held-out seeds

Times of the adaptive runs changed by -3% to +2% in every one of the 20 cells, with and without an estimate. Wasted bytes did not change.

| | Before | After |
|---|---|---|
| No estimate, within 1.15 of the best fixed window, by median / worst seed | 16 / 10 | 17 / 8 |
| Correct estimate | 19 / 14 | 18 / 13 |
| Changing link, no estimate | 16 / 8 | 16 / 7 |
| Changing link, correct estimate | 19 / 13 | 19 / 14 |

The ratios moved mostly because the fixed windows they are divided by changed, not the adaptive runs. The best fixed window is 15% faster than before on "selective filter, slow" and 9% faster on "object", and 75% slower on "ordered limit, object". The cell lost with a correct estimate is "selective filter, slow": 0.99 to 1.16, at 1% less time.

#### Resident scaling: worse in places

Two runs each, median ms before / after. The rest is within noise or up to 5% slower.

| Rows per group, page | Threads | Before | After |
|---|---|---|---|
| 1K, 1K | 8 | 307, 316 | 360, 357 |
| 1K, 1K | 32 | 440, 500 | 569, 541 |
| 1K, 1K ordered | 32 | 645, 665 | 515, 636 |
| 8K, 8K | 32 | 65, 67 | 75, 76 |
| 128K, 16K | 8 | 35, 36 | 36, 35 |
| 128K, 1K | 1 | 239, 247 | 251, 242 |

Small regions on many threads cost about 15% more. At one thread it is about 3%, so most of it is contention. The cause was not isolated. T8 replaces the registry these leaves go through.

#### Goals that conflict

- **Worth of an unknown round trip.** With 256 KiB in place of 1 MiB, a selective filter without an estimate is 16% faster on NVMe and on the slow link and wastes 4.1 MB less, but 5% slower on the object store with a worst seed of 1.36. Kept 1 MiB (tuning seeds). A host that supplies an estimate avoids the choice.
- **Batch size.** Parts of 32K rows were slower than 64K on li_full, hits_full and cb_like, because decoding skips from the start of the page. So a leaf under 128K rows is not divided.
- **Gaps.** hits_adv.p reads 279 KB of gaps, 15% of its bytes, for 78 reads against 164.

#### Not run

`perf`, cold cache, object storage, ordered output or limits on real files, Loom. The bytes and reads are from one run; lookahead follows the clock, so reads vary by a few.

### T9

T8 decisions 4 and 5 and the addressing part of 6 are in. Rows are equal on 21 of 21 cases. No dictionary is read twice any more. Excess other than bridged gaps is left on 4 cases, and none of it is a dictionary. `one` got slower, for a reason that was not found.

#### What changed

- **Bytes stated once.** The whole-chunk leaf takes `[Bytes(first data page .. end), Value(dictionary)]`. Evidence that a leaf or its `refine` also needs, directly or through a cell, is charged its round trip only.
- **`Evidence::Values`.** `Condition::prove_values` holds the null, fallibility, dynamic and nullable-ancestor rules. `Evidence::Index`, its trait and `membership.rs` are gone, and `Proof` has left the format API.
- **Null counts from above.** A zone table that counts no nulls now lets a dictionary below it prove a condition true (`Fact::NotNull`).
- **Addressing.** Evidence takes a `FieldPath`. Plans are built with constructors, and `Plan` and `Evidence` are `#[non_exhaustive]`.

**In files T10 owns:**

- `reads.rs`, `take()`: four lines that count `bytes_overlapping`.
- `resolve.rs`, `Wave::bytes`: adds the unread bytes of the values that leaves take, each cell once.

#### Where the spec was incomplete

- **Leaf size.** Decision 4 takes the dictionary out of the leaf's weight, but the scan also used that weight to decide how far to read ahead. A URL dictionary then filled the whole target, and the groups ran one after another: at 8 workers hits_like went from 26 to 77 ms and hits_phrase.p from 39 to 71. Reads, bytes and instructions showed nothing. Leaves now count the values they take when compared with a goal (`Slot::value_bytes`, `LeafRef.input_bytes`). `values_that_leaves_take_count_as_their_bytes` fails without that. The T10 rewrite must keep it.
- **`bytes_overlapping` proves little.** It is 0 in all 21 cases, the oracle and the differential test. But it only compares needs queued for the same read. The case it was meant for, a dictionary that has arrived before its chunk is registered, never shows. That was checked by comparing traces with the old engine.

#### Deviations

- The same dictionary is offered on the row group only, no longer on the refined pages too. So a file whose footer does not locate the dictionary has no `Values`.
- Dynamic conditions are not evaluated against `Values` again when they tighten. Zones are.
- `Plan::unopened` takes exact row counts until decision 7.
- `Inner.spans` stays, because it is in `reads.rs`.

#### Correctness

| Check | Result |
|---|---|
| Unit tests, release | 35 pass, `a_chunk_that_describes_itself` fails as expected |
| Oracle, simulator, 20,000 cases from seed 9,000,000 | pass |
| Oracle, real threads, 20,000 cases from seed 9,100,000 | pass |
| Parquet differential, 4,000 files | pass; 6,048 selective queries, 433 refined to pages |
| 21 cases against the old engine and parquet-rs, 1 and 8 workers | equal |

Wrong rules put in on purpose, and the oracle cases that fail (seeds from 7,000,000):

| Wrong rule | Failing cases |
|---|---|
| Nulls ignored | 682 of 20,000 |
| Missing null count taken as zero | 7 of 4,000 |
| Fallible conditions evaluated on values | 207 of 4,000 |
| True if any entry passes | 736 of 4,000 |
| False if any entry fails | 927 of 4,000 |
| True kept for dynamic conditions | 31 of 4,000 |
| Nullable root ignored | 0 of 20,000 |

The toy format has no nullable root, so the oracle cannot see the last one. The unit test `values_decide_only_what_holds_for_all_rows` does.

#### 21 cases

Order: old engine / ccd34af6 / now. Bytes and gap are for one worker and one run. Milliseconds are medians of 12 with glibc trimming off, then by default (D13). The machine was shared, so differences below about 10% mean little.

| Case | Reads | Excess before / after | Gap | Other | Instructions, M | ms, 1 worker | ms, 8 workers | default, 1 | default, 8 |
|---|---|---|---|---|---|---|---|---|---|
| one | 148 / 100 / 108 | +5,461 / +0 | 0 | +0 | 1013.4 / 909.8 / 915.9 | 143.4 / 134.1 / 150.5 | 25.0 / 25.0 / 25.5 | 146.1 / 133.8 / 172.4 | 25.6 / 23.4 / 34.0 |
| q6 | 344 / 218 / 224 | +8,123 / +0 | 0 | +0 | 1122.6 / 1065.5 / 1052.8 | 174.0 / 171.1 / 179.3 | 31.0 / 30.5 / 30.8 | 177.9 / 171.4 / 207.4 | 33.0 / 28.5 / 38.8 |
| q1 | 491 / 100 / 108 | +5,461 / +0 | 0 | +0 | 2085.7 / 1632.0 / 1612.2 | 283.6 / 310.6 / 327.9 | 47.3 / 51.7 / 52.6 | 471.5 / 463.3 / 445.2 | 80.2 / 81.3 / 71.7 |
| li_full | 148 / 148 / 148 | +0 / +0 | 0 | +0 | 1177.1 / 1180.6 / 1184.0 | 161.1 / 179.3 / 210.5 | 27.7 / 31.2 / 32.0 | 165.8 / 291.3 / 285.8 | 32.9 / 49.0 / 47.4 |
| li_point | 6 / 6 / 6 | +0 / +0 | 0 | +0 | 36.3 / 29.0 / 28.9 | 5.7 / 5.7 / 5.2 | 6.2 / 6.3 / 6.3 | 6.5 / 6.3 / 6.4 | 6.9 / 6.7 / 6.7 |
| cb_range | 8 / 9 / 9 | +34,008 / +34,008 | 34,008 | +0 | 35.1 / 27.4 / 27.4 | 5.5 / 5.0 / 5.0 | 5.0 / 4.3 / 4.2 | 5.8 / 5.2 / 5.2 | 5.6 / 4.8 / 4.8 |
| cb_user | 331 / 327 / 327 | +64,066 / +64,066 | 32,944 | +31,122 | 790.9 / 761.5 / 761.6 | 104.7 / 94.8 / 96.0 | 18.6 / 18.5 / 18.2 | 104.6 / 94.3 / 95.0 | 18.7 / 17.9 / 17.7 |
| cb_like | 151 / 21 / 21 | -1,251,960 / -1,251,960 | 0 | -1,251,960 | 5041.3 / 5151.3 / 5167.0 | 566.0 / 561.0 / 553.7 | 88.1 / 82.8 / 78.4 | 576.6 / 559.2 / 554.7 | 87.8 / 83.5 / 78.3 |
| cb_full | 252 / 31 / 31 | -5,392 / -5,392 | 0 | -5,392 | 2763.1 / 2777.4 / 2777.7 | 292.1 / 287.6 / 287.9 | 44.9 / 42.1 / 42.2 | 297.0 / 287.1 / 289.3 | 48.7 / 45.1 / 43.9 |
| hits_counter | 22 / 20 / 20 | +41,997 / +41,997 | 41,997 | +0 | 363.2 / 331.4 / 331.5 | 68.6 / 63.3 / 74.0 | 25.8 / 23.5 / 23.9 | 74.6 / 71.3 / 77.2 | 28.5 / 25.7 / 24.7 |
| hits_counter.p | 96 / 57 / 50 | +342,256 / +343,744 | 343,744 | +0 | 702.3 / 663.6 / 663.6 | 100.5 / 110.1 / 105.1 | 21.2 / 25.5 / 28.9 | 102.0 / 111.1 / 110.4 | 22.9 / 26.2 / 25.6 |
| hits_user | 6 / 6 / 6 | +0 / +0 | 0 | +0 | 30.3 / 23.4 / 23.4 | 5.5 / 4.8 / 4.7 | 4.5 / 4.3 / 4.2 | 5.9 / 5.1 / 5.1 | 4.5 / 4.5 / 4.3 |
| hits_user.p | 24 / 24 / 24 | +0 / +0 | 0 | +0 | 33.6 / 26.0 / 25.2 | 8.4 / 9.9 / 8.5 | 4.8 / 5.5 / 4.0 | 8.6 / 10.2 / 9.2 | 5.4 / 5.4 / 4.3 |
| hits_like | 18 / 17 / 17 | +14,466 / +14,466 | 14,466 | +0 | 440.9 / 422.2 / 426.2 | 88.6 / 85.7 / 91.9 | 22.5 / 25.5 / 27.9 | 89.9 / 85.2 / 90.8 | 24.6 / 26.0 / 26.2 |
| hits_like.p | 196 / 78 / 71 | +345,543 / +130,140 | 83,661 | +46,479 | 3419.0 / 3426.2 / 3427.3 | 520.5 / 515.8 / 526.1 | 76.7 / 79.1 / 86.2 | 518.6 / 524.5 / 521.4 | 77.5 / 80.7 / 85.4 |
| hits_phrase | 19 / 19 / 19 | +0 / +0 | 0 | +0 | 79.1 / 53.8 / 54.0 | 13.6 / 10.6 / 10.8 | 5.0 / 4.4 / 4.0 | 14.3 / 11.6 / 12.2 | 6.0 / 4.9 / 4.8 |
| hits_phrase.p | 91 / 68 / 75 | +173,308 / +81,920 | 0 | +81,920 | 1087.9 / 1031.6 / 1039.5 | 158.8 / 146.9 / 155.6 | 30.9 / 34.7 / 38.2 | 160.0 / 152.2 / 157.9 | 30.4 / 38.4 / 43.3 |
| hits_adv | 19 / 19 / 19 | +0 / +0 | 0 | +0 | 36.1 / 28.7 / 28.7 | 7.6 / 6.5 / 6.3 | 3.2 / 3.0 / 3.2 | 7.7 / 6.8 / 6.8 | 3.4 / 3.2 / 3.3 |
| hits_adv.p | 164 / 78 / 75 | +382,172 / +390,608 | 287,704 | +102,904 | 108.3 / 66.7 / 67.1 | 19.8 / 15.5 / 16.1 | 5.3 / 6.0 / 6.4 | 20.3 / 15.9 / 16.3 | 6.5 / 6.6 / 6.7 |
| hits_full | 37 / 36 / 36 | +32,165 / +32,165 | 32,165 | +0 | 395.5 / 385.7 / 390.9 | 72.0 / 80.0 / 89.4 | 24.2 / 24.8 / 22.1 | 75.5 / 80.0 / 89.5 | 25.2 / 25.0 / 25.6 |
| hits_full.p | 295 / 104 / 102 | -21,789,867 / -21,789,867 | 0 | -21,789,867 | 2956.5 / 2947.9 / 2983.0 | 443.8 / 484.3 / 485.1 | 67.5 / 76.7 / 74.0 | 437.2 / 478.0 / 481.6 | 71.3 / 71.6 / 74.0 |

**Excess that is not a gap:**

- cb_user, 31,122: the four early speculative reads that T7 describes, unchanged.
- hits_like.p 46,479, hits_phrase.p 81,920, hits_adv.p 102,904: pages of an output column in chunks that were read whole. Refining is weighed before the filter has run, so it appears to save nothing. T7 took all of this for dictionaries. It is stage 3 policy and was left alone.

#### What got worse

- **`one`.** 1 worker: 134 to 150 ms with trimming off, 134 to 172 by default. 8 workers: unchanged with trimming off, 23 to 34 by default. q6 shows the same by default (171 to 207, 29 to 39). It came with decision 4. Two explanations were tested and neither holds:
  - Dictionaries kept in memory. With `Config.memory` at 8 MiB instead of 1 GiB, memory and page faults fall and the time does not.
  - `PageBufferPool::take_best_fit` in `scandal-parquet` grows a recycled buffer with `reserve`, which copies its stale contents. It now does so 98 times on `one`, against 3, and explains most of the extra instructions on `one` and hits_full. Allocating afresh does not change the time.
- **Peak memory.** Dictionaries are cells now and stay until the limit needs the room. Peak resident, 1 worker, 9 scans in one process, before / after in MB: one 33 / 120, q1 59 / 94, li_full 93 / 122, hits_full 54 / 90, hits_like 65 / 90, cb_full 36 / 49. A scan could let go of a dictionary once it has passed the last row that uses it.
- **Instructions** rose by up to 1.4% (hits_full).
- **8 workers, trimming off:** hits_counter.p +13%, hits_phrase.p +10%, hits_like +10%, hits_like.p +9%. All four were already slower than the old engine. This is close to the noise.
- **1 worker, trimming off:** li_full +17% and +16% in two sessions and about equal in a third, hits_full +12%, 4% and -8%, hits_counter +17% in the one session it ran. Not explained.

#### Pages per chunk, for decisions 2 and 3

`inspect --pages FILE...` walks the page headers of every chunk.

| File | Columns | Data pages per chunk: min / median / max | Rows per page: p10 / median / p90 | Offset index |
|---|---|---|---|---|
| hits_0 | 105 | 1 / 1 / 1 | 16,960 / 122,880 / 122,880 | no |
| hits_1, 25, 50, 75, 99 | 105 | 1 / 1 / 1 | 16,196 / 122,880 / 122,880 | no |
| clickbench_10m, 4 columns | 4 | 50 / 50 / 50 | 20,480 / 20,480 / 20,480 | yes |
| clickbench_10m, SearchPhrase | 1 | 49 / 49 / 49 | 20,480 / 20,480 / 20,480 | yes |
| lineitem, all but l_comment | 15 | 6 / 6 / 6 | 20,480 / 20,480 / 20,480 | yes |
| lineitem, l_comment | 1 | 6 / 7 / 7 | 6,144 / 20,480 / 20,480 | yes |

Every column of a hits file has the same numbers. The short pages are those of the last row group.

**`Codec::split` would not matter for these files.** The files without an offset index have one page per chunk, so there is nothing to split. The files with many pages have an offset index, and `refine` already gives their pages. By the test in T8 it should wait. A file with many pages and no offset index would change that, and none of these is one. DuckDB overflow blocks are a separate reason and were not looked at.

#### Net lines

Core `src` +206, of which about 45 are a unit test in `condition.rs`. Parquet `src` -73. Tests +101. `examples/inspect.rs` +60. In all +294.

#### Not run

Lookahead study, resident scaling, debug-build tests, cold cache, object storage, Loom. Only 6 of the 100 hits files were walked. The old code was not run with `bytes_overlapping`.

### T10

**Decision 1 of T8 is built, with the hook for resident bytes. When the host lends what it has in memory, 32 threads are within 1.3 to 2.1x of the direct loop with the same batches. When it answers reads from memory instead, they are at 3.3 to 5.9x, and two layouts are still slower on 32 threads than on 8.** The registry was the limit for large groups only. Small groups were limited by one exploring task and by batches of one region, which T8 does not mention.

#### Where the time went at ccd34af6

Milliseconds of wall time per thread, unordered. The instrumentation adds up to 50% on 1K groups.

| Group, page rows | Threads | Wall | Registry held | Registry wait | Scan lock held | Scan lock wait | Explore | Allocation | Open and decode | Idle | Direct |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 128K, 16K | 1 | 121 | 4.9 | 0.3 | 2.2 | 0.2 | 5.0 | 5.8 | 94 | 0 | 81 |
| 128K, 16K | 32 | 63 | 2.6 | 51 | 0.4 | 0.3 | 0.5 | 0.6 | 6.2 | 0.4 | 7.5 |
| 128K, 1K | 1 | 281 | 56 | 0.3 | 2.2 | 0.2 | 34 | 55 | 105 | 0 | 104 |
| 128K, 1K | 32 | 364 | 8.0 | 336 | 0.4 | 0.1 | 2.2 | 5.0 | 8.0 | 1.1 | 9 |
| 8K, 8K | 1 | 126 | 8.2 | 0.5 | 3.1 | 0.4 | 13 | 13 | 75 | 0 | 81 |
| 8K, 8K | 32 | 105 | 1.3 | 2.1 | 0.6 | 0.5 | 1.0 | 1.1 | 5.2 | 89 | 6 |
| 1K, 1K | 1 | 472 | 59 | 3.8 | 21 | 3.2 | 87 | 104 | 104 | 0 | 156 |
| 1K, 1K | 32 | 776 | 9.8 | 15 | 4.6 | 3.0 | 7.2 | 8.2 | 6.5 | 689 | 12 |

- **Array of 64 registries, 32 threads:** 128K, 16K 69 to 33 ms; 128K, 1K 365 to 152; 8K 114 to 105; 1K 807 to 767. By T8's own test (1K above five times direct) the registry was not the whole answer.
- **Most of the wait is handoff, not work.** At 128K, 16K and 32 threads the registry is held for less than half of the wall time. Spinning instead of parking gave 69 to 46 ms.
- **Doubt 1, decoding long after arrival: no.** With a lookahead of one byte one thread takes 126 ms against 122. What costs is opening all four columns before decoding any: the direct loop goes from 83 to 93 ms if it does the same.
- **Doubt 2, the scan lock: not at first.** It became the largest wait once the others were gone: 43 of 60 ms at 8K and 32 threads.

#### Scaling

Median ms over three interleaved runs of nine, load 3 to 20 (the 20 was at the start of the first). `Lends` uses `set_resident`. The three medians were mostly within 5% of each other, and within 12% in the worst case, 1K at 32 threads before. Ratios are to a direct loop over the same batches.

| Group, page rows | Threads | Before | After, reads | After, lends | Before, ordered | After, ordered reads |
|---|---|---|---|---|---|---|
| 128K, 16K | 1 | 108 (1.43) | 97 (1.28) | 94 (1.15) | 107 (1.43) | 97 (1.28) |
| | 8 | 36 (3.1) | 26 (2.3) | 16 (1.3) | 40 (3.4) | 32 (2.7) |
| | 32 | 56 (9.1) | 32 (5.4) | 13 (1.5) | 60 (9.6) | 43 (7.3) |
| 128K, 1K | 1 | 247 (2.5) | 207 (2.2) | 191 (1.9) | 246 (2.5) | 205 (2.2) |
| | 8 | 234 (16) | 82 (5.7) | 60 (3.8) | 243 (16) | 91 (6.2) |
| | 32 | 301 (38) | 56 (4.7) | 29 (2.0) | 311 (41) | 61 (5.5) |
| 8K, 8K | 1 | 114 (1.38) | 116 (1.41) | 113 (1.29) | 114 (1.42) | 116 (1.41) |
| | 8 | 66 (5.8) | 26 (2.4) | 16 (1.4) | 68 (6.0) | 28 (2.7) |
| | 32 | 92 (17) | 32 (3.3) | 19 (1.3) | 99 (18) | 40 (4.2) |
| 1K, 1K | 1 | 320 (3.1) | 264 (2.8) | 252 (2.4) | 319 (3.1) | 262 (2.8) |
| | 8 | 366 (22) | 71 (5.5) | 40 (2.8) | 378 (22) | 76 (5.8) |
| | 32 | 523 (45) | 62 (5.9) | 32 (2.1) | 549 (43) | 67 (6.1) |

- **The ratios flatter larger batches.** Lending cuts batches of 32K rows, and at 32 threads the direct loop is itself slower with them (15 ms against 5.5 at 8K). Against the fastest median of the direct loop with any batches, lending is at 2.2, 3.7, 3.5 and 3.0x.
- **Still slower on 32 threads than on 8:** reads at 128K, 16K (32 against 26 ms) and at 8K (32 against 26), both also when ordered. Lending at 8K is 19 against 16, where the direct loop goes from 12 to 15.5.
- **What is left with reads** is one registration, one `take_reads` and four `complete` calls per batch, all under one lock, and four to five scan lock sections. Spinning about 200 rounds before parking takes another 20% off at 128K, 16K. Not kept, because it burns cores that an engine sharing the host may need.

#### Built

- A slot is its own monitor and holds its delivered bytes. The registry holds runs, and `complete` hands out bytes after its lock is released.
- `Scan::set_resident`, T8's `Resident`. It is a setter and not a field of `Config`, so that no caller had to change.
- Columns are opened one at a time, right before they are decoded.
- Exploring in parallel: a claim leaves all but the first children to others. Small regions are joined into one batch. An exploring task has a goal of at least 256 KB.
- The lock section that ends a task claims the next. A worker that made its own batch ready runs it (unordered, no limit).
- Leaf sizes reach the ledger once per batch. One lock per leaf cost 128 against 44 ms at 128K, 1K and 32 threads as soon as exploring was parallel.

Skipped: evidence cells whose bytes the host lends are still charged a round trip in stage 2, because `evidence.rs` belongs to T9. `Inner.spans` is gone, so two leaves that name the same bytes read them twice, as decision 4 allows.

#### Verification

- Crate tests: only `a_chunk_that_describes_itself` fails, as before. `scandal-next-parquet` passes unchanged.
- Oracle: 20,000 cases in the simulator and 200,000 on real threads pass. Half of the cases now lend one, three or all of four spans.
- One assertion was narrowed. "Metadata is never parsed twice when there is room" failed in 34 of 100,000 threaded cases, all of those looked at with a limit, a cancellation or a failed read. A scan that closes drops its values while another thread is still in a step. On threads it now holds only for scans that run to their end; in the simulator it is unchanged.
- Loom, five models on the real slot and registry code: two batches and a completion (580 interleavings), a cancellation during a completion (4), the last user leaving while a read is queued or issued (7), two batches claiming one leaf (40), the idle check while a run is trimmed (26). At most three preemptions. Five planted bugs are each caught. Two models first explored a single interleaving and passed with a bug planted, so a model now fails if it explores only one. Drops of `Arc` and the scan lock are not modelled. The job in `ci.yml` does not run these yet.
- Two bugs found on the way. An idle check could miss a run that was being trimmed (threaded oracle, about 1 in 20,000). Bytes in flight for a cancelled batch left the runway at once, so a tightening top k read about 10% more for nothing (study; no test of correctness could see it).

Lookahead study, held-out seeds, cells within 1.15 by median / worst seed:

| | Before | After |
|---|---|---|
| No estimate | 17 / 8 | 16 / 8 |
| Correct estimate | 18 / 13 | 18 / 12 |
| Changing link, no estimate | 16 / 7 | 16 / 7 |
| Changing link, correct estimate | 19 / 14 | 19 / 14 |

The cell lost without an estimate is "full scan, object", from 1.14 to 1.15, with a better worst seed (1.68 to 1.52).

#### Worse

- One thread at 8K is 2% slower with reads (116 against 114 ms). The target of 1.3x at 16K pages is met (1.28), at 8K it is not (1.41).
- "Ordered limit, object" has a worse worst seed: 1.29 to 1.75 without an estimate, with a better median (1.00 to 0.97).
- A cancelled scan may work on for up to one batch joined from 64 small regions.
- 512 more lines of source and 232 of tests. `resolve.rs` is now 625 lines.

#### Not run

`perf` (`perf_event_paranoid` is 4), the 21 Parquet cases of T7 for time or bytes, lending from a real file, two scans at once, more than 32 threads.

### T12

`crates/scandal-next-duckdb` reads DuckDB files with no change to `crates/scandal-next/src`. All rows compared are equal. TPC-H scans cost about the same as with the current engine. Two things fit badly: a metadata chain is parsed again from the start for every block it reveals, which makes opening a wide table much slower, and table data has to sit in cells.

#### How it is expressed

- `open(object, table, session)` returns a cell of the plan. It needs the header, then the catalog root and the free list, then one metadata block at a time.
- A row group is a `structure` with zones and a lazy cell of deletes. A field is `unopened`, and its `refine` parses the segments of that column only. There is a zone per data segment, where the current reader has one per row group.
- A column is a `concat` of one leaf per data segment. Inputs are its block and the validity blocks that overlap it. The checksum covers a whole 256 KiB block, so a block is always read whole.
- A block with one user is plain bytes, a block with several is a cell. The free list of the file names the shared ones: 250 of 653 in the SF1 file.
- Opened values hold no lazy state. Dictionaries are decoded in `open`.
- A segment with overflow blocks is `unopened`. Its `refine` reads the segment's own block and yields a leaf per overflow block.
- Refused with an error: nested or unknown types anywhere in the catalog, also in other tables (a catalog entry cannot be skipped without a parser for it), and Zstd strings, reported only at decode. The current reader refuses both.

#### Correctness

- 2,000 generated files with 16,000 queries (release, seeds 1000 to 2999): rows equal in content and order to DuckDB's own Parquet export. 10 files were refused as Zstd. The files vary types, compression, nulls, deletes, block size and long strings.
- The content hash of every case below equals the current engine's: SF1 at 1 and 8 workers, the two generated files at 1.
- `a_chunk_that_describes_itself` in `scandal-next` fails, as T10 records. All other tests of the two format crates, `scandal-next` and `scandal-duckdb-format` pass.

#### Cases

Same binary, host loop, allocator and output for both engines, malloc settings of D13. Medians, old / new. `long` is 40,000 rows with strings of about 18 KB. `wide` is one of 200 columns in 2,000 row groups.

| Case | Rows | Reads | MB | Instructions, M | 1 worker, ms | 8 workers, ms |
|---|---|---|---|---|---|---|
| One column, one filter | 1,665,073 | 149 / 148 | 38.8 / 38.8 | 843 / 835 | 108 / 111 | 19.9 / 19.0 |
| Q6 | 114,160 | 197 / 193 | 51.4 / 51.4 | 1946 / 1805 | 263 / 238 | 44.2 / 39.2 |
| Q1 | 5,916,591 | 197 / 171 | 51.4 / 51.4 | 2697 / 2645 | 331 / 334 | 51.4 / 52.8 |
| Point lookup | 1 | 5 / 5 | 1.06 / 1.06 | 30.7 / 27.9 | 4.7 / 5.1 | 4.3 / 4.0 |
| Full scan | 6,001,215 | 198 / 198 | 51.7 / 51.7 | 1141 / 1140 | 137 / 140 | 21.5 / 22.7 |
| `l_comment LIKE` | 16,795 | 295 / 275 | 77.1 / 73.4 | 6575 / 6577 | 1251 / 1219 | 176 / 157 |
| `long`, one row | 1 | 1122 / 7 | 293.9 / 1.59 | 156 / 133 | 125 / 25 | 247 / 32 |
| `long`, 39 rows | 39 | 2723 / 46 | 713.6 / 11.8 | 377 / 109 | 300 / 25 | 608 / 26 |
| `long`, all | 40,000 | 2723 / 685 | 713.6 / 713.6 | 2120 / 2257 | 506 / 405 | 1129 / 213 |
| `wide`, one column | 4,096,000 | 635 / 615 | 166.2 / 164.1 | 1277 / 7797 | 200 / 763 | 121 / 709 |

- The machine was not idle (load 2.6 to 8), so wall differences of a few percent mean nothing. With default malloc settings the new engine is up to 15% slower at 1 worker (point lookup; Q1 11%, full scan 10%) and 15% faster on Q6.
- Callgrind counts moved between two runs for both engines (Q6 1420 / 1138, then 1946 / 1805) and nobody has found out why. The table has the later run, except `wide`. Do not compare its absolute counts with other sections, and do not lean on the Q6 ratio.
- Reads of `long`, all, vary from 451 to 685 between runs.
- Peak RSS, default malloc, 1 worker: `long`, all, 1391 / 703 MB; full scan 29 / 57 MB; `LIKE` 69 / 36 MB.

#### Overflow blocks: is `split` needed?

Not for bytes.

| | Overflow blocks as inputs of the segment | `refine` per segment |
|---|---|---|
| One row, 18 KB wanted | 293.9 MB | 1.59 MB |
| 39 rows, 0.72 MB wanted | 713.6 MB | 11.8 MB |

What `split` would still improve is work, not reads. The `refine` runs while exploring, so the block of every segment is read and all 5,448 fine nodes are explored before the other filters have been seen. Batches are cut by the size of strings that may be filtered out later: 913 to 1,359 batches for the full scan, with filters evaluated over about 30 rows at a time. One row costs 25 ms and 133 M instructions. So D15 can wait.

#### Where the types do not fit

1. **`Step::More` starts over.** A metadata chain reveals its next block only when the last one is parsed, so opening is quadratic in the length of the chain. On `wide` (19 blocks, 5 MB) opening takes 7.2 of 7.8 G instructions, about 0.55 s. The scan after it takes 0.53 G, against 1.28 G for the whole of the current engine. The current parser resumes a cursor; here there is nowhere to keep one. Either `More` carries a state to continue from, or the format chains cells of immutable parser states. The second needs no change to the engine but was not tried.
2. **`More` cannot name likely needs**, and a cell's `likely` is fixed before anything is read. The free list names every metadata block early, but the format cannot offer them, so opening takes a round trip per block of the chain.
3. **"Bytes with two users are a cell" against "no cell holds table data".** Columns share blocks and a checksum covers a block, so table data sits in cells and is kept up to the memory limit. The engine's peak on `long`, all, is 714 MB, because neighbouring leaves share overflow blocks.
4. **Structure inside the data.** Where the overflow blocks are is known only from the segment's own block, and `refine` while exploring is the only place to say so.
5. Cell identity is the allocation, so the file holds `OnceLock`s of cells and plans, as in the Parquet reader. They hold no parsed values.

With 16 KiB blocks, 17% of the bytes in the differential test were read twice. The one case traced was the engine: it bridged a gap between two reads, dropped the bridged bytes, and wanted them later. Not seen in files with 256 KiB blocks.

#### Lines and changes outside the crate

- New reader: 582 lines, tests 357. The comparable parts of `scandal-duckdb-format` (discovery, metadata, lazy, plan, stats, format, without tests) are 2,343. Not the same scope: the old ones include resource accounting and host-facing API. Both use the same parsers and decoders.
- `scandal-duckdb-format`: 275 lines added. Wider visibility, deletes of a row group parsed on request, the list of shared blocks from the free list, and string decoding divided so that overflow starts and dictionaries are available on their own.
- `scandal-next-compare`: `--table`, the DuckDB readers and the cases above.

#### Not run

A real object store, more than 8 workers, two scans at once, encrypted files, files of DuckDB 2.0, files with updates, Loom, `perf`, formatting and Clippy. HUGEINT, UUID, TIME and the TIMESTAMP variants other than microseconds are not in the differential test. That test steps on one thread, so threads are covered only by the hashes at 8 workers.

### T13

`crates/scandal-next-vortex` reads Vortex files: 428 lines in five files, `crates/scandal-next/src` unchanged. **No engine change was needed for correct results. The claim of no hidden state does not hold: the reader keeps memo tables of cells, because the core identifies a cell by its allocation. One case is worse than the current engine, Q6 with 21% more instructions, and only the core can fix it.**

Covered: postscript and footer, struct root, chunked, flat, zoned and dictionary layouts, nullable columns, file statistics. Legacy `vortex.stats` layouts are read without their statistics. A list in one flat layout works. A nested struct fails with an error when it is read, not before. List, list view, indexed and other layouts also fail with an error, as does a root that is no struct.

#### Results

Old / new. `lineitem_sf1` for the first six, `lineitem_sf1_orderkey` for the point lookup, `clickbench_10m`, then `wide_1k` and `wide_10k`. Reads and bytes: one worker that also reads, footer included. Instructions: callgrind, millions. Milliseconds: median, warm cache, D13 malloc settings, 11 runs with 4 reader threads for one worker and 25 with 8 for 8. Load was about 4 on 32 cores.

| Case | Reads | Bytes, old | New, extra | Instructions | | ms, 1 worker | ms, 8 workers |
|---|---|---|---|---|---|---|---|
| one column, one filter | 18 / 7 | 3,012,788 | 44 | 30.9 / 21.4 | -31% | 8.1 / 5.4 | 3.5 / 2.6 |
| Q6 | 28 / 13 | 3,396,140 | 60 | 67.5 / 81.5 | **+21%** | 13.2 / 14.1 | 6.2 / 5.4 |
| Q1 without l_tax | 166 / 101 | 17,642,080 | 260 | 295.3 / 283.7 | -4% | 62.4 / 54.3 | 16.3 / 12.2 |
| dictionary, `=` | 60 / 36 | 9,166,060 | 96 | 143.5 / 91.9 | -36% | 26.6 / 25.6 | 6.4 / 5.8 |
| dictionary, LIKE | 58 / 17 | 5,297,732 | 164 | 143.9 / 86.1 | -40% | 18.7 / 17.0 | 4.8 / 4.3 |
| full, five columns | 140 / 98 | 19,653,324 | 168 | 268.1 / 263.4 | -2% | 55.6 / 50.7 | 13.3 / 10.6 |
| point lookup | 6 / 6 | 192,524 | 0 | 18.0 / 6.1 | -66% | 3.2 / 2.0 | 3.6 / 2.6 |
| cb_range | 9 / 6 | 836,560 | 12 | 19.3 / 9.1 | -53% | 4.3 / 3.1 | 3.9 / 3.2 |
| cb_user | 253 / 163 | 33,012,864 | 360 | 68.7 / 52.9 | -23% | 20.9 / 17.7 | 6.7 / 5.9 |
| cb_like (URL) | 486 / 195 | 69,128,692 | 1,164 | 1420.1 / 1319.4 | -7% | 258.3 / 230.9 | 45.0 / 37.3 |
| cb_full | 176 / 103 | 23,758,148 | 292 | 192.9 / 186.7 | -3% | 40.5 / 33.4 | 9.8 / 7.2 |
| wide_1k, 3 columns | 5 / 5 | 261,912 | 0 | 59.8 / 14.7 | -75% | 10.9 / 3.6 | 11.6 / 4.1 |
| wide_1k, with a filter | 5 / 6 | 261,912 | 364 | 60.6 / 15.6 | -74% | 12.6 / 3.7 | 12.6 / 4.4 |
| wide_10k, 3 columns | 5 / 5 | 2,601,912 | 0 | 518.1 / 139.5 | -73% | 111.6 / 33.6 | 115.6 / 35.2 |
| wide_10k, with a filter | 5 / 6 | 2,601,912 | 364 | 521.7 / 144.7 | -72% | 126.1 / 29.1 | 122.6 / 27.1 |

- **Rows are equal** by hash in every case, with one worker and in five runs with 8. `lineitem_sf1` has no l_tax and no l_orderkey, hence the changed cases.
- **Differential test:** 4,300 random files and 17,200 queries equal the rows that were written, in order. 6,708 of the 16,000 queries of the larger run are selective. Files vary in chunk size, block size, dictionary size, nulls and compression. Swapping two statistics in the reader makes it fail.
- **Without the malloc settings the old engine looks far worse** (Q1 at one worker 195 against 54 ms, full scan 165 against 52). The table does not take credit for that.
- **The gain on wide files says little about the design.** 99% of the new reader's instructions on `wide_10k` are Vortex's own footer parser: 44% statistics of all columns, 26% the footer itself. Of the old engine's, 53% are `VortexFieldSource::cache_identity`, which visits every layout in the file. That is a fault of the old reader that it could fix.
- **32 workers are slower than 16** for the new engine: cb_full 6.5 to 12.1 ms (old 9.2 to 10.0), cb_like 24.9 to 27.1 (old 28.9 to 24.6), full scan 8.9 to 11.2 (old 11.4 to 11.4). See core problem 2.

#### Where filters run

- A codec leaves the array compressed when it opens it. `decode` slices and filters it, and does not decompress it. The core's filter then runs on the encoding.
- Dictionary values are decompressed once, in their cell. Codes of a run are joined and returned with the values as one `DictArray`, unless fewer rows are selected than there are values. Expanding always costs 2.4 times the instructions on `=` (219 against 92) and 17 times on LIKE (1,520 against 86). Without a filter on the dictionary the difference is below 1%.
- Leaving the values compressed changed no case by more than 1.3%, on dictionaries of two to four values.

#### Core problems

1. **A condition only ever sees compacted columns.** `Batch::evaluate` decodes the rows that are still candidates. After the first condition of Q6, the reader must therefore filter bit-packed values, which undoes the comparison on packed data. The old engine compares the whole block and combines the masks. A trial in `batch.rs`, since reverted, that evaluates on all rows when at least one in eight is a candidate brought Q6 to 57.8M, below the old 67.5M, with equal rows. It also raised cb_user from 52.9M to 73.6M, so the choice needs a measured cost in the ledger and not a constant. Conditions that can fail must keep the compacted form. A format cannot do this: `decode` must return the selected rows only, and does not know that they are for a filter.
2. **Only one task explores a Vortex file.** `Explore::split` divides `Concat` nodes only. The root of a Vortex file is a struct with the chunks inside each column. Found by reading; that it causes the slowdown at 32 workers is likely but not traced.
3. **Values of a dictionary can prove all or none, and are then forgotten.** The filter runs on the values again for each batch. This cost nothing here, but no file at hand has a large dictionary.

#### Where the types do not fit

- **Cells must be the same on each visit, and `Children` is called again on each visit.** So a reader has to remember every node that holds a cell. The reader has three such tables of `OnceLock`: columns, file statistics, and chunks that are not flat. This is filled lazily, not counted in any weight, and stays as long as the plan. `scandal-next-parquet` has one for its zone tables. Either the core keeps the children it has visited, or a cell gets a key, such as the span or an ordinal in the file. The second is better: it also works across scans.
- **Reads have no alignment.** Vortex segments state one. The harness asks for 64 bytes for Vortex files. Asking for none did not change instructions or time measurably here.
- **Evidence cannot fail.** The closure returns an `Option`, so a corrupt file statistic is dropped silently.
- **File statistics are a table with one zone.** This works, but the closure at the root must build it, with an execution context of its own. `Cell` parsers have none either.
- As in T6: the host must resolve the footer cell itself to learn the schema.
- Vortex caches its layout children inside the footer. That is also lazily filled state, but not the reader's.

#### Lines

428, against about 7,400 in the parts of `scandal-vortex` that do the same job (builder, format, lowerers, registry, splits, caches, leaves, statistics). 1,290 lines of statistics code in `zone_table.rs` and `stats/source/file.rs` are partly used by both and not counted. The old parts also cover nested columns, aggregates and sorted probes, so the ratio flatters the new reader.

#### Changes elsewhere

- `scandal-vortex`: `VortexZoneTable` with `new` and `proof_column`, and `path_stats` and `physical_column_stats` of `VortexFileZoneSource`, are public.
- `scandal-next-compare` picks the readers by file name, and has the Vortex cases. The random columns, predicates and scan loop of the differential test are in `scandal-next-parquet/tests/common`, which both readers use.

#### Commands

```sh
C=target/release/compare; D=/home/ngates/git/scandal/target/bench-data
cargo build --release -p scandal-next-compare
$C $D/lineitem_sf1.vortex q6 --check
$C $D/lineitem_sf1.vortex q6 --workers 8 --io 8 --reps 25
SCANDAL_SEED=1000 SCANDAL_CASE_COUNT=4000 cargo test --release -p scandal-next-vortex --test differential -- --nocapture
```

`target/ir.sh`, `target/check.sh` and `target/bench13.py` run all cases.

#### Not run

`perf` (`perf_event_paranoid` is 4); callgrind takes the AVX2 paths, not AVX-512. Debug builds, cold cache, object storage, a link estimate (D14), ordered output or limits on the real files, dynamic conditions, peak memory, large dictionaries. No test covers a nullable root, a root that is no struct, legacy statistics layouts, or a corrupt file. The random test drives a scan from one thread.
### T11

Base 81dcf95e. Reads and bytes are for one worker and 4 reads at once unless stated.

#### Causes and fixes

1. **`cb_user`.** Of 724,394 extra bytes, 685,136 were gaps read along with their neighbours, and 39,258 other waste. Speculation was the small part. Two UserID pages 62,597 bytes apart are now registered at the same moment, and passed the fixed gap rule (64 KB, gaps at most half) by a hair. A gap may now cost no more than a round trip is worth (extra bytes down to 301,424). The rest came from the first wave, where unmeasured consumption made a round trip look worth 300 KB. Consumption now starts at 0.3 bytes per ns and worker. Result: 6,849,759 bytes, equal to the old engine, in 327 to 329 reads against 331.
2. **`li_full`. Improved in wall time, cause not proven.** The reader returned codes with a `DictArray` for every chunk that is all dictionary, and whoever used the column expanded them later. Fixed-width columns now expand page by page, as in the old reader. The gap to the old engine closed in the one timing taken (below). The explanation tried first, that the codes had left the cache, does not hold: see the counts below. This change needs a timing on a quiet machine. `target/tools/compare.t11` has it, and `compare.t11dict` is the same code without it.
3. **Shared values.** The address of a cell is its identity, so a value whose cell only the scan still holds can never be asked for again. `trim` lets go of those, looking at two kept cells for each one made. The Parquet reader kept the cells of all row groups for the life of the file, and now shares them only while a plan holds them. No new state in the core. Dropping values without this test (no kept list at all) failed 349 of 4,000 oracle cases and read up to 1.06 MB more.
4. **D14.** `Config.link` is a `LinkEstimate`, with `LOCAL_DISK` (100 us, 3 GB/s) and `OBJECT_STORE` (30 ms, 1 GB/s). The rules for a missing estimate are gone. These figures are chosen, not measured.
5. **Loom.** The job in `ci.yml` runs the five models, and `check-loom-log.sh` takes the modules to look for. Run locally with the `ci` profile: 580, 40, 26, 7 and 4 interleavings. The workflow itself has not run.
6. **Nullable root.** The toy can make its root nullable, for the naive host only, because `Scan::open` refuses such a root. Of 20,000 cases: 0 fail with the right rule, 177 with the values rule that ignores the root (0 before), 712 when null counts are trusted under it.

#### Callgrind, one worker, whole process, simulated 1 MiB last-level cache

Millions of instructions / last-level misses.

| Case | Old | New at 81dcf95e | Now without item 2 | Now |
|---|---|---|---|---|
| li_full | 1,185 / 8.04 | 1,191 / 9.13 | 1,188 / 9.10 | 1,216 / 9.07 |
| q6 | 1,147 / 5.66 | 1,064 / 5.40 | 1,077 / 5.62 | 1,176 / 7.07 |
| q1 | 2,093 / 14.93 | - | 1,581 / 15.86 | 2,013 / 13.27 |
| one | 1,021 / 5.38 | - | 918 / 5.13 | 904 / 4.90 |

Item 2 leaves li_full's misses as they were and costs instructions: 2% on li_full, 9% on q6, 27% on q1. If a quiet machine does not confirm the wall time, it should go.

#### Peak memory, MB, 9 scans in one process

| Case | 1 worker: old / before / now | 8 workers: old / before / now |
|---|---|---|
| one | 33 / 117 / 32 | 74 / 135 / 95 |
| q6 | 34 / 163 / 38 | 89 / - / 107 |
| q1 | 47 / 129 / 50 | 133 / - / 144 |
| li_full | 51 / 174 / 54 | 108 / 221 / 136 |
| hits_full | 60 / 89 / 65 | 149 / - / 130 |
| hits_full.p | 74 / 183 / 76 | 211 / 347 / 293 |
| hits_like.p | 106 / 130 / 87 | 194 / - / 272 |

"Before" is with items 1 and 2 and without 3. One run each.

#### Reads and bytes against the old engine

Same bytes or fewer in all but two of the 21 cases at one worker (hits_like.p is within the old engine's own spread): hits_phrase.p +81,920 as before, hits_adv.p about +106,000 (101 reads against 164). hits_counter.p falls from +307,961 bridged bytes to 0.

#### Wall time

Taken after item 2 alone, on a machine that others used, so weak evidence. New against old, with trimming off, 1 / 8 workers: li_full +15% / +12% before and +2% / -3% after; hits_full 0 / -4%; hits_full.p +2% / +2%; hits_counter.p -3% / +8%, the last unexplained. With the default allocator li_full stayed at +10% / +24%.

#### Correctness

Crate tests (only `a_chunk_that_describes_itself` fails), oracle 20,000 simulated and 50,000 threaded, naive host 20,000, Parquet differential 4,000 files. The 21 cases give the rows of the old engine and of parquet-rs at 1 and 8 workers.

#### Worse

- Item 2 costs instructions on q6, q1 and li_full, as counted above.
- Reads rise where gaps are no longer bridged: hits_adv.p 79 to 101, hits_counter 20 to 22, hits_full 36 to 37, hits_counter.p 65 to 67.
- `cb_user` at 8 workers reads 6.96 to 7.88 MB (8.07 to 8.69 before, 6.85 old). Each batch of a wave weighs its speculation against a whole round trip, though they share one.
- Peak memory at 8 workers is still above the old engine in most cases.
- A format that keeps its cells for good gains nothing from item 3.

#### Not run

Wall time of the final build, `tests/scaling.rs` and the lookahead studies: the machine became too busy. So the effect of the consumption prior and the gap rule on lookahead with a slow link is unmeasured. The presets have not been checked against a real object store.

## D51: the core is `one-owner.md`, with four changes from `reviews/codex-owner.md`

Both designs, made apart, keep the published wants with the owner while the work is out, derive readiness, issue and failure from that one graph, and rebuild every index in a check. That is settled. Taken from the Fable design: owner and bank, a job that comes back with its whole list of wants, packets sized by time, `Make` jobs, the waker inside `step`, parts possible and not built. Changed:

1. **The core knows no payload.** `scandal-next-core` depends on nothing of ours or of Vortex and is `no_std` with `alloc`. `Owner` is generic over the job, value and error it moves and never looks at. Whatever would be dropped inside a transition goes to `Effects`. Its tests run on integers, in every order.
2. **A charge lives in the backing allocation** (D50), minted by the shell when a read is issued, and gives itself back to the bank when the last holder drops it. The owner keeps no count of holders. Nothing is dropped while a lock is held.
3. **The first step is the core alone**: the crate, its `audit`, the catalogue's scenarios replayed in every order with seeded mistakes that must be caught, and the lock measured with the real transitions at 1, 16, 32 and 64 workers. The port starts only when that holds.
4. **Two occurrences of one plan node are two identities** unless the format shares the value by allocation.

Stop rules: `h` above 0.3 µs, or packets of 1 to 2 ms keeping less than 85% at 32 workers on the dictionary shape, makes parts the first thing built. A scenario whose fix is a new flag instead of a derived answer sends the design back.

## Parked: HUGEINT in the shipped engine

`ngates/duckdb-hugeint` gives HUGEINT its own extension type and answers all 19 parity cases. It is parked: aggregates and group keys over HUGEINT lose their pushdown, because the engine's rules stop at `Decimal128`, and the adapter gains a dependency on the format crate (`reviews/codex-hugeint.md`). To take it up again, start from the engine's aggregate and grouping types, not from the reader. Apart from it: grouped `AVG(BIGINT)` divides after rounding the sum to a double, so three rows `9007199254740993, 0, 0` average to half a unit less than DuckDB says.

## D52: happy paths first

Work goes to the core, the common formats and queries, and the measurements against the present engine. Parked, each on its branch with its review, no further rounds until the port is done: damaged files (`ngates/sn-corrupt`, `ngates/sn-corrupt-shipped`), HUGEINT (`ngates/duckdb-hugeint`, the reader keeps `Decimal(38, 0)`), DuckDB catalogs with views and types (`ngates/duckdb-catalog`), uncheckpointed DuckDB files (`ngates/duckdb-reject-wal`), Iceberg manifests of old versions (`ngates/iceberg-valid-tables`), Lance fixed binary (`ngates/lance-fixed-binary`). Orders of events in the core stay in scope: every scan meets them.

## D53: a counterintuitive result is a defect of the model

Every measurement or review that contradicts what the design predicts gets an answer of three lines: what the design predicts, which assumption is false, what follows. No patch and no "noise" before that. Open:

| Result | Prediction | Answer |
|---|---|---|
| Skipping pages slows down with the pages skipped | a rejected row leaves nothing behind | in work (`sn-types`) |
| One dictionary evaluation instead of two, 6.8% more CPU | less work, less time | in work (`sn-types`) |
| The present engine gains about 2x from 1 to 32 workers on resident tiny pages | near linear | `rounds/surprises.md` for the causes, D54 for the answer |
| hits_counter.p 38% behind at 16 workers, ahead at 1 | the same work, spread wider | found: dividing work is priced only by the bytes it saves. Work is divided at known cuts when workers would otherwise idle |
| cb_range needs 10 reads where the old engine needs 8 | evidence saves reads | found: a round trip is priced by how fast workers consume. It costs latency x bandwidth; consumption only sizes the read-ahead |
| li_full, hits_full, hits_counter differ by 10 to 17% between sessions with one worker | the same work takes the same time | found, not the engine: the two memory nodes differ, and builds ran during quiet sessions. Timing rules changed |
| hits_adv.p needs 111 to 118 reads in runs with one worker | one worker, one order | found: same cause as cb_range, through the clock |
| 19 of 3,000 cases read bytes twice although gaps are off | nothing is read twice | found and gone: bytes of a shared value were dropped when the last asker had left before they landed. Zero is now a test for the new core |
| TPC-H Q18 reads 51 MB where others read 35 to 38 | the same columns | open, column statistics suspected |
| Smaller batches cost 14 to 28% more CPU on unpaged strings | the same rows, the same decode | cutting repeats per page work, see `rounds/pqonce.md` |

## D54: queues, adaptive workers and keyed work are requirements

The project's owner designed the engine around queues whose lengths and drain speeds tell each worker what to push, around workers that keep a role, and around idempotency keys for byte ranges and decode work. D25's last sentence, D37 and D30 replaced these with constants, a fixed order and work without identity, and D49's core went further that way. That was the orchestrator's error. D54 takes precedence over all four. The brief is [queues-brief.md](queues-brief.md).

The core of D51 stops at its own stop rule: at 32 workers it keeps 31 to 35% on the dictionary shape where 85% was required, and `h` is 1.1 to 6.5 us where 0.3 was allowed. Its tests, scenarios and world stay as the check of whatever replaces it.

Formats may give the keys of decode work, and name the scope that a value belongs to, so that the engine can drop everything of a scope at once. This too takes precedence over D30.

## D55: formats describe, the engine decides, also with queues and keys

A format supplies structure, legal cuts, dependencies, evidence and pure decoding. It writes no loop and no step, asks for nothing, and sees no bound, queue or worker. Keys and scopes are data in that description. Every byte range and every piece of decode work has a key, without exception; how long a value is kept is the engine's choice. I/O is a stage and a role under the same rule as the others. `owner.md` lists what no design may drop. The first draft of `queues.md` gave formats `explore` and `Run::step`, which decide timing: that part is withdrawn. Decode work hidden in lazily filled values of a reader (`scandal-next-parquet/src/chunk.rs`, `dictionary.rs`) becomes declared work with a key. A callback that decides anything needs a decision here first.

## D56: facts are kept and combined, judgements are derived

Three reviews in a row found evidence that is lost or that stalls, by arrival order, grouping or nesting (`reviews/codex-imply.md`, `codex-types.md`, `codex-types2.md`). The cause is one model: each offer of evidence is judged by itself, with vetoes, premises and suspended proofs to join them again.

Instead (`reviews/codex-lattice.md`): for each referenced path, runs of rows hold what values are still possible: the highest lower bound, the lowest upper bound, the dictionaries, and which of ordinary, NaN and null remain. A new fact only intersects. A filter is judged from the facts of the rows it changed, as the set of outcomes still possible out of true, false and null: a row goes when true is impossible and has passed when only true is left. Intersection is commutative and idempotent, so order and grouping cannot matter. Columns that no predicate names hold nothing. A tightened bound judges again from the kept facts.

Evidence is worth asking for where it could still change an undecided row, at one price: latency x bandwidth, bytes and decode time. No outcome is stored for each node of an expression until a measurement asks for it.

The proof is one property test: random expressions, honest incomplete facts, cuts, orders and tightenings against brute force over small tables. It comes before the code, and must fail on today's.

## D57: `Plan::Dict`, evidence from any node, and one rule for when output starts

From the owner (`owner.md`).

1. **`Dict { codes, values }` is a shape of `Plan`.** Codes are a plan over the node's rows, values a plan over their own rows, shared by every `Dict` that names the same one. The engine knows what a dictionary is: it judges a condition on the values once, filters codes with the result, and gives codes with values or plain values as the query needs. This replaces forms of a leaf, `Evidence::Values` and dictionary code in the readers. A chunk that mixes dictionary and plain pages is a `Concat` of both.
2. **Any node may contribute evidence**, none or several pieces, each with the rows it covers and what it costs to get. What a shape implies needs no declaration by the format: the values of a `Dict`, a constant, validity, deletes, row counts.
3. **A projection segment (a column over the rows of one leaf) is eligible once every one of its rows is decided**: rejected, or passed by all conjuncts. It then reads and decodes only if a row passed. Nothing is read for output before that. What this costs on slow storage with a filter that keeps nearly everything is measured and taken to the owner; it is not worked around.
4. **Evaluating a conjunct exactly is evidence too**, the kind that always decides. So one list orders zone maps, dictionaries, indexes and conjuncts by return on cost, and what does not pay is never asked, since the exact evaluation remains.

## D58: expressions are split along the plan

From the owner (`owner.md`). `List` joins `Dict`, `Struct` and `Concat` as a shape of `Plan`: offsets over the node's rows, elements over a domain of their own. An expression, in a filter or in the output, is taken apart by the shapes below it and each part runs where its input lives: once over the values of a dictionary, on offsets alone for a length, on elements for a predicate that is reduced by row, on one field of the elements. Each part is keyed work in the scope of the node it runs on, so it is made once however many rows, batches or expressions use it, and evidence flows the same way back up. Formats declare the shapes and know nothing of expressions. Today a query's output is a list of field paths, a filter is evaluated on whole columns, and a list is one leaf over parent rows. The design is in work (`reviews/codex-push.md`).

## D59: evidence is worth the exact work it saves

From `reviews/codex-roi.md`, and it completes D57. Output starts only for decided rows, and the exact conjuncts decide every row. So whatever evidence is asked or skipped, the same output is read, and optional evidence can only save exact evaluation: the filter columns that need not be read, decoded and compared. An index that rules out 100 MB of output is worth no more than the filter column it replaces.

- Return = (cost of the cheapest exact continuation without the offer - expected cost with it) / cost of the offer, in time. Below 1 it is not asked. Exact conjuncts are ordered by the same expected total.
- One step of looking ahead: the best other offer that this one could make unnecessary. A cheap map that settles one time in five beats the index it might replace.
- Facts that decide only together (min of a and max of b, a bound and a null count) are one offer with one price and one observed result.
- A key is paid once and its value is summed over all the regions of its scope that can still use it. A demand is credited once, when its last user goes, and only by the bytes that really leave a joined read.
- Learned for each kind, column, conjunct and generation from what was paid and released, with a prior of one observation and a small share of trials.

D58 is designed in `reviews/codex-push.md`: one recursive split for filters and output, over the shapes, each part keyed by its bound expression, node and selection. Vortex's partitioning and encoded kernels are used, not written again. Order: (1) dictionary filters and results shared across batches and conjuncts (with `Plan::Dict`), (2) output expressions from DataFusion and DuckDB, (3) `List` with stored offsets (Vortex, Arrow, DuckDB): length first, then elements and reductions, (4) Parquet and Lance lists, whose offsets come from levels in the element pages. Sharing one result over a dictionary must save time and not only evaluations: `rounds/share.md` decides, before (1) is extended.

## D60: a query says what to emit with the shipped `Emit`

From the owner (`owner.md`). `scandal::plan::Emit` (crates/scandal/src/plan/emit.rs) is the contract: `Project(expression)`, `Aggregate { keys, measures }` with partial states that hosts merge, and `Unnest(UnnestSpec)`. `Query::projection` as field paths, `Measure` and `ExactI64` of the new engine go. Both hosts use the rules they have for the shipped engine (scandal-datafusion/src/rules, the DuckDB adapter's converters) with either engine behind them. Expressions, keys, measures and unnest filters are split along the plan (D58) like a filter. Aggregates use what the plan knows before rows: exact statistics of whole visible zones, a dictionary's entries for DISTINCT and group keys, offsets for counts.

## D61: workers keep a role between two marks

The owner's rule with two marks, both in time a queue still covers. A worker keeps supplying until the queue it feeds reaches the high mark or its input is blocked, then takes the eligible queue furthest below its low mark, and sleeps if none is below. Low is one wave of workers (plus the mean flight for reads). High adds 500 times the measured price of a move. Judged in `rounds/referee.md` on `ngates/sn-referee`: with a slow host at 10 microseconds a move, moves fall from 0.906 to 0.034 a packet, and the average time is 1 to 4% behind the faster of two controls. It misses both of the strict targets (1% of the faster control, under 0.05 moves everywhere).

Not settled in the simulation, and to be judged on the real core instead of by another rule: a queue of reads that empties while every worker decodes (cheap decoding, few reads in flight), and slots shared by two scans when one of them turns cold.


## D62: one result over a dictionary is shared when the rows still to come reach its entries

Measured in `rounds/share.md` over 432 cases. Sharing always, or never, is up to hundreds of times too slow somewhere. Sharing once the selected rows still to come through the dictionary are at least as many as its entries is on average 4 to 5% from the best choice in each case. So an expression over the values of a `Plan::Dict` is an ordinary offer (D59) whose price is the entries and whose value is the rows it saves, and there are two ways only: per batch, or the whole table. A table of only the used entries is not built.

A table of more than 64K entries is built in ranges of 64K, each with its own key, so all workers can build it. With 16 workers that takes a quarter to half of the time of one builder and beats evaluating per batch in most cases (`rounds/share.md`), for 4 to 40% more CPU than one builder. Results of fixed width go into one allocation. Results of strings stay in one chunk per range, whose gather costs three to four times the CPU: string outputs over large dictionaries need a take that reads several chunks through global codes, or stay per batch. Cheap functions such as byte length never pay, which their measured price shows.

## D63: how the engine moves to the keyed core

The core is built from `docs/next/queues.md` on `ngates/sn-core`; [move.md](move.md) says how the running engine moves onto it. Facts, `Plan::Dict` and the trunk are merged first. Then `Lattice::next` is cut out on the present loop. The new loop then stands beside the old one behind `Scan::open`, chosen by the shape of the plan (Arrow, Vortex, Parquet, Lance), so that every step runs real queries. The old loop is deleted in one commit when Lance passes; until then nobody adds to it. The bound for the whole is today's 6,250 lines without tests.

What the floor's last session says for the core: tables of reads that all workers share were most of what keys cost (resident Large 94.6 to 98.5% kept, 105 columns 90.9 to 96.3%), so only workers in the I/O role touch them. A window of 16 packets a worker instead of 2 brings wall time of tiny files from 90.5 to 98.3% of the control.

## D64: deletes are a plan node

`Deletes { child, deleted }` over row plans. `deleted` is a boolean column plan with the child's rows, so it splits, carries statistics and is priced like any other column. It is required evidence: no condition that can fail runs on a row before its deletes are known. Rows keep their physical positions. `Struct` holds fields and an optional validity plan.

## D65: regions are taken in order of rank

`Frontier::rank(region, facts)` defaults to the first row. Scans without an order take the lowest rank first, ties by first row. Ordered scans go by row. A rank never costs a read of its own. Evidence declined under one bound is judged again at each new bound.

## D66: closing a region is the frontier's last word

The core hands a batch over as it was closed or not at all, also when no rows passed. It never narrows one. Hosts apply their own limit.

## D67: what a scope asked for goes with its last holder

Bytes and results are released with the last scope that asked for them. Every change of an output sends its own wake, from the one section that makes the change.

## D68: aggregates are always pushed down

Zones, constant zones and dictionaries may settle a measure as evidence. Grouping runs in the scan where it makes the data smaller; elsewhere rows go on as groups of one, still as aggregate states. Hosts check that an expression is stable before converting it.

## D69: inputs are told apart by name

Validity, list sizes and offsets are named inputs of a value, never positions in a list. `More` names bytes only.

## D70: a bar across workers has a control at the same worker count

Threads share cores, so CPU at 32 workers is compared with a control at 32 workers, not with one worker.

## D71: bytes may be fetched ahead of a decision, never decoded

When the read queue is about to run dry and neither a required read nor an evidence read is waiting, the core may fetch bytes of an output segment that is not covered yet. The frontier says how likely each is to be used; the core decides. Decoding still starts only when the segment is covered. What was not sent is withdrawn when its region closes.

## D72: validity is a plan wherever a format stores it apart

DuckDB keeps it in its own segments, Arrow IPC in its own buffer, and Vortex struct layouts as a child. `IS NULL` and `COUNT(x)` can then leave the values unread. Parquet and Lance keep it inside their pages and don't declare it.

## D73: one gate for a scan and one owner for each region

The scan's state sits behind one mutex. A region is owned through a lease that puts it back on any exit, a panic included. Whether a slot is private or shared is decided by how far its values reach, and shared slots are found by key. Waits are edges between slots, and a scan ends in one place. Work handed out per lock is bounded by about 1 ms of it. Reopen this if real files show contention on the lock.

## D74: the planner has goals and candidates, and one way to price them

A goal is what must be known; a candidate is one way to learn it. Every candidate is priced by the same function.

## D75: grouping scratch belongs to the worker

A worker keeps its hash tables and buffers from one batch to the next. No batch is cut to suit the allocator.

## D76: there is no target for lines of code

The measure of simplicity is the number of concepts a reader must hold. Synthetic timings explain; real files decide.

## D77: regions own their reads and stand in one order

Fresh, parked and ready regions share one order: the frontier's rank, then the first row. Reads are issued by walking that order in one commit at the gate. A landing visits only the regions that wait for it. The exit from the gate is the one place that decides who sleeps and who wakes.

## D78: a free device slot belongs to nobody

The bank keeps the order in which scans are asked for reads, and nothing else. A finished read frees its slot and asks the first scan. No scan reserves a slot, so none can hold one that it won't use.

## D79: a plan node may list the objects that its spans number

The nearest listing above a span says which file a number means. This is a property of any node, as held cells are.

## D80: an input is bound to its slot once

A region resolves the inputs of an ask when it is made, from the scopes it holds then, and the asking slot keeps the slots themselves until its value is made. Nothing looks an input up by scope number later, so neither a cut nor a reused number can reach it.

## D81: every decoded run has the declared type

A column is decoded against the type its field declares when the scan is opened. A run of another type is an error, never a value.

## D82: a region's work stays on its worker, built in the order of what it costs

The design is [private.md](private.md). The gate keeps the one order of a scan. Its first steps are the two that need no change of ownership: prices read from a snapshot and learned once at the close, and memory credit drawn once for each step instead of for each value. The exchange, local binding and slot publication follow only if these two and the single-worker costs leave a gap that a measurement puts on the gate.

## D83: a region starts as large as its natural unit and is split when workers would run dry

A plan states its natural ends (`Concat` row ends) and which leaves can be sliced cheaply. The planner chooses where to cut and when. The piece that gets planned starts at the natural unit (a row group), not at a fixed number of rows. It is divided on demand: a worker about to run dry, an output larger than a worker's share of memory, a limit, or a zone that proves part of it. A cut goes to an end that all columns share, then to one that crosses the fewest pages, and not through a compressed page. Each cut has to earn more than the planning, decoding and handing over it adds. Without a global lock, the split is the steal: an idle worker takes the far part that its owner hasn't started. `BATCH_ROWS` as a starting size goes unless a measurement pays for it. The size of an output batch is a separate matter.

## D84: what is certain to be read is asked for together

When a projection is covered, or a test is chosen, all the bytes it is certain to need are asked for in one turn: every column, each dictionary with its pages. A turn waits only for what decides which bytes are needed. On DuckDB T1 the planner asks column by column, dictionary before pages, which makes 936 reads against 146.

## D85: a leaf states what a cut inside it costs, and a region can be split once its leaves are open

From the owner. `Codec::sliceable` (yes or no) becomes a statement with three answers: anywhere (constant or logarithmic, for example bit-packed, dictionary codes, FSST, run-end), at given rows (Zstd frames, Pco pages), or whole. A Vortex leaf answers from its encoding tree, taking the worst part of the tree. The planner prices a cut and a decode of few rows with it.

In a default Vortex file the tree is at the end of the segment, so the answer comes from opening it: parse the tree, decompress nothing. That is the main path. The planner may split a region between opening and decoding. Both halves hold the one opened array and each decodes its own rows. Before the segment is open the answer is "not known" and cuts go to chunk ends. A segment is never read only to learn the answer. A file with the tree in the layout's metadata gives the answer before any read, through the same statement and with no path of its own.

Today every Vortex leaf says yes, which is wrong for Zstd and Pco. Built after the sizing job (`ngates/sn-together`), which changes the same code.

## D86: workers own regions; only what has to be exact is exact

Accepted from [the review](reviews/scale.md) of [scale.md](scale.md) and [shape.md](shape.md), which are built as that review changes them. Exact: the delivery cursor of an ordered scan, one borrower at zero credit, one maker for a key and one flight for an extent, memory and slots, the end. Everything else follows "own region first, then steal". There is no exact order across workers.

- Supply is one atomic cursor over a file's units in row or rank order. A claim takes the next k units as one region.
- A region is unstarted, running, parked, ready or closed. Only an unstarted remainder or a ready region moves to another worker. A parked region stays with its worker. Run, region and packet are not three sizes.
- A thief never cuts a running region. Idle workers raise one counter; the owner sees it between recipes and gives away a part it hasn't started, at an end the plan states (D83, D85). That is the only form of stealing inside a region.
- Work becomes runnable only by a push into a queue, and the push wakes. Nothing else makes work, so nothing can forget to wake.
- D78's bank stays.

First a trial of the policy alone on today's gate, against the exact order. If the inexact order costs more than a few percent of bytes or memory, this decision is wrong. Then the review's order of steps C to H. Shape's step 7 and its cache eviction are dropped. Groups by node, epochs and per-node memory wait for a machine where they can be measured.

## D87: the global lock is replaced, not tuned

A review of the 17 changes that shortened the gate (`ngates/sn-gate` 7bd718ba) found that a region can inherit a read failure that has nothing to do with it. Those changes don't go in as they are. What is a structure goes in: work that belongs to one region is bound without the gate, prices and extents are read from immutable views, a recipe without inputs takes no lock. What predicts stays out: whether something can publish before a park, whether a cut may return early, a second way to look inputs up.

The trial of D86 (`ngates/sn-policy`, 474 scans, equal rows): one unit for each claim needs no more memory than the exact order, and reads don't change. On a short ordered file the owner gives away the piece next to its own. Two things are open before the new ownership is built: scans of all hits columns take up to twice as long under it because workers wait, and only 0.3 of 13 visits to the gate for each unit turn into local work by the change of order alone. The rest are landings, issues, grants and closes, which is where the design has to save.

## D88: the shared program for each kind of row group waits

The planner takes 278k (LIKE), 131k (half), 211k (sum) and 108k (hits) instructions for each region after steps 1 and 5 of [shape.md](shape.md), on `ngates/sn-choice`. Taking 44k off LIKE saved 3.7% of its CPU at one worker, and nothing measurable elsewhere. Placement and wiring, which the shared program would remove, are 158k on LIKE. That is worth perhaps a tenth of LIKE's CPU at one worker and little elsewhere, for the largest change of structure left in the planner. It comes after workers own their regions, if the paired runs then still show planning as a cost that matters.

## D89: a worker owns its memory allowance and its reads too

`ngates/sn-stall` explains the slow ordered scans of all hits columns: finished batches behind the head use up the memory, and then only the head may go on. When withheld output holds the memory, the earliest unfinished regions come first for what is left. Without that pressure a worker prefers its own regions. No split by columns is needed.

The same report forecasts 44.5 updates of shared state for each LIKE row group in the engine without a gate: 12 on the memory balance, 16 on the shared map of byte ranges, 4 on slots, 4 on the submitter. Removing the lock alone would only move the contention. So three things become a worker's own, under the same rule as D82 (what only one region can ask for is not shared):

- *Memory.* A worker holds an allowance, draws the next piece of it from the shared balance only when it's used up, and gives it back when the balance runs low. Regions, recipes and reads are charged against the allowance.
- *Bytes.* A byte range has a key always. It is looked up in the shared map only when its declared reach is wider than the region. A range that only this region can name lives with the region.
- *Slots and submission.* A worker takes slots for a whole wave in one step and submits its own reads.

Target: at most 8 shared updates for each row group of LIKE, of which none is made by every worker for every row group except the claim.
- **D90** Format API, after the review in `reviews/format-api.md`: accepted, build changed. What an author could forget must not exist or must be an error: the engine derives how long a result lives from the node whose callback made it; a child's row count comes from its parent, and `Exact` is written only at an independent root; a decoder states its length; evidence that can't be used is an error; a strict mode makes every retired route and unused claim an error, and the reader tests run with it. One construct for "this node is one of these plans": `any_of(routes)`, where a route may carry a guard; `via`, `case` and the positional rule go. `Col::array` is the one way to say an array exists after a parse; `whole` goes. No code-domain claims. A bloom filter is a pure test in a `Def`. Presence and deletion columns have different types.
- **D91** Where a region is cut has one home: the plan states which cuts are legal and what each costs; the worker that owns the region decides whether, when and at which of them, by D83's triggers. The planner doesn't cut.
- **D92** Before anything is deleted for the format API: (1) replace `Packed` by `Unopened` in today's readers and compare reads, bytes and CPU, which shows what the merge loses; (2) lower the new names onto today's types in a small crate, port the toy reader and the Parquet chunk, and give it to a second author who sees only the table.
- **D93** The slot count stays shared (D78), one update for each wave and one for each landing. D89's "none except the claim" is dropped: 1,465 row groups times a handful of atomic updates in 200 ms is noise. What costs is how long a lock is held and the sleeping and waking around it, not how many counters exist. Measured in `rounds/quota.md`: 11.6 and 12.7 shared updates for one LIKE row group at 8 and 32 workers with a 1 MiB allowance, seven of them on common words. Slots are held for the wave that fits now, never reserved for a later one.
- **D94** Withheld output decides the order: with none, a worker prefers its own regions and nobody is refused by position; with some, the earliest unfinished regions come first. On hits full this takes 1,169 to 602 ms at 32 workers. At 8 it recovers only part (887 against 591 to 716), so the rule isn't finished.
- **D95** Page indexes on output columns: a finer description is priced before sparse output, against only the bytes it can replace, on the link that was measured (`rounds/pageindex.md` on ngates/sn-author). Accepted for the next joined line; the planner issues many more small reads than the present engine there (2,611 against 599 on the random queries), which grouped reads must bring down.
- **D96** The core without a shared lock, after `reviews/own.md`: build changed. (1) A worker's home is a preference, never the only place where a region can go on: the last landing a runnable piece needs makes its region ready, wherever its last worker is, and any worker that is driven can run it. One poller must always be enough to finish. (2) The roles stay (owner's lines on sticky workers and queue lengths): who issues, plans and decodes follows the queues' lengths and drain speeds, not a fixed list of priorities. (3) D91: the worker cuts. (4) What a region has already committed goes on by `Facts::cut`; `part` is for rows nobody has started. (5) The end state has no global lock (owner's line). The order of getting there: first everything private to a region leaves it (bytes, slots, parking, resuming, binding), while supply, order of delivery, the end, refusals and the bank stay behind the one lock, now small. That stage is measured: the share of time the lock is held at 32 workers on LIKE and hits 1%. The remaining pieces then leave one at a time, the largest holder first, each with its own proof of its waits. No step moves two of them at once.
- **D97** Reading is a role that follows the queue (owner's line on roles), also on hosts whose reads block. Hits 1% waited at 8 workers because two dedicated readers served 105 queued reads while workers slept (`rounds/hits1.md` on ngates/sn-hits1). A worker that would sleep takes one queued packet and looks again: 227 to 201 ms at 8, 250 to 182 at 32, no control slower. Fixed reader counts go from the hosts; dedicated readers stay only where a read truly waits for a device, and their number follows the queue.
- **D98** Order of moving things out of the shared lock, from `rounds/homedelay.md`. A landed region is visible to all workers at once: waiting for its last worker stops a scan when that worker stops, and costs 12 to 13% on hits full. Share of the wall during which the lock is held at 32 workers, LIKE and hits 1%: 40 and 26% today; private reads out 23 and 15; private slots out too 20 and 13.5; supply by a cursor as well 18 and 12. Private slots alone bring nothing (37 and 24). So stage 1 is private reads first, private slots second, then issue with refill (5 and 3 points), then parks, grants and wakes, then supply. No order of these reaches a tenth without issue and wakes leaving too.
- **D99** Stage 1 of `own.md`, after `reviews/own-stage1.md`: built as three commits that are measured one by one. (1) binding, retry and drops outside the lock (repairs of sn-local). (2) The lock keeps small records of what a parked region wants issued, not the region itself. (3) One park record owns the box and its issue cursor; waits are prepared by the worker, a landing signals it, the lock no longer rescans regions. A region's demand is tied to its park and withdrawn when the box is taken, before a slot is refilled. A failure or a deciding answer wakes a park at once, whatever else is still out. Successful bytes stay with their last pin; failed ones leave before anyone can see them. Shared interval bookkeeping stays behind the lock in this stage. Reads and bytes don't change; a stage that doesn't cut the lock's held time by a quarter is refused.
- **D100** The two kinds of deferred node become one (`rounds/packedspike.md`): on the new planner the same reads, opens and turns on all 105 hits columns and on hits 1%, Q6 within 0.11% of the instructions. The planner derives when to read; an author states nothing more. An optional finer route must stay apart from the required one. The old planner needs the distinction (729 to 1,507 reads on mixed pages), so it goes first: the switch comes before the format API.
- **D101** A comparison on the real hosts decides, not the lattice example. The example, with every worker driven, never showed that pushed aggregates run on one core in DuckDB and DataFusion (TPC-H 6 at SF1: 1,162 ms against 53) or that one worker alone burns 5 to 7 times the CPU. From now on each round that touches the engine also runs `bench/queries/serial1.sql` and `serial2.sql` through `compare --engines new,owner` at 1 and 8 partitions. Until both are repaired there is no switch.
- **D102** The third commit of D99 (`rounds/cells.md` on ngates/sn-cells, 12023f0f) is refused: the lock is held 19.5% less on LIKE and 14.2% less on hits 1% at 32 workers, not 25%, with the same reads and two types more. LIKE at 32 is 14.6% faster on the wall. The forecast (40 to 23% of the wall) was wrong because D99 left the shared index of byte intervals behind the lock, and most of what remains is that index: pins, parks and landings. D89's rule decides: a range that only one region can name never enters shared state. The next trial builds that on top of sn-cells and is measured against joined5 with the same bar.
- **D103** The full comparison (`rounds/suite.md` on ngates/sn-suite) compares the two engines of scandal-next only. The next full run also has the current Scandal (`old`), DataFusion's and DuckDB's own readers, and Vortex V1 and V2 as arms, and reports name the arms so: *first engine*, *new core*, *current Scandal*.
- **D104** Gathering dictionaries before they reach the host (`rounds/handed.md` on ngates/sn-handed, 061ff4dc) is refused. The new core hands Parquet joins 2 to 6 times the bytes, 99.3% of it whole dictionaries that the same handoff names several times and nobody copies. Output fell 57% and wall and CPU stayed as they were (7,548 and 7,610 ms, 37,091 and 37,226), DuckDB T9 lost 5.7% CPU. Bytes handed over by reference aren't a cost; they aren't counted as one again. The CPU that DuckDB Parquet loses is elsewhere: in the replay it is the engine's own user time and goes with the number of turns (`duel/real.md`), and the prototype of `duel-joint.md` doesn't have it on P-T6 (353 and 196 ms).

## D105: one price inside a file, and reading ahead stays a rule of its own

What a strip does next is one comparison (`finish.rs`: `rest`, `rank`, `insert`, `gain`): the step that begins the cheapest expected way to finish its rows. Zone maps, finer pages, dictionary entries, summaries, proofs and advice from the host are steps in it. A new kind of evidence states its cost and what it settles. It brings no comparison of its own.

Reading ahead keeps the rule it has: survival and the remaining wait against the bytes that would be wasted. Choosing all early reads by one number and the bytes waiting behind an answer was built on `ngates/sn-ahead` and not taken (`rounds/byneed.md`, `rounds/byneed-why.md`). On a slow link ClickBench 23 took three times as long, a lookup in 32 files a second round trip, and the engine grew by 91 lines. The formula needs every open candidate, and the engine finds its work gradually. A row's chance of reaching a top-N isn't a strip's chance of being read.

Known and accepted: a thousand files with wide output and one match read 40 MB where 11 would do.

## D106: Scandal owns a pushed filter and is the only one to estimate it

The host never sees the filter again and adds no guess of its own. The variant that kept filters visible to DuckDB until its joins were ordered was built and dropped: plans came closer to the native reader's, but several queries used 1.4 to 3.6 times the CPU, and two sources of estimates were mixed. Our reports are true bounds, null proofs that hold for the whole pinned input, rows after the filter, and distinct counts labelled as what they are. An inferred count is never labelled as measured, although that costs TPC-H 13 a partial aggregation (`rounds/estimates.md`).

## D107: one rule for sharing the work of a file, asked twice

A stretch is divided when another worker saves more than handing over costs, by the engine's own measurements. The question is asked when a file is described, with the rows that are requested, and again after the tests, with the rows that survived. A division never repeats a read or a decode. Dividing only for join filters, and only before the tests, were both tried and lose where survivors sit in few stretches (`rounds/slowtail.md`).

## D108: survivors have one owner

When a stretch starts to project, its surviving rows move from the state that late advice may change into the projection. No neighbour that shares a page can test or empty them afterwards, by construction and not by a check.
