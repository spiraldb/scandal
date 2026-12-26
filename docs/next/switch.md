# The switch: both hosts on the new engine, and the present one deleted (D63)

A design. Read, not built or run. Lines are as on `ngates/sn-join` 34f78057 and `ngates/sn-owner` e0780a1f:
`N/` is `crates/scandal-next/src/`, `DF/` is `crates/scandal-next-datafusion/src/`, `DK/` is
`crates/scandal-duckdb/adapter/src/table_scan/`, `C/` is `crates/scandal-next-core/src/`.

The hosts see the present engine through one surface: `Query`, `Wanted`, `Config`, `Scan`, `Worker::step`,
`Progress`, `Read`, `Batch`, `Stats` (`N/scan.rs:36-215`, `:341-428`). The new engine is `core::Scan<Engine, Lattice>`
with `turn`, `next`, `Read::complete` and counted wakes (`C/engine/mod.rs:172-312`). It runs from tests, one
example and a Tokio device (`crates/scandal-tokio/src/device/`), and from no host.

## Stock: what the present engine does for the hosts

"Has" means the new core or planner does it and a test on sn-join shows it. Owner is who closes the gap.

| What | Present engine and hosts | New core and planner | For the switch | Owner |
|---|---|---|---|---|
| Limit | `Wanted::First` `N/scan.rs:52`, `N/query.rs:52`; `DF/exec.rs:148`, `DK/next.rs:107` | has: `N/lattice.rs:51`, one count for the scan `N/lattice/region/mod.rs:55`, spent on a proved prefix `N/lattice/release.rs:36` | needed, there | planner |
| Top-N bound | `Wanted::Candidates(Vec<Advice>)` `N/scan.rs:55`, generations `:552`; `DF/exec.rs:137-150`, `DK/next.rs:100-106` | has: `Goal::Advice` `N/lattice/ledger.rs:21`, generations `N/lattice.rs:165` | needed, there | planner |
| Top-N rank | none: DataFusion runs a narrow scan with positions and a second scan of those rows, `DF/exec/topk.rs:54-94` | has `Lattice::best_first` `N/lattice.rs:129` and `Frontier::rank`; `Query` has no field that says the order | follows: a rank changes no row | host adapter, then planner |
| Join filters | the same advice: `DF/exec.rs:309-323`, `DK/next.rs:99` | as the bound | needed, there | host adapter |
| Aggregates | `N/aggregate.rs`, `N/query.rs:79-107`; hosts merge partial rows, `DF/exec.rs:356-372`, `DK/next.rs:220-245` | has: `N/lattice/aggregate.rs`, zone partials; hosts merge as now | needed, there | planner |
| Unnest | `Output::Unnest` `N/query.rs:64-78`; `DF/exec.rs:204-225` | has, on whole lists: one `Emit` recipe `N/lattice/parts.rs:55-64`. The planner refuses `Shape::List` | needed as it is; lists in parts follow | planner |
| Row numbers, positions | `Batch.rows`, `positions()` `N/scan.rs:119-141`; `Query.rows` `:39`; `DF/exec/topk.rs:34-38`, `DK/next.rs:94-98`, `:268-281` | has: `Batch.rows` `C/seam/mod.rs:259`, `Query.rows` `N/lattice/region/mod.rs:52`. No `start`, no `sequence` | needed, there | host adapter |
| Output order | `Query.ordered` `N/scan.rs:43`, `Batch.sequence` `:128`; `DK/next.rs:114` | has: `Config.ordered` `C/engine/mod.rs:31`; the order is that of `Scan::next` | needed, there | core |
| Statistics to the host | `Plan::resident_zones` `N/scan.rs:326-339`, rows, `is_dense`; `DF/stats.rs:15-97`; DuckDB hands made zones back as evidence, `DK/statistics.rs:28-40` | plan side only; the function sits in the engine's file | needed: move it | reader |
| A table opened at bind | `Scan::load`, `Scan::value` `N/scan.rs:371-386`; `DF/table.rs:50-53`, `DK/next.rs:71-78` | nothing loads one cell | needed | seam |
| Resident bytes | `Config.resident` `N/scan.rs:66` | has `with_resident`, `with_image` `C/engine/mod.rs:244-252` | needed, there | host adapter |
| Partitions, workers | any polled partition is a worker, they come and go: `DF/host.rs:22`, `:51-54`, `N/scan.rs:208-210`; count fixed before planning `DF/exec.rs:73-75` | `Config.workers` 1 to 64, fixed at open `C/engine/mod.rs:30`, `:187`; `Worker::new(id)` | needed | host adapter |
| Back-pressure | output exists only in a step the host makes | workers fill a queue that `next` empties `C/engine/mod.rs:286-304`; stock held to a mark by the host's drain rate. `next()` samples no rate, `drain(now)` does `:307-312` | needed: one test with a slow host | core |
| A host that stops | last partition cancels `DF/host.rs:116-124`; a dropped `Read` fails the scan `N/scan.rs:165-173` | has: `C/engine/mod.rs:181-183`, `C/seam/device.rs:101-107`. A host must start reads that a completion returns, also for another scan | needed | host adapter |
| Cancellation | `N/scan.rs:398`; `DK/next.rs:255-257` | has `C/engine/mod.rs:276` | needed, there | core |
| Memory | `Config.memory` `N/scan.rs:59-61`; DuckDB's budget `DK/next.rs:195-197`; 1 GiB fixed `DF/host.rs:18` | `Bank::new(memory, slots)` shared by scans; limits reads, decoded values are counted and not refused (`core-owner.md`) | needed as it is; a hard bound follows | core |
| Tokio, DuckDB threads | `spawn_blocking`, 8 readers, yield after 8 steps `DF/host.rs:60-108`; `Polled::Blocked`, inline local reads `DK/next.rs:247-307`; `Config.notify` `N/scan.rs:69-71` | Tokio device local and remote; wakes are counted: `take_wakes`, `take_host_wake` `C/engine/mod.rs:283-284` | needed | host adapter |
| Object stores | reads by number into a host list `DF/files.rs:42-73`, `DK/next.rs:130`, `:145-156`; `LinkEstimate::OBJECT_STORE` `:201-203` | `Read::name()` `C/seam/device.rs:40`, `Link`; `Lattice.sources` is still a host-made list `N/lattice.rs:57` | needed for DuckDB remote | host adapter, reader |
| Metrics, EXPLAIN | `Stats` `N/scan.rs:176-203`; `DF/exec.rs:335-345`; the EXPLAIN line is the host's `:231-251` | recipes, transfers, wakes `C/engine/mod.rs:279-285`; reads and bytes are the device's; wasted bytes are not counted | reads and bytes needed; the rest follows | host adapter |
| Errors | `VortexResult` of `step`; a panic ends the scan `N/handle.rs:16-41` | `Failure` `C/seam/mod.rs:109`; panics caught `C/engine/mod.rs:163` | needed: one map to `VortexError` | seam |

## Where the hosts' API forces a crutch

1. **Reads by number.** A span names an object by its place in a list the host made (`DF/files.rs:42`, `DK/next.rs:130`),
   and readers take that number (`open(object, len, ..)`). The seam reads by `Name`. Instead: the host gives names
   with a revision (DuckDB's `ObjectIdentity` is one) and a device that reads `(Name, offset, len)`; the plan lists
   its objects (`with_objects`). The length stays the host's until a footer can be read from the end (seam.md).
2. **Partitions fixed before planning, and work only when polled.** A partition that DataFusion does not poll is a
   worker that holds a role and never turns. Instead: the scan's workers are tasks the host spawns once, as many as
   `target_partitions`; a partition only takes output. DuckDB's pipeline tasks are workers as they are, and
   `max_threads` is known at open.
3. **A callback for wakes.** `notify` is called under whatever the caller holds. Instead the host asks
   `take_wakes` after each call it makes and wakes that many.
4. **A second scan to open a table.** Bind is synchronous in both hosts. Instead a frontier of one cell on `Serial`.
5. **Two scans for Top-N** in DataFusion. The planner starts a segment when its rows are decided, so one scan with
   the order and the bound does it. Follows.
6. **`joined`, `stored`, `open` beside `open_apart`.** Each exists for the present engine and goes with it.

What a host sees in the end, all in `N/scan.rs`. `Query`, `Wanted`, `Batch { rows, array }` and `Stats` stay.

```rust
pub struct Config { session, budget: Budget, workers: usize, ordered: bool, link: Arc<Link>, resident: Option<Lend> }
pub fn load(root: &Cell<Arc<Plan>>, read: impl FnMut(Name<'_>, &Span) -> VortexResult<Bytes>) -> VortexResult<Arc<Plan>>;
impl Scan {
    pub fn open(plan: Arc<Plan>, query: Query, config: Config) -> VortexResult<Self>;
    pub fn turn(&self, worker: &mut Worker, now_ns: u64) -> Turned;        // Did, Reads(Vec<Read>), Idle, Done
    pub fn next(&self, now_ns: u64) -> Poll<Option<VortexResult<Batch>>>;  // any thread
    pub fn take_wakes(&self) -> u64;  pub fn take_host_wake(&self) -> bool;
    pub fn cancel(&self, error: VortexError);  pub fn stats(&self) -> Stats;
}
impl Read { pub fn name(&self) -> Name<'_>; pub fn span(&self) -> &Span; pub fn take(self, now_ns) -> Taken; }
impl Taken { pub fn complete(self, result, now_ns); }
```

## Steps

Each leaves `scandal-next*`, `scandal-next-datafusion/tests` and `scandal-duckdb/tests` green. The switch is
`Config.engine`, read in `Scan::open` only, by default the present engine; an environment variable sets it in the
suites. It lives from step 3 to step 6. No scan falls back by the shape of its plan.

| # | Step | Files | Deleted |
|---|---|---|---|
| 1 | Move what hosts see out of the engine: the types of `scan.rs:36-215` to `scan/host.rs`, `resident_zones` to `plan/` | `N/scan.rs`, `N/plan/` | nothing |
| 2 | `seam/load.rs`: a frontier of one cell, run on `Serial`. Both hosts open tables with it | `N/seam/`, `DF/table.rs`, `DK/next.rs:71-78` | `Scan::load`, `Scan::value`, `Task::Load`, `Claim::Load`: about 40 lines, 1 concept |
| 3 | `scan/owner.rs`: the new engine behind the present surface. `step` is `turn` then `next`; `Read` is either; `notify` from `take_wakes`; `Failure` to `VortexError`; `memory` to a `Bank`; reads and bytes counted at `complete` | `N/scan/` | nothing; adds the switch |
| 4 | Both suites green on either side, every query of them compared across the two in one process. Fix in the planner and the core what fails | none of the above | nothing |
| 5 | The measurements below decide. Then the default changes | one line | nothing |
| 6 | Delete the present engine and the switch, one commit | `N/` | below |
| 7 | Hosts on the final surface: worker tasks and the Tokio device; a DuckDB device by name; `turn` and `next` | `DF/host.rs`, `DF/files.rs`, `DK/next.rs`, `native_io.rs` | `Progress`, `Worker::step`, `notify`, `Lookahead`, `max_reads`, host lists of objects: about 250 lines, 5 concepts |
| 8 | Readers take names, not numbers; `open` gives what `open_apart` gives | reader crates | `open_apart`, the number in `open` |

Step 6 deletes, counted without tests on sn-join: `scan.rs` 1,165 less the 170 of step 1, `resolve.rs` 1,086,
`explore.rs` 932, `reads.rs` 484, `evidence.rs` and `evidence/price.rs` 513, `audit/` 359, `batch.rs` 244,
`aggregate.rs` 189, `policy.rs` 188 less `BATCH_ROWS` and `Link`, `sync.rs` 57, `handle.rs` 41: about 5,000 lines.
`ledger.rs` (353) goes if the planner's own ledger takes what `lattice.rs:31` still imports. With them go
`joined` of a validity, `stored` of deletes and the arms that refuse `Shape::List`. The tests that open the
present engine (`tests/sim`, `scaling.rs`, `addresses.rs`) run on the surface, so they stay and run on the new one.
Concepts that go: slot phases and holds, waves, waiters and flights, tasks and claims, grants, the explore walk and
its refinements, visit stages, urgency, lookahead, handles, reads by number, `joined`, `stored`.

In parallel, in worktrees that share no file: (a) steps 1 and 3, one worker, `N/scan*`; (b) step 2's frontier,
`N/seam/load.rs`; (c) a DuckDB device that reads by name, a new file next to `native_io.rs`; (d) the paired
harness of step 5 over `examples/compare.rs` and the DuckDB examples; (e) the core's test with a slow host and a
host that stops, in `scandal-next-core/tests`. (a) to (e) can start today on sn-join. Step 7's two hosts are two
worktrees. Steps 4, 5 and 6 are in order.

## What decides the switch

1. Rows: every query of both suites, the present engine and the new one in one process, equal rows in order where
   order is asked, equal aggregates after the host's merge. `generated_cases` at 2,000 on both.
2. Ends: a limit that ends early, partitions dropped in the middle, a DuckDB interrupt, a failed read. After each:
   `Scan::released()`, `Bank::audit()`, and no read issued and never completed.
3. Work: reads, bytes, recipes and codec calls of each query, both sides. More on the new side is explained in a
   line or fixed. join.md has such lines today (98 dictionary prefixes read apart, 49 more codec calls).
4. Time: pairs that take turns in one session, CPU and wall, at 1, 8 and 32 workers, through both hosts: the
   queries of join.md, then ClickBench and TPC-H. The band is what the present engine shows against itself.
5. Today this fails: join.md has wall over 5% slower in 46 of 72 pairs, and sums at 32 workers at +431% with the
   pool parked 95% of the time. That is a wrong model (joinwall.md), not a cost to accept. Step 5 waits for it;
   steps 1 to 4 do not.

## Against owner.md, line by line

| Requirement | At the switch |
|---|---|
| Everything has a key | true for the hosts from step 5; the present engine shares by cell identity inside one scan |
| Formats work out keys and scopes | unchanged for readers; `holding` and `with_objects` place them |
| Fully declarative | `joined`, `stored` and `open` beside `open_apart` are not; they go at steps 6 and 8 |
| Explore just enough | `Lookahead` and `max_reads` are the host steering it; they go at step 7, the core's marks stay |
| Queue lengths and drain speeds | needs the host's drain rate: `next` must take the time (the code above). Step 3 passes it |
| Steady roles, I/O one of them | broken by partitions as workers (crutch 2) until step 7; DuckDB keeps it |
| One weighted lattice | the planner's; hosts add advice and, from DuckDB, zones already made |
| A segment starts when covered | the planner's; DataFusion's two scans for Top-N repeat it by hand until the rank is passed |
| Fetching ahead | not built (D71); not needed for the switch; lands on the new engine only |
| Dictionary is a node | both engines |
| Deletes are a plan | `stored` is the present engine's set; goes at step 6 |
| Validity is a plan | `joined` goes at step 6 |
| Aggregates always pushed down | not always today: not below a limit, positions or a residual filter (`DF/exec.rs:192-194`). The switch changes nothing here; widening it follows and is the host adapter's |
| Expressions split along the plan | structs, codes and values; lists are refused by the planner until its round |
| Hosts hand over expressions, aggregates, unnest | `Query.emit` as it is: `DF/exec.rs:124-133`, `DK/next.rs:93` |
| Explicit states | the surface of step 3 has no future; hosts keep theirs outside |
| Mistakes impossible | a completion that returns reads of another scan can be dropped by a host: give them to the device, not the caller. The switch is one enum in `Scan`, no `if` elsewhere |
| Surprises mean a wrong model | item 5 above |
| Common paths first | Parquet and Vortex from local files decide step 5; remote DuckDB, Iceberg and Lance must be green, not fast |

## Banks

A host makes a `scan::Bank` (`N/scan/bank.rs`) with its memory, its reads at a time and its device, and
opens its scans with it (`Config.bank`). Every scan of a bank is told when something comes back to it.

DataFusion has one for the process (`DF/device.rs`): its memory and readers are two constants there,
DataFusion's memory pool is not asked, and its device reads the open files of all tables on as many threads
of its own as the bank has slots. An object store that is asynchronous would read on the runtime that
opened it; there is none yet.

DuckDB has one for each query (`DK/device.rs`), not for the process: a device opens files through the
client context of its query, and a bank submits to one device. One ledger for the process needs a bank that
submits each scan's reads to the device of that scan. The limit of a query is the session's scan budget, or
else a quarter of DuckDB's `memory_limit`: DuckDB's buffer manager does not count what a scan holds. The
first scan of a query sizes the device, by its threads for local files and by 64 for remote ones.

The core counts the reads and bytes of each scan where it issues them, whoever's device reads them.

A device takes each read when a reader starts its transfer (`Read::take`), and only what it gets back can be
completed. The link is timed from there, so the wait in a device's queue is never time on the link. A read
that is dropped before it is taken fails its bytes and gives its slot back.

## Not known

Whether `scandal-duckdb/tests` and `target/duck.sh` cover remote reads; whether a `Bank` shared by all scans fits
DataFusion's memory pool; what alignment a read needs (`DF/files.rs:33-39` decides it by format today).
