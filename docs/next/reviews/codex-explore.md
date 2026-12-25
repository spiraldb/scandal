**Do not merge unchanged.** I found a case where parallel exploration returns a deleted row, and another where it fails a scan by inspecting a child that was already pruned. The adaptive filter changes have two material cost problems. I found no new deadlock or lost wakeup.

This is a read-only review. I did not build, run tests, edit files or start subagents. The code references below are verified by reading. The failing inputs and interleavings are deductions, not reproduced failures.

One scope detail matters. `ngates/sn-explore` is at `6b0f6653`, and its merge base with `fb5a49db` is `8acfb57b`. I reviewed the requested two-endpoint diff and isolated the two implementation commits, `8f7c8c68` and `82a3a4c3`. I read D22–D26 and the three primitives reviews from `8e5fbe08`, where they are available.

File references below are relative to `crates/scandal-next/src/` unless otherwise specified.

## Findings in the explore commits

### 1. Critical — A split can put a deleted row back into the result

`explore.rs:254–261,407–409,482–485,524–525`  
`known.rs:154–185`

**Verified.** `Cursor::divide` splits `Ahead` at `cut`, but returns the first candidate `next` at or after that cut. `Explore::divide` uses `next` as the end of the left task. When `next > cut`, the task and its knowledge disagree about which rows it owns.

`Ahead::clip` does not enforce `self.end`. Beyond the clipped `near` set, it consults `far`, which can still contain rows excluded by column evidence or resident deletes.

**Failing input.** Use the existing plain eight-byte codec, two workers, ample memory, `Lookahead::Fixed(1)`, one projected column, no filter and no limit.

- The column has two leaves of 32,768 and 131,072 rows.
- The second leaf has a resident delete at local row 32,768, or root row 65,536.
- The first batch finishes at 32,768. Looking ahead into the second leaf has already applied its delete to `near`.
- The first exploration goal is 256 KiB, giving a split size of 32,768 rows. The proposed cut is 65,536.
- The next candidate is 65,537. The left task owns `32768..65537`, but its `Ahead` ends at 65,536.
- Cutting that task consults `far` for `65536..65537`. Row 65,536 becomes a candidate again.

The delete was resident, so there is no pending delete to remove it later. This violates the shrinking-candidates invariant in `docs/next/DESIGN.md:40–47,59`.

The batching constants and first grant that make this input work are in `policy.rs:11–23` and `scan.rs:455–458,607–611`.

**Smallest fix.** Use `cut` as the boundary of both tasks and both `Ahead` instances. Keep the `next_row` lookup only to establish that the remainder is nonempty. Let the right task find its first candidate when it runs.

I would make this the first regression test, checking actual row IDs in both ordered and unordered scans.

### 2. High — Speculative splitting can fail on an entirely pruned child

`explore.rs:105–108,245–247,398–407,588–603`  
`plan.rs:162–169,232–240`

**Verified.** `Column::crossing` calls `Plan::child` before checking whether the cut is already a boundary. `Cursor::divide` checks for surviving rows beyond the cut only after constructing those children. Errors propagate through the exploration task.

**Failing input.** Use four 32,768-row leaves, the same initial grant as finding 1, and resident root deletes excluding everything from 65,536 onward. Have the lazy child constructor return an error for child 2.

The first batch ends at 32,768. The proposed split is exactly 65,536. `crossing` asks for child 2 and returns its error, even though neither the remainder nor that child has a candidate.

With one worker, the scan never needs child 2. This is also realistic for unsupported layouts discovered lazily by the Vortex reader in `crates/scandal-next-vortex/src/column.rs:62–65,75–84`.

**Smallest fix.** Check for a surviving remainder before inspecting children. Recognize boundaries directly from `row_ends`. If an optional split cannot establish that crossing a child is safe, decline the split and let ordinary descent report any error that becomes required.

That also avoids building a boundary child twice.

### 3. High — A parked batch can retain whole decoded columns outside the memory budget

`batch.rs:115–120,133–136,147–151,161–167,283–306,322–325`

**Verified.** The old implementation compacted retained decoded columns whenever candidates shrank. The new implementation delays compaction until a column is needed again or the batch waits. Only the first of four `Outcome::Wait` paths calls `compact`.

**Failing interleaving.**

1. Filter column `a` is decoded whole. One row survives, and `a` is also projected.
2. The bytes declared by output column `b` are already present.
3. Opening `b` returns `Step::More` for a dictionary. This is a real path in `crates/scandal-next-parquet/src/chunk.rs:276–284`.
4. The batch parks at `batch.rs:166`, retaining all decoded values of `a`. Its leaf reservation has already been released.

Repeat across batches with slow dictionary reads. Each parked batch can hold a large decoded array for one survivor, invisible to admission accounting.

Waiting for another worker to finish opening a shared leaf can reach the same problem without a new physical read.

**Smallest fix.** Give `Batch` one method that compacts and constructs `Outcome::Wait`. Route all four waits through it. This makes the intended memory invariant explicit and removes repeated return paths.

### 4. Medium — A clock with insufficient resolution makes sparse filters choose whole columns

`ledger.rs:49–56,126–155`  
`batch.rs:241–267,271–279`

**Verified.** Zero-duration measurements are accepted as valid costs. The rate is the minimum of the last two measurements. When both predicted costs are zero, the trial is free and the selection expression chooses `Whole`.

**Failing input.** Use a frozen clock, which the existing test host supports at `tests/mod.rs:178–180`. Give an infallible condition several large leaves with one surviving candidate in each, using resident deletes to remove the other rows.

The first two sparse evaluations establish a survivor rate of zero. On the third, both predicted costs are zero, `again` is true, and `Whole` wins. This repeats indefinitely.

A condition that needs one value can evaluate a million. Batch cutting bounds candidate rows, so it does not bound this expansion. Even a single zero sample can contaminate a previously useful rate because `Cost::per_row` takes the minimum.

**Smallest fix.** Ignore zero-duration samples in `Cost::add`. Continue recording rejection counts. Keep `Survivors` as the fallback for sparse batches without a usable measurement.

### 5. Medium — Old dynamic-filter results can suppress a newly tightened filter

`ledger.rs:64–83,145–155,181–188`  
`batch.rs:141–153`

**Verified.** `pays` renews the filter's patience when its generation changes. `filtered` accepts only the condition ID and cannot tell which generation produced the measurement. Also, `answered(true)` clears `futile` without clearing an existing `skip`.

**Failing interleaving.**

1. Four workers evaluate a loose dynamic condition that rejects nothing.
2. The bound tightens. A fifth worker enters `pays` and renews the entry.
3. The four old evaluations finish and record four futile answers against the renewed entry.
4. The fifth worker records a useful answer. `futile` becomes zero, but `skip` remains one.

The next batch skips a condition that has just demonstrated its usefulness. Larger groups of outstanding evaluations can leave longer skips.

This affects cost. Dynamic filters are advisory under `docs/next/DESIGN.md:49–55`.

**Smallest fix.** Clear `skip` on a useful answer. Attribute adaptive feedback to the generation sampled before evaluation and discard stale feedback. Apply the same rule to evidence if the shared `Patience` implementation remains.

### 6. Low — An explorer panic leaves the new active-explorer counter elevated

`scan.rs:364–374,409–420,652–674,865–879`

**Verified.** `State::start` increments `exploring.0`. Both ordinary success and returned errors decrement it. A panic inside `Explore::run`, such as a panic in a child constructor, bypasses both decrements. `State::close` does not clear the counter.

The older `claimed` counter has the same panic-path issue. The scan closes and wakes workers, so I found no resulting hang. Only the peak explorer count is publicly reported.

**Smallest fix.** Delete the active and peak explorer instrumentation once the scaling experiment is finished. If it remains, make claim cleanup cover unwinding as well as ordinary returns.

## Regressions in the requested endpoint diff

These come from the divergent history. They are absent from the two explore implementation commits themselves.

| Severity | Finding and concrete input | Smallest fix |
|---|---|---|
| High | **Pruned bytes are read again.** `scan.rs:311–314`, `reads.rs:414–429` restore a fixed 64 KiB bridging allowance. Two 16 KB surviving pages around a 32 KB rejected page become one 64 KB read even on a 10 µs link. The exact regression test exists at `fb5a49db:crates/scandal-next/src/tests/pruning.rs:113–127`. | Preserve the base's round-trip bound on gaps and its mandatory link estimate. |
| Medium | **Unreachable dictionaries accumulate.** `resolve.rs:559–583` returns immediately while under budget. `crates/scandal-next-parquet/src/file.rs:26–29,81–89` also keeps every visited group's fields for the file lifetime. With 300 independent 1 MiB dictionaries and ample memory, completed groups can retain all 300. The removed test at `fb5a49db:crates/scandal-next/src/tests/cost.rs:105–137` checks this case. | Preserve the base's unreachable-cell cleanup and weak group ownership. |

The base records the measured motivation for both fixes in `fb5a49db:docs/next/BOARD.md:816–819`. I did not independently measure those figures.

The endpoint diff also removes the new DuckDB reader and standalone comparison crate, including `fb5a49db:crates/scandal-next-duckdb/src/lib.rs:1–12` and `fb5a49db:crates/scandal-next-compare/Cargo.toml:1–26`. I would integrate the two implementation commits onto the newer base and retain its reader, policy and test changes.

## What I checked and found sound

These conclusions are from tracing the code, subject to the findings above.

- **Shared leaf ownership.** A cut through a known leaf clones its `LeafRef`. A newly discovered crossing leaf is stored on both sides, and later descent reuses its slot. I found no independent double-open path introduced by this mechanism. `explore.rs:588–636`, `resolve.rs:183–192,400–462,480–505`.
- **Ordinary split coverage.** When `cut == next`, the two cursors partition their rows correctly. The shared `far` knowledge is copied before mutation where necessary. `known.rs:154–185`.
- **Ordered delivery.** Exploration replaces its claimed position with batches and remainders under the scan lock. Later finished output waits for the smallest live position. Sequence assignment is serialized. `scan.rs:626–650,670–693,716–739`.
- **Limits.** Struct division and the existing concat split are disabled under ordinary finite limits. I found no new path around delivery truncation or cancellation of excess tasks. `scan.rs:452,568–570,634–649,745–768`.
- **Waiter races.** The initial waiter count covers completion before parking. Pointer identity protects against stale wakeups after position reuse. I found no new lost wake or deadlock. `reads.rs:26–37`, `scan.rs:386–397,853–863`.
- **Whole-form row filtering.** For valid input coverage, `whole` contains every open row. Filtering by rank and intersecting with `open` preserves previously proven rows and prevents excluded rows from reentering through the filter. `batch.rs:244–265,271–279`.
- **Fallible conditions.** They always receive the open survivors. Earlier guards still constrain condition selection, and pending deletes run before exact evaluation. `condition.rs:157–165`, `batch.rs:122–138,215–220,245–247`.
- **Extra physical reads from the whole form.** I found none directly. Its additional rows come from already decoded columns or leaves overlapping open rows. The additional risk is CPU and decoded memory. `batch.rs:223–239,271–279`.
- **Required errors.** Ordinary returned exploration errors still reach `finish`, and ordered errors remain deferred until their position matters. I found no new swallowed required error. Finding 2 is the reverse problem.

## What I would delete

**Delete `DIVIDE_LOOKS` and the repeated search for a better crossing.** `policy.rs:18–19`, `explore.rs:396–406,558–566`.

Try one cut. If an unopened child prevents sharing it safely, leave the remainder intact. That removes the retry constant, the cut-moving loop and the need for `Cross::Closed(u64)` to carry an endpoint. It also makes speculative exploration easier to reason about. The performance effect needs measurement.

I would also retain the newer base's deletion of the unknown-link path, including `UNKNOWN_ROUND_TRIP`. D14 and D19 already settled that question.

The most important architectural fix is smaller still. **A split should have exactly one physical boundary.** Finding 1 exists because the code lets a candidate lookup redefine that boundary independently of the evidence lattice.