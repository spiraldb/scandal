**I would fix the evidence compiler before trusting scan results.** I found a wrong-row case with valid data, two more ways to get wrong rows through the format API, a hang, and several ways for work to grow without regard to the configured budget.

I read `DESIGN.md`, `BOARD.md`, the primitives reviews, all of `crates/scandal-next/src`, the four format readers, and the relevant simulator and shared compiler code. I checked the earlier reviews for overlap. No edits, builds, tests or subagents.

References below are relative to `crates/scandal-next/src` unless otherwise specified. The implementation details are verified by reading. The counterexamples and their consequences are inferred, without execution.

## Wrong rows

**1. Critical — A Unicode prefix can prove a false `LIKE` match.**

`condition.rs:339–351`, `crates/scandal/src/compile/evidence.rs:224–242`, pinned Vortex `vortex-array/src/scalar/typed_view/utf8.rs:123–136`.

The satisfaction rule assumes that failure to increment a prefix means every character is U+10FFFF. Vortex attempts to increment only the last character.

Take a non-null zone containing `"a\u{10ffff}"` and `"b"`. Query `LIKE` with the first string followed by `%`. Its minimum satisfies the lower bound. Increment fails, so the rule drops the upper bound and proves both rows match. Exact evaluation would reject `"b"`.

The simulator has no `LIKE` predicate (`tests/sim/table.rs:361–373`).

**Fix.** Return no satisfaction proof when increment fails. Delete the exceptional rule.

**2. High — An inexact string maximum can exclude a matching row.**

`condition.rs:428–429,475–500`, `crates/scandal-next-parquet/src/stats.rs:172–178`.

The engine keeps an inexact maximum whenever it differs from the minimum. That difference cannot establish that the maximum was rounded outward.

Take `["apple","zebra"]`, reported bounds `"a"` and `"z"`, `max_exact=false`. Equality with `"zebra"` can eliminate the zone. This requires an unrounded maximum. I verified the API accepts it, but have not established which real writers produce this particular case.

The simulator appends `"~"` to truncated maxima (`tests/sim/toy.rs:287–293`). The core test generates unrounded maxima only when the prefixes coincide (`condition.rs:808–817`).

**Fix.** Require readers to supply a trustworthy upper bound or omit it. Then remove the equality heuristic and `max_exact` from the core.

**3. High — A malformed concat child silently changes field identity.**

`plan.rs:254–262`, `evidence.rs:166–175`, `fields.rs:108–136`.

Bind the query correctly to `{a:i64,b:i64}`. Have a concat child return `{b:i64,a:i64}` with `b=9,a=1`. `WHERE a=9 SELECT a` can return 9. The child passes the row-count check, and reconstruction uses the parent's names.

This occurs after successful query binding. The simulator changes the query schema, while its children share one schema (`tests/sim/oracle.rs:329–336`, `toy.rs:453–475`).

**Fix.** Check child dtype alongside row count, as refinement already does (`evidence.rs:148–150`). Check struct field edges too.

## Hangs and panics

**4. High — A cyclic plan can trap a worker forever.**

`explore.rs:143–145,196–213`, `plan.rs:255–262`.

Construct a one-row concat whose lazy child returns the same plan through a captured `Weak<Plan>`. Every descent has the same address, count and schema. The loop never produces a batch, wait or error. Cell dependency cycle detection never participates.

The toy builds a finite hierarchy (`tests/sim/toy.rs:704–756`).

**Fix.** Reject an ancestor revisited at the same place during descent. At minimum reject a child identical to its parent. D11 explicitly requires malformed plans to fail (`docs/next/BOARD.md:71`).

**5. Medium — Two valid boundary values cause arithmetic panics.**

- `reads.rs:460–461` computes `object + 1`. A single read with object ID `u32::MAX` overflows or constructs a reversed tree range. Use an inclusive upper tuple within the same object.
- `explore.rs:397–400` computes `rows.start + 2 * keep` before testing remaining length. Give an unopened child almost the entire `u64` address space, refine it to empty, then leave a final struct with one row remaining after the first batch. Parallel division can overflow. Compare the remaining length before adding.

The simulator generates fewer than 41 files with small sequential identifiers (`tests/sim/oracle.rs:123–143`, `toy.rs:455`). I found no corresponding overflow at the signed boundary itself.

## Unbounded work and memory

**6. High — Shared dependencies can cost exponential work.**

`resolve.rs:475–490,538–558,650–660`, `evidence.rs:412–420`.

Build 25 layers of two cells each. Each cell depends on both cells below it. The bottom pair shares one pending byte cell. The recursion checks ancestors, but revisits shared descendants along every path. Cost estimation repeats the traversal. Registration can install millions of waiter events for one read.

The toy's dictionary and index dependencies are shallow (`tests/sim/toy.rs:660–666,863–895`).

**Fix.** Visit each cell once per cost calculation and each slot once per waiter and urgency during a sweep. Preserve ancestor checks for cycles.

**7. High — Ordered zero-column output can accumulate indefinitely.**

`batch.rs:174–187`, `scan.rs:667–678,824–833`.

Delay the first group's delete read. Follow it with arbitrarily many resident groups, ordered output, empty projection, no limit. Finished empty structs have zero buffer bytes. They leave the ready queue and accumulate in `tasks`, consuming neither admission allowance.

The simulator checks `peak_bytes`, derived from read-slot accounting (`tests/sim/oracle.rs:391–400`, `reads.rs:172–183,372`). It misses these allocations.

**Fix.** Count finished batches against the existing ready-work bound. Preserve the head exception.

**8. High — One surviving page defeats cleanup of subsequent pruned pages.**

`explore.rs:446–479,539–555`.

Modify `tests/nested.rs:149–162` so the first page survives and the next million are excluded. Validity leaves accumulate because `best` is now populated. The cleanup added for fully excluded scans runs only when `best.is_none()`.

The existing regression excludes every page. The simulator's memory counter misses unclaimed leaf allocations.

**Fix.** End the current batch at its existing cut when exclusion follows a survivor. The next cut can use the existing empty-prefix cleanup.

## Read and found sound

- Nullable ancestor reconstruction and dictionary testing at each nullable depth (`fields.rs:68–104,140–157`, `condition.rs:280–302`).
- NaN-bound removal and signed-zero widening (`condition.rs:570–577,607–635`).
- Delete application before fallible evaluation, survivor-only execution of fallible conditions, and preservation of previously proven rows (`batch.rs:136–152,257–280`).
- Dynamic satisfaction never becoming permanent evidence (`evidence.rs:265–269`).
- Shrinking unopened regions, ordered delivery across address gaps, and limit truncation (`explore.rs:177–188`, `scan.rs:605–610,709–732`).

I found no additional concrete wrong-row case in those paths or in ordinary filter/output column sharing.