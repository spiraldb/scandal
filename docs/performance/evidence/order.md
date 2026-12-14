# Can resident page proofs predict the next filter?

**Keep EWMA.** A bounded first choice recovers the delayed two-filter
opportunity, but the same choice promotes a cheap dictionary that leaves
both other filters outstanding. The worker and its ordering policy are
unchanged.

## What was measured

Each [trial](../../../crates/scandal-parquet/tests/order_shadow.rs) runs a
sequence of independent, single-group Parquet files through one ordered
worker. As in [the physical controls](baseline.md), the worker uses
AlwaysLate and Adaptive evidence, with resident footer and page indexes,
coarse morsels, a 64 MiB segment budget and one 30 ms sleep per dispatch
containing any cold read. Concurrent reads pay the delay once. Only the
dictionary value page is a host memory hit. Codes are cold and values
still require decoding. There is no bandwidth throttle. Timing runs
disable the observer. Each arm reopens its file from the same resident
bytes before the timer starts, giving each scan a private zone-answer
cache. Timings start at scan construction and include output
materialization. Checks cover all ordered values and validity, lack
of fusion, drainage and active read credit release.

The CSV records the chosen order separately from observations. For each
non-projection wave, `dispatch` lists the filter input chunks overlapped
by issued requests. This includes dictionary values and codes, so a field
may repeat. For disjoint inputs the first observed field must match the
head and the first occurrences of fields must form a subsequence of
the chosen order. A proof can eliminate a later read. Dispatch cannot
establish the exact evaluation order for cached inputs, two uses of one
field or predicates that need no read.

Each predicate is an infallible unsigned comparison. Except for Overlap,
each tests a distinct field against zero.
Every legal permutation runs on each file with a fresh EWMA table and
equal structural priors. Two additional scans run on the same bytes.

* Current keeps the canonical expression order and shares a real
  `ConjunctEwmaTable` via `with_ewma` within the stream. A new stream
  or repetition starts cold. Only this run updates that history.
* Shadow takes the entering order before **any** run on the file, then
  examines the head and at most two challengers. The [offline rule](../../../crates/scandal-parquet/tests/order_shadow/selection.rs)
  intersects live units with each input's mixed pages. If one unresolved
  scope strictly contains another, the containing predicate could retire
  the other read. Give it at most one dependent RTT plus the other
  input's cold page bytes less its own at 100 MiB/s. Give no credit for
  retiring a projected input or the only input of two predicates.
  Preserve ties and keep the rest in order.
  Run the resulting order as a fresh scan. Charge index processing and
  ranking to shadow. This measures a single intervention on current
  history. It does not simulate learning from earlier shadow outcomes.

The opportunity score is conditional on rejecting the entire smaller
scope. It has no rejection probability or model for compute and peak
memory. It cannot certify elimination. All files fit well within budget.
No future answers, domain labels, stream names, timings or match counts
enter the rule. The scorer sees only resident indexes, the entering
order, input count and whether A is projected. It never executes a
predicate itself.

## Workloads and scoring

A, B, row and rate use 4, 6, 12 and 8 units per page with 1,024 rows per
unit. All scans return row and row × rate. Shift has four B-favorable
domains then four A-favorable domains. Other streams have one of each
layout except for Overlap. Shared returns A alongside the row and total.
It shares A between filter and projection. Correlated lets matches reach
into the smaller uncertain scope while preserving the same page proofs. Clustered
and Scattered add a two-value dictionary C with eight-unit pages, selecting
half the rows in runs or every other row. Four also projects A and adds
a fourth predicate D, correlated with C, with four-unit pages. The
positions and counts of exact matches change inside unresolved pages
between repetitions in these six streams.

Overlap is a separate control for two filters on the same field. Here A
means `a > 0` and B means `a != 7`. Both require the same mixed pages.
In the first file half of rows have zero and one eighth have seven. In
the second file these frequencies reverse. Repetitions rotate positions
while preserving frequencies. Both orders must retain 9,216 rows and
issue a single filter read, followed by one projection wave.

Rotate and reverse run order within each file. Use repetitions 0–2 to
select the fastest median fixed order per stream and separately per domain.
For a third reference, precompute the fastest median order reachable
from every possible entering EWMA order on each domain. Allow keeping
the head or promoting the second or third predicate, preserving the
remaining order. Freeze these lookups and both unrestricted references.
Only the actual entering order indexes the reachable lookup in each
held-out trial. Compare the other seven repetitions, including
new exact match patterns. Report medians of stream totals. Savings are
paired current minus shadow, with the full observed range. Gap closure
is the ratio of two medians. Divide paired savings by the paired gap
from current to the selected per-domain reference. For a pooled result,
sum the participating streams within each repetition before taking medians.
Require a median reduction of at least one cold wave for meaningful
headroom. The reference is a replay of independently
selected alternatives, never a minimum over the scored timings.

## Held-out results

The five streams with at least one wave of headroom closed **29.43%**
of the elapsed-time gap. Restricting the reference to reachable orders
raises this to **32.78%**. Both miss the 50% target in every held-out
repetition. Controls with no wave to save had little impact.

| Pooled streams | Saved ms | Unrestricted gap ms | Closed [paired range] | Reachable gap ms | Closed [paired range] |
| --- | ---: | ---: | ---: | ---: | ---: |
| Five eligible, 16 files | 89.36 | 303.61 | 29.43% [29.19, 29.73] | 272.60 | 32.78% [32.44, 33.41] |
| All seven, 20 files | 89.09 | 303.96 | 29.31% [29.18, 29.67] | 273.01 | 32.63% [32.42, 33.34] |

Times below are milliseconds. The fixed column names the order selected
on the first three repetitions. Gap closure uses the unrestricted
per-domain reference. Differences use paired measurements, so the
medians need not subtract exactly. Independent reference selection
can leave a reachable order slightly faster on the held-out repetitions.

| Stream | Current | Fixed | Per domain | Reachable | Shadow | Saved [min, max] | Gap closed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Shift | 552.15 | AB 612.89 | 491.12 | 491.12 | 491.63 | 60.57 [59.70, 61.59] | 99.5% |
| Shared | 184.26 | BA 153.65 | 123.08 | 123.08 | 153.67 | 30.36 [30.11, 30.65] | 50.1% |
| Clustered | 244.39 | ABC 214.57 | 184.18 | 184.23 | 244.58 | −0.14 [−0.70, 0.06] | −0.2% |
| Scattered | 244.66 | ABC 213.88 | 183.55 | 183.49 | 244.99 | −0.35 [−1.28, −0.12] | −0.6% |
| Four | 305.60 | BADC 275.44 | 244.55 | 275.29 | 306.25 | −0.65 [−1.34, −0.20] | −1.1% |
| Correlated | 184.36 | AB 184.17 | 184.14 | 184.14 | 184.41 | −0.09 [−0.37, 0.08] | No headroom |
| Overlap | 123.36 | BA 123.20 | 123.28 | 123.28 | 123.28 | −0.07 [−0.74, 0.21] | No headroom |

* **Shift.** In every held-out repetition current started with A, then
  took one file to switch to B. It also needed one file to switch back to
  A. Shadow picked the right first predicate immediately in both phases.
  It saved 30.34 ms at cold start. Cold waves fell from 18 to 16,
  reads from 26 to 24 and bytes from 1,983,144 to 1,901,180.
* **Shared.** Withholding all credit for projected A is conservative.
  B can eliminate one A page while projection still needs another.
  Shadow missed that first opportunity but saved the second, going
  from six waves to five. The reference needed four.
* **Correlated.** The apparent opportunity survives in the indexes,
  but an exact match in the smaller scope prevents eliminating its read.
  All policies needed six waves.
* **Overlap.** Both filters share A. Each order dispatched A only once
  per file, with four waves total including projection. Reversing which
  predicate rejected more rows did not change the 1,180,142 cold bytes.
* **Clustered, Scattered and Four.** The small C codes span the entire
  live selection. Their price and potential coverage push C ahead of
  B on the first file, leaving survivors on both unresolved inputs.
  Shadow used 8, 8 and 10 cold waves respectively, matching current.
  The reference needed 6, 6 and 8. On Scattered, for example, shadow
  transferred 561,511 bytes against 560,448 for current and 478,484
  for the reference. There was no compensating benefit from fewer reads.
* **Reachability.** On Four domain 1 the entering order was CDBA or
  DCBA. Moving any of the first three predicates to the front leaves
  B ahead of A, costing five waves. Promoting A from fourth takes four
  waves in every scored repetition. This accounts for one of the two
  missed waves on Four. On the first file promoting B was possible.
  Both missed waves on Clustered and Scattered were also reachable.

Planning took 2.51 µs median and 4.55 µs p95. Worst median regression
on a single domain was +0.37% on the first Scattered file. Four
had the largest median cold-start loss (+0.55 ms). Worst individual
pair was +1.66% on Shift domain 5 (zero-based). Repeating an identical fixed
order in the shadow arm before charging planning gave an absolute wall
difference of 0.072 ms median and 0.671 ms p95. The node was shared.
Small changes are inconclusive. The first-output comparisons track wall
times closely here because each file yields one output. This evidence
does not establish a speedup on local storage or a concurrent host.

## Reproduce

These [1,400 measurements](order.csv) use the filter implementation from
`01898049`. In a trusted Ohm subshell, run the optimized test on an
available CPU. The measurement
used CPU 19. The [analysis](order.py) checks that the EWMA and shadow
runs reproduce the corresponding fixed order's observed filter fields,
cold reads, bytes, waves and resident dictionary hits in every repetition.

```sh
taskset --cpu-list 19 cargo +ohm --config profile.samply.codegen-units=16 \
  --config profile.samply.debug=false test --profile samply --locked \
  -p scandal-parquet --test order_shadow -- --ignored --nocapture \
  --test-threads=1 > /tmp/order-measure.log
sed -n 's/^test measure_orders \.\.\. //; /^order,/p' /tmp/order-measure.log \
  > docs/performance/evidence/order.csv
python3 docs/performance/evidence/order.py
```
