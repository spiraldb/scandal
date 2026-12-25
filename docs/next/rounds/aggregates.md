# Scalar aggregates from zones and rows

## Design before the experiment

Try one residual row set per measure. Keep filter truth and visibility in
`Known`. At a row-group struct, after ordinary evidence, take a zone only if
its entire physical range is still a candidate, every required filter holds
throughout, and no delete is outstanding. Never clip a statistic to fit a
selection. A resolved delete disqualifies just the zones it touches. Reject
dynamic filters since the host cannot recheck discarded rows.

A pruning bound does not say that any row attains it. Keep the existing
`Evidence::Zones` cell and add explicitly exact, typed integer answers to
`ZoneTable`. No conversion from bounds or dictionary entries. Exact null
counts suffice for COUNT(x) and for the all-null answer to every measure.
Missing is different from SQL NULL. COUNT(*) counts survivors.

Record coverage as a fact per measure. The residual is `Known::lacking`
after filtering. Give each contribution to the batch owning the zone's
first physical row, even if a cut splits coverage. Merge contributions
when batches join. For each column, read only leaves touching the union
of its residuals, then reduce each measure on its own subset. Emit a single
row of partials per nonempty batch. The host starts with zero counts and
NULL extrema and sums, and combines partials by addition, min or max.

Use i64 inputs and mathematical i128 SUM. Even u64::MAX inputs fit in
any order. This does not implement checked i64 addition. A prior MAX
followed by [1, -1] must overflow under that contract even if the stored
sum is zero. That needs a domain proof or ordered reduction with safe
spans, as in `aggregate_order.rs`. Exclude floats, strings and narrow sums.

First try only facts already available, including cells delivered for the
filter. Filter evidence can eliminate all columns. Aggregate evidence saves
payload only where the filter keeps a whole zone and **all** consumers of
a leaf can skip it. Price a separate fetch against those bytes and any
exposed round trip. Never infer its value from rejection rate.

For grouping, a zone also needs an exact constant key (including a proven
all-null key). Equal non-null extrema with unknown or mixed nulls do not
suffice. Attribute the contribution and residual rows to the same key.
Leave grouping out of this experiment.

## Result

**Yes for these scalar measures.** One `Fact::Answered(slot)` per measure
in `Known` suffices for coverage. It needs a value as well. A list of
(first row, slot, partial) travels with the proofs through clip and extend.
A second table may fill a hole but cannot offer an overlapping partial.
There is no new scheduling stage or evidence kind. The old `ZoneTable`
alone is insufficient. Its minimum has no exactness flag, `max_exact` is
consumed when cleaning bounds and there is no wide sum. `ExactI64` is a
separate opt-in on the same cell. The type prevents accidental reuse of a
bound. As with null counts the format still has to tell the truth.

`Scan::aggregate` binds ordinary field demand. `Visit::answers` accepts
whole zones before the cursor cuts them. `Batch::wave` registers residual
leaves, and `Shared::reduce` decodes their union once per column, masking
each measure separately. Partial output uses u64 counts, nullable i64
extrema and nullable decimal(39,0) for i128 sums.

### Physical work

Measured with the in-memory Plain codec, a frozen clock and one read at
a time. Each cell below gives physical reads / bytes from `Scan::stats`.
Filter facts stay in both scans. Payload leaves align with zones.

| Case | Without aggregate facts | With aggregate facts |
| --- | ---: | ---: |
| One zone, only b answered | 2 / 64 | 1 / 32 |
| Same zone, both columns answered | 2 / 64 | 0 / 0 |
| Four zones, three different residual measures | 2 / 512 | 2 / 192 |
| Answered middle zone between two residuals | 2 / 384 | 4 / 256 |

In the four-zone case opens fell from eight to three. The middle case
shows why fewer bytes need not mean fewer reads. The first run of all
eight tests failed with “value used before it was resolved”. The bytes had
arrived but the aggregate wave had to drive the residual leaves through
`Until::Done`. Then only the middle case failed, at 3 / 320 with 64 bytes
bridged. The aggregate path now joins adjacent reads only. It also skips
projection speculation. Ordinary scans keep both policies.

A deferred 64-byte table used by the filter on b also answered b. The
scan read that table and 256 bytes of c. It never requested the separate
table for c. This conservative rule can lose a profitable read. Before
paying for an aggregate-only cell we would need to know what it could
answer and which physical reads would disappear. The current callback
only advertises a zone table.

### Oracle and limits

`tests/aggregates.rs` ran 500 deterministic tables twice against a row
loop. Seeds 1–500 vary range filters, zone widths, nullable i64 values
including both extremes, delete rates (0, 0.1, 50, 99.9 and 100 percent),
resident and deferred cells, missing answers by measure and deliberately
loose bounds. All 1,000 results matched. Totals include metadata.

| 500 scans | Reads | Bytes | Leaves opened |
| --- | ---: | ---: | ---: |
| Without aggregate facts | 1,547 | 228,096 | 2,008 |
| With aggregate facts | 1,549 | 220,728 | 1,912 |

This sample saves 7,368 bytes at the cost of two reads. It tests
correctness across subsets, not a workload distribution. Other tests cover
a sum above i64::MAX, a cut through a 150,000-row zone, duplicate offers,
adjacent groups with different residuals, late filter evidence, deletes
and an all-null zone. Only the **merged** result is invariant. A partial
may include a whole zone for one measure and a slice for another.

Deliberately omitted grouping, filter rechecks, checked narrow sums,
floating point (including NaN and signed zero), strings (including
truncated prefixes), nested fields, real format and host bindings, and
aggregate-only fetches. Only zone tables on the row-group struct participate.
If deletes are still pending or a filter needs decoded values at that
point, affected measures fall back to rows. No second pass looks for
answers later. Zero payload reads requires independently addressable
leaves. A leaf spanning two zones must still be read for the residual one.
The prototype does not solve D23 for deferred column structure, cost the
storage of partials, or optimize the scalar reduction loop.

### Verification

Used `cargo +ohm test` offline with three build jobs. No formatting,
Clippy, timing study or real-format benchmarks.

- `-p scandal-next --lib tests::aggregates -- --nocapture` passed 8/8.
- `-p scandal-next --lib -- --test-threads=3` passed 96, ignored the
  existing D23 test and failed the wall-time exponent assertion in
  `groups_under_one_table_cost_the_same_each`. That test passed in
  isolation unchanged. Its row-count assertions passed both times.
- `-p scandal-next --test sim oracle::oracle -- --exact --nocapture`
  passed 300/300 ordinary scans, with 29,217 reads and zero waste counter
  disagreements. The simulator reported repeat bytes in 127 cases and
  repeat metadata parsing in 26. It does not drive the new aggregate API.
- With `SCANDAL_CASE_COUNT=2000`, the separate repository regression gate
  `-p scandal --no-default-features --features merge,probe --test generated_execution generated_cases -- --exact --nocapture`
  passed seeds 0–1999, 6,250 variants, none skipped. Ohm refused to
  share `custom-labels` with default features, including after unsetting
  both trust flags. Omitted the optional `vortex-io` dependency that
  brings it in. The generator uses merge and probe and only records the
  `vortex-io` flag in its artifact metadata.
