# Joined6 integration

## Parquet SF1 T6 at one partition

Zonecut (1685866e, merged in 4bfd5d27) introduced the regression in
62eb4bab at the line that became `lattice.rs:365` on 76116636.
`f.undecided(self,r.rows.clone()).is_empty()` in `Lattice::advance`
builds masks for the remaining region to decide whether a scalar proof
should precede division. The current row group can be much shorter.
Each switch between that group and the remaining region replaces the
cached guard mask. Sparse matches in the current group then get unioned
with the untouched suffix over and over, even when division is impossible.

The prediction was that checking coverage before dividing costs one lookup.
The lookup reused a mask only when both spans were identical.
The division decision needs just the existence of an unmet required test.

DataFusion owner, one partition, Parquet SF1 lineitem. Each row is a single
`compare --plan --scan-only` run under Callgrind collecting inside `Owner::step`.
Reads and bytes are scan counters. Pieces count `Placed::piece` calls, closes
count regions and opens and decodes count Parquet `Pages` codec calls.
A decode can consume multiple pages. Ir and the inclusive cost of
`Facts::undecided` are in millions. The measured link can change read grouping.

| Revision | Reads | Bytes | Pieces | Closes | Opens | Decodes | Scan Ir | Undecided Ir |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| fused eb137373 | 367 | 48,060,043 | 50 | 49 | 1,176 | 266 | 1,278 | 2 |
| joined6 76116636 | 357 | 48,059,181 | 50 | 49 | 1,176 | 216 | 2,894 | 1,618 |
| joined6 + efff0550 | 357 | 48,059,181 | 50 | 49 | 1,176 | 216 | 1,280 | 2 |
| both merges 9aec5000 | 202 | 48,058,197 | 50 | 49 | 1,176 | 196 | 1,302 | 2 |

Changing only the division question recovered the fused instruction count.
Both cut paths require visibility and use the same short-circuit test for
a missing predicate on the current span. Division already requires that
span to reach the region end. The two-group test went from four extra
guard checks to zero. All 41 aggregate tests passed.

## Joining neighbouring reads

Merged pqreads (41ecc8ae) in 90ae9ab6, then topk (8763038e) in 9aec5000.
A short first pin can be a header for hundreds of kilobytes of contiguous
data. The issuer prices that private required run together. When each side
exceeds one slot's share of the initial flight, only the gaps spend that
share. A single gap can spend at most the share divided by the number of
slots per worker, rounded up to whole slots. It must also cost less than
another request at the measured rate. The scan still needs spare credit,
an unoccupied gap and the head's reservation.

The same budget covers a chain of aligned columns and a gap between
dictionary and data runs. The separate alignment and slot-memory tests
are gone. A 300,000-byte flight across eight slots permits two 16,000-byte
gaps, even with 100-byte headers, and refuses a third. Both short-link
cases and the tests for split pins and competing readers pass.

### Getting the neighbours to the issuer

With both branches merged the Parquet joins still took 3,819/3,528
reads (DataFusion/DuckDB). In T8 and T9 the lineitem keys in group zero
occupy [4,203580), [203580,725966) and [725966,964882). The trace showed
three separate requests even though the gaps are zero. The issuer
cannot join inputs it learns about on different turns.

Pricing treated a projected advice key as paid because it adds no
bytes. But testing that key first can cost another request. The same
test can still save decode and host work after the projection read.
So the planner defers an unread, already projected row test until
then unless the expected transfer saving beats the request latency.
A resident key remains eligible immediately. The regression test asks
for both adjacent spans together and filters 128 rows to 32.

## SF1 on the SQL hosts

Each pair is first engine / new core. The figures are per-query medians
of three alternating pairs after warmup, with both arms in one process
under quiet.sh. Totals sum the medians. Wall and process CPU cover the
whole query. Reads count process read calls, including opens that read
metadata, net of the counter read. Differences under 5% count as equal.

Both binaries used Ohm 1.100.0-18 with defaults and LTO off, 16 codegen
units and glibc mmap/trim thresholds of 10⁹/10¹¹. DataFusion used
`compare --engines new,owner --reps 3`. A temporary copy of DuckDB's
`duckdb_native_suites` ran its alternating repetitions on two connections
using `next_*`, setting `scandal_next_owner=true` only on the second.
