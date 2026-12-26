# Cursor: the open test failures

## LIMIT and OFFSET without an order: the test

The scan hands out the first `cap + skip` rows, in the order their pages land. OFFSET then drops
others than the first `skip`. SQL allows that. With delays of up to 0.3 ms put into a quarter of the
reads, 69 of 10,000 answers of cursor chose other rows, and none of owner or present did (one
partition, which they serve in order). Without the delays none did. In all 10,000 the number of
rows was right, each came from the table, and none came twice.

The two queries now name their rows (`string_agg` of the unique column). The test checks number,
origin, duplicates, groups and sums, also of DataFusion's own answer, for every engine. A test of the
check rejects lost, extra and repeated rows. DuckDB promises the first rows and is still compared exactly.

## A scan that ended kept its device: the engine

A cancelled cursor held pages, output, memory grants and queued reads until the host dropped the
plan. The DataFusion host did not even cancel it: a flag let a partition start again later.

- The scan has one reference to its device, and ends by dropping it. A running step holds on until it
  returns. So all of the device's memory goes at once, also if other workers are never polled again.
- A device dropped by its last worker cancels its scan.
- A read asks its scan whether it is still wanted. Both hosts drop it before the transfer if not.
- The restart flag and the lease of a partition are gone, and so is the test that demanded a restart.
  Slices left by one partition still go to the others.
- `bytes_read` was 0 without the `counters` feature, in DataFusion's metrics too. This alone failed
  `the_last_stream_cancels_the_scan`. It is counted at issue, beside `reads`, and steers nothing.
`a_read_that_never_runs_is_a_failure` assumed reads on the runtime. It now asks for all rows or an error.

## DuckDB revision check: the test

It took a process-wide row counter as its signal, so another test's rows changed the file before the
bind. Alone 0 of 300 runs failed with either engine, in the whole binary 1 of 8 with cursor and 2 of 8
with owner. It has a process of its own, and tries again if the change came after the last row.

## Ran

Cursor and device suites at 2,000 cases; `scandal-next` library (691); all five Loom models of the cursor,
seen in the log (CI's log check does not name them); format crates; DataFusion with three engines;
DuckDB with cursor, three times. Not run: clippy, DuckDB with the other engines, timings.
