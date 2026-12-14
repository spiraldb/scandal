# DuckDB aggregate pushdown and the three largest SQL gaps

DuckDB can give Scandal the entire ungrouped reduction. For the
[H-MIXED query](../../scripts/evidence_hosts.tsv), the table function now
returns one row instead of sending a million rows to a DuckDB aggregate.
This removes most of the local cost. The first measurement found four
serial metadata requests. The [follow-up](#follow-up-measurements)
removed one and measured the remaining overhead.

## What the optimizer owns

DuckDB's type-pushdown discovery skipped table functions without a cast
callback. The bundled aggregate rule now matches a scan directly or
through one projection of column references. It resolves aliases to
scan slots, then uses the existing physical column mapping and Rust
eligibility checks. It visits parents first so reducing an inner query
cannot expose a second pushdown over the same scan. DuckDB keeps the
whole aggregate if any measure or filter cannot be represented.

The bound table scan publishes one row after all workers contribute.
Leaving DuckDB's insertion-order requirement on that scan caused DuckDB
to create one local state even at eight threads. In a diagnostic build,
2,400 of 2,431 CPU samples landed on the same thread. Four Vortex payload
GETs ran in sequence. Disabling insertion-order preservation in the
diagnostic restored parallel reads. The optimizer can make that guarantee
locally by marking only the rewritten single-row table scan unordered.
Ordinary scans and the session setting are unchanged.

## Mixed aggregate measurements

Use the [host fixture and qualification procedure](evidence/hosts.md)
with DuckDB 2.0.0, Vortex v1 as the native Vortex reader, one million
rows, and CPUs 0–7. Times are warm SQL completion in milliseconds.
Every run checks results against the native reference. Local comparisons
use the pre-rule engine from the bitmap projection sprint and the same
optimized build settings on both sides. Each [block](duckdb-aggregates.csv)
runs four fresh processes in randomized ABBA or BAAB order. Average
the two process medians per build, each over 15 warm runs. Report
the medians of eight blocks and the median paired reduction.

| Format | Threads | Before ms | Pushed ms | Paired reduction |
| --- | ---: | ---: | ---: | ---: |
| Vortex | 1 | 7.20 | 2.55 | 64.6% |
| Vortex | 4 | 3.83 | 2.46 | 36.5% |
| Vortex | 8 | 3.31 | 2.55 | 23.8% |
| Parquet | 1 | 44.54 | 6.85 | 84.6% |
| Parquet | 4 | 14.50 | 3.75 | 74.1% |
| Parquet | 8 | 10.51 | 3.32 | 68.5% |

The separate local native comparison uses six processes alternating
reader order and ten warm runs per reader. In the CSV, A means the
pre-rule build for local blocks and the native reader for local_native
and s3_30ms. B always means the pushed Scandal scan.

| Format | Threads | Native ms | Pushed ms |
| --- | ---: | ---: | ---: |
| Vortex | 1 | 2.18 | 2.64 |
| Vortex | 4 | 1.78 | 2.43 |
| Vortex | 8 | 1.80 | 2.53 |
| Parquet | 1 | 43.20 | 6.86 |
| Parquet | 4 | 14.25 | 3.74 |
| Parquet | 8 | 10.20 | 3.32 |

The HTTP experiment uses loopback, 30 ms per request, 100 MiB/s and
3 MiB initial credit. Four processes alternate reader order, with two
warm repetitions each. Compare the pushed scan with the native reader
in the same process. These are separate from the local paired blocks.

| Format | Threads | Native ms | Pushed ms |
| --- | ---: | ---: | ---: |
| Vortex | 1 | 34.16 | 159.87 |
| Vortex | 4 | 33.65 | 160.08 |
| Vortex | 8 | 33.66 | 160.11 |
| Parquet | 1 | 173.82 | 133.94 |
| Parquet | 4 | 107.44 | 131.19 |
| Parquet | 8 | 104.04 | 130.14 |

Vortex still shows little local benefit from additional threads. In
separate 1,000-query profiles after restoring parallel reads, Scandal
used 2.64 CPU seconds at one thread and 7.27 at eight. Wall times were
2.64 and 2.76 seconds. The eight-thread native control used 4.03 CPU
seconds. At eight threads, malloc and free accounted for 13.8% of
Scandal's sampled leaves, DuckDB semaphore waiting for 6.4%, bit
unpacking for 5.1%, and the integer reduction kernel for 3.9%. Recorded
switch-out/in pairs rose from 296 to 113,373 across all threads.
Software CPU-clock sampling at 999 Hz reported no lost events. These
profiles show increased CPU and wakeup overhead. They do not isolate
a particular lock or prove the cost of each wait.

## Where the original gaps came from

Rank each distinct SQL query by its worst warm median paired ratio
across hosts, readers, worker counts and stores in the pre-rule sweep.
The first three individual configurations were all H-MIXED. The three
distinct queries below were all DuckDB Vortex at one thread. Timed
requests include SQL planning. Native Vortex can reuse metadata acquired
during untimed view creation. The Scandal file adapter reopens unversioned
paths to observe replacements between prepared executions.

| Query | Store | Scandal ms | Native ms | Paired ratio |
| --- | --- | ---: | ---: | ---: |
| H-MIXED | 30 ms HTTP | 165.48 | 33.84 | 4.88× |
| H-LIMIT | HTTP without added latency | 13.38 | 4.04 | 3.29× |
| H-TOPK | 30 ms HTTP | 486.29 | 210.52 | 2.31× |

**H-MIXED.** Server timestamps show HEAD, the same 1 MiB suffix twice
(bind and execution), then 15,992 bytes of zone metadata already inside
that suffix. Execution uses a bounded segment budget and does not
retain the tail for this lookup. After pushdown, removing only the
injected waits on those four requests moved the seven-run median from
159.22 to 36.98 ms. The native control took 33.68 ms. Both Scandal
runs requested 3,114,260 bytes. At eight threads the equivalent control
moved from 160.33 to 38.40 ms. Reusing bytes safely requires respecting
the execution budget and object identity across executions.

**H-LIMIT.** Both readers delivered 2,048 rows to Top-N. The static
predicate fragments candidate ranges and the dynamic threshold arrives
after reads have been committed. Uncached proof evaluation appeared in
393 of 2,312 local CPU samples. Moving the static filter to DuckDB in a
diagnostic reduced HTTP completion from 12.75 to 5.77 ms and requested
bytes from 4.49 to 2.43 MB. Supplying a fixture-specific upper bound
on watch ID before scanning reduced 12.68 to 6.59 ms while matching the
original result. Neither diagnostic is a general rewrite.

**H-TOPK.** Later chunks keep improving the descending threshold.
Both readers delivered all one million rows to Top-N. The traversal
policy waits for dynamic feedback before further lazy expansion.
The trace shows eight serial waves of two 108-byte payload reads each,
only 1,728 bytes in total. With the same SQL and requests, removing
startup delays alone reduced 488.48 to 364.45 ms. Removing only the
small payload delays gave 243.47 ms. Removing both gave 120.02 ms
against 120.19 ms native. This was the largest absolute time gap.

Restricting the ranking to 30 ms places four-thread Parquet H-SELECT
third (230.00 vs 106.62 ms). Removing the injected waits for non-tail
GETs under 32 KiB reduced a separate run from 229.46 to 169.52 ms.
Small follow-up reads explain part of this gap.

## Follow-up measurements

The [paired measurements](duckdb-feedback.csv) isolate three consecutive
changes. Each comparison starts from the preceding change. Use the same
DuckDB and one-million-row fixture as above. The HTTP runs use four
process pairs with alternating build order, two warm runs per process,
and 30 ms of injected latency. The CSV reports within-process medians.
The tables below take the median across pairs on each side.

### Reuse resident metadata

Metered Vortex readers can copy covered zone maps from the footer under
a separate grant. They still release the suffix before fetching missing
segments. On one thread this removed one GET and 15,992 bytes per query.

| Vortex query | Before ms | After ms |
| --- | ---: | ---: |
| H-MIXED | 161.09 | 129.59 |
| H-LIMIT | 168.85 | 136.64 |
| H-TOPK | 487.45 | 460.71 |

The HEAD and two 1 MiB suffix reads at bind and execution remain.
Cross-execution reuse would need an object freshness guarantee.

### Reduce DuckDB wakeups

The driver subscribes to budget changes while it has I/O to drive.
Eight pairs of local eight-thread H-MIXED processes alternated build
order with 175 warm executions each. Parking counts are per query from
an instrumented build. Voluntary context switches are process totals
divided by warm executions, including startup overhead.

| Reader | Parks before → after | Voluntary switches before → after | Wall ms before → after |
| --- | ---: | ---: | ---: |
| Vortex | 42.4 → 36.0 | 119 → 104 | 2.416 → 2.369 |
| Parquet | 64.2 → 53.7 | 162 → 138 | 3.346 → 3.248 |

This removes avoidable rescheduling. The wall-time changes are small.
Only 42 of 5,258 CPU samples contained `try_steal` in the eight-thread
diagnostic. CPU sampling cannot rule out off-CPU contention.

### Bound lookahead around dynamic feedback

With small pending reads on remote storage, a worker can overlap up to
eight pending contributions from a chunk sequence. This check uses the
previous reads' estimates. The next chunk could be larger. The ascending
Top-K control read 1,568 extra bytes with unchanged GET count and
129.13 → 129.47 ms completion. Descending H-TOPK replaced sixteen
payload GETs with two on one thread, fetching 56 additional gap bytes.

| Vortex query | Threads | Before ms | After ms | Native ms in after process |
| --- | ---: | ---: | ---: | ---: |
| H-TOPK | 1 | 456.96 | 238.04 | 210.59 |
| H-TOPK | 8 | 159.54 | 135.44 | 107.32 |
| H-LIMIT | 1 | 136.63 | 136.96 | 96.45 |
| H-LIMIT | 8 | 148.52 | 133.54 | 97.30 |

The eight-thread H-LIMIT baseline varied considerably across runs.
There is no reliable evidence of a remote H-LIMIT improvement here.

With local storage, four pending payloads give a worker room to coalesce
while awaiting its first projected batch under a static filter and a
dynamic predicate that currently accepts everything. Six local blocks
used ABBA or BAAB order with 15 warm queries per process. Each CSV pair
averages the two process medians for each build. H-LIMIT moved from
6.70 to 4.50 ms at one thread and 3.97 to 3.96 ms at eight. The local
change does not solve excess remote reads on H-LIMIT. A trial waiting
after one payload on remote storage raised the reverse-order control
from 144 to 363 ms, so remote reads retain the wider window.

For sensitivity checks, change H-LIMIT to descending watch ID, order by
user ID then watch ID, or take 10,000 rows. All three one-thread Vortex
controls stayed within 2 ms of baseline at 30 ms RTT over three warm
runs. One-thread Parquet H-LIMIT and H-TOPK retained their GET counts
and bytes, with 132 → 132 ms and 546 → 544 ms completion respectively.

## Reproduce

Run the ignored DuckDB `hosts::qualify` test using the [build settings](host-controls.md) with `SCANDAL_QUERIES=H-MIXED`, `SCANDAL_THREADS` set to
1, 4 or 8, `VORTEX_SCAN=v1` and `SCANDAL_HITS` pointing to the fixture.
For local blocks select `SCANDAL_READERS=scandal_vortex` or
`scandal_parquet` and `SCANDAL_WARM_ITERS=15`. For local native comparisons leave readers unset and use ten warm runs.
For HTTP leave readers
unset, set `SCANDAL_WARM_ITERS=2`, alternate `SCANDAL_REVERSE=1` with
unset and run [the HTTP driver](../../scripts/duck_hosts.py) with
`--store s3_30ms`. The delay controls above used a diagnostic server
that zeroed the delay only on the specified ranges.
