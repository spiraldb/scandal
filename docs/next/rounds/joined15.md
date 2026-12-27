# Joined 15

One Scan. TPC-H and pruning merged at d247e45e7 and dc91a2e5e.
45ce4d8f6 and 3151457ab unified the format API and evidence picker.
The deferred winner price uses the same link cost as other evidence.

| Merge | Source | Change |
|---|---|---|
| 7f694a143 | 9252eae4a | Memory wakeups, link fit, bind and host lifetimes |
| ed54c0ff8 | 2fcdd95d2 | Sorted key search and catalog pruning |
| 4f521732e | f281b5761 | Lance row counts and Iceberg widened zones |

Both hosts state their native batch size. DataFusion now exports the
batch it took directly. Removing the shared suffix queue closes the
interval in which a peer could see end of scan before suffix publication.
The opening lock is released before invoking callbacks.

## Projection

T10 kept its joins. Build barriers left customer projection on three
workers, and the exporter prepared chunks outside each slice. Cutting
after tests kept reads together and exposed assembly to idle workers.
The first split brought DuckDB Vortex T10 at eight from 89.7 to 66.4 ms.

4c1629414 against cfdf6253d. DuckDB states its vector size and DataFusion
its batch size. Cut surviving ranks at the last page end that fits, before
selection and assembly. A take walks every kth span and resumes at its
first unpaid span. Ordered and limited output use one take. Projections
and partials share the seats among waiting units. Once measured, another
take must save more uncovered worker time than its handoff costs.

The page keeps its rank index, evaluated children and credit. A run
becomes piecewise indices over its values. In eight retained batches the
dictionary, run and list-view tests each shared one cast of 256 values.
Nine survivors on 128 pages gave two takes (8 + 1). Eight stretches
with two rows per page gave 16 batches instead of 64. With 128 seats,
128 stretches released together gave 128 takes for 16,384 pages and
2,048 batches. One poller drove the count. A contiguous filter
could keep the entire test allocation alive, so compaction copies that
run and passes scattered masks straight to the decoder.

DuckDB Vortex, alternating five times, median ms before → after.

| Query | 1 | 2 | 8 | 16 |
|---|---:|---:|---:|---:|
| T10 | 177.3 → 166.1 | 129.8 → 110.5 | 67.1 → 61.8 | 64.2 → 60.0 |
| T22 | 79.1 → 83.6 | 56.1 → 58.0 | 38.5 → 36.0 | 40.4 → 35.8 |
| T3 | 133.4 → 117.8 | 85.1 → 76.8 | 50.8 → 47.7 | 53.0 → 48.6 |
| T4 | 126.7 → 114.0 | 77.2 → 71.5 | 44.5 → 41.0 | 43.5 → 41.8 |
| Customer | 43.9 → 34.9 | 28.4 → 22.7 | 18.4 → 14.4 | 18.9 → 14.2 |

All 100 pairs matched. Counts in `/mnt/nvme/sn/bench/j15plan/pairs/splitcompact.times`.

## T22 on one worker

The two customer scans prepared 70 + 74 vectors each for phone (UTF-8)
and balance (decimal). DuckDB must receive every vector. Scandal was
also converting sliced FSST and decimal parts separately. In 09803d761
a single take can prepare the survivors of an exclusive page once and
slice the resulting values. This uses the existing compaction charge.
Without credit the original page stays in place. The regression checks
that three retained vectors point into one array of string views.

DuckDB Vortex T22, Ohm release, nine alternating pairs on one worker.
Median CPU 92.6 → 89.2 ms, peak RSS 111 → 121 MiB. Both read 6,996,576
bytes in 19 reads and gave the same answer.

## Checks

T3, T6, T10, T22 and C19–23 at eight workers on Vortex and Parquet
matched all 36 stored cursor hashes. One pass per host with Ohm.
DataFusion debug ran after the merges, DuckDB release after 09803d761.
Focused scheduler, key, memory, link and both hosts’ lifecycle tests
passed, as did 18 core Loom models and 2,000 cases each for the four
scan generators, both simulator hosts and both mixed layouts.
No full suites.
