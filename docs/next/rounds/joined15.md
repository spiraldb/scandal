# Joined 15

TPC-H merged as d247e45e7, pruning as dc91a2e5e. One Scan.

DuckDB Vortex T10 kept the same joins. Build barriers separate orders,
lineitem and customer. In an eight-worker trace, 6, 12 and 3 batches
reached 6, 7 and 3 workers. Current Scandal can bisect runs and steal
morsels. It handed off 23, 46 and 12 batches across all eight workers.
The customer tests took only 2.5 worker ms. The coarsest tested field
set two stretches. Opens were shared but projection built one array
per stretch. Each slice made DuckDB prepare even the chunks outside it.
On a 150k-row customer file filtered by market segment, seven slices
prepared 1,678,012 string positions for 239,716 values.

The first split kept tests and reads together. When ready work fell below demand
and the survivors exceeded a host batch, it split unordered projection
before assembly at one output field's page ends, up to one piece per
worker. The last taker retired the same slots. Splitting before tests
also helped T10 but took 124 reads against 71 in that comparison.

DuckDB Vortex, Ohm release, five alternating runs. Median ms before
and after, then current Scandal. All answers agreed.

| Query | 8 workers | 16 workers |
|---|---:|---:|
| T10 | 89.7 → 66.4 / 60.4 | 79.5 → 65.5 / 66.8 |
| T22 | 51.4 → 42.2 / 43.4 | 53.0 → 41.9 / 42.6 |
| T4 | 44.2 → 44.7 / 40.5 | 45.3 → 44.1 / 41.4 |
| T3 | 52.4 → 51.4 / 48.2 | 53.6 → 55.0 / 46.2 |
| Filtered customer | 43.8 → 17.9 / 15.3 | 46.3 → 17.8 / 15.6 |

T10 at eight took 77 → 76 reads and 332 → 298 CPU ms. In that version one worker
never split. A 10% T22 CPU increase did not repeat on a fixed core
(82.3 → 80.8 ms). The final T10-only pairing gave 70.6 / 67.0 ms at
eight and 67.9 / 65.9 at sixteen, with identical answers.

Scandal prices the deferred winner blocks. DataFusion supplies the
columns and link. The shared-map test sees the first exact page and
map in flight together, then just one new judgment. DataFusion's
winner-order and strategy test, 2,000 worker cases and all three Loom
log checks passed. Full integration and the 65 queries are deferred.

## Hardening and evidence

45ce4d8f6 merged 1d2c953a9. 3151457ab merged 5c8056102. Keep the
last-piece count across a credit wait. One picker handles exact work,
maps, dictionaries and late advice. Deferred winners use the same
link cost. The old format wrapper and its two Parquet accessors are gone.

T3, T6, T10 and C19–23, eight workers, e2415d91a → merged. All 32
answer hashes matched. One sample per cell, Ohm debug DataFusion and
release DuckDB. Discarded duplicate Vortex runs after correcting the
DataFusion format selector.

| Host and format | Reads | MB | C23 MB |
|---|---:|---:|---:|
| DataFusion Vortex | 7846 → 7988 | 6866 → 6911 | 319 → 371 |
| DataFusion Parquet | 8408 → 8324 | 8299 → 8331 | 346 → 345 |
| DuckDB Vortex | 7185 → 7212 | 6876 → 6879 | 360 → 328 |
| DuckDB Parquet | 7693 → 8022 | 8260 → 8332 | 313 → 349 |

Per-query counts in `/mnt/nvme/sn/bench/j15plan/pairs/joined15-counts.csv`.

Targeted scan, ledger, host and format checks passed, including 17
core Loom models and 2,000 cases per scan generator, mixed layout
and simulator host. Parquet's external-fixture exact_reads stayed
ignored. No full suites or macro run.

## Projection after review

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
Focused scan, work and host tests passed, including the row, worker and
heap generators at 2,000 cases each and 16 work Loom models.

T22 still costs 4.5 ms more on one worker. An earlier trace of the new cutter saw 144 decimal
and 144 phone vector preparations across the two customer scans.
The earlier wide handoff amortized preparation across vectors.
