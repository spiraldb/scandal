| Use and caller | Verdict after the large regressions | Deciding number |
|---|---|---|
| Wide Top-N, DataFusion rule and DuckDB optimizer | **Keep now**, price the DataFusion rewrite | Q23 reads 434 → 224 MB. At k=1,024 the same rewrite costs 120 MB extra. |
| Payload after a join, DataFusion | **Later**, only for wide survivors with locality or expensive conversion | The star returns 0.16% of lines but needs 636/636 payload pages. |
| Sorted semi, DataFusion | **Never port the separate operator** | Live set 4.48 MB, old sorted probe 4.53 MB for the same 73 lines. |
| Anti, DataFusion | **Later**, exact exclusion in the scan | 41.29 → 32.56 MB on Parquet, 28.44 → 19.64 on Vortex. |
| Index nested loop, SQL | **Later**, require a real index and repeated small outer batches | One ordinary Cursor batch of 32 keys reads 2.80 MB. Old sorted-primary point probes read 17.62 MB after open. |
| Key-value batches, library | **Now** via a sealed equality scan, dedicated search later | One key takes 0.36 MB in Cursor. A second driver has no case here. |
| Positions after search, library or FFI | **Now**, reuse the prepared snapshot and bound retention | Over seven hot waves at 30 ms, Parquet reads fall from 400 to 14, Vortex from 319 to 2. |

## Evidence

Raw SQL, plans, counters and throwaway examples in `/mnt/nvme/sn/bench/probes`. Targeted, serialized under quiet.sh. MB = 10⁶ bytes. No wall times.
Ohm release, LTO off, 16 codegen units. DataFusion (DF) Cursor at 74649608d, eight workers unless marked, local process reads and process CPU through collection, median of three after warm-up.
DuckDB uses the joined14 Ohm Cursor binary on the same data and adapter read counters. Remote means a local 30 ms, 100 MiB/s simulator. Count GETs separately from dependency rounds.
One extra exposed round costs the transfer of 3.15 MB there, 30 MB at 1 GB/s. CPU savings divided by eight assume perfect parallelism.

### Top-N

Zero-based ClickBench as in [rowfetch](rounds/rowfetch.md), 10M hits, 105 columns, Parquet, URL filter, EventTime then WatchID.
DF with just the rewrite disabled vs enabled (`wide`, same answers) at ten winners reads 434.19 → 223.61 MB and uses 3.40 → 1.72 CPU s.
With only RegionID deferred, forcing it reads 150.42 → 149.17 MB, less than one remote round saved. Keys alone read 148.99 MB.
At k=1,024 all 646 matches return, 864.59 → 984.71 MB, 6.43 → 7.12 CPU s. At 8,192 the default skips it, forcing costs the same extra 120 MB.
There is no offset index here. The 102 other columns occupy 665 MB. Ten winners need 64 MB in 8 groups, 646 need 629 MB in 77. Fetch can read filter and sort fields again.
DF's shared `TopKRule<NextExec>` takes eligible sorts with a positive fetch through 1,024 and at least four deferred columns. DuckDB v2 owns the row-ID semi join, default `late_materialization_max_rows=50`.
DuckDB (`duck14`) Q23 reads 215 MB. At 50 it reads 465 MB, at 51 one scan reads 538 MB. At 1,024 it reads 862 MB. RegionID alone still triggers the rewrite.
Q24–26 need SearchPhrase already. One pass reads 8.23/24.48/8.23 MB in DF, 7.25/23.51/7.25 in DuckDB. The harness breaks Q24 ties like Q26.
Both gates are fixed. The lattice prices optional work inside a scan. DF should compare measured widths, expected distinct winning blocks, early pruning, decode and sort work against planning, gather and exposed reads.
`NextExec::fetch_rows` binds and starts again over the same table, pinned objects and first footer. DuckDB `Bound::start` shares the bound snapshot, root and resident statistics.
Both plan selected work again. Other files can need their footers again. Neither inherits the first scan's byte and decode slots.

### What remains after live join filters

SF1 Parquet, eight workers. `join.csv` counts rows presented for payload decode and returned array nbytes including retained backing. `oracle.sql` counts distinct source rows surviving all joins and residuals before grouping.
`pages.out` intersects those positions with actual page boundaries, charging dictionaries in touched chunks, whole unindexed chunks and no gaps or index reads. This is an optimistic range budget, not an implemented fetch.
Logical MB use 16 bytes per decimal, four per date and string contents only. P = price and discount. Each row counts the indicated payload only.

| Query and payload | Rows decoded → needed | Array MB now | Survivor logical MB | Compressed MB full → needed |
|---|---:|---:|---:|---:|
| T3 P | 30,519 → same | 44.93 | 0.977 | 34.23 → 34.23 |
| T5 P | 910,519 → 7,243 | 51.97 | 0.232 | 34.23 → 34.23 |
| T7 P | 452,133 → 5,924 | 48.31 | 0.190 | 34.23 → 34.23 |
| T8 P | 13,389 → 2,603 | 44.80 | 0.083 | 34.23 → 34.23 |
| T9 P and quantity | 319,404 → same | 48.54 | 15.33 | 38.77 → 38.77 |
| T10 five customer fields | 150,000 → 37,967 | 34.32 | 5.56 | 8.45 → 8.45 |
| T12 priority | 29,099 → same | 0.12 | — | 0.51 → 0.51 |
| T17 price | 6,088 → 587 | 44.71 | 0.009 | 31.59 → 30.10 |
| T18 order date and price | 57 → same | 12.10 | 0.001 | 11.21 → 8.77 |
| T18 customer name | 150,000 → 57 | 6.00 | 0.001 | 0.21 → 0.21 |
| T19 P | 323 → 121 | 44.69 | 0.004 | 34.23 → 22.55 |
| Brand × supplier nation star, comment and price | 9,760 → same | 254.21 | 0.415 | 86.47 → 86.47 |

Array bytes can include a large dictionary for a handful of codes. The difference from logical MB is not recoverable CPU. The star already selects exactly the right fact rows.
`pair.csv` removes payload entirely, including its downstream arithmetic or grouping, for an optimistic CPU budget. T5/9/10/17/18 and star save 209/141/128/158/114/592 process ms. A real fetch still pays decode, expressions and gather.
T17's residual needs quantity. T19's residual rejects rows after the join. Only T19 clears one remote round on full bytes here, and some page pruning could happen in the original scan.
T10 could carry the unique customer identity through grouping and fetch after LIMIT 20 if dependencies are proved. T2/15/20/21 have a small supplier side. The 43 ClickBench queries have no joins.
Target wide build dimensions, correlated or residual filters invisible to live sets, and clustered survivors. Scattered survivors paying for every dictionary, narrow facts and exact live filters argue against.
DF would need a physical rewrite retaining snapshot positions through repartition, joins, null extension and fanout. DuckDB's table function can consume positions and filters but cannot rewrite a join tree.

### Semi and anti

`sorted.sql` uses the optimizer bench keys as VALUES and a price tie-breaker. 16 of 32 keys exist in SF1, 73 lines across eight of 49 groups. Both old plans declare ascending order. Cursor gets the same file without the declaration.
Old hash / old `ScandalSortedProbeExec` / Cursor, matching outputs. Semi Parquet 4.48/4.53/4.48 MB and 58/44/48 CPU ms. Vortex 4.77/4.77/5.07 MB and 30/29/24 ms.
Disabling DF's live join filter raises Cursor to 41.29 MB and 372 ms. Zones on clustered keys buy most of this. A live set can test surviving values. Page ends locate rows, key bounds exclude pages.
Anti COUNT and SUM(price) on Parquet 41.72/32.56/41.29 MB and 322/198/367 ms. Vortex 28.44/19.64/28.44 MB and 179/78/180 ms. NOT EXISTS agrees.
Positive advice would drop the rows anti must keep. Complete, exact exclusion can pass disjoint groups without decoding unprojected keys (8.02 of 9.60 MB), then test overlaps. All 31.59 MB of price remains.
The old rule needs a direct unfiltered scan with a declared leading order and a supported single equijoin without residuals. T4/16/18/20/21/22 generally have filters, other keys, residuals or aggregates.
Live Bloom tests differ from stored filters. `Condition::compile` excludes advice from stored membership probes. Static exact lists can use them when earned. A Bloom negative proves absence, a positive needs verification.

### Repeated requests

`waves.rs` exercises the existing RandomProbe API on probe_bench's 6M unique sorted keys, three columns, one driver. Both controls hold metadata open. Each runs ten waves with 0 or 6 MiB data plus 2 MiB pinned.
The first 32 shuffled requests per wave use sorted-primary lookup. On Parquet the seven ordinary warm waves still read 36.3 MB cached vs 77.3 MB uncached at 30 ms. Even repeating identical keys leaves 377 GETs.
By position, 1,000 requests per wave from 56 hot blocks, with bursts on waves four and eight. At 30 ms all ten waves on Parquet fall from 755 GETs / 27.74 MB to 354 / 13.89. Only four warm waves are read-free.
Local hot reads fall from 407 to 14, 11.02 → 0.19 MB. Vortex remote hot reads fall from 319 to 2. A prepared positions service has the clearest reuse case.

## Design

Keep `Query.rows` in snapshot coordinates and return `Batch.rows`. Keep the host's pinned root and a bounded scope of reusable results. Each sealed batch starts a fresh cursor.
A growing key set cannot be live advice. A key added later could need rows already discarded. Anti needs the complete exclusion set before output.
No format change for positions or equality. Start with a bound exact test and existing zones, membership and page ends. Charge reads and values against the shared bank. A cache hit must never cause an optional read.

## Open questions

Which library client would use a prepared handle first? Is there a trusted source for declarations of order?
