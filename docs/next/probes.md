| Use and caller | Verdict after the large regressions | Deciding number |
|---|---|---|
| Wide Top-N, DataFusion rule and DuckDB optimizer | **Keep now**, cost the DataFusion rewrite | Q23 reads 434 → 224 MB. At k=1,024 the same rewrite costs 120 MB extra. |
| Payload after a join, DataFusion | **Later**, only for wide payloads with locality or expensive conversion | The star returns 0.16% of lines but needs 636/636 payload pages. |
| Sorted semi, DataFusion | **Never** as a separate operator | Live set 4.48 MB, old sorted probe 4.53 MB for the same 73 lines. |
| Anti, DataFusion | **Later**, exact exclusion in the scan | 41.29 → 32.56 MB on Parquet, 28.44 → 19.64 on Vortex. |
| Index nested loop, SQL | **Later**, require a real index and repeated small outer batches | One ordinary Cursor batch of 32 keys reads 2.80 MB. Old sorted-primary point probes read 17.62 MB after open. |
| Key-value batches, library | **Now** via a sealed equality scan, dedicated search later | One key takes 0.36 MB in Cursor. A second driver has no case here. |
| Positions after search, library or FFI | **Now**, reuse the prepared snapshot and bound retention | Over seven hot waves at 30 ms, Parquet reads fall from 400 to 14, Vortex from 319 to 2. |

## Evidence

Raw SQL, plans, counters and throwaway examples in `/mnt/nvme/sn/bench/probes`. Targeted, serialized under quiet.sh. MB = 10⁶ bytes. No wall times.
Ohm release, LTO off, 16 codegen units. DataFusion (DF) Cursor at 74649608d, eight workers unless marked, local process reads and process CPU through collection, median of three after warm-up.
DuckDB uses the joined14 Ohm Cursor binary on the same data and adapter read counters. Remote means a local 30 ms, 100 MiB/s simulator. DF remote counts are one sample after warm-up, open included. Parallel GETs can share a round.
One extra exposed round costs the transfer of 3.15 MB there, 30 MB at 1 GB/s. CPU savings divided by eight assume perfect parallelism.

### Top-N

Zero-based ClickBench as in [rowfetch](rounds/rowfetch.md), 10M hits, 105 columns, Parquet, URL filter, EventTime then WatchID.
DF with just the rewrite disabled vs enabled (`wide`, same answers) at ten winners reads 434.19 → 223.61 MB and uses 3.40 → 1.72 CPU s.
With only RegionID deferred, forcing it reads 150.42 → 149.17 MB, less than one remote round saved. Keys alone read 148.99 MB.
At k=1,024 all 646 matches return, 864.59 → 984.71 MB, 6.43 → 7.12 CPU s. At 8,192 the default skips it, forcing costs the same extra 120 MB.
There is no offset index here. Excluding URL and the two sort keys leaves 665 MB. Ten winners need 64 MB in 8 groups, 646 need 629 MB in 77. DF retains two keys and fetches 103 columns, including URL again.
At 30 ms Q23 falls from 410 GETs / 455 MB to 217 / 225. Narrow saves only 1.42 MB. Four shards (`multiscan`) fall from 313 / 631 to 143 / 255, including 16.4 MB of overlapping ranges.
DF's shared `TopKRule<NextExec>` takes eligible sorts with a positive fetch through 1,024 and at least four deferred columns. DuckDB v2 owns the row-ID semi join, default `late_materialization_max_rows=50`.
DuckDB (`duckpair`, threshold 0 vs 50, same connection, three alternating pairs) Q23 falls 414 → 218 MB and 3.37 → 1.85 CPU s. RegionID goes the wrong way, 130 → 152 MB and 1.10 → 1.23 s.
At k=50 DuckDB still saves 537 → 468 MB. At 51 one scan reads 538 MB. At 1,024 it reads 862 MB (`duck14`).
Q24–26 need SearchPhrase already. One pass reads 8.23/24.48/8.23 MB in DF, 7.25/23.51/7.25 in DuckDB. The harness breaks Q24 ties like Q26.
Both gates are fixed. The lattice prices optional work inside a scan. DF should compare measured widths, expected distinct winning blocks, early pruning, decode and sort work against planning, gather and exposed reads.
`NextExec::fetch_rows` binds and starts again over the same table, pinned objects and first footer. DuckDB `Bound::start` shares the bound snapshot, root and resident statistics.
Both plan selected work again. `Directory::from_first` makes file zero ready. Other visited files can need footers again. Overlap includes data. Neither inherits the first scan's byte and decode slots.

### What remains after live join filters

SF1 Parquet, eight workers. `join.csv` counts rows presented for payload decode and returned array nbytes including retained backing. `oracle.sql` counts distinct source rows surviving all joins and residuals before grouping.
`pages.out` intersects those positions with actual page boundaries, charging dictionaries in touched chunks, whole unindexed chunks and no gaps or index reads. For the last column I also ran the existing position scan.
`position.csv` gives isolated one-worker Cursor reads, encoded arrays and process CPU for these exact positions after loading the footer. Position sets checked. Excludes join, Arrow gather and ordinal restoration.
Logical MB use 16 bytes per decimal, four per date and string contents only. P = price and discount. Each row counts the indicated payload only.

| Query and payload | Rows decoded → needed | Array MB now | Survivor logical MB | Chunk MB full → page estimate | Position scan MB read / array MB / CPU ms |
|---|---:|---:|---:|---:|---:|
| T3 P | 30,519 → same | 44.93 | 0.977 | 34.23 → 34.23 | 34.23 / 44.93 / 138 |
| T5 P | 910,519 → 7,243 | 51.97 | 0.232 | 34.23 → 34.23 | 34.23 / 44.75 / 148 |
| T7 P | 452,133 → 5,924 | 48.31 | 0.190 | 34.23 → 34.23 | 34.23 / 44.74 / 139 |
| T8 P | 13,389 → 2,603 | 44.80 | 0.083 | 34.23 → 34.23 | 34.23 / 44.71 / 137 |
| T9 P and quantity | 319,404 → same | 48.54 | 15.33 | 38.77 → 38.77 | 38.77 / 48.54 / 184 |
| T10 five customer fields | 150,000 → 37,967 | 34.32 | 5.56 | 8.45 → 8.45 | 8.42 / 28.92 / 75 |
| T12 priority | 29,099 → same | 0.12 | 0.245 | 0.51 → 0.51 | 0.51 / 0.12 / 7 |
| T17 price | 6,088 → 587 | 44.71 | 0.009 | 31.59 → 30.10 | 31.55 / 44.69 / 111 |
| T18 order date and price | 57 → same | 12.10 | 0.001 | 11.21 → 8.77 | 9.24 / 12.10 / 32 |
| T18 customer name | 150,000 → 57 | 6.00 | 0.001 | 0.21 → 0.21 | 0.21 / 4.50 / 7 |
| T19 P | 323 → 121 | 44.69 | 0.004 | 34.23 → 22.55 | 30.95 / 41.03 / 108 |
| Brand × supplier nation star, comment and price | 9,760 → same | 254.21 | 0.415 | 86.47 → 86.47 | 104.59 / 254.21 / 480 |

Array bytes can include a large dictionary for a handful of codes. The logical delta overstates recoverable work. The star already selects exactly the right fact rows.
`pair.csv` removes payload entirely, including its downstream arithmetic or grouping, for an optimistic CPU budget. T5/9/10/17/18 and star save 209/141/128/158/114/592 process ms. A real fetch still pays decode, expressions and gather.
At 30 ms the complete T5/10/17/19/star plans read 73.87/66.07/92.80/69.31/124.72 MB. T17 still needs quantity before the residual. T19 saves about 3.29 MB with today's position scan against full chunks, barely one round.
The star's 9,760 scattered positions cost 86–108 MB across repeated runs, including variable gap reads. `shapes.out` puts the same number at the file start, five reads / 0.77 MB / 5 CPU ms. This bounds the effect of locality.
T10 could carry the unique customer identity through grouping and fetch after LIMIT 20 if dependencies are proved. T2/15/20/21 have only 10k suppliers in one group. The 43 ClickBench queries have no joins.
Target wide build dimensions, correlated or residual filters invisible to live sets, and clustered survivors. Scattered survivors paying for every dictionary, narrow facts and exact live filters argue against.
DF would need a physical rewrite retaining snapshot positions through repartition, joins, null extension and fanout. DuckDB's table function can consume positions and filters but cannot rewrite a join tree.

### Semi and anti

`sorted.sql` uses the optimizer bench keys as VALUES and a price tie-breaker. 16 of 32 keys exist in SF1, 73 lines across eight of 49 groups. Both old plans declare ascending order. Cursor gets the same file without the declaration.
Old hash / old `ScandalSortedProbeExec` / Cursor, matching outputs. Semi Parquet 4.48/4.53/4.48 MB and 58/44/48 CPU ms. Vortex 4.77/4.77/5.07 MB and 30/29/24 ms.
Disabling DF's live join filter raises Cursor to 41.29 MB and 372 ms. Zones on clustered keys buy most of this. In `contrast`, the same 73 matches by unordered part key cost 43.58 MB vs 4.48 by order key (49.81 vs 6.64 at 30 ms). Key widths and distributions also differ. Page ends locate rows, key bounds exclude pages.
Remote semi, GETs/MB in the same order, Parquet 21/5.35, 23/5.40, 31/5.23 (Cursor warm-up 18/6.85). Vortex 17/4.96, 17/4.96, 54/13.58.
**Investigate Vortex scan pruning first.** Cursor decoded keys for 46 blocks remotely vs nine locally despite the live set. Both old plans did identical I/O. The operator cannot explain that gap.
Anti COUNT and SUM(price) on Parquet 41.72/32.56/41.29 MB and 322/198/367 ms. Vortex 28.44/19.64/28.44 MB and 179/78/180 ms. NOT EXISTS agrees.
Positive advice would drop the rows anti must keep. Complete, exact exclusion can pass disjoint groups without decoding unprojected keys (8.02 of 9.60 MB), then test overlaps. All 31.59 MB of price remains.
Remote anti Parquet 99/41.72, 62/32.63, 100/41.29. Vortex 41/28.64, 18/19.83, 22/28.44. Old opens know the size. Cursor also pays a HEAD.
Literal `NOT IN` already gets Cursor to 33.27 MB locally and remotely. A complete exclusion set recovers most of the saving without probing in order.
The old rule needs a direct unfiltered scan with a declared leading order and a supported single equijoin without residuals. Its DF exec collects and sorts the build. T4/16/20/21/22 have filters, other keys or residuals. T18's semi on order key already selects just 57 orders.
Live Bloom tests differ from stored filters. `Condition::compile` excludes advice from stored membership probes. Static lists may qualify. These Parquet keys have no stored Bloom. A Bloom negative proves absence, a positive needs verification.

### Library batches and index nested loops

One driver, probe_bench's sorted synthetic 6M unique keys, key + ship date + discount. `waves.rs` calls current RandomProbe, verifies positions and values in warm-up, then starts a fresh handle. Cold means no application cache, OS pages may be warm.
`same.sql` gives Cursor the identical first one or 32 keys as a live semi join or literal list. Single worker. The 32 keys are distinct. Both controls select the same three fields.
Cold Cursor including open, one / 32 keys, local 6 / 138 reads, 0.36 / 2.80 MB, 9 / 66 CPU ms. At 30 ms 6 / 99 GETs, 0.36 / 5.76 MB. Different coalescing, same results.
Old sorted-primary lookup **after** a 0.52 MB open reads 17.55 / 17.62 MB locally and remotely, 63 / 82 GETs, about 250 local CPU ms for either. Declared order alone gives no cheap seek here.
Ten waves truncate the bench's shuffled Zipf requests to 32. Both old arms hold metadata open. With 6 MiB data + 2 MiB pinned vs zero, local reads fall 117.0 → 64.6 MB, CPU stays near 1.8 s.
At 30 ms 751 → 581 GETs, 117.0 → 64.7 MB. Vortex fares better, 283 → 112 GETs, 2.36 → 0.69 MB. Repeating the identical 32 on Parquet still leaves 377 GETs in seven hot waves.
At 24 + 2 MiB those repeats need zero GETs after the first, yet the seven still take 1.15 local CPU s. A byte hit can leave expensive key evaluation. No new-engine cache speedup is assumed.
Neither suite needs repeated dependent batches. For a small complete build, send one set. For many waves compare cumulative *distinct misses per wave* plus dependent rounds and decode with one build/scan. Re-reading overlapping blocks loses quickly.
A DF nested-loop alternative needs a physical join with outer batches, fanout and null semantics, estimates of locality and a spill or hash fallback before emitting. DuckDB exposes no such choice through this scan extension.

### Fetch by position

One or 32 known positions in the same Parquet file via Cursor `Query.rows` take 6 / 114 reads, 0.13 / 2.73 MB, 2 / 33 CPU ms after a 65,536-byte open. Repeating reads the same bytes.
Old position API at 30 ms takes 2 / 53 GETs, 0.15 / 2.73 MB after open. Use positions directly when an index or previous scan already paid to find them.
`wavepos` uses 1,000 positions per wave from 56 hot blocks with bursts on waves four and eight. Compare the same layout with the same open excluded. Warm means the seven other waves after the first.
Parquet local warm reads fall 407 → 14, 11.02 → 0.19 MB. At 30 ms 400 → 14, 10.27 → 0.19 MB. Only four warm waves avoid the round entirely. All ten fall from 755 GETs / 27.74 MB to 354 / 13.89.
Vortex remote warm reads fall 319 → 2, six read-free waves. A library doing repeated retrieval can exploit this. One-off SQL scans have no such guaranteed reuse.
[Lance sparse take](../performance/lance-v2.md) used 977 sorted distinct offsets in 1M, three fields. One file, eight cores, warm old selected scan 12.84 MB vs native take 8.64 MB. Known fragment addresses exclude translation.
That test covers neither vector search nor this cache. After ANN, 100 × 256 float32 values are 0.102 MB vs 1,024 MB for 1M vectors before framing. A cold fetch adds at least one dependent round.
[Lance](rounds/lance.md) fixed full-zip offsets or indexed mini-blocks decide actual bytes. Translate ordinal/stable ID to visible fragment and physical offset in the pinned manifest before assigning root positions. No vector run here.

### Reading the published controls

[BENCHMARKS](../BENCHMARKS.md)'s 19× and 727/733 skipped are no estimate against a live set. `probe_bench` places 600 hits in six bursts plus misses. 99.2% concerns key blocks alone, even for anti.
The 9.87×/8.34× semi claims predate the relevant comparison. [Refreshed counts](../benchmarks-data.js) show default vs rules 5.5/5.5 MiB Parquet and 5.2/5.2 Vortex. The optimizer bench gives both the order.
Full scan ×10 extrapolates a scan including open against ten probes excluding open. [Flagships](../performance/flagships.md)'s 3.8× changes sequential to random layout too. Compare 353 → 13 warm GETs on the same layout.

## Design

**One scan per sealed batch.** A library handle holds the host's pinned snapshot, resolved root and projection, plus an optional byte budget. Keep mutable Cursor, Stretch, Slot waiters, evidence generations and cancellation local to the scan.
- Host accepts more input as credit returns. Positions seed `Query.rows`. Distinct keys form a bound exact equality/IN filter on candidate root rows. Project key as needed and use `Batch.rows`. An index can supply candidate positions, still recheck inexact hits and visibility.
- A growing set cannot tighten live advice. Later arrivals may need a discarded row. Finish each batch independently. A SQL semi over several batches needs one complete set or cross-batch dedup by source row. Anti needs the complete set before emitting unmatched rows.
- Keep input ordinals per distinct request. Scatter each hit to every requesting ordinal, preserving duplicate file rows in position order. Emit compact (ordinal, position, value) batches and a final miss bitmap, or restore input order with offsets. A nullable hit differs from a miss.
- Missing winner positions fail Top-N. Deleted or absent service keys miss. SQL owns null extension, NOT IN poisoning, NaN/collation and residuals. No position identity through aggregation or unnest without a host proof.
- Extend the existing nonblocking `Config.resident` path with optional bounded retention of completed spans. Use revision, object and byte interval within an authorized snapshot. File numbers and directory addresses are local. Never reuse them as durable IDs.
- Keep the same format-declared cell and scope for reusable metadata. Key decode work by recipe, inputs, type, selection and visibility. Reuse only immutable successes with stable identity. Drop scope on snapshot change. No optional read to fill a cache and no wait on an abandoned scan.
- Charge requests, ordinal map, slots, retained backing and queued results against the shared bank and host credits. Evict idle entries before admission, release exports on host drop, stream or spill fanout, throttle input on exhaustion. Keep one bounded head progressing.
- The core sizes work from queues and drain speeds. Host workers pull `next_read` when ready. Trim, join and charge then. Bytes may run ahead, projection decode waits for covering evidence. No fixed concurrency, global lock or new runtime.
- **Formats need nothing for this.** Reuse zones, page boundaries, dictionaries, membership and exact decode. Later, declare validated order per run with comparator and null placement. Min/max alone cannot certify internal order.
- If profiling earns it, expose a synchronous lower/upper bound on an already supplied compressed block as optional evidence. Include equal ranges across boundaries, price against ordinary decode, fall back on unsupported encodings. No format sees a query or schedules reads.
- This cannot manufacture an index on unordered data. A truly unbounded ordered anti stream needs certified progress past equal keys and an end signal. Keep that outside the initial API.

Estimate excluding tests, 300–500 lines for the host batch map and gather, 300–600 for scoped retention and accounting, 150–250 for FFI. About 750–1,350 total.
Reuse the concepts of RandomProbeBatch request indices, row addresses, cache keys and the existing Top-K gather. The old C handle exposes global IDs and Arrow output only. Add ordinal/miss output separately.
Leave the two probe drivers, build coordination, projection scheduler and private cache behind. Later allow 300–500 for DF exact anti binding and 150–300 per proven compressed search kernel, against roughly 9,700 old lines.

## Open questions for the owner

1. Which repeated caller should set the first contract, a position-returning ANN index or key-value clients needing ordered misses and fanout?
2. Is there a workload with frequent direct anti joins or a trusted ordered index that would put either ahead of ordinary scan improvements?
