| Use and caller | Verdict after the large regressions | Deciding number |
|---|---|---|
| Wide Top-N, DataFusion rule and DuckDB optimizer | **Keep now**, use a cost estimate in DataFusion | Q23 reads 434 → 224 MB. At k=1,024 the same rewrite costs 120 MB extra. |
| Payload after a join, DataFusion | **Later**, only for wide payloads with locality or expensive conversion | The star join retains 0.16% of lines but needs 636/636 payload pages. |
| Sorted semi, DataFusion | **Never** as a separate operator | Live set 4.48 MB, old sorted probe 4.53 MB for the same 73 lines. |
| Anti, DataFusion | **Later**, exact exclusion in the scan | 41.29 → 32.56 MB on Parquet, 28.44 → 19.64 on Vortex. |
| Index nested loop, SQL | **Later**, require a real index and repeated small outer batches | One ordinary Cursor batch of 32 keys reads 2.80 MB. Old sorted-primary point probes read 17.62 MB after open. |
| Key-value batches, library | **Now** using equality filters, dedicated search later | One key takes 0.36 MB in Cursor vs 17.55 MB in RandomProbe. |
| Positions after search, library or FFI | **Now**, reuse the prepared snapshot and bound retention | With the old cache over seven warm waves at 30 ms, Parquet reads fall from 400 to 14, Vortex from 319 to 2. |

## Evidence

Raw SQL, plans, counters and throwaway examples in `/mnt/nvme/sn/bench/probes`. Targeted, serialized under quiet.sh. MB = 10⁶ bytes. No wall times.
Ohm release with LTO off and 16 codegen units. DataFusion (DF) at 74649608d uses Cursor with eight workers unless marked. Local process reads and CPU through collection are medians of three after warm-up.
DuckDB uses the joined14 Ohm Cursor binary and adapter read counters. The SQL oracle uses DuckDB CLI 1.5.2. Remote means a local 30 ms, 100 MiB/s simulator. DF remote counts are one sample after warm-up, open included. Parallel GETs can share a round.
The second pass depends on the winners. Each exposed round costs the transfer of 3.15 MB here or 30 MB at 1 GB/s. Only DF and library calls used simulated storage.

### Top-N

Zero-based ClickBench as in [rowfetch](rounds/rowfetch.md), 10M hits, 105 columns, Parquet. Q23 filters URL and sorts by EventTime then WatchID.
DF with just the rewrite disabled vs enabled (`wide`, same answers) at ten winners reads 434.19 → 223.61 MB and uses 3.40 → 1.72 CPU s.
With only RegionID deferred, forcing the rewrite reads 150.42 → 149.17 MB, less than one remote round saved. Keys alone read 148.99 MB.
At k=1,024 all 646 matches return. Reads rise 864.59 → 984.71 MB and CPU 6.43 → 7.12 s. At 8,192 the default skips the rewrite. Forcing it costs the same extra 120 MB.
Without the filter, ordering by WatchID cuts reads from 699 to 162 MB at ten. At 1,024 and 8,192 every group is hit. Both paths read 904 MB, though sorting narrow saves 0.59 and 0.69 CPU s respectively.
There is no offset index here. Excluding URL and the two sort keys leaves 665 MB. Ten winners need 64 MB in 8 groups and 646 need 629 MB in 77. DF retains two keys and fetches 103 columns, including URL again.
At 30 ms, Q23 falls from 410 GETs / 455 MB to 217 / 225. Narrow saves only 1.42 MB. Four shards (`multiscan`) fall from 313 / 631 to 143 / 255, including 16.4 MB of overlapping ranges.

DF's shared `TopKRule<NextExec>` rewrites eligible sorts with a positive fetch through 1,024 and at least four deferred columns. DuckDB v2 owns the row-ID semi join, default `late_materialization_max_rows=50`.
DuckDB (`duckpair`, threshold 0 vs 50, same connection, three alternating pairs) Q23 falls 414 → 218 MB and 3.37 → 1.85 CPU s. Deferring just RegionID increases reads from 130 to 152 MB and CPU from 1.10 to 1.23 s. DuckDB checks across settings covered row counts only.
At k=50 DuckDB still cuts reads from 537 to 468 MB. At 51, one scan reads 538 MB. At 1,024 it reads 862 MB (`duck14`).
Q24–26 need SearchPhrase already. One pass reads 8.23/24.48/8.23 MB in DF, 7.25/23.51/7.25 in DuckDB. The harness breaks Q24 ties like Q26.

Both gates are fixed. The lattice prices optional work inside a scan. DF should compare measured widths, expected distinct winning blocks, early pruning, decode and sort work against planning, gather and exposed reads.

`NextExec::fetch_rows` binds and starts again over the same table, pinned objects and first footer. DuckDB `Bound::start` shares the bound snapshot, root and resident statistics.
Both plan selected work again. `Directory::from_first` makes file zero ready. Other visited files can need footers again. The overlap count includes payload too. Neither inherits the first scan's byte and decode slots.

### What remains after live join filters

TPC-H SF1 Parquet, eight workers. `join.csv` counts rows presented for payload decode and returned array nbytes including retained backing. `oracle.sql` counts distinct source rows surviving all joins and residuals before grouping.
`pages.out` intersects those positions with actual page boundaries, charging dictionaries in touched chunks, whole unindexed chunks and no gaps or index reads. The last column measures the existing position scan.
`position.csv` measures one-worker Cursor reads, array bytes and process CPU after opening the footer. I verified the position sets. No join, Arrow gather or reordering is charged here.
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
`pair.csv` uses joined14/styled and removes payload entirely, including downstream arithmetic or grouping. T5/9/10/17/18 and star save 209/141/128/158/114/592 process ms (T18 removes name only).
That optimistic budget must still pay for decode, expressions, position transport and gather. Compare the scale of the isolated scan above. These separate runs cannot measure a net speedup.
At 30 ms the complete T5/10/17/19/star plans read 73.87/66.07/92.80/69.31/124.72 MB. T17 still needs quantity before the residual. T19 saves about 3.29 MB with today's position scan against full chunks, barely one round.

The star's 9,760 scattered positions cost 86–108 MB across repeated runs, including variable gap reads. `shapes.out` puts the same number at the file start, five reads / 0.77 MB / 5 CPU ms. This bounds the effect of locality.
T10 could carry the unique customer identity through grouping and fetch after LIMIT 20 if dependencies are proved. T2/15/20/21 have only 10k suppliers in one group. The 43 ClickBench queries have no joins.
Target wide build dimensions or wide facts when residuals invisible to live filters leave clustered survivors. Skip narrow facts and cases already reduced to the exact matches.

DF would need a physical rewrite retaining snapshot positions through repartition, joins, null extension and fanout. DuckDB's extension exposes `file_row_number` and consumes pushed filters. It cannot rewrite the join tree or request a nested loop.

### Semi and anti

`sorted.sql` uses the optimizer bench keys as VALUES and a price tie-breaker. 16 of 32 keys exist in SF1, 73 lines across eight of 49 groups. Both old plans declare ascending order. The only old rule switched is `SortedProbeJoinRule`. Cursor gets the same file without the declaration.
The same SQL returned matching results in each arm. Each cell gives **local MB / CPU ms** followed by **remote GETs / MB**. Cursor also pays a HEAD. Old plans know the size.

| Join | Old hash | Old sorted probe | Cursor |
|---|---:|---:|---:|
| Semi Parquet | 4.48 / 58 · 21 / 5.35 | 4.53 / 44 · 23 / 5.40 | 4.48 / 48 · 31 / 5.23 |
| Semi Vortex | 4.77 / 30 · 17 / 4.96 | 4.77 / 29 · 17 / 4.96 | 5.07 / 24 · 54 / 13.58 |
| Anti Parquet | 41.72 / 322 · 99 / 41.72 | 32.56 / 198 · 62 / 32.63 | 41.29 / 367 · 100 / 41.29 |
| Anti Vortex | 28.44 / 179 · 41 / 28.64 | 19.64 / 78 · 18 / 19.83 | 28.44 / 180 · 22 / 28.44 |

Disabling DF's live join filter raises Cursor Parquet semi to 41.29 MB and 372 CPU ms. Clustered order makes zone bounds useful without a sort declaration. Page ends locate rows. Key bounds exclude pages.
Holding the match count at 73 in `contrast`, unordered part keys cost 43.58 MB vs 4.48 by order key (49.81 vs 6.64 at 30 ms). Key widths and distributions also differ.
**Investigate Vortex scan pruning first.** Cursor decoded 46 key blocks remotely vs nine locally. Even a static list (`vlist`) reads all 46. Both old plans read the same number of bytes, so the sorted operator cannot explain the gap.

Anti projects COUNT and SUM(price). NOT EXISTS agrees with NOT IN here. Positive advice would drop the rows anti must keep. Exact exclusion can pass disjoint groups without decoding unprojected keys (8.02 of 9.60 MB), then test overlaps. All 31.59 MB of price remains.
Literal `NOT IN` already gets Cursor to 33.27 MB locally and remotely. A complete exclusion set recovers most of the saving without probing in order.

The old rule needs a direct unfiltered scan with a declared leading order and a supported single equijoin without residuals. Its DF exec collects and sorts the build. T4/16/20/21/22 have filters, other keys or residuals. T18's semi on order key already selects just 57 orders.
Live Bloom tests differ from stored filters. `Condition::compile` excludes advice from stored membership probes. Static exact lists may qualify. The old `runtime_bloom` rule matches enumerable predicates to a compatible index. These Parquet keys have no stored Bloom. A negative proves absence. A positive needs verification.

### Library batches and index nested loops

The `probe_bench` fixture has 6M sorted, unique synthetic keys. One driver projects key, ship date and discount. `waves.rs` calls current RandomProbe, verifies positions and values in warm-up, then starts a fresh handle. Cold means an empty application cache. OS pages may be warm.
`same.sql` gives Cursor the identical first one or 32 keys as a live semi join or literal list. Single worker. The 32 keys are distinct. Both controls select the same three fields.
Cursor including open, one / 32 keys, local 6 / 138 reads, 0.36 / 2.80 MB, 9 / 66 CPU ms. At 30 ms 6 / 99 GETs, 0.36 / 5.76 MB. Different coalescing, same results.
At eight workers, 32 keys in eight clusters vs spread across 32 groups cost 1.60 vs 4.91 MB and 41 vs 134 CPU ms. At 30 ms they cost 29 GETs / 2.41 MB vs 136 / 9.46 (`keys`, `ckeys`).
Old sorted-primary lookup after a 0.52 MB open reads 17.55 / 17.62 MB locally and remotely, 63 / 82 GETs, about 250 local CPU ms for either. The whole compressed key column is 17.55 MB.
Back on SF1, a scalar miss reads 0.30 MB and a four-row hit 0.74 MB in Cursor (`select`).

Ten waves truncate the bench's shuffled Zipf requests to 32. Both old arms hold metadata open. Adding 6 MiB data + 2 MiB pinned cuts local reads from 117.0 to 64.6 MB. CPU stays near 1.8 s.
At 30 ms, 751 → 581 GETs, 117.0 → 64.7 MB. Vortex fares better, 283 → 112 GETs, 2.36 → 0.69 MB. Repeating the identical 32 on Parquet still leaves 377 GETs in the seven warm waves (excluding 1, 4 and 8).
At 24 + 2 MiB those repeats need zero GETs after the first, yet the seven still take 1.15 local CPU s. Repeated key evaluation still costs CPU. No new-engine cache speedup is assumed.

Neither suite needs repeated dependent batches. The three compressed Parquet columns total 17.80 MB. Two uncached distributed remote batches would transfer more. For a small complete build, send one set. For multiple batches compare incremental misses, round trips and CPU with a single scan.
DF would need a physical join handling outer batches, fanout and nulls, locality estimates and spill or hash fallback before output. A library with an existing index can already supply positions.

### Fetch by position

One or 32 known positions in the same Parquet file via Cursor `Query.rows` take 6 / 114 reads, 0.13 / 2.73 MB, 2 / 33 CPU ms after a 65,536-byte open. Repeats read the same bytes. The first 1,000 requests have 992 distinct positions, 212 reads / 5.57 MB each run.
Old position API at 30 ms takes 2 / 53 GETs, 0.15 / 2.73 MB after open. Use positions directly when an index or previous scan already paid to find them.
`wavepos` uses 1,000 positions per wave from 56 hot blocks with bursts on waves four and eight. Compare the same layout with the same open excluded. Warm means the seven other waves after the first.
Parquet local warm reads fall 407 → 14, 11.02 → 0.19 MB. At 30 ms 400 → 14, 10.27 → 0.19 MB. Only four warm waves avoid the round entirely. All ten fall from 755 GETs / 27.74 MB to 354 / 13.89.
Vortex remote warm reads fall 319 → 2, six read-free waves. Repeated retrieval can exploit this. One-off SQL scans have no such guaranteed reuse.

[Lance sparse take](../performance/lance-v2.md) used 977 sorted distinct offsets in 1M, three fields. One file, eight cores, warm old `Plan::selected` scan 12.84 MB vs native take 8.64 MB. Known fragment addresses exclude translation.
That test covers neither vector search nor this cache. After nearest-neighbor search, 100 × 256 float32 values are 0.102 MB vs 1,024 MB for 1M vectors before framing. One independent read per result could add 100 requests. Cold remote payloads add at least one dependent round.
[Lance](rounds/lance.md) fixed full-zip offsets or indexed mini-blocks decide actual bytes. Translate ordinal/stable ID to visible fragment and physical offset in the pinned manifest before assigning root positions. No vector run here.

### Reading the published controls

The [19× headline](../BENCHMARKS.md) compares with a full scan (`drivers_bench`). Both it and `probe_bench` cluster 600 hits in six bursts plus misses. That explains 727/733 skipped. 99.2% concerns key blocks alone, even for anti.
The older 9.87×/8.34× semi figures cannot predict a gain over live filtering. [Refreshed counts](../benchmarks-data.js) show default vs rules 5.5/5.5 MiB Parquet and 5.2/5.2 Vortex. The optimizer bench declares order on both sides of the comparison.
Full scan ×10 extrapolates a scan including open against ten probes excluding open. [Flagships](../performance/flagships.md)'s 3.8× changes sequential to random layout too. Compare 353 → 13 warm GETs on the same layout.

## Design

**One scan per complete batch.** Add a host library handle with a batch call taking positions or typed keys and returning a stream of hits. It holds the host's pinned snapshot, resolved root, projection and budget. Each scan owns its Cursor, Stretch, Slot waiters, evidence generations and cancellation.
- The host accepts more input as credit returns. Positions seed `Query.rows`. Distinct keys form a bound exact equality/IN filter on candidate root rows. Project key as needed and use `Batch.rows`. Recheck inexact index hits and visibility.
- Never widen a live set. Later arrivals may need a discarded row. Finish each batch independently. SQL semi needs a complete set or deduplication by source row across batches. Anti needs the complete set before emitting unmatched rows.
- Keep input ordinals per distinct request. Scatter each hit to every requesting ordinal, preserving duplicate file rows in position order. Emit compact (ordinal, position, value) batches and a final miss bitmap, or restore input order with offsets. A nullable hit differs from a miss.
- Missing winner positions fail Top-N. Deleted or absent service keys miss. SQL owns null extension, NaN/collation and residuals. A build null can suppress unmatched NOT IN rows. Aggregation and unnest lose one-to-one root identity.
- Let the host retain completed spans under a byte limit and lend hits through nonblocking `Config.resident`. No new scan entry point. Use revision, object and byte interval within an authorized snapshot. File numbers and directory addresses are local. Never reuse them as durable IDs.
- Keep the format-declared cell and scope for reusable metadata. Drop by scope. Key decode work by recipe, inputs, type, selection and visibility. Reuse only immutable successes with stable identity. Drop scope on snapshot change. No optional read to fill a cache and no wait on an abandoned scan.
- Charge requests, ordinal map, slots, retained backing and queued results against the shared bank and host credits. Evict idle entries before admission, release exports on host drop, stream or spill fanout, throttle input on exhaustion. Reserve progress for one head batch, split or reject requests that cannot fit.
- Scandal limits outstanding reads and sizes work from queues and drain speeds. Host workers pull `next_read` when ready. Trim, join and charge then. Bytes may run ahead. Projection decode waits for covering evidence. The host owns files, threads and runtime. No global lock.
- **Formats need nothing for this.** One lattice prices zones, dictionaries and membership against the remaining reads and CPU. Demand finer page bounds or exact decode only as needed. Later, declare validated order per run with comparator and null placement. Min/max alone cannot certify internal order.
- Only if profiling justifies it, expose a synchronous lower/upper bound on an already supplied compressed block as optional evidence. Include equal ranges across boundaries, price against ordinary decode, fall back on unsupported encodings. No format sees a query or schedules reads.
- This cannot manufacture an index on unordered data. Streaming anti over an ordered build needs certified progress past equal keys and an end signal. Keep that outside the initial API.

Estimate excluding tests, 300–500 lines for the host batch map and gather, 300–600 for scoped retention and accounting, 150–250 for FFI. About 750–1,350 total for the library path.
Reuse the concepts of RandomProbeBatch request indices, row addresses, cache keys and the existing Top-K gather. The old `scandal_probe_row_ids` C API takes global IDs and returns Arrow only. Add ordinal/miss output separately.
Leave the two probe drivers, build coordination, projection scheduler and private cache behind. Later allow 300–500 for DF exact anti binding and 150–300 per proven compressed search kernel, against roughly 9,700 old lines.

## Open questions for the owner

1. Which repeated caller should set the first contract, a position-returning ANN index or key-value clients needing ordered results, misses and fanout?
2. Is there a workload with frequent direct anti joins or a trusted ordered index that would put either ahead of ordinary scan improvements?
