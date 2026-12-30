# Runtime filters

Some filters do not exist when a scan opens. A hash join learns which keys can match only when its build side finishes, and a Top-N query learns its threshold only after reading enough rows. Both may arrive late, tighten while the scan runs, or never appear at all. Because the scan cannot depend on them for correctness, we feed both into the [evidence lattice](evidence.md) as advisory conditions that the host rechecks.

## Why advice can only say out

A static `WHERE` predicate belongs to ScanDAL alone. When statistics prove every row in a page satisfies it, the lattice marks those rows `in`, ScanDAL skips that column, and the host never checks it again. A runtime filter is always rechecked by the host: a join probes its hash table, and Top-N sorts the surviving candidates. We wrap these conditions as [`Advice`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), which settles rows only as `out`, never as `in`.

Leaving survivors at `maybe` makes late or missing filters harmless. If a join's build side is slow, or never publishes a filter, rows stay undecided and pass up to the host. Even after a filter arrives, ScanDAL can skip row-level evaluation when testing every row costs more than letting the host check them ([the cost model](cost.md)). For the same reason, a scan with advice never enforces a plain `LIMIT`: stopping after *K* candidates before the host filters them could return fewer than *K* real matches.

Advisory rejection stays sound under two rules. Updates may only tighten: once advice marks rows `out`, their reads vanish and they are never revisited, so a wider update later would drop matches. ScanDAL enforces this at construction by allowing dynamic predicates only beneath `AND` and `OR`, with static arguments underneath. Advice must also be infallible, because raising an error on a row the host would have discarded would fail a valid query.

## Running ahead without waiting

Waiting for a join's build side stalls the scan if the build is slow or keeps most rows. Reading the probe table at full speed risks the opposite: bytes fetched early are wasted when a selective filter lands a moment later. We start scanning immediately and put work the runtime filter cannot remove first. While a static filter remains on a *stretch* (a range of rows filtered and delivered together), a runtime filter whose selectivity has not yet been measured waits behind it if it needs I/O of its own, since the static filter must run anyway and may empty the stretch first.

How far ahead to open stretches while waiting for a filter is controlled by the read-ahead window ([I/O scheduling](io.md)). Read-ahead starts at one stretch per worker and doubles as stretches complete. When a late filter empties a stretch that was opened ahead of the earliest unfinished delivery, the scan has run too far ahead. Because memory or the link may have kept fewer stretches open than the allowance permits, we halve the allowance from the stretches currently open, down to one per worker. A selective late filter pulls the scan onto a short leash; an unselective or absent one soon opens enough work to keep storage busy.

When a filter arrives or tightens, unopened files and stretches re-judge their resident metadata against the new bound and drop excluded groups before requesting data pages. On stretches already underway, ScanDAL rechecks updated advice before decoding payload columns and again before handing a batch to the host, whenever the filter's input columns are already decoded. Payload pages whose surviving rows vanish at that check are dropped untouched.

## Testing gaps between keys

A join often summarizes its build keys as a `[min, max]` range. That bound skips a row group only when its statistics lie wholly below the smallest build key or wholly above the largest. Real key sets often have wide interior gaps: a few old keys and a few recent ones stretch `[min, max]` across the table while leaving most middle row groups empty of matches.

ScanDAL checks those gaps against zone statistics in two ways. For a sorted `IN` list, we binary-search the keys against each zone's `[lo, hi]` bounds and mark the zone `out` if no key falls inside. For larger build sides, the host can attach an interval probe (such as a build-side bitmap) via [`Advice::with_integer_lookup`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), answering whether any integer key lies in `[lo, hi]` and settling empty zones as `out`, provided `NULL` never matches.

In one DuckDB test, a 589,824-row Parquet file in 288 row groups of 2,048 rows is joined against 256 keys split between `0..128` and `589,696..589,824`. Because the build range runs from `0` to `589,823`, `[min, max]` overlaps every row group in the file. With the interval probe attached, the interior row groups settle `out` from their metadata alone, and the scan reads less than half the file.

## Top-N and the order of visiting

A Top-N query (`ORDER BY ... LIMIT K`, where *K* includes any `OFFSET`) generates its own runtime filter. As workers inspect sort keys, the *K*-th best row seen so far becomes an advisory cutoff that tightens as better rows appear. Because the cutoff starts empty, the visit order decides how much of the table can be skipped. When physical output order is unneeded and there is no plain `LIMIT`, ScanDAL reorders unopened file groups and opened stretches by the best sort-key bounds their zone statistics allow, visiting the most promising ones first.

Table 1 works through four daily files of `orders`, each holding one million rows, for `SELECT customer, amount, note FROM orders ORDER BY amount DESC LIMIT 10`. Suppose File 4's tenth-largest order has an `amount` of 950.

| File | `amount` `[min, max]` | File order (`1 -> 4`) | Promising-first (`4 -> 1`) |
| --- | --- | --- | --- |
| File 1 | `[10, 200]` | decode `amount`, `>= 195` | `out` (`200 < 950`) |
| File 2 | `[15, 450]` | decode `amount`, `>= 440` | `out` (`450 < 950`) |
| File 3 | `[25, 800]` | decode `amount`, `>= 780` | `out` (`800 < 950`) |
| File 4 | `[600, 1200]` | decode `amount`, `>= 950` | decode `amount`, `>= 950` |

*Table 1. Worked example on four daily files of `orders` for `ORDER BY amount DESC LIMIT 10`.*

Physical order decodes all four million `amount` values because each file raises the cutoff slightly above the last. Visiting File 4 first, since its maximum of 1,200 is highest, publishes `amount >= 950` at once. That cutoff rules out Files 1 and 2, and it also rules out File 3 even though File 3's `[25, 800]` overlaps File 4's `[600, 1200]`. Only one million `amount` values decode. Output-only columns (`customer` and `note`) wait for the final merge, so stretches evicted along the way are retired without decoding their payload.

Cutoffs stay inclusive (`>=` for descending, `<=` for ascending) so rows tied at the *K*-th key survive for tie-breaking by trailing sort keys or by the host. On multi-key sorts, ScanDAL also publishes a bound on the leading key alone, so pages that cannot tie or beat it skip reading trailing sort columns.

## Limitations

Reads already in flight when a runtime filter arrives run to completion; ScanDAL can drop their pages before decoding, though it cannot cancel bytes on the wire. Top-N visit ordering uses only catalog metadata and footers already resident, without waiting to open unopened footers. If any static `WHERE` conjunct can fail, Top-N ranks survivors locally without publishing a cutoff, because skipping a losing file could hide an error. On grouped aggregates, runtime filters apply only to direct grouping keys, since dropping rows inside a surviving group would corrupt `COUNT` or `SUM`.

Source: [`condition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), [`advice.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/advice.rs), [`order.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/order.rs), [`topn.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/topn.rs).
