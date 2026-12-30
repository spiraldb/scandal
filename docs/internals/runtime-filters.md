# Runtime filters

Some filters do not exist when a scan opens. A hash join knows its full set of build keys only when its build side finishes, and a Top-N query learns its threshold only after reading enough rows. Either filter may arrive late or never appear at all. A Top-N threshold can tighten while the scan runs. Because the scan cannot depend on them for correctness, we feed both into the [evidence lattice](evidence.md) as advisory conditions that the host rechecks.

## Only rejection is final

A static `WHERE` predicate pushed down in full belongs to ScanDAL alone. When statistics prove every row in a page satisfies it, the lattice marks those rows `in`, ScanDAL skips that test, and the host never checks it again. A runtime filter is always rechecked by the host: a join probes its hash table, and Top-N sorts the surviving candidates. We wrap these conditions as [`Advice`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), for which only `out` is a lasting verdict. A row that passes has passed one version of the filter, and a tighter version may still reject it.

Leaving survivors at `maybe` makes late or missing filters harmless. If a join's build side is slow, or never publishes a filter, rows stay undecided and pass up to the host. Even after a filter arrives, ScanDAL can skip row-level evaluation when testing every row costs more than letting the host check them ([the cost model](cost.md)). For the same reason, a scan with advice never enforces a plain `LIMIT`: stopping after *K* candidates before the host filters them could return fewer than *K* real matches.

Advisory rejection stays sound under two rules. The publisher must ensure that updates only tighten the condition, because a wider update could lose matches already ruled `out`. At construction ScanDAL checks that dynamic predicates have static arguments and that only `AND` and `OR` appear above them. Advice must also be infallible, because raising an error on a row the host would have discarded would fail a valid query.

## Running ahead without waiting

Waiting for a join's build side stalls the scan even when the filter keeps most rows. Reading the probe table at full speed risks the opposite: bytes fetched early are wasted when a selective filter lands a moment later. We start scanning without waiting for the filter. While a static filter is ready to run on a *stretch* (a range of rows filtered together), a runtime filter whose selectivity has not yet been measured waits behind it if it needs a new read, since the static filter may empty the stretch first.

How far ahead to open stretches while waiting for a filter is controlled by the read-ahead window ([I/O scheduling](io.md)). For a join filter, the allowance starts at one stretch per worker and doubles as stretches complete. When a late test empties a stretch opened beyond the pages needed for the earliest unfinished delivery, the scan has run too far ahead. Because memory or the link may have kept fewer stretches open than the allowance permits, we halve the smaller of the allowance and the number of open stretches, down to one per worker. With an unselective or absent filter, the allowance keeps growing.

As files and stretches open, ScanDAL checks their resident metadata against updated bounds and drops excluded groups before requesting data pages. On stretches already underway, ScanDAL considers updated join advice before decoding payload pages and again before assembling output, provided the filter's inputs are already decoded. A page with no surviving rows at the first check needs no decoding.

## Testing gaps between keys

A join often summarizes its build keys as a `[min, max]` range. For non-null keys, that bound skips a row group only when its statistics lie wholly below the smallest build key or wholly above the largest. Real key sets often have wide interior gaps: a few old keys and a few recent ones stretch `[min, max]` across the table while leaving most middle row groups empty of matches.

ScanDAL checks those gaps against zone statistics in two ways. For an integer `IN` list, we search the sorted keys against the zone's `[lo, hi]` bounds and mark the zone `out` if no key falls inside. For a single integer key, the host can also attach an interval probe (such as a build-side bitmap) via [`Advice::with_integer_lookup`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), answering whether `[lo, hi]` can contain a build key and settling zones with no possible match as `out`, provided `NULL` never matches.

In one DuckDB test, a 589,824-row Parquet file in 288 row groups of 2,048 rows is joined against 256 keys split between `0..128` and `589,696..589,824`. Because the build range runs from `0` to `589,823`, `[min, max]` overlaps every row group in the file. The interval probe can rule out interior row groups from their metadata alone. The test checks that the scan reads less than half the file.

## Top-N and the order of visiting

A pushed-down Top-N query (`ORDER BY ... LIMIT n`) generates its own runtime filter. For a positive limit, *K* is *n* plus any `OFFSET`. Each worker can publish its *K*-th best row as an advisory cutoff that tightens as better rows appear. Because the cutoff starts empty, the visit order decides how much of the table can be skipped. When physical output order is unneeded and there is no plain `LIMIT`, ScanDAL can visit the most promising file groups and runs of stretches first. It sorts consecutive runs with known bounds by their best possible keys when there are more runs than *K* or two ranges are disjoint.

Table 1 works through four daily files of `orders`, each holding one million rows, for `SELECT customer, amount, note FROM orders ORDER BY amount DESC LIMIT 10`. Suppose we visit one file at a time, with one worker, one stretch per file and the bounds in the catalog. The four files have tenth-largest amounts of 195, 440, 780 and 950 respectively.

| File | `amount` `[min, max]` | File order (`1 -> 4`) | Promising-first (`4 -> 1`) |
| --- | --- | --- | --- |
| File 1 | `[10, 200]` | decode `amount`, `>= 195` | `out` (`200 < 950`) |
| File 2 | `[15, 450]` | decode `amount`, `>= 440` | `out` (`450 < 950`) |
| File 3 | `[25, 800]` | decode `amount`, `>= 780` | `out` (`800 < 950`) |
| File 4 | `[600, 1200]` | decode `amount`, `>= 950` | decode `amount`, `>= 950` |

*Table 1. Worked example on four daily files of `orders` for `ORDER BY amount DESC LIMIT 10`.*

Physical order decodes all four million `amount` values because each successive file can beat the cutoff. File 4 has the highest maximum at 1,200. Visiting it first sets the cutoff to `amount >= 950` before the next file is considered. That cutoff rules out Files 1 and 2, and it also rules out File 3 even though File 3's `[25, 800]` overlaps File 4's `[600, 1200]`. Only one million `amount` values decode. We defer decoding output-only columns (`customer` and `note`) until the final merge, so stretches evicted along the way are retired without decoding their payload.

Cutoffs stay inclusive (`>=` for descending, `<=` for ascending) so a bound preserves ties for trailing sort keys or, for an incomplete order, the host. On multi-key sorts, ScanDAL also publishes a bound on the leading key alone, so the scan can skip trailing sort columns on pages that cannot tie or beat it.

## Limitations

When a runtime filter arrives, ScanDAL can drop pages before decoding but cannot cancel reads already in flight. Top-N visit ordering uses resident bounds without waiting for more footers. If any static `WHERE` conjunct can fail, Top-N ranks survivors locally without publishing a cutoff, because skipping a losing file could hide an error. On grouped aggregates, runtime filters apply only to direct grouping keys, since dropping rows inside a surviving group would corrupt `COUNT` or `SUM`.

Source: [`condition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), [`advice.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/advice.rs), [`order.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/order.rs), [`topn.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/topn.rs).
