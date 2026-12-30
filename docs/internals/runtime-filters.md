# Runtime filters

A hash join learns which keys can match only once its build finishes; a Top-N query learns its worst key tuple only after reading enough rows. Both produce filters that do not exist at scan open and tighten while the scan runs. We feed both into the [evidence lattice](evidence.md) as advisory conditions that the host rechecks, so a scan never waits for a build and never relies on a live filter for completeness.

## Monotone hints

A static predicate belongs to ScanDAL alone, so `in` skips both evaluation and any host check. Because the host rechecks every runtime filter (a join probes its hash table; Top-N sorts surviving candidates), we wrap it as [`Advice`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), which settles rows only as `out`, never `in`. Survivors stay `maybe`, leaving absent, stale or skipped updates harmless; for the same reason, a scan with advice never enforces a `LIMIT`.

Two invariants keep a hint sound. Updates may only tighten: once a snapshot marks rows `out`, their reads vanish and they never return, so a later update that loosened would drop matches. We enforce this by permitting dynamic leaves only under `AND` and `OR` with static arguments beneath them. Hints must also be infallible, since throwing on a row the host would discard would fail a valid query.

## Running ahead and late arrival

Waiting for a slow build stalls the scan; reading ahead blindly wastes I/O on work a late filter would drop. We start immediately and put work the hint cannot remove first: while any unguarded static filter remains on a *stretch* (a range of rows filtered and delivered together), an unmeasured hint needing I/O waits behind it, since the static filter must run anyway and may clear the stretch first. Read-ahead starts at one stretch per worker and halves from its current exposure whenever a late hint clears a stretch opened ahead of the earliest unfinished delivery, floored at the worker count ([I/O scheduling](io.md)).

When a hint arrives or tightens, unopened files and stretches re-judge resident statistics. Before a payload page decodes, and before batch handoff, we refresh any updated hint whose inputs are already decoded, dropping emptied payload pages untouched. In our scheduler tests, publishing an empty join set after a static filter decodes a four-row key column rejects all four rows with zero payload reads.

## Gaps between keys and row cost

On integer join keys, `[min, max]` misses interior holes when build keys cluster at opposite ends of a range. We prune those holes by binary-searching sorted `IN` sets against each zone's `[lo, hi]`, or via a host-supplied interval probe (`Advice::with_integer_lookup`) over a build-side bitmap that settles any empty zone as `out`, provided `NULL` never matches. In our DuckDB test, a 589,824-row Parquet file in 2,048-row groups joined against 256 keys at `0..128` and `589,696..589,824` has `[min, max]` spanning all 288 row groups, yet the interval probe reads less than half the file.

Checking statistics is cheap; testing every row is not, since probing a join hash table when most rows match hashes survivors twice. We therefore price row-level hints in the [cost model](cost.md). After a trial measures stretch clearing *r*<sub>page</sub>, row cutting *r*<sub>row</sub> and evaluation CPU, and once host per-row time is measured between handoff and return (or zero rows are cut), the hint becomes optional. Ahead of downstream page work *d*<sub>page</sub> and row work *d*<sub>row</sub> (including host time), a hint costing *h*<sub>page</sub> in unread page work and *h*<sub>row</sub> in row CPU runs only when

```text
r_page · d_page + r_row · d_row  >  h_page + h_row
```

Skipped stretches earn credit toward quadratically spaced re-probes if data clusters later; a new generation resets its history.

## Top-N: visit order and concurrent winners

A Top-N scan (`ORDER BY ... LIMIT K`, where *K* includes any offset) generates its own runtime filter, so visit order governs how early the cutoff tightens. When output order is unconstrained and there is no plain `LIMIT`, we encode each zone's leading sort-key bounds as order-preserving unsigned integers (respecting direction, null placement and missing trailing keys) and reorder unopened file groups and opened stretches by their best possible key.

Table 1 works through four daily files of `orders` (1,000,000 rows each) for `SELECT customer, amount, note FROM orders ORDER BY amount DESC LIMIT 10`, where File 4's tenth-largest order is 950.

| File | `amount` `[min, max]` | File order (`1 -> 4`) | Promising-first (`4 -> 1`) |
| --- | --- | --- | --- |
| File 1 | `[10, 200]` | decode `amount`, `>= 195` | `out` (`200 < 950`) |
| File 2 | `[15, 450]` | decode `amount`, `>= 440` | `out` (`450 < 950`) |
| File 3 | `[25, 800]` | decode `amount`, `>= 780` | `out` (`800 < 950`) |
| File 4 | `[600, 1200]` | decode `amount`, `>= 950` | decode `amount`, `>= 950` |

*Table 1. Worked example on four daily files of `orders` for `ORDER BY amount DESC LIMIT 10`.*

Physical order decodes all four million `amount` values because each file improves the cutoff. Visiting File 4 first publishes `amount >= 950`, ruling out File 3 despite its range overlap, so one million keys decode and `customer` and `note` are read only for the ten winners. Multi-key sorts also publish a single-column leading bound so trailing keys stay unread outside ties: on six test pages of `(a, b)` with `a = [1, 2, 3, 4, 5, 1]` and `LIMIT 1`, a zero-latency scan reads only the two tied pages of `b`, while a local-disk scan fetches all six alongside `a` to avoid a second trip.

Each worker keeps a local winner set instead of locking a shared heap, filters the leading key before evaluating trailing keys, and compare-and-swaps the shared cutoff whenever its *K*-th tuple improves it. Periodically a worker tries non-blocking locks on the others to tighten the global cutoff across whichever workers are free, which is sound because workers visit disjoint stretches. Output-only columns wait for the final merge, retiring evicted stretches unread. Cutoffs are inclusive (`>=` for `DESC`, `<=` for `ASC`) so ties survive; a partial key prefix or a stable sort retains every tie at the *K*-th key for the host.

## Hosts and limitations

DataFusion and DuckDB pass live join filters, integer range bitmaps and Top-N pushdown directly. DataFusion also defers multi-partition probe fan-ins until first poll; DuckDB forwards join Bloom filters and clears its own Top-N filter once ScanDAL takes over. Polars has no public hook for live join or Top-N filters, so on its supported version the adapter inspects the optimized plan to push Top-N and wire [`JoinFilter`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/join.rs) on integer keys, falling back to plain scans otherwise ([Polars](../engines/polars.md)).

On grouped aggregates, hints apply only to direct grouping keys, because dropping rows inside a surviving group would corrupt `COUNT` or `SUM`. If any static `WHERE` conjunct can fail, Top-N ranks locally without publishing a cutoff so losing files are still tested for errors. Visit ordering uses only resident catalog or footer statistics without waiting for unopened footers, and reads already in flight when a late hint arrives run to completion.

Source: [`condition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), [`dynamic.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/dynamic.rs), [`join.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/join.rs), [`advice.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/advice.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`order.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/order.rs), [`winners.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/winners.rs), [`topn.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/topn.rs).
