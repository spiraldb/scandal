# Runtime filters

Waiting for a [runtime filter](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") before starting a scan leaves workers idle when the filter keeps most rows, while checking it only at row-group boundaries misses page-level pruning. Once driven, a ScanDAL scan progresses immediately and lets arriving updates prune open files, pages, and stretches.

External advice from a join build side and internal cutoffs tightened during Top-N both work this way and produce the same [evidence](../reference/glossary.md#evidence "What we know about a row and a condition: it passes (in), it fails (out), or it has to be tested (maybe).") as a static `WHERE` clause. An adapter may still delay opening a probe or collect build bounds first, as DataFusion does for [deferred join probes](../reference/datafusion-pushdown.md#deferred-join-probes) and Polars does for [semi-join build bounds](../reference/polars-pushdown.md#semi-join-build-bounds).

## Why late rejection is safe

The host tests every surviving row itself: a join probes its hash table, and Top-N sorts its inputs. A runtime filter can therefore arrive late, tighten mid-scan, or never appear. Even when present, we skip row-level tests that cost more than they save, and retry them now and then ([cost model](cost.md)).

Only `out` is final. Tightening starts a new version of the [condition](../reference/glossary.md#condition "One of the parts of a filter that are joined by AND."), reopening rows proved `in` earlier ([Filters that tighten](evidence.md#filters-that-tighten)). Because a row ruled `out` is never revisited, updates may only tighten the filter. At open we check that changing parts take static arguments and sit only under `AND` and `OR`.

A runtime filter must be unable to fail, because an error on a row the host would discard would abort a valid query. A scan with a runtime filter also cannot stop at a plain `LIMIT`, because stopping after *K* candidates before the host checks them could return fewer than *K* matches.

Because rows read before a filter arrives may turn out unnecessary, [read-ahead](io.md#read-ahead) starts with a small window that adjusts as stretches finish or empty out.

## Testing gaps between join keys

A `[min, max]` summary of join build keys skips a row group only outside the extremes. A few old and new keys stretch `[min, max]` across the table, so interior row groups overlap it even when empty of matches.

Testing a row group's or page's `[lo, hi]` bounds against the keys finds those gaps. For an `IN` list of ordered keys, we search the sorted keys against `[lo, hi]` and mark the range `out` if none fall inside. For a single integer key, the host can also attach a range check, such as a build-side bitmap, when `NULL` cannot match.

## Top-N and the order of visiting

A pushed-down Top-N (`ORDER BY ... LIMIT n`) builds its own runtime filter with *K* equal to *n* plus any `OFFSET`. Once a worker has *K* rows, it publishes its *K*-th key as a cutoff that tightens as better rows appear. Because the cutoff starts empty, physical file order defeats pruning when values improve across files.

When physical output order is unneeded, we visit the most promising files, row groups, and stretches first. Where bounds are in memory and separate candidates, we sort by best possible key so early reads set a tight cutoff.

Table 1 compares both orders on four million-row `orders` files with catalog bounds, one worker, and tenth-largest amounts of 195, 440, 780, and 950.

| File | `amount` | File order (`1 -> 4`) | Promising-first (`4 -> 1`) |
| --- | --- | --- | --- |
| 1 | `[10, 200]` | decode, `>= 195` | `out` (`200 < 950`) |
| 2 | `[15, 450]` | decode, `>= 440` | `out` (`450 < 950`) |
| 3 | `[25, 800]` | decode, `>= 780` | `out` (`800 < 950`) |
| 4 | `[600, 1200]` | decode, `>= 950` | decode, `>= 950` |

*Table 1. `ORDER BY amount DESC LIMIT 10` on four files.*

Visiting File 4 first sets `amount >= 950`, ruling out Files 1, 2, and even File 3 despite its overlap with File 4.

Cutoffs stay inclusive, `>=` for descending and `<=` for ascending, so equal keys survive. A tie on the leading key can win on a trailing key, and when ScanDAL sorts on only a prefix of the sort keys, the host needs all ties to finish sorting. For multi-key sorts we also publish a leading-key bound to spare reads of trailing sort columns.

Output-only columns are decoded only for winners after the final Top-N merge. Evicted stretches are discarded without decoding them.

## Grouped Top-N

A grouped query sorting by its grouping key can publish a cutoff too:

```sql
SELECT customer, sum(amount) FROM orders
GROUP BY customer ORDER BY customer LIMIT 2 OFFSET 1
```

In a plain Top-N every row competes for the result. Here only groups do, and a thousand rows for one customer are still one group. Workers therefore share a set of distinct keys and keep the best *K*, publishing the *K*-th key as the cutoff once *K* groups exist.

One row proves a group exists, so we never need a finished sum to set a cutoff. Rows equal to the cutoff must still be read: another row for a customer at the cutoff cannot change which customers win, yet it changes that customer's total, so skipping it would return wrong sums. Ordering by an aggregate such as `SUM(amount)` lies outside this mechanism, because a group's sum can still rise or fall until every row in the group is read.

A worker may fail to report a key, leaving the cutoff looser rather than wrong. Workers skip a batch when the shared set is busy, and report only part of it when strings would take too much space.

Promising-first visits reorder the scan, so we decline a grouped cutoff for order-dependent aggregates. We also decline a leading floating-point key, where grouping and sorting may disagree on equality.

## Limits

A late filter drops queued ranges and skips empty pages, while in-flight reads finish unless the host cancels them.

Top-N visit ordering uses only bounds in memory. We never wait for unread footers, so files without prior bounds open in file order.

If any static `WHERE` condition can fail, plain Top-N doesn't share its cutoff between workers or skip files, since a skipped file could hide an error. Grouped Top-N withholds its cutoff whenever a filter or aggregate input can fail.

Source: [`condition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), [`advice.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/advice.rs), [`order.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/order.rs), [`topn.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/topn.rs).
