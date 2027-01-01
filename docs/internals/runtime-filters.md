# Runtime filters

Most engines either wait for a [runtime filter](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") or start without it and check it only at coarse boundaries such as row groups. Waiting leaves workers idle if the filter keeps most rows.

We start at once and let the filter count from the moment it arrives. It produces the same [evidence](../reference/glossary.md#evidence "What we know about a row and a condition: it passes (in), it fails (out), or it has to be tested (maybe).") as a static `WHERE` clause, so arriving bounds prune open files and stretches directly.

## Why late rejection is safe

The host tests every surviving row itself: a join probes its hash table, and Top-N sorts its inputs. A runtime filter can therefore arrive late, tighten mid-scan, or never appear. Even when present, we skip row-level tests that cost more than they save, and retry them now and then in case that changes ([cost model](cost.md)).

Only `out` is final. For a pushed-down static [condition](../reference/glossary.md#condition "One of the parts of a filter that are joined by AND."), proving a page `in` settles it for good. For a runtime filter, `in` holds only for the version that produced it; a tighter version opens those rows again ([Filters that tighten](evidence.md#filters-that-tighten)).

A row once ruled `out` is never looked at again, so updates may only tighten the filter. At open we check that its changing parts take static arguments and sit only under `AND` and `OR`.

A runtime filter must also be unable to fail. An error on a row the host would have discarded would abort a valid query.

A scan with a runtime filter cannot stop at a plain `LIMIT`. Stopping after *K* candidates before the host checks them could return fewer than *K* matches.

Rows read before the filter arrives may turn out unnecessary. We therefore start with a small read-ahead allowance that grows as stretches finish and shrinks when a late filter empties one ([I/O scheduling](io.md)).

## Testing gaps between join keys

A `[min, max]` summary of join build keys skips a row group only outside the extremes. A few old keys and a few new ones stretch `[min, max]` across the table, so interior row groups overlap it even when empty of matches.

Testing a row group's or page's `[lo, hi]` bounds against the keys finds those gaps. For an `IN` list of ordered keys, we search the sorted keys against `[lo, hi]` and mark the range `out` if none fall inside. For a single integer key, the host can also attach a range check, such as a build-side bitmap, when `NULL` cannot match.

## Top-N and the order of visiting

A pushed-down Top-N (`ORDER BY ... LIMIT n`) builds its own runtime filter, with *K* equal to *n* plus any `OFFSET`. Once a worker has *K* rows, it publishes its *K*-th key as a cutoff that tightens as better rows appear. The cutoff starts empty, so physical file order defeats pruning when values improve from file to file.

When physical output order is unneeded, we visit the most promising files, row groups and stretches first. Where bounds are in memory and separate the candidates, we sort by best possible key so early reads set a tight cutoff.

Table 1 compares both orders on four million-row `orders` files with catalog bounds, one worker, and tenth-largest amounts of 195, 440, 780 and 950.

| File | `amount` | File order (`1 -> 4`) | Promising-first (`4 -> 1`) |
| --- | --- | --- | --- |
| 1 | `[10, 200]` | decode, `>= 195` | `out` (`200 < 950`) |
| 2 | `[15, 450]` | decode, `>= 440` | `out` (`450 < 950`) |
| 3 | `[25, 800]` | decode, `>= 780` | `out` (`800 < 950`) |
| 4 | `[600, 1200]` | decode, `>= 950` | decode, `>= 950` |

*Table 1. `ORDER BY amount DESC LIMIT 10` on four files.*

Visiting File 4 first sets `amount >= 950`, which rules out Files 1, 2 and even File 3 despite its overlap with File 4.

Cutoffs stay inclusive (`>=` for descending, `<=` for ascending) because equal keys must survive. A tie on the leading key can win on a trailing key, and when ScanDAL sorts on only a prefix of the sort keys, the host needs all ties to finish sorting. For multi-key sorts we also publish a leading-key bound, which can spare reads of the trailing sort columns.

Output-only columns are decoded only for winners after the final Top-N merge; evicted stretches are discarded without decoding them.

## Grouped Top-N

A grouped query that sorts by its grouping key can publish a cutoff too:

```sql
SELECT customer, sum(amount) FROM orders
GROUP BY customer ORDER BY customer LIMIT 2 OFFSET 1
```

In a plain Top-N every row competes for a place in the result. Here only groups do, and a thousand rows for one customer are still one group. Workers therefore share a set of distinct keys and keep the best *K* of them. Once *K* groups exist, the *K*-th key becomes the cutoff.

We never need a finished sum to set a cutoff. One row is enough to prove that a group exists.

Rows equal to the cutoff must still be read. Another row for a customer at the cutoff can't change which customers win, but it does change that customer's total. If we skipped it, the query would return the right customers with the wrong sums.

A worker may fail to report a key, and the cutoff is then looser than it could be, never wrong. Workers skip a batch when the shared set is busy, and report only part of it when its strings would take too much space.

Promising-first visits reorder the scan, so we decline a grouped cutoff for order-dependent aggregates. We also decline a leading floating-point key, where grouping and sorting may disagree about which values are equal.

## Limits

A late filter drops queued ranges and skips empty pages, while in-flight reads finish unless the host cancels them.

Top-N visit ordering uses only bounds already in memory. We never wait for unread footers to pick a better order, so files without prior bounds open in file order.

If any static `WHERE` condition can fail, a plain Top-N doesn't share its cutoff between workers or use it to skip files, since a skipped file could hide an error. Grouped Top-N withholds its cutoff whenever a filter or aggregate input can fail.

Source: [`condition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), [`advice.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/advice.rs), [`order.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/order.rs), [`topn.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/topn.rs).
