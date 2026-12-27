# Top-N in one scan

DataFusion and DuckDB keep the sort and its fetch. The rules pass the
longest supported leading order through projections to a row scan.
A residual filter, join or aggregate in between blocks the rewrite.
DataFusion includes offset in fetch. DuckDB passes both and disables its
competing row-id rewrite for this shape. Neither host sends its sort
filter to a scan that ranks. RestoreFetch protects both DataFusion readers.

`Wanted::TopN` gives direction and null placement per key and the host's
float order. Each worker partitions the leading values against its own
worst and the batch's kth key. Only contenders enter the tuple encoder.
A second partition keeps k rows including offset, plus all boundary ties
for incomplete keys. The host orders the merged candidates and breaks
remaining ties. A zero limit returns nothing.

A tighter tuple published by compare-and-swap feeds the same condition
as other live bounds. It can prune files, zones and pages. Leading key
bounds also order visits and can exclude trailing keys before reading them.
A fallible WHERE disables publication. Local
ranking still runs after filtering. No format changes.

Ranking releases non-output pages, hands back admission credit and updates
the read window before delivery. This keeps the last wave from stalling.
A losing stretch retires when its last position leaves the worker set.
Once all stretches have asked for keys and the read queue runs dry,
current winners can use spare capacity alongside the last reads.
A ranking change withdraws unpulled hints. Final positions settle shared
pages on the same open inputs. Limits are soft, including retained
key buffers and potentially unbounded ties.

Worker ranking, ns per input row. Median of three 10M-row runs in batches
of 65,536 with one ascending key. Text uses 19 decimal digits.

| key and k | random | ascending | descending |
|---|---:|---:|---:|
| i64 10 | 8.1 | 7.6 | 19.9 |
| i64 100,000 | 120.7 | 8.9 | 173.5 |
| text 10 | 14.6 | 14.4 | 41.9 |
| text 100,000 | 197.6 | 15.4 | 192.8 |

10M hits, k = 10, three alternating runs against 00a3eec65, medians.
DataFusion Vortex C23 at eight workers went from 741 to 789 calls,
334 to 301 MB, 893 to 789 CPU ms and 203 to 126 ms elapsed. DuckDB
at one went from 811 to 759 calls and 303 to 286 MB but 444 to 540 ms.
At 30 ms Parquet C25 took 317 vs 315 ms in DuckDB and 378 vs 378
in DataFusion. Both read 24.48 MB in 84 requests.
