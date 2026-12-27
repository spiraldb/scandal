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
The final partition retains limit + offset and boundary ties for incomplete
keys. The host finishes the sort. A zero limit returns nothing.

A tighter tuple published by compare-and-swap feeds the same condition
as other live bounds. It can prune files, zones and pages. Leading key
bounds also order visits and can exclude trailing keys before reading them.
A fallible WHERE disables publication. Workers still rank filtered rows.

Ranking releases non-output pages, hands back admission credit and updates
the read window before delivery. This keeps the last wave from stalling.
A losing stretch retires when its last position leaves the worker set.
Once all stretches have asked for keys and the read queue runs dry,
current winners can use spare capacity alongside the last reads.
A ranking change withdraws unpulled hints. Final positions settle shared
pages on the same open inputs. Limits are soft, including retained
key buffers and potentially unbounded ties.

Paired CPU ratios from `bash /mnt/nvme/sn/bench/topn/paired.sh` (Ohm).
`ab.py` measured 0.169 for partitioning vs bb215fd36's tree on 1,048,576
random i64 keys, k = 10. On Vortex C23 (10M hits, k = 10), `ab.py -w 8`
measured 0.826 vs 00a3eec65 and 0.130 vs DataFusion's Vortex reader.

One pass, eight workers, reads / decimal MB, baseline → new. Local counts
process reads. The 30 ms store counts GETs. All answer hashes match.

| Query | Local | 30 ms |
|---|---|---|
| C23 | 779/331 → 792/298 | 298/828 → 751/342 |
| C24 | 83/42.0 → 87/42.3 | 64/44.1 → 61/42.6 |
| C25 | 64/28.3 → 64/28.3 | 41/28.3 → 41/28.3 |
| C26 | 83/42.0 → 78/37.6 | 66/44.1 → 61/42.0 |
| T3 | 127/49.8 → 125/49.8 | 116/49.8 → 116/49.8 |

C23 makes smaller reads. C24 decoded one extra page locally. Clamping
pre-cutoff reads saved 0.82 of 455 MB remotely, so it stays off.
Ascending, descending and clustered keys each fetched one payload byte.
Local reads/bytes were 33/33 for all three, remote 11/55, 5/61 and 7/59.
