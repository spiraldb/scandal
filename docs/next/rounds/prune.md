# Pruning

**Cursor review point.** `File::pick` chooses the greatest expected saving
in nanoseconds among legal exact tests (including deletes), dictionaries,
zone maps and membership tests. `Estimate::cost_ns` adds transfer time,
uncovered wait after queued bytes and measured CPU. Exact work saves other
evaluations on rejection and reads on empty stretches. The offset index
uses the same price when live coverage is known. It locates rows and
cannot settle a predicate.

A cold map starts at the upper bound. Stretches share one purchase per
map. Other files can try concurrently until a result arrives. The observed
fraction decided for that condition, generation, path and kind prices both
serial and overlapping reads. Overlap gives up credit for the first page.
Later pages follow visit order and use the sampled direct stream size,
excluding shared dictionary entries. Required continuations get slots
before speculative pages at pull time.

All four reviewer cases reproduced. The second-file failure depends on
the return and wait. A pending trial also used to report zero return.
Counting eleven rejections alone misses possible acceptances. A check of
free slots at planning time would race the next pull. The four corrected
cases and descending visit order are in `device/tests/proof.rs`.

Limits at review: page sizes are samples. CPU samples cover opening and
testing, with no separate charge for parsing optional metadata. The
many-file and query comparisons await review.

## Earlier measurements at b46d02c76

Ohm release, eight partitions, local fixtures and simulated 30 ms, raw runs
in `/mnt/nvme/sn/bench/prune`. SF1 Vortex, three alternating pairs. Medians
include the opening GET and exclude HEAD. The semi-join alone goes from
54 to 17 GETs after open.

| Query | GETs | MB | CPU ms |
|---|---:|---:|---:|
| Semi, 32 keys | 55 → 18 | 13.58 → 4.77 | 72 → 29 |
| Literal list | 22 → 18 | 13.58 → 4.77 | 47 → 24 |
| Overlapping zones, two keys | 69 → 44 | 27.33 → 27.33 | 79 → 74 |
| 90% pass | 71 → 46 | 31.66 → 31.66 | 114 → 100 |
| T6 / T14 | 47 / 96 → 47 / 95 | 34.60 / 43.88 unchanged | 115 / 185 → 114 / 172 |

Both forms return 73 rows and decode 46 → 8 key blocks (local 9 / 14 → 8).
The trace starts the 6,260-byte map alongside the first key block. Both
non-pruning controls stay within 4% of baseline. On 10M hits C19 varies
(13.76–17.26 → 15.57 MB, paired median 17.24 before). C20 reads 171.65 →
172.08 MB. C23 on Vortex reads 347 → 341 MB. Parquet already opens
eight key blocks for both forms. At 30 ms Parquet C19/C20/T6/T14 hold
at 8.87/126.36/48.16/70.04 MB. DuckDB files with either link read the
same 44 spans for C19 and 107 for a broad range (simulated pulls).
Local DuckDB C19/C20/C23 request 13/286/340 MB against 13/285/342.

**DataFusion.** The sort chooses its schema before consuming any rows. After
the sort an early scan would have to reread the input. The old estimate misses dictionary inputs,
mixes memory with storage and ignores filter statistics. Its link is a
prior. The owner assigns the replacement decision to Scandal.
Projected filter columns stay with the keys. The second scan uses exact
winning positions. Both share the bound table and first parsed footer.
Cursor retires later files. Keeping their scopes through the sort needs
bounded retention and accounting. DuckDB owns its rule.

Parquet C23 (10M hits), one pass → rule, equal answers. At ten, keeping
URL leaves 102 deferred columns. Local 449 → 212 MB and 3.75 → 1.94 CPU s,
30 ms 462 → 215 MB and 418 → 214 GETs. At 1,024 all 646 hits return
in one pass, 864 → 865 MB local and 873 → 873 remote (old rule 985 local).
RegionID alone stays early at 150/152 MB. The catalog wrapper around
a single file counts no extra blocks.

Checks passed with 2,000 cases per simulator oracle and generator (accounting
rerun separately after timeouts). Cursor/device 58, Parquet/Vortex 97,
DataFusion 46, DuckDB host 383. Six format and three host tests stayed
ignored. The two 32-key answers match before and after on both formats.
