# Evidence and Top-N

**Cursor.** A cold proof gets one trial at full possible return. Later
credit is the fraction of rows decided (accept or reject) times unread
bytes plus a trip. Cost is map bytes plus a trip less queued bytes.
Opening and testing CPU inform test order, with no separate decode credit
here. At 30 ms the initial trip is 30 MB against one stretch's inputs.
Declining the map admits the keys. The queue does not bypass a bought map.

Cursor can now overlap a trial with the exact read it would start anyway.
It prices later undecided pages under that map at the first page's unread
size. A prefix, serial reader or unresolved refinement gets no such credit.
Parquet offset indexes retain their separate covered-page calculation.

Ohm release, eight partitions, local fixtures and simulated 30 ms, raw runs
in `/mnt/nvme/sn/bench/prune`. SF1 Vortex, three alternating pairs, medians
including open. The harness counts a HEAD in addition to GETs.

| Query | Requests | MB | CPU ms |
|---|---:|---:|---:|
| Semi, 32 keys | 55 → 18 | 13.58 → 4.77 | 72 → 29 |
| Literal list | 22 → 18 | 13.58 → 4.77 | 47 → 24 |
| Overlapping zones, two keys | 69 → 44 | 27.33 → 27.33 | 79 → 74 |
| 90% pass | 71 → 46 | 31.66 → 31.66 | 114 → 100 |
| T6 / T14 | 47 / 96 → 47 / 95 | 34.60 / 43.88 unchanged | 115 / 185 → 114 / 172 |

Both forms return 73 rows and decode 46 → 8 key blocks (local 9 / 14 → 8).
The trace starts the 6,260-byte map alongside the first key block. Neither
non-pruning control shows a material slowdown. On 10M hits C19 varies
(13.76–17.26 → 15.57 MB, paired median 17.24 before). C20 reads 171.65 →
172.08 MB. Parquet already opens eight key blocks for both forms.

**DataFusion.** The sort chooses its schema before consuming any rows. After
the sort an early scan would have to reread the input. The rule samples the
first open file, group and block per deferred column, charging up to k
distinct blocks per column, eight bytes per input position and one data trip
(also a footer trip for a directory). Skew or early cuts can fool the sample.
Projected filter columns stay with the keys. The second scan uses exact
winning positions. Both share the bound table and first parsed footer.
Cursor retires later files. Keeping their scopes through the sort needs
bounded retention and accounting. DuckDB owns its rule.
