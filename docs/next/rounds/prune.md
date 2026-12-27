# Evidence and Top-N

**Cursor.** Waiting costs one trip in bytes minus queued bytes. At 30 ms
the initial estimate is 30 MB. A cold map gets one trial assuming it can
save all unread inputs of the current stretch. Later the fraction of rows
decided (accept or reject) multiplies those bytes plus the wait. This must
beat map bytes plus wait. Decode CPU affects test order only.

The first stretch could decline a map that covers the whole file. An empty
queue never bypasses a purchased map. Cursor now overlaps a trial with the
next exact read if later live pages can pay for the map at that page's
unread size. Prefixes, serial readers and pending refinements get no credit.
Parquet offset indexes retain their separate covered-page calculation.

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
the sort an early scan would have to reread the input. The rule samples the
first open file, group and block per deferred column, charging up to k
distinct blocks per column, eight bytes per input position and one data trip
(also a footer trip for a directory). Skew or early cuts can fool the sample.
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
