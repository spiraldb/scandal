# D58 · resident dictionary sharing

The time gate is open. Equal rows and fewer evaluations alone cannot justify a cache.
Automatic approval review blocked the stock timing build under the local Ohm rule.
Only the Ohm release count pass ran (`share 0`). No quiet session or reported timings yet.

## What ran

`crates/scandal-next/examples/share.rs`, pinned Vortex f76caba. No engine changes.
One resident non-null dictionary per query, uniform pseudorandom u32 codes, u32 or 16.5-byte ASCII values.
8 or 128 × 16,384 rows, evenly spaced selections of 16,384, 1,638 or 16 per batch.
Equality, IN of ten and middle-half range on each type, plus mixed LIKE '%x%', byte length and upper on strings.
Vortex lacks upper at this revision. A public scalar function uses ASCII uppercase and Vortex's view builder.
Modes 0/1/2 are Vortex per selected DictArray, one canonical table plus take, and one compact table plus remapped take.
One worker claims the table. Others prepare selected codes across batches, then wait only when that work runs out.
Compact construction scans selected codes directly and fills a dense u32 rank map. All outputs are canonical.
All 432 cases matched row for row at 1 and 16 workers on node 1 (CPUs 8–15,24–31).
`/mnt/nvme/sn/bench/share/counts.csv` has 1,296 measurements. Zero table entries means no shared table.
Peak is net live requested Rust heap bytes above resident inputs during execution, including retained outputs,
excluding thread startup, contexts and preallocated task slots. Allocation tracking runs separately from timing.

| Example | Per batch strategy | All entries | Used only | Distinct used |
|---|---:|---:|---:|---:|
| LIKE, 64K, 8 full batches, 1 worker | 284873 | 32464 | 1399080 | 56768 |
| Upper, 1M, 8 × 16 selected, 1 worker | 47289 | 35666329 | 4218433 | 128 |
| Upper, 1M, 128 full batches, 16 workers | 100658509 | 69318905 | 69467840 | 906350 |

Sparse upper touched 128 distinct values in 128 rows. Compacting saves no evaluations over expanding those rows
and costs 4 MiB just for ranks. Dense upper can share the character buffers behind output views.
Vortex's generic scalar rewrite declines dictionaries larger than the selected batch. Counting D per batch would overprice it.

## Price to test, uncalibrated

For D entries, B batches, R selected rows, w bytes per value, estimate U = D × (1 − (1 − 1/D)^R) under uniform codes.
Let F(n) = setup + n × (entry + byte × w) per operation, G(n) = gather setup + n × gather cost per output type.
CPU excluding common selection work, with n = R/B and H the input gather cost, has three candidate prices.
- Batch, B × (F(D) + G(n)) if pushed, otherwise B × (H(n) + F(n)).
- Full, F(D) + B × G(n).
- Used, clear × 4D + scan × R + H(U) + F(U) + remap × R + B × G(n).
For wall time divide parallel batch terms by measured effective concurrency. The single table build stays serial.
Have the host sample CPU and elapsed deltas around builds and gathers, recording entries, payload bytes and rows.
Fit setup and slopes from different sizes. One string width cannot separate entry and byte slopes here.
Check against the minimum median in every cell before admission. No 10% guarantee has been established.

## Timed: share the whole table once the rows still to come reach its entries

Seven alternating trials of all 432 cells, Ohm release build, node 1 (`times.csv`). About three cores were busy with a compiler that escaped the freeze, on either node. Each rule picks between per batch and whole table and is compared with the best of all three ways in every cell. R = selected rows still to come through this dictionary, D = its entries.

| Rule | CPU, 1 worker mean / p95 / worst | CPU, 16 workers | Wall, 16 workers |
|---|---|---|---|
| never share | 1.89 / 8.9 / 209 | 1.62 / 6.8 / 57 | 1.20 / 2.5 / 16 |
| always share | 1.72 / 33 / 497 | 1.30 / 5.9 / 48 | 1.94 / 22 / 126 |
| share if R >= D | 1.05 / 1.5 / 2.4 | 1.04 / 1.4 / 2.3 | 1.04 / 1.25 / 2.8 |
| share if R >= 4 D | 1.24 / 3.4 / 12 | 1.22 / 3.1 / 15 | 1.03 / 1.3 / 1.8 |

- The grid has no cells between 0.5 and 2 D, so those thresholds cannot be told apart.
- The table of used entries only is the best way by more than 5% in 15 of 216 cells with one worker and 5 of 216 in wall time with sixteen. It is not worth a third way.
- With sixteen workers and a million entries sharing saves 1.6 to 15 times the CPU, yet wall time ranges from 1.8 times faster to 2.9 times slower, because one worker builds the table while the others wait. The build has to be split by entry range, each range with its own key.
