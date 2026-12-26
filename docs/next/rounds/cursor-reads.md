# Cursor reads at eight

97de0dc2. Diagnostic host traces in /mnt/nvme/sn/bench/reads record
device ns, offset, size, purpose and overlapping sleeping partitions
(*.tsv). *.events has the cursor subscriptions. Overlap does not prove
causation. Tracing was off for the paired SQL runs.

* P-C2. Both read 100 tails and 100 extensions. 99/155 cursor sleeps
  overlapped payload alone. First omitted 215 AdvEngineID reads
  (3,985,234 B). Cursor skipped footer evidence without a predicate.
  Whole constant pages now fill their slots before subscription, saving
  those and one ResolutionWidth read (4,008,326 B total). Process reads
  2,061 → 1,845. Paired time difference below 5%.
* V-C24. Of 1,514 sleeps, 735 overlapped no read, 188 both maps and
  125 only a tail. All eight slept across the first maps (90,784,744 +
  1,460 EventTime, 90,818,152 + 4,764 SearchPhrase). First started the
  373,996 B dictionary at 73,248,112 with the phrase map. Cursor joined
  it to codes after both maps. First read 25 time and 37 phrase maps,
  cursor 100 each. Judging resident proofs first cut median process
  reads 484 → 352 and CPU 637 → 521 ms. Retiring rejected files as
  empty saved another 31 CPU ms in its own pair. Wider footer lead
  bought no measurable time and was removed.
* V-sparse. 49/129 sleeps overlapped all three output columns alone.
  Cursor had 44 vs 15 filter reads and 66 vs 20 comment reads.
  Eight 295,076 B filter pages from 17,375,344 with four-byte gaps
  were together in one offer but split at issue. First joined 2,500,244 B
  of comments at 1,252,304. A wider cap cut reads 102 → 82 but slowed
  the replay and was removed.
  Offering a funded neighbour at test completion cut 104 → 82 reads
  but increased read sleep (4.0 → 13.8 worker-ms). Removed it too.
  Resolve a constant claim once per zone across all covered pages.
  This avoids repeating work added by the C2 fix. It does not combine
  late offers.

Final Ohm release pairs under quiet.sh, 8 workers. Each ratio uses
medians within one session. SQL used three alternating rounds, sparse
five in one process with only the two arms. Logs in bench/reads.
Discarded onceS because a separate answer check overlapped it.

| Log | Cursor / best | Reads cursor / best | MB cursor / best | CPU ms cursor / best |
| --- | ---: | ---: | ---: | ---: |
| onceP, C2 vs DF | 1.087 | 1845 / 1932 | 92 / 141 | 1316 / 1233 |
| onceV, C24 vs first | 1.029 | 346 / 386 | 79 / 106 | 460 / 570 |
| isolatedS, sparse vs first | **1.123** | 116 / 117 | 95.7 / 95.4 | 100 / 100 |

Sparse still misses 1.10. Wake, read and peer idle were 9.5/5.5/8.4
worker-ms vs 4.4/3.8/6.2. The largest remaining gap is waking.
All SQL hashes matched. Both replays returned the same 562 rows by
the harness check. Passed 23 lattice and four core cursor tests,
including both generated suites at 2,000 each. No full matrix.
