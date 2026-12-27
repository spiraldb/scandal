# Evidence pricing after 0e15befb1

* History went from 14 fields to 7, Purchase from 6 to 2. Removed
  stretch credit lists. In price, finish, learn, evidence and ledger
  before test modules, 1,178 → 1,033 lines and 91 → 80 if/match sites.
* Score observed hits and rejections with outstanding purchases counted
  as misses. A free step can always run. A probe spends opportunity since
  the last result, measured by published exact batches for this test.
  Initial credit is one. Compare placements before reserving a winner.
  The two-file test now requires only one cold probe in the first wave.
* Failures to clear count in full. Mix the map's decisions back into
  the exact alternative. The miss keeps its sampled conditional rates.
  Price CPU per evaluated row or page, divided by workers. Count decode
  once, amortize shared entries, apportion a flight over its pieces,
  and include flying bytes in both waves. A field refinement uses the
  same offer with known selection and estimated fine page runs.
  Kind::Refinement already tracked maps on refinable streams.
* A pass compares every legal move to the front. The tail stays in order
  until the next pick. Enumeration through five terms checks the best
  such move and the unrestricted lower bound. A globally optimal
  permutation is not guaranteed.

## DataFusion at eight workers

One count on each build. All hashes matched. The last column counts
rows passed to predicates, excluding cached masks.

| Query | Reads | Bytes | Evaluated rows |
|---|---:|---:|---:|
| P-T6 | 242 → 239 | 48,158,474 → 48,158,305 | 8,002,557 → 8,349,581 |
| P-T8 | 304 → 322 | 94,757,355 → 94,759,278 | 11,178,732 → 11,156,815 |
| P-T9 | 319 → 334 | 100,862,609 → 100,864,492 | 13,333,801 → 13,323,801 |
| P-T12 | 324 → 312 | 44,595,372 → 44,595,670 | 10,962,766 → 9,952,680 |
| V-T8 | 250 → 257 | 65,251,187 → 65,530,935 | 11,693,791 → 10,525,674 |
| V-T9 | 256 → 289 | 71,361,575 → 71,361,447 | 14,261,525 → 10,918,847 |
| V-T6 | 67 → 62 | 34,602,583 → 34,602,603 | 8,391,021 → 8,391,021 |
| V-T12 | 93 → 97 | 43,891,759 → 43,891,743 | 11,140,577 → 10,716,779 |
| V-C21 | 1,599 → 1,612 | 2,078,779,639 → 2,077,467,835 | 115,366,849 → 114,070,506 |
| V-C22 | 2,488 → 2,486 | 2,323,903,755 → 2,309,638,475 | 116,682,151 → 118,301,201 |

## CPU ratios

Ohm release, ab.py median of three rounds. The picker took 0.888×
(20 predicates and five losing maps). At eight workers V-T12 took
0.930×, V-C21 0.954×, P-C23 0.976× and V-C22 1.035×. T12 used
lineitem and orders, C23 one file, C21 and C22 two files each.
V-C22 read 35.94 MB against 32.37 MB on that pair. On all files its
bytes fell 0.6% while evaluations rose 1.4%. Kept the simpler rule.
V-T9 made 33 more reads while evaluating 23% fewer rows.

Commands from /mnt/nvme/sn/bench/j15plan/price2 with the two builds
were `python3 ab run VT12 VC21 PC23 VC22` and
`python3 /mnt/nvme/sn/ab.py -- ./before twenty_conditions --ignored --nocapture -- ./after twenty_conditions --ignored --nocapture`.
The picker streams bids without allocating or publishing history on
declines. Field input discovery uses inline scratch which can spill for
large recipes. No allocation profile was taken.

Scheduler, ledger, the two contracts, cycle and enumeration tests passed,
as did all five generators at 2,000. No full suites or clippy.
