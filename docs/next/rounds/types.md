# Evidence work in ngates/sn-types

## What failed on d531bbf6

- A zero count under Concat still read eight payload bytes at offset 56.
  A second parent table requested object 1000 after the first proved validity.
- In `a < b`, a counts-only A hid its minimum, reading both payloads.
  Complementary minima across two zones lost both rejections and read 32 bytes.
- The resident superset [7,8] read the payload for 7. The fetched one avoided it.
  Decisive bounds still ran the dictionary. Two offers of one mixed cell ran it twice.
- One mixed evaluation suppressed the next consultation over 14 stretches.
  The same rows in one stretch allowed it.
- Widening projection from one field to three built 25 selections instead of 22.
  Two proofs over 1,000 zones inspected 2,000 counts to reconstruct validity.
- Staggered A then B rechecked twice after tightening on d531bbf6.
  The combined recheck now runs once and cancels the payload.

## Work per page

Scan failed at both larger sizes before changes. I reproduced it on d531bbf6
with the final counters. Each shape now passes within 0.05 per page for setup
and batch edges. Runs count sequential visits and copies inside RowSet, excluding
binary seeks. Other work is fact visits / proof visits / evaluated entries
(bounds, dictionaries and filters) per page, rounded.

| Shape | Runs at 100 / 1,000 / 10,000 pages on d531bbf6 | Runs here | Other work here |
|---|---:|---:|---:|
| Pending | 67,680 / 5,176,980 / 383,280,881 | 13,702 / 137,002 / 1,370,006 | 17 / 6 / 12 |
| Disjoint | 22,641 / 1,576,491 / 106,331,574 | 1,998 / 19,998 / 199,996 | 1 / 1 / 6 |
| Five columns, speculate | 27,837 / 1,628,487 / 25,476,681 | 2,998 / 29,998 / 299,986 | 3 / 1 / 6 |
| Five columns, wait | 29,637 / 1,646,487 / 25,656,681 | 3,598 / 35,998 / 359,986 | 5 / 1 / 6 |

Pending deletes offset 1 of four, with broad minima at 0 and 2 and local counts.
Disjoint excludes each page's last two rows, then filters the first two.
Both schedules are fixed separately because disk speculation changes with size.

## Ownership and work

A stretch owns local facts and just the unresolved rows of each conditional
outcome. A cut shares the backing. Before a sparse intersection we restrict
both sides by address. Only growth of a needed validity fact retries the outcome.
Later credit uses the original condition, generation, kind and coverage with
zero additional rows tested. Each evaluation reports its aggregate once.

Counts and overlap query stretches directly. Selection concatenates ordered
runs. Exact filtering uses its open set once and marks all survivors satisfied.
Projection shares a selection across fields. The implication model caught
a missing range check on shared suffixes during development. I restored it.

One enumeration finds interested cells, including compiled nullable prefixes.
Matching cuts share one advice recheck and the strongest bound per zone.
Table validation derives validity and all-null masks. Synthetic zero is constant.
Admission prices unread bytes. After available counts and bounds, each
dictionary runs once if still needed, whether resident or bought.

The core went from 6,745 non-test Rust lines at fb46c843 to 6,870 at
d531bbf6 and 6,736 here (+751 / −760 against fb46c843). This counts comments
and blanks, excluding tests and the gated reader audit as before. The shared
kernel exposes two existing methods. Its new counters use a dev-only feature.

## Paired CPU and identical-input replay

Stock 1.100.0 release, LTO off, 16 codegen units, same dependencies and compare
host on CPU 4 under quiet.sh. Each case ran AB, BA, AB, BA, AB with
`--engine new --workers 1 --io 0 --check`, also pairing b90160f5 with itself.
Temporary probes count thread CPU inside proofs, dictionaries and exact filters
once, excluding I/O and planning. The table sums case medians before rounding.
A is b90160f5, B is this tree, .p uses paged hits. All row counts and hashes
matched, with 33,395,905 rows per suite.

| Case | Reads | Bytes | Dictionaries | Exact ms | Condition ms |
|---|---:|---:|---:|---:|---:|
| one | 108 | 41,410,551 | 9 | 21.54 → 21.18 | 23.03 → 22.66 |
| q6 | 224 | 48,581,835 | 27 | 23.52 → 23.90 | 26.40 → 26.99 |
| q1 | 108 | 52,756,993 | 9 | 23.18 → 23.79 | 25.03 → 25.99 |
| li_full | 148 | 43,981,998 | 0 | 0.00 | 0.00 |
| li_point | 6 | 1,066,758 | 0 → 1 | 0.13 → 0.09 | 0.30 → 0.49 |
| cb_range | 10 | 677,590 | 1 | 0.30 → 0.34 | 0.61 → 0.68 |
| cb_user | 318 | 6,777,176 | 0 | 9.79 → 9.91 | 10.71 → 10.95 |
| cb_like | 20 → 21 | 16,895,481 | 0 | 166.17 → 167.05 | 166.19 → 167.07 |
| cb_full | 30 | 22,345,331 | 0 | 0.00 | 0.00 |
| hits_counter | 22 | 19,109,849 | 0 | 2.01 → 2.06 | 2.27 → 2.38 |
| hits_counter.p | 71 | 22,300,610 | 9 | 2.73 → 2.77 | 4.06 → 4.33 |
| hits_user | 6 | 1,859,429 | 0 | 1.46 → 1.52 | 1.58 → 1.71 |
| hits_user.p | 42 → 24 | 5,813,227 → 5,670,205 | 8 → 20 | 0.89 → 0.04 | 3.16 → 3.82 |
| hits_like | 18 | 19,976,111 | 0 | 11.30 → 11.52 | 11.30 → 11.53 |
| hits_like.p | 74 | 92,579,979 | 1 | 113.66 → 113.97 | 114.02 → 114.38 |
| hits_phrase | 19 | 2,407,308 | 0 | 0.96 → 0.99 | 1.07 → 1.14 |
| hits_phrase.p | 74 | 30,840,148 | 8 | 12.01 → 12.29 | 13.10 → 13.45 |
| hits_adv | 19 | 1,140,558 | 0 | 3.24 → 3.33 | 3.36 → 3.48 |
| hits_adv.p | 99 | 1,965,968 → 1,965,808 | 9 | 8.44 → 8.56 | 9.76 → 9.82 |
| hits_full | 37 | 27,601,853 | 0 | 0.00 | 0.00 |
| hits_full.p | 102 | 122,573,517 | 0 | 0.00 | 0.00 |
| Total | 1,555 → 1,538 | 582,662,270 → 582,519,088 | 81 → 94 | 401.31 → 403.32 | 415.96 → 420.86 |

Condition CPU rose 4.90 ms (+1.18%). All five suite deltas were positive
(+8.45, +7.29, +3.96, +4.95, +5.31 ms). A/A differed by 6.77 ms in summed
medians (443.30 → 450.07), with pair deltas −2.41, −4.68, −18.69, −1.56,
+11.39 ms. The increase fits this noise, though a small cost remains possible.
Zones took 9.86 → 10.71 ms and dictionaries 4.71 → 6.71 ms. Excluding just
hits_user.p dictionary CPU leaves +3.45 ms. Each pair there saved 18 reads
and 143,022 bytes. The extra li_point trial saved none. The cb_like read
and hits_adv.p byte differences also occurred within A/A.

I replayed all 669 exact inputs from B through both versions of `Condition::filter`
in one binary, with the same encoded ArrayRef and execution context. After warming
both I alternated first evaluator for ten pairs per input, checking every mask.
All matched. Per pass A used 372.38 ms and B 361.79 ms. Of the difference,
−10.28 ms was cb_like. For hits_like.p the 38 calls took 105.89 → 105.80 ms.
The +5.64 ms did not reproduce. A/A itself differed by +6.85 ms in exact CPU.

## Verification

Ohm ci, core opt-level 2. Core 198 passed with 11 existing ignores (D23,
empty-projection lookahead and nine studies). Both oracles passed seeds
0–4,999. Generated cases passed seeds 0–1,999 in 6,250 executions.
All 17 Loom models and the CI log check passed. So did the three gated core
audit tests and 26 active row-set tests with counting enabled (one ignored).
All 41 reader tests passed across Arrow, DuckDB, Lance, Parquet and Vortex
with `DUCKDB_BIN=/tmp/duckdb-cli/duckdb`.
