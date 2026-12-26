# Pushed aggregates

Prediction before sampling at a48218a9. Q18 pays for reducing short runs
and widening sums, Q15 for grouping twice, C19 for strings and masks.
I expect Q6 to be close since both paths read the same compressed bytes.

## Paired profiles
Eight workers. SIGPROF sampled the whole process including setup, 20
repetitions per side (5 for C19). P is Parquet and V is Vortex. Counts
below are off → pushed, over the same Next scan. Samples locate work.
CPU comparisons come from separate runs without the profiler.

| Host and case | Total samples | Where the samples went |
|---|---:|---|
| DuckDB Q18 P | 5717 → 5630 | FindOrCreateGroups 928 → 446, Inputs::accumulate 0 → 262, cast i64→i128 0 → 52, InitializeValidityMask 12 → 170 |
| DuckDB Q18 V | 3830 → 4281 | Lookup 711 → 482, accumulate 0 → 309, cast 0 → 70, validity 7 → 183 |
| DuckDB Q15 P | 2991 → 2955 | Lookup 71 → 55, bind sum inputs 0 → 67, dense index 0 → 19. ZSTD sequences 1085 → 1025 |
| DuckDB Q15 V | 1087 → 1371 | Lookup 47 → 53, dense index 0 → 18, cast 0 → 12, HUGEINT add 2 → 10. libc 331 → 416 |
| DataFusion Q15 V | 1677 → 1840 | Int64 group lookup 72 → 39, dense index 0 → 26, i64→i256 0 → 26, Arrow Decimal128 validation 0 → 11 |
| DuckDB C19 V | 3620 → 4324 | Lookup 579 → 493, validity 241 → 345, grouping dispatch 0 → 176, hash/combine 127 → 143, adapter exporters 62 → 60 |
| DuckDB Q6 P | 2713 → 2873 | ZSTD sequences 998 → 1067, dict filter 151 → 176, DecimalMath 0 → 14 |

Q18 traded host lookup for a costly kernel and wider export. Q15 still
needs nearly the whole host merge. DataFusion also converts Decimal256
back to Decimal128. C19 pays for tuple comparisons and DuckDB state
initialization and merging. InitializeValidityMask is inside DuckDB.
Flat profiles cannot attribute libc samples to a particular copy.

Q6 P read 48,581,835 bytes each way. Pushing reduced 114,160 rows to
49 states. The original +8.5% did not reproduce. After a 25-pair pilot,
five blocks of 20 alternating pairs in one quiet session gave median
paired change −1.1% with 44 increases. Block medians ranged from
−3.9% to +2.3%. No Q6-specific change.

The earlier Q1 profile put checked products and repeated discount
arithmetic first. Shared native sums and short-key indexing still save
20% CPU in DuckDB and 55–60% in DataFusion. The separate five-block
DataFusion Q15 check gave −5.1% P and −5.2% V (medians of five-pair
medians). The previous V build gave +11.5% in that session. The new V
profile has no dense index or i64→i256 BigCast samples. Arrow decimal
precision checking remains at 20 of 1,747 samples.

## Measurements
[Counts and process CPU](aggregate-cpu.csv) use SF1 and 10M hits,
eight workers, counts before five alternating rounds per pair in quiet.sh.
DuckDB counts requests, DataFusion uses /proc/self/io. Median CPU ms.
Ohm 1.100.0-18 with defaults and LTO off, 16 codegen units. Logs are in
/mnt/nvme/sn/bench/share/revisit. See [groups](groups.md),
[shares](share-groups.md) and [sums](narrow.md).
All 260 native comparisons and 2,000 generated cases passed.
