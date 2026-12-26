# Pushed aggregates

Prediction before sampling. Q1's excess CPU is mostly checked decimal
products, repeated discount arithmetic and wide sum reductions. I expect
hashing the two keys to come next, with similar decode costs on both sides.
C19 should spend more on grouping and exporting than dividing timestamps.
C43 should spend most of its extra cycles on division and validity.

## Profile
SF1 Q1, eight workers. SIGPROF sampled the archived host-over-Next
control and pushed binaries, including setup. Compare within a profile.
Logs in `/mnt/nvme/sn/bench/share/speed`. Final runs use the ids build.

| Parquet | Host aggregation | Scan aggregation before changes |
|---|---|---|
| DataFusion | 674 samples, to_arrow_decimal 70, try_binary_no_nulls 48 | 1,068, DecimalMath 208, try_hash_groups 70, sum_decimal_dict 64 |
| DuckDB | 465, checked_codes 24, write_codes 24, TemplatedMatch 16 | 853, DecimalMath 154, take_avx2 63, try_hash_groups 50 |

Vortex files show the same decimal cost (189/741 and 142/620).
Vortex f76caba requires canonical decimal widths. DecimalArray::try_new
calls check_precision even after checked arithmetic. Constant expansion
uses BufferMut::full_in. See [narrow sums](narrow.md) and [grouping](groups.md).

I underestimated minute extraction. On 10M hits, C19 Minute::execute took
249/1,510 samples vs DatePart::UnaryFunction 15/1,095 on Parquet,
236/1,401 vs 15/1,066 on Vortex. The divisor was dynamic, validity was
rebuilt and the lazy key could run again on export. C43 additionally
hashed sparse timestamp ticks. Use constant divisors, preserve finite
validity and group minute ordinals. Restore timestamps on output.
Floor before the epoch, keep infinite timestamps, extract NULL from them.

Keep each host's bound precision and scale. AVG emits sum and count.
Hosts merge repeated groups and finish division. All pushes remain.

On Vortex, DuckDB C19 now has 49 samples in MinuteOp::divide vs 53
in DatePart::UnaryFunction. InitializeValidityMask has 241 vs 185.
The host merges 6.66M count states from 10M rows. C43 emits only 14,398
partials from 558,105 rows and saves 16% CPU on Parquet, 19% on Vortex.

## Measurement
[Pairs](aggregate-cpu.csv) use eight workers, SF1 and 10M hits. The control
merges rows over the same Next scan with aggregate pushdown disabled.
Counts first, then three alternating rounds in quiet.sh, median process
CPU ms. DuckDB reports requested reads, DataFusion uses /proc/self/io.
Ohm 1.100.0-18, defaults and LTO off, 16 codegen units.
Q1 saves 56.1% and 62.8% CPU in DataFusion (Parquet, Vortex) and
23.5% and 24.7% in DuckDB. Seven of 24 targeted pairs exceeded +5%.
DuckDB missed on Q6 Parquet, Q15 and Q18 both, C19 Vortex. DataFusion
missed on Q15 Vortex. The orchestrator owns full-suite timing.
All 260 native comparisons and 2,000 generated cases passed.
