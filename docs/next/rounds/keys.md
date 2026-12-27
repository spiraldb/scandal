# Ordered lookup

Each condition snapshot sorts its non-null keys once. Interval proofs search
that order and keep the overlapping slice for child intervals. Each conjunct
remembers which tables it has answered. An arriving table adds one proof.
Changing a live bound leaves the other conjuncts alone.

DataFusion sends literal IN lists, including snapshots of live lists. Its
opaque hash join filter retains the host table. DuckDB supplies IN and NOT IN
expressions, table filters and dynamic comparisons. Both adapters sort packed
integers before building the literal. The index clause and exact hash are lazy.

Parquet sorting columns describe one row group and stop at a missing prefix.
An exact Vortex sorted statistic describes a file column. The DuckDB metadata
we read has no physical order declaration. Without one the scan checks the
decoded run. Trusted order allows galloping past zone ends. Integer and byte
runs merge or gallop using measured worker cost. On encoded integers, time
ordinary membership too if expanding the list fits in a decoded page.
Dictionaries, incompatible orders and unsupported types keep ordinary membership.

## Measurements

Ohm 1.100.0-18, defaults and LTO off, 16 codegen units. Three alternating
rounds under quiet.sh. All 588 runs checked IDs at K = 32, 1024, 32768 and
1M, all present or half missing, local and simulated. See
`/mnt/nvme/sn/bench/keys/matrix.csv`. At 1M, ten proofs fell from 1,366
to 0.068 CPU ms. Building and binding took 345 ms before, 303 with scalar
inputs now and 65 with packed integers.

Local medians with half missing. Each cell gives CPU ms / reads / MB.
Positions exclude index cost. Text uses 1,024 uniform 64-byte keys.

| File and keys | Scan | Old sorted probe | Positions |
|---|---:|---:|---:|
| Parquet 1M clustered | 120/8/5.8 | 238/158/10.5 | 16/3/4.6 |
| Parquet 1M uniform | 377/23/59.6 | 508/1060/95.0 | 132/11/47.3 |
| Vortex 1M clustered | 105/37/5.3 | 84/14/5.2 | 15/3/5.2 |
| Vortex 1M uniform | 161/78/42.0 | 154/120/42.0 | 136/21/41.9 |
| Parquet text | 952/46/108 | 595/1126/106 | — |
| Vortex text | 381/333/217 | 433/677/217 | — |

At 32 clustered keys Vortex still submitted 10.49M sequence rows to the
decoder (4.4 vs 1.7 CPU ms). Letting the ordinary expression compete saved
materialization on most pages (15.2 to 4.3 ms in a separate paired run).
No search inside compressed blocks.

The eight-worker premerge list (T1/6/9/18 at SF1, C2/13/20/23/24)
matched all 36 answers on DataFusion and DuckDB, Parquet and Vortex,
against f6e819eff. Only DuckDB Parquet T18 exceeded 5% more CPU (+14.4%).
Five alternating rounds starting in the opposite order gave +2.6%
(897 to 920 CPU ms, 311 to 315 reads, 43.49 to 43.42 MB).

Scan (2,000 generated cases), core, list, formats and both host suites
passed. DuckDB's held-read test failed once, then passed alone and in the
full rerun. Formatting passed. Clippy on `scandal` still rejects six
existing unwraps in `kernel/group_by/{chunks,fused}.rs`.
