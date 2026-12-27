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
runs merge or gallop using measured worker cost. Dictionaries, incompatible
orders and unsupported types keep ordinary membership.

## Measurements

Ohm 1.100.0-18, defaults and LTO off, 16 codegen units. Three alternating
rounds under quiet.sh. All 588 runs checked IDs at K = 32, 1024, 32768 and
1M, all present or half missing, local and simulated. See
`/mnt/nvme/sn/bench/keys/matrix.csv`. At 1M, ten proofs fell from 1,377
to 0.079 CPU ms. Building and binding fell from 354 to 66 ms.

Local medians with half missing. Each cell gives CPU ms / reads / MB.
Positions exclude index cost. Text uses 1,024 uniform 64-byte keys.

| File and keys | Scan | Old sorted probe | Positions |
|---|---:|---:|---:|
| Parquet 1M clustered | 115/8/5.8 | 209/158/10.5 | 16/3/4.6 |
| Parquet 1M uniform | 363/23/59.6 | 493/1060/95.0 | 119/11/47.3 |
| Vortex 1M clustered | 104/37/5.3 | 84/14/5.2 | 14/3/5.2 |
| Vortex 1M uniform | 158/78/42.0 | 153/120/42.0 | 130/21/41.9 |
| Parquet text | 915/46/108 | 551/1126/106 | — |
| Vortex text | 348/333/217 | 419/677/217 | — |

Vortex still submitted 10.49M sequence keys for decoding at 32 clustered
keys (15.5 vs 1.6 CPU ms). No search inside compressed blocks.
