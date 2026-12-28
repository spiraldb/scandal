# DuckDB date filters and partial groups

Eight workers, three fresh-process pairs per comparison with ab.py. Medians are
final / a12553f00 and final / DuckDB reader. All answer hashes matched.
Raw SIGPROF stacks, instrumented counts and final.log are in /mnt/nvme/sn/bench/t4p.

| Query | CPU | Wall | CPU / reader | Wall / reader |
|---|---:|---:|---:|---:|
| Parquet T4 | .822 | .994 | 1.155 | 1.146 |
| Parquet T12 | .927 | .981 | 1.142 | 1.073 |
| Parquet T6 | .879 | .887 | | |
| Vortex C39 | .955 | 1.080 | 1.114 | 1.046 |

T12 CPU ranged from .846 to 1.035. C39 wall ranged from .995 to 1.117.
The date queries still cost more CPU than DuckDB. Scan counts before changes
follow. Vectors count nonempty DuckDB scan returns and vary with scheduling.
Inflates include dictionaries. Both files use Zstd throughout.

| Query | Reader | Inflates | Compressed → inflated bytes | Rows / vectors |
|---|---|---:|---:|---:|
| T4 | Next | 1290 | 35165319 → 59777216 | 202087 / 201 |
| | Current | 1291 | 35276862 → 60760256 | 202087 / 147 |
| | DuckDB | 1291 | 35210225 → 59986869 | 286909 / 3664 |
| T12 | Next | 1889 | 44386083 → 69173043 | 60087 / 194 |
| | Current | 1892 | 44700394 → 72122163 | 60087 / 74 |
| | DuckDB | 1890 | 44430989 → 69382696 | 914872 / 3664 |

Zstd sequence/block decode took 88/98/93 flat samples on T4 and 90/86/82 on T12
in table order. Next spent 39 and 25 walking scattered runs for the offset-index
estimate. Counting bitmap transitions by word gives the same estimate.
T4 also spent 30 samples gathering i32 values before comparison. The two date
dictionaries now feed one mask directly, with 12,002,430 value lookups on T4
and 834,708 on T12. Nulls and unsupported encodings use the ordinary evaluator.

Next unpacked 22,503,645 codes on 1,104 T4 data pages and used 17,410,162.
On T12 it unpacked 23,294,456 of 33,006,075 codes on 1,618 pages and used
10,961,982. DuckDB's dictionary reader took 22,503,645 and 33,006,075 positions.
Dense unpack still includes discarded positions (ship date 3,730,724 for 248,107).
Sparse order-key decode used just 30,988 lineitem codes across 294 pages.
The ship-mode IN tested 2,309,990 codes against seven-entry domains.

C39 handed over 722,688 rows either way. Completed batches now teach the scan's
existing cardinality policy whether to try run detection or hashing on later batches.
Concurrent batches can still start before feedback. In the development profiles,
98 of 151 OnPair samples were under run detection before and 91 of 142 after.
