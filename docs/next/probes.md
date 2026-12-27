| Use | Decision | Deciding evidence |
|---|---|---|
| Wide Top-N in both hosts | Keep now | Q23 saved 712 MB in DataFusion and 544 MB in DuckDB in [rowfetch](rounds/rowfetch.md). |
| Carry positions through joins | Later, selective wide payloads | T17 survivors still touch all 49 groups. T18 needs 57 orders from all 13. |
| Sorted semi | Keep the live set now | The ordinary join sees only 73 rows from 6,001,215. |
| Anti | Later, exact exclusion | 41 disjoint groups contain 8.02 MB of unnecessary keys, but 31.59 MB of payload has to be read. |
| Index nested loop | Later, library batches first | No caller in the two SQL suites needs a succession of probes. |
| Positions as a service | Do now for repeat readers | Seven warm Parquet waves fell from 353 to 13 reads in [flagships](../performance/flagships.md). |

## Evidence

Eight workers, Ohm release. SQL, plans and counts in `/mnt/nvme/sn/bench/probes`. MB decimal. ClickBench numbers start at zero as in rowfetch.
DuckDB joined14 on dq10, 10M rows, Parquet (`duck14.out`, median of three). Q23 reads 215 MB. Q24–26 project only SearchPhrase, needed already, one scan at 7.25/23.51/7.25 MB.
DuckDB v2 sets `late_materialization_max_rows` to 50. A row-ID semi join at k=50 reads 465 MB. At 51 one scan reads 538 MB. At 1,024 all 646 matches return, costing 862 MB.
DataFusion's shared `TopKRule` requires a positive fetch at most 1,024 and at least four deferred columns.
Both start another scan and plan its work. DataFusion's `NextExec::fetch_rows` shares the table, file snapshot and first footer. DuckDB's `Bound::start` shares snapshots, root and resident statistics.
Other files can need their footers again. Neither second pass inherits the first scan's byte and decode slots.

TPC-H SF1 Parquet, DuckDB SQL oracle (`oracle.sql`) counting distinct source positions before grouping.
T3/5/7/8/9/17 retain 30,519/7,243/5,924/2,603/319,404/587 lines from all 49 groups. T19 retains 121 from 45. T10 keeps 37,967 customers across both groups.
The optimizer bench's 32 expressions have 16 hits by distinct order key in these files, 73 lines across 8 groups. There are no decreases in l_orderkey.
A live DataFusion IN set reduces the Next scan to 73 rows. A negative join cannot drop the disjoint groups. They pass without a key read if neither output nor other predicates need that key.

## Design

Keep `Query.rows` in snapshot coordinates and return `Batch.rows`. Keep the host's pinned root and a bounded scope of reusable results. Each sealed batch starts a fresh cursor.
A growing key set cannot be live advice. A key added later could need rows already discarded. Anti needs the complete exclusion set before output.
No format change for positions or equality. Start with a bound exact test and existing zones, membership and page ends. Charge reads and values against the shared bank. A cache hit must never cause an optional read.

## Open questions

Which library client would use a prepared handle first? Is there a trusted source for declarations of order?
