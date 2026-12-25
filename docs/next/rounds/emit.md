# Emit

DataFusion and DuckDB Next pass output columns as a bound `Emit::Project`.
Both retain computed expressions, aggregates and unnest in their own plans.
The scan also accepts computed projections directly. It builds a partial root
with ancestor validity, then uses the same encoded array evaluator as the
shipped scan. The evaluator can preserve a decoded dictionary or list.
It does not split expressions along plan nodes. Next still uses its separate
i64 API for scalar partials. Grouping kernels now live in the shared kernel
module. Next has no grouped or unnest output.

| Input | Requested | Observed |
| --- | --- | --- |
| Nested fixture, 100 rows | a + s.a | Only objects 0 and 1 of 4 read |
| Same fixture | empty select | 100 rows with zero reads, saving 3200 bytes |
| Nullable struct, two rows | is_null(s) | Both answers from resident validity without fetching the child |
| Dictionary fixture, 128 rows | byte length | Dictionary output with two distinct values |
| Slow link, 100,000 rows rejected | b where a < 0 | First wave falls from two reads to one, saving 800,000 bytes |

The ignored `url_lengths` test in scandal-next-parquet compares each id and
length with parquet-rs on the 10M-row ClickBench five-column file. This is
the scan under Q28, with the same nonempty-URL predicate on both runs.
Counts exclude loading the plan. Encoded and Arrow buffer sizes agree.

| Direct projection | Reads | Bytes read | Rows returned | Arrow buffer bytes |
| --- | ---: | ---: | ---: | ---: |
| counter_id, url | 200 | 83928150 | 10000000 | 959508764 |
| counter_id, byte_length(url) | 200 | 83928150 | 10000000 | 120000000 |

That saves 839,508,764 bytes (87.5%) at the Arrow boundary. Buffer sizes
include shared buffers and do not measure memcpy traffic.

DataFusion, 16 partitions, native / shipped / Next. One measured collection
after warm-up. Process read calls and bytes include metadata. The hosts use
their existing column pushdown, so differences include reader and scheduling
effects. They do not isolate the effect of computed projections.

| Parquet input | Native reads / bytes | Shipped reads / bytes | Next reads / bytes |
| --- | ---: | ---: | ---: |
| ClickBench shards 0–9, 43 queries | 6669 / 4298770860 | 6925 / 4457149626 | 6537 / 4278633412 |
| C24, 10 final rows | 791 / 1220659402 | 761 / 1402460955 | 261 / 1146431740 |
| C27, 10 final rows | 88 / 47007540 | 88 / 48337400 | 188 / 93896933 |
| C28, 12 final rows | 158 / 196586058 | 194 / 197338648 | 194 / 197338648 |
| TPC-H SF1, 22 queries | 3480 / 1292505170 | 6111 / 1330688814 | 5127 / 1279545354 |

DataFusion matches all 22 TPC-H and 37 original ClickBench results. C18 has
no order. C22, C32, C33, C39 and C40 cut through ties. All six match on
the comparison tool's rerun with group keys added to the order.

DuckDB matches all 43 ClickBench queries with deterministic ordering on the
repacked 10M rows, and all 22 TPC-H SF1 queries. File replay keeps Q22's
two pushed filters distinct. Native, shipped and Next each return 334 final
ClickBench rows and 20,086 TPC-H rows. Next output counts all scans.

| DuckDB, 8 threads | Native reads / bytes | Shipped reads / bytes | Next reads / bytes | Next output rows |
| --- | ---: | ---: | ---: | ---: |
| ClickBench | 5840 / 2381680457 | 5303 / 2069093326 | 5752 / 2768891685 | 199212823 |
| C24 | 154 / 356152129 | 201 / 218398577 | 212 / 692853457 | 231 |
| C28 | 166 / 126631141 | 167 / 125392270 | 169 / 129586574 | 9999356 |
| TPC-H | 2973 / 1260177846 | 4859 / 1226764940 | 4423 / 1227517509 | 39754451 |
| Q22 | 22 / 10116816 | 86 / 14836723 | 38 / 10673872 | 476377 |

Raw DuckDB process CPU seconds (native / shipped / Next) were 91.89 / 415.94 /
376.38 for ClickBench and 16.56 / 95.10 / 96.37 for TPC-H. These are single
unoptimized checks under load. No isolated CPU estimate or SQL host buffer
counts are available. DataFusion's tool does not report CPU.

Builds use Ohm 1.100.0-18 with the ci profile. The SQL matrix covers column
projection only. Computed pushdown on/off is measured only by `url_lengths`.
The DuckDB extension passes 363 tests with three ignored. Shared grouping,
aggregation and projection tests pass 47 with one ignored. Next core passes
202 with two ignored, including the existing D23 case.
The Next family passed 318 tests before the final validity and empty-select
fixes. Generated execution passes 2,000 cases. Both oracles cover seeds
0–4,999 with random arithmetic projections. All pass including retries for
threaded timeouts during freezes. The simulator rereads bytes in 2,012 cases.

Line counts include comments and blanks. Next query 49, fields 204, batch
243. Shared projection evaluator 141. Shared group_by tree including tests
6,049. The Parquet comparison test is 91 lines.
