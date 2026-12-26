| Format | What the reader can promise |
|---|---|
| Vortex | At f76caba, vortex-layout `file_stats.rs::AggregateStats::get` distinguishes exact and bounded results. Zoned min/max have independent truncation bits. Only exact null/NaN counts and attained sides answer. Dictionary codes describe indices and unused entries may extend the dictionary range. Neither certifies value extrema. |
| Vortex sums | vortex-array `aggregate_fn/fns/{sum,sum_v2}/mod.rs` checks overflow. Accept exact non-null integer/decimal results after finalization. `zoned/writer.rs::default_zoned_aggregate_fns` omits sums and vortex-file `writer.rs::include_nested_statistics` controls retention beyond legacy footer slots. |
| Parquet | [parquet.thrift](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift) Statistics, ColumnOrder and ColumnIndex. Use ordered min_value/max_value with explicit is_min_value_exact/is_max_value_exact independently. Ignore deprecated min/max. Page bounds alone only prune. Optional null_count, nan_count and distinct_count stay absent when missing. Cardinality alone supplies no value. No sum. |
| Parquet writers | parquet-rs 60.2 `column/writer/mod.rs` marks truncated sides separately. `file/metadata/thrift/mod.rs::convert_stats` loses false flags for fixed types, so `precision.rs` reads the bits again from resident footer bytes. NaNs can be excluded and zero bounds can point outward to −0 or +0. Neither sign proves attainment. |
| Lance | lance-encoding 14.0.3 `format/metadata.rs::ConstantLayout` gives all nulls for an absent value or one inline value without levels. Levels can hide values. External dictionary contents alone give no evidence of use. |
| DuckDB | scandal-duckdb-format `types/stats.rs` numeric extrema and StringStats prefix flags certify each segment side separately. NaN sorts high. Validity can prove all or no nulls. No exact mixed count, distinct count or sum inferred. |
| Arrow IPC | Message.fbs FieldNode supplies a null count for ordinary fields. No value statistics. Dictionary nulls and extension semantics can invalidate a physical count. |

ZoneTable carries the same bounds for pruning and answers. Equal bounds in a nonempty null-free zone prove one group when NaNs and signed-zero ambiguity are excluded.
Only scalar aggregates on direct top-level fields qualify. A zone contributes once when the live row count equals its length, deletes are settled and all predicates hold throughout.
The live set starts with Query.rows in root coordinates. A cut carries the answer on the first row only. Each measure decodes its remaining rows.
Aggregate batches carry no physical addresses. Keys, casts and expressions still evaluate on logical values. Advice and hard limits are refused for aggregates.
The engine builds lazy zone tables from resident metadata and reuses tables admitted for filters. A dictionary's code statistics stay in the code domain.
Checked sums require a safe bound on intermediate totals. Floating sums use decoded values because stored sums give no matching reduction order or rounding guarantee.

## Physical reads after merging 9bcf0da9

`SELECT min(x), max(x), sum(x), count(x)` over one file. Each cell gives reads/bytes before → after, excluding the already opened footer.
The unfiltered and proved (`x >= 0`) runs had identical counts. The mixed filter was `x >= mid`, unresolved in at least one zone.

| File | Unfiltered | Proved | Mixed |
|---|---:|---:|---:|
| ClickBench Parquet | 9/188185 → 2/46264 | 9/188185 → 2/46264 | 5/95710 → 1/23137 |
| ClickBench Vortex | 2/1192 → 3/860 | 2/1192 → 3/860 | 4/1480 → 4/1480 |
| TPC-H Parquet | 49/9598333 → 49/9598333 | 49/9598333 → 49/9598333 | 26/4835368 → 26/4835368 |
| TPC-H Vortex | 46/10362240 → 46/10362240 | 46/10362240 → 46/10362240 | 25/5421428 → 25/5421428 |

ClickBench used `/mnt/nvme/clickbench_partitioned/{parquet/hits_0.parquet,vortex-file-compressed/hits_0.vortex}`, CounterID, mid 50, 1,000,000 rows.
TPC-H used `/mnt/nvme/scandal-sprint.i49MJvUK/tpchgen_sf1/{parquet/lineitem.parquet,vortex/lineitem.vortex}`, l_orderkey, mid 3000000, 6,001,215 rows.
Neither lineitem file supplied sums for varying keys. Dropping SUM reduced both to zero reads unfiltered and proved, two mixed.
ClickBench Vortex saved bytes but added a request. The trace showed separate reads of 324, 348 and 188 bytes with two leaves opened and no bridging. Scan order and coalescing stayed unchanged.

The saved pre-feature binaries and the merged readers used Ohm 1.100.0-18, defaults disabled, ci profile, one driver and default settings. All 24 combined results matched, including runs without SUM.
Run the readers’ ignored differential test `exact_reads` with EXACT_FILE, EXACT_FIELD and EXACT_MID as above.

## Merge verification

A zero initial byte estimate hid a later `Step::More`. A regression test caught a read of optional metadata for an unfiltered measure.
The resolver now checks whether the request shape allows another wave and whether its inputs are resident. DuckDB reuses segment statistics after refinement.
Parquet files with one false flag and a displaced bound forced decoding on that side alone. Lists counted parents. Arrow excluded unused dictionary entries and children hidden by null parents.
Vortex handled code statistics, stored sums and overflow. Arrow, Lance, Vortex and Parquet agreed on one-sided long strings, signed zero, both NaN signs, unsigned and decimal limits, and checked prefix overflow.
They also matched for repeated files, disjoint ranges, two conjuncts and a cast plus arithmetic. A 500-case row oracle varied masks, deletes, selections and predicates.
DuckDB excluded a deleted maximum. Iceberg handled widened and missing fields, defaults, vectors and position deletes. Lance handled a rename with deletes.

Ohm ci, defaults disabled. Across all 12 Next crates, 592 tests passed and 15 were ignored, including D23 and empty-projection lookahead. The two ignored read studies ran separately.
The separate DuckDB workspace passed 369 tests with three ignored. The 2,000 generated cases passed (6,250 executions).
The naive reader passed 5,000 seeds. Both unoptimized oracles timed out on seed 4524.
With only `scandal-next` at opt-level 2 and unchanged timeouts, each oracle passed seeds 0–4,999 in a full run. The threaded oracle needed a rerun after a logged freeze.
