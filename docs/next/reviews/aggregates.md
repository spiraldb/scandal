# Pushed aggregates at 392d90ee on ngates/sn-groups
Paths start in crates/. D = scandal-duckdb, F = scandal-next-datafusion, A = scandal-datafusion, N = scandal-next.

## High — wrong answers
1. DuckDB loses a cent on an ordinary grouped average. D/cpp/rules/grouped_aggregate.cpp:256–274,615–651.
   One group k=7, DECIMAL(9,2) d = [0.21,0,0,0,0,0]. SELECT avg(d),round(avg(d),2) FROM t GROUP BY k.
   Native (0.035,0.04), Next (0.034999999999999996,0.03). The merge casts the scaled decimal sum to
   DOUBLE before dividing. Rounding the result exposes the difference. Reproduced in decimal_rounding.
2. DataFusion can combine two revisions within one aggregate. F/src/files.rs:54–77, scandal-next-parquet/src/footer.rs:61,85.
   Write 20,000 alternating 10,11 values in one plain uncompressed Parquet column x. Open NextTable, then
   rewrite that inode in place with alternating 20,21 before SELECT max(x),sum(x) FROM t.
   Old (11,210000), fresh native (21,410000), Next (11,328570). The handle tracks in-place writes.
   The plan retains the old 64 KiB trailer including data while other bytes are read from the changed file.
3. DuckDB reuses that mixed plan even across queries when a refresh preserves mtime.
   D/adapter/src/table_scan/next.rs:75–86, D/adapter/src/native_io/file_system.rs:72–77.
   Same file and SQL as #2. Query before and after an in-place overwrite with the same old mtime.
   Native (21,410000), Next (11,328570). On just two rows native (21,41), Next (11,21).
   Connection, object position, path and arguments distinguish entries. The local validator checks only
   device, inode, length and mtime. Normal replacement with a new inode or changed timestamp is distinct.
4. DuckDB can lose checked DECIMAL overflow when terms cancel. D/cpp/rules/grouped_aggregate.cpp:256–274,
   D/adapter/src/table_function/init.rs:137–140, D/adapter/src/table_function/grouped.rs:101,258–259.
   Cases 4958 and 4956, DECIMAL(38,0) d = [M,M,−M,−M], M = 9 × 10^37. Run SELECT sum(d) FROM t
   and SELECT avg(d) FROM t separately. Native raises HUGEINT overflow on M + M for each.
   Next returns DECIMAL(38,0) zero and DOUBLE zero. The wider state hides the overflowing prefix.
   This also happens with fractional values. Case 3958 SELECT sum(d) FROM t, DECIMAL(38,20).
   Native raises on two 38-digit nines. Next returns 999999999999999999.99999999999999999999.

## Medium — native queries rejected
5. DataFusion narrows a local SUM too early. A/src/exec/aggregate/mod.rs:445–457, A/src/exec/group_by/partial.rs:65–75.
   Case 4972, d DECIMAL(38,0) = [M,M,−M,−M], M = 9 × 10^37. SELECT count(distinct d),sum(d) FROM t.
   Native (2,0). Next groups on d, then fails casting 2M to Decimal128(38,0) before the final merge.
   The 10-billion-row check protects the wide state but cannot prove the narrower host state fits.
   Even a simple SELECT sum(d*d) FROM t WHERE i>=2 (752) gives −26847100762815392378123822.295304633374
   natively with wrapping, while Next errors casting to Decimal128(38,12).
6. DataFusion also differs before summing a product. A/src/convert.rs:101–133, scandal/src/kernel/decimal.rs:102–124.
   Case 1484 SELECT sum(d*(1-d)) FROM t, d DECIMAL(19,4). Native returns 14118346046922176568730371588.41067263.
   Next rejects unscaled −100000000000000099979999999999999990001 at DECIMAL(38,8) construction.
   Native overflow results here describe compatibility. They can themselves exceed the declared precision.

## What I tried that held, and limits
- No generated native SQL suite for both hosts was present. Added N/tests/support/host_aggregates.rs and
  {F,D}/tests/aggregate_review.rs. Case number = 50 × seed + query index, both zero-based.
  Ran each aggregate_review target under Ohm. 100 generated Parquet inputs × 50 queries per host.
  Final run compared sorted typed rows against DuckDB read_parquet and DataFusion MemTable over the source batches.
  DuckDB had 6 mismatches and 196 pairs of errors. DataFusion had 38 mismatches and 112 pairs of errors.
  3,583 DataFusion plans showed aggregate emission. The totals include host fallbacks and metadata folds.
  Both-error cases compare failure status only. The generator normalizes string representation, formats doubles to
  13 significant digits and normalizes DuckDB zero signs. The separate rounding test compares exact SQL strings.
- No additional discrepancies in counts, empty SUM, NULL-only groups, NULL keys, NaN extrema, signed-zero
  grouping, mixed DISTINCT including NULL, repeated measures, FILTER, median, ordered first, grouping sets,
  minute keys across 1970, DuckDB CHAR casts or NOCASE group counts. Either case spelling may represent a
  NOCASE group. Different legal prefixes under unordered LIMIT were excluded from findings.
- DISTINCT uses extra local keys with the host merging on the original keys. No join that could drop a NULL
  or missing group. A/src/rules/aggregate/mod.rs:89–107 and D/cpp/rules/grouped_aggregate.cpp:166–220
  leave unsupported combinations with the host. A separate DataFusion probe of
  SELECT avg(arrow_cast(i,'Decimal128(12, -2)')) FROM t panicked dividing by zero on both paths
  (arrow-array 60.2.0 arithmetic.rs:321). Negative-scale SUM matched. No negative-scale Parquet input.
- Fused sums check actual batch/dictionary extremes, product corners and largest population, or longest run.
  scandal/src/plan/integer_sum/mod.rs:149–171 requires a type proof or both exact array bounds before
  unchecked wide-to-i64 accumulation. N/src/region/rows.rs:284–299 records covering key bounds as inexact.
  D/cpp/rules/grouped_aggregate.cpp:369–380,526–554 uses a cardinality maximum and precision for narrow merges.
- Passed 64 kernel group tests, 20 Next aggregate, 11 grouping, 13 recipe and 5 Parquet exactness tests.
  Included duplicate and unused dictionary entries, runs across cuts, sample-dependent paths, deletes,
  independent false min/max flags, truncated strings and repeated evidence. No timing tests requested or run.
- Passed 13 F end-to-end, 6 F library and 5 D bounds, metadata, row-fetch and Top-N tests. Checked positions,
  residuals, offsets, ordering and multiple files. N/src/query.rs:79 rejects advice on aggregates.
  F drops dynamic hints on reduction and D suppresses them for aggregate output. I did not force a mid-aggregate
  bound change or a remote revision race. Generated host inputs were local Parquet only.
