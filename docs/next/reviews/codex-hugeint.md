**Send back.** Giving HUGEINT its own extension type fixes the central representation error. The branch still loses aggregate pushdown, leaves a wrong-result path in grouped averages, and introduces an API regression. I also found a likely DataFusion failure at the signed 128-bit boundary.

I reviewed `3b7d8126..8ba70fa6`, the two verification documents and the relevant pinned Vortex implementation. The `scandal-next` design material was in the sibling worktree. I made no edits, builds or test runs. Confidence below reflects static review.

All repository paths below are relative to `crates/`.

## Correctness

**1. Grouped `AVG(BIGINT)` can return the wrong answer. High confidence. Pre-existing on a path this branch changes.**

Use one group containing three BIGINT values, `9007199254740993, 0, 0`.

The exact average is `3002399751580331`. The grouped rewrite converts the sum to DOUBLE before division, producing `3002399751580330.5`. On platforms with wider `long double`, the ungrouped implementation preserves the additional precision through division.

- `scandal-duckdb/cpp/rules/grouped_aggregate.cpp:272–284,460–496`
- `scandal-duckdb/adapter/src/convert/integer_mean.rs:89–104`
- `scandal-duckdb/adapter/cpp/scan_state.cpp:20–24`

The new HUGEINT partial preserves the sum correctly. Finalization loses the precision. Reuse the existing average calculation and retain grouped pushdown.

**2. A legal Decimal256 comparison can fail during DataFusion projection planning. Medium-high confidence, inferred from the conversion chain.**

With one stored HUGEINT value `x = 7`, try:

```sql
SELECT x < CAST('170141183460469231731687303715884105728'
                AS DECIMAL(39,0))
FROM t
```

The answer is `true`. The literal is exactly one above `i128::MAX`.

The exposed Arrow field preserves the extension metadata. Vortex copies that metadata onto the comparison literal, then attempts to construct a HUGEINT scalar. Its range check rejects the value. Projection conversion propagates that error. The filter conversion path already handles conversion failure by falling back.

- `scandal-datafusion/src/provider/config.rs:30–33`
- `scandal-datafusion/src/convert.rs:77–85`
- `scandal-datafusion/src/exec/project.rs:135–144`
- `scandal-datafusion/src/expr/mod.rs:268–276`
- `scandal-duckdb-format/src/hugeint.rs:82–87`
- Pinned Vortex `f76caba`, `vortex-datafusion/src/convert/exprs/convertible/impls.rs:304–313,366–383` and `convertible/mod.rs:181–199,212–239`

Decline conversion when a literal cannot inhabit the extension. Test both signed boundaries in projections and filters.

**3. Dictionary export can still inspect an unused out-of-range value. High confidence about execution, limited to malformed tagged storage.**

Use tagged HUGEINT storage `[7, 2^127]` with codes `[0,0]`. The dictionary has as many entries as codes, so the shortcut that takes only selected values does not run. The cache exports both entries and the second conversion fails.

- `scandal-duckdb/adapter/src/exporter/dict.rs:80–92,107–121`
- `scandal-duckdb/adapter/src/exporter/cache.rs:188–192`
- `scandal-duckdb/adapter/src/exporter/hugeint.rs:31–34`

This is narrower than the previous bug. Ordinary untagged DECIMAL(39,0) is correctly rejected at bind. The remaining case violates the logical HUGEINT range, although the underlying extension array constructor permits it. I would treat this as a defensive coverage gap.

## Plan and compatibility regressions

**4. DataFusion loses aggregate pushdown for stored HUGEINT. High confidence.**

A nullable HUGEINT column containing `7` is sufficient. With Scandal's optimizer rules registered, compare the plans for:

```sql
SELECT min(x) FROM t
SELECT count(x) FROM t
SELECT x, count(*) FROM t GROUP BY x
```

The base exposes Decimal128(38,0). This branch exposes Decimal256(39,0). The aggregate and group-key eligibility checks stop at Decimal128. SUM and AVG have the same exclusion. One unsupported aggregate can prevent lowering the entire aggregate list.

- `scandal-duckdb-format/src/types/mod.rs:143–148`
- `scandal-datafusion/src/provider/files.rs:234–245`
- `scandal-datafusion/src/rules/mod.rs:246–272`
- `scandal-datafusion/src/rules/aggregate/lowering.rs:330–355,506–543`
- `scandal-datafusion/src/rules/aggregate/grouped.rs:215–242`
- `scandal-datafusion/src/rules/aggregate/mod.rs:177–202`

This can turn a metadata-answerable minimum into a value scan. Restore compatible pushdown and check physical reads. SUM needs separate overflow and result-width treatment.

**5. DuckDB can advertise grouped pushdown while sending every input row back to DuckDB. High confidence.**

Use a flat, nonconstant HUGEINT column `[7,7,8]` and `SELECT x,count(*) FROM t GROUP BY x`.

The adapter accepts the key. The engine's hash grouping supports decimal keys and temporal extensions. HUGEINT matches neither. It falls through to one partial per input row. With grouping enabled, the old decimal path could produce two partials. The new path produces three.

- `scandal-duckdb/adapter/src/table_function/grouped.rs:136–152`
- `scandal/src/scan/group_by/hashed/key.rs:206–236`
- `scandal/src/scan/group_by.rs:386–399`
- `scandal-duckdb/adapter/src/table_function/mod.rs:273–285`

Reuse decimal storage for grouping while preserving the logical output type. Assert the partial row count. The explain marker alone cannot establish that grouping happened.

**6. A public Rust function disappears. Certain.**

`scandal_duckdb::duckdb::i128_from_parts(0, 7)` compiled against the base. The replacement takes a private FFI type.

- Base `scandal-duckdb/adapter/src/duckdb/value.rs:440`
- Head `scandal-duckdb/adapter/src/duckdb/value.rs:425–433`
- `scandal-duckdb/adapter/src/duckdb/mod.rs:47`
- `scandal-duckdb/src/lib.rs:40–43`

Keep the public helper and call it from `From`.

**7. The standalone adapter gains the entire DuckDB reader dependency, yet lacks its extension registration. High confidence about the dependency, medium about replay failure.**

A consumer using only the adapter now pulls in the format crate and its `probe` and `merge` features. Its default session registers spatial types but omits HUGEINT. The bundled extension registers HUGEINT separately.

A replayable standalone file scan with a serialized `x > 6::HUGEINT` filter is the smallest replay case I would check. Deserialization resolves extension IDs through the bind session.

- `scandal-duckdb/adapter/Cargo.toml:33,42`
- `scandal-duckdb-format/Cargo.toml:9–12`
- `scandal-duckdb/adapter/src/lib.rs:84–93`
- `scandal-duckdb/adapter/src/table_function/serde.rs:75–80,153–162`
- `scandal-duckdb/src/lib.rs:86–98`

Put the shared logical type in an existing lightweight common layer and register it consistently.

## Tests that overstate coverage

- **The parsing case already works without the fix.** `s::HUGEINT` reads the VARCHAR column. The small `x::VARCHAR` case also produces the same text with decimal storage. `scandal-duckdb/tests/duckdb_vtab_e2e/hugeint.rs:9–36`.
- **The sum never overflows.** The extrema fixture sums to `6`. The overflow assertion tests a BIGINT cast. Add `MAX + 1` and `MIN - 1`, comparing DuckDB's native behavior and DataFusion's wider decimal result independently. Same file `:26–36,137–153`.
- **The null aggregate test has one qualifying null row.** It does not cover an empty input. SUM and AVG also veto the whole pushed aggregate list. Test MIN/MAX separately with zero qualifying rows and inspect their result types and plan. Same file `:137–153`, `scandal-duckdb/adapter/src/table_function/aggregate.rs:53–67,106–110`.
- **The DataFusion aggregate test uses an ordinary session.** It checks answers without installing Scandal's aggregate optimizer rules. It misses finding 4. `scandal-datafusion/tests/df_e2e.rs:4174–4185`.
- **The Parquet rejection test passes on the base.** Keep it because it catches the earlier precision-based implementation. `scandal-duckdb/tests/duckdb_vtab_e2e/hugeint.rs:93–111`.

## What I verified by reading and found right

- The extension has an explicit identity, sign-extends into I256 and checks narrowing back to i128. Ordinary DECIMAL(38,s) retains its declared precision and scale. `scandal-duckdb-format/src/hugeint.rs:19–45,78–87`, `types/mod.rs:143–148`.
- DuckDB scalar, constant, IN-list and dynamic filter conversions use the logical type. `scandal-duckdb/adapter/src/convert/scalar.rs:268–272,378–386`, `convert/table_filter.rs:118–127,151–162,195–205`.
- Vector conversion checks validity before reading or narrowing payloads. It uses DuckDB's two limbs with their proper alignment. `scandal-duckdb/adapter/src/duckdb/vector.rs:177–205`.
- Statistics use the canonical decimal width and checked construction. Unusable bounds are discarded. The checkpoint test actually asserts zero additional bytes for a pruned scan. `scandal-duckdb-format/src/types/stats.rs:50–68,237–245`, `tests/duckdb_format_e2e/checkpoint.rs:91–101`.
- The grouped exporter identifies wide partials by their bound aggregate position. Removing the old whole-struct decimal narrowing pass is a genuine improvement. `scandal-duckdb/adapter/src/exporter/mod.rs:123–138`.
- Plain Parquet Decimal256 remains a decimal. The bloom conversion declines I256 rather than truncating it. `scandal-parquet/src/pages/plain.rs:934–949`, `bloom/scalar.rs:255–263`.
- Nested Vortex COPY has a meaningful list-of-struct round-trip test. Stored `.duckdb` nested types remain unsupported by the catalog reader. `scandal-duckdb/tests/duckdb_vtab_e2e/hugeint.rs:115–134`, `scandal-duckdb-format/src/types/mod.rs:305–313`.

I found no additional SQL column-name changes or ordinary DECIMAL schema regressions.

One simplification before merge: restore the exact declared partial-type check in `scandal/src/plan/integer_sum/mod.rs:81–95`. The branch now accepts any scale-zero decimal there, although `:190–194,205–220` still declares and validates a specific partial type. Checking an internal aggregate's declared representation is appropriate. Recognizing a user's logical type from precision was the original mistake.

**Verdict: send back.**