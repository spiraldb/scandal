# Hunt fixes

## 1. Unicode LIKE

Reproduced. The proof marked row 1 (`b`) true for `a\u{10ffff}%`. Vortex only increments the last scalar. The shared compiler now returns no satisfaction proof on failure. The lower-side falsifier is still valid. The simulator evaluates generated prefix patterns independently with `starts_with`.

## 2. Upper bounds

Reproduced through the old API. For equality with `zebra`, the proof excluded row 1 with minimum `a` and inexact maximum `z`. No conforming Parquet example was established. The scalar and array APIs now take an optional `InclusiveUpper`. It requires a deliberate assertion of direction that a bare maximum cannot make. Removed the flag and comparison from the core. The toy reader omits raw prefixes and admits rounded maxima, with missing bounds generated independently.

### Reader contracts

[Parquet Statistics](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift#L277-L294) defines lower and upper bounds in column order. A false or absent exactness flag does not say that the value occurs. The pinned parquet-rs 60.2.0 writer uses `truncate_max_value` for both column indexes and statistics. It increments a prefix or retains the full maximum on overflow. `copy_and_truncate_min_max` clears exactness when it truncates. [Parquet Java](https://github.com/apache/parquet-java/blob/master/parquet-column/src/main/java/org/apache/parquet/internal/column/columnindex/BinaryTruncator.java#L96-L108) uses the same fallback. A raw prefix below a matching row violates the format contract.

DuckDB's `merge_row_group_zone_stats` increments truncated prefixes or omits the upper bound. Vortex bounded maxima carry an unknown bit. Legacy Vortex statistics may carry a truncated maximum without that guarantee. Lance supplies no zone maxima.

Both legacy Vortex tests failed before the reader change. The zone table exposed `z` as a non-null upper bound and the footer retained an inexact `Max`. The reader drops unsafe legacy maxima while preserving explicit `BoundedMax` bounds.

## 3. Child schemas

Reproduced. A swapped concat child returned `[[9]]` for a query on a field containing 1, and a nullable child under a non-nullable field returned `[[0]]`. Validate dtype with the row count at concat and struct edges, including nested fields and validity.

## 6. Shared dependencies

Reproduced. A 12-layer diamond with one pending 100-byte input estimated 409,600 bytes and registered 4,096 waiter events. Count cells once across the declared inputs and precompute what other work covers. During a sweep, revisit a pending cell only for a different waiter, urgency or resolution goal. The active path still detects cycles. The simulator now also builds dictionaries with five shared layers.

## 4. Cyclic descent

Reproduced. A lazy two-node concat returned to its ancestor until the test guard stopped it. Remember weak plan identities across range-preserving concat and refinement steps. A repeat at the same place fails. A smaller range or a field descent starts a new path.

## 5. Address boundaries

Both reproduced as addition overflows. The last object ID failed in read coalescing. Bound the search by the inclusive last tuple of the same object. With a gap ending near `u64::MAX`, a parallel split overflowed at the last remaining row. Compare the remaining length before computing either split address.

## 8. Pruned pages after a survivor

Reproduced. With the first page kept, the validity codec reached the retention assertion during a run of 99 excluded pages. Finish the existing cut at the first exclusion. The next cut can discard excluded leaves as it advances.

## 7. Ordered output without columns

Reproduced with the ignored test explicitly enabled. All 512 groups were built behind the first group's pending delete read. Finished empty structs contribute zero buffer bytes. No scan change in this branch. Count finished entries together with ready work for admission, decrement on delivery or removal, and retain the head exception so that the earliest task can always progress.

## Checks

All eight counterexamples failed before their fixes, using the same pre-fix test binary for findings 3, 6, 4, 5, 8 and 7. The seven repaired cases pass. Finding 7 stays ignored. The existing D23 test remains ignored as found.

- `scandal-next` had 98 unit tests pass after two fixtures were corrected to declare the types they exercise. All 13 active integration tests passed.
- Seeds 0 through 9,999 passed in the simulator. In the threaded run 9,999 passed and seed 4524 hit the harness timeout. Its isolated retry passed with 42,758 reads and 70,138 steps. Neither run reported discrepancies in waste accounting.
- All nine `scandal-next` Loom models passed, including delivery racing two waiters on a shared input. The CI log checker passed.
- All 33 tests selected by `cargo +ohm -Zohm-defaults=no test --profile ci -p scandal compile` passed.
- `generated_execution` passed all 2,000 seeds, with 6,250 executions and no skips.
- All 16 shared Vortex statistics tests passed. The next readers passed 8 Parquet, 6 Vortex, 7 DuckDB and 4 Lance tests at their default case counts. DuckDB used `/tmp/duckdb-cli/duckdb`. The reader build warned about the existing unused `Canonical` import in the feature-reduced Vortex build.
- All builds used four jobs. The reader and shared compiler checks used the ci profile with both trust settings unset and Ohm defaults off after the `custom-labels` sharing error. No wall-time comparisons.
