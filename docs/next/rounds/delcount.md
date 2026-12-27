# Metadata `COUNT(*)` with Recorded Delete Counts

## Goal & Scope
Answer unfiltered `COUNT(*)` (and equivalent non-null non-float `COUNT(col)` or fully-proven filters) from metadata when a file's physical row count and exact deleted-row count are recorded, issuing **0 data reads** and **0 delete reads**.

Keep exactness invariants:
- Overlapping/multiple delete sources (where two sources can delete the same row) or Iceberg v2 Parquet position deletes omit `Zone::sum` and fall back to reading deletes.
- Partial zone coverage, `LIMIT`, only-partly-proven filters, and `COUNT(col)` on nullable columns go through normal evaluation.
- Recorded delete counts `< 0` or `> physical_rows` are rejected or ignored, never producing a wrong answer.

## Changes
1. **`scandal-next` (`execution/evaluation/scheduler/plan.rs`, `pages.rs`, `plan.rs`, `plan/deletes.rs`, `aggregate.rs`)**:
   - `Program::answer`: When `keys.is_empty()`, every request `is_row_count()`, every non-delete condition proves `accept.len() == rows`, and the delete column has a single non-overlapping `ZoneTable` chain covering `0..rows` with exact `Zone::sum`s (`<= zone_len`, total `<= rows`), emit `rows - deleted` directly.
   - `Program::deleted` (`pages.rs`): Attach `sum: Some(0u64.into())` to synthetic empty-delete zones so files mixing deleted and non-deleted stretches cover `0..rows`.
   - `Program::columns_of` / `visit` (`pages.rs`) & `Plan::deletes_over_exact` (`plan/deletes.rs`): Allow `Shape::Deletes` over an exact-row `Shape::Unopened` child without opening the child footer when no data columns or sort order are needed (`data == 0 && self.order.is_none()`).
   - `Plan::resident_rows` & `Plan::scalar_partial`: Fold resident exact delete sums for unfiltered row-count partials before opening a scan.
2. **`scandal-next-iceberg` (`deletes.rs`, `file.rs`, `lib.rs`)**:
   - Attach `Zone { min: deleted == rows, upper: deleted > 0, min_exact: true, max_exact: true, null_count: Some(0), sum: Some(deleted) }` on Puffin DV flag columns (validating `deleted <= rows`), matching `scandal-next-lance-table`.
   - Place `Plan::deletes_over_exact` outside the unopened Parquet data file using manifest `data.row_count`, avoiding data footer reads on metadata `COUNT(*)`.
3. **`scandal-next-datafusion` (`stats.rs`)**:
   - `NextTable::statistics`: Use `plan.resident_rows(&session)` when `columns` is `None` (non-dense single-file plan with resident delete zones) to report `Precision::Exact(rows - deleted)` for unfiltered scans.
