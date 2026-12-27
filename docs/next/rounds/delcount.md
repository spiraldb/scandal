# Metadata `COUNT(*)` with Recorded Delete Counts

## Goal & Scope
Answer unfiltered `COUNT(*)` (and equivalent non-null non-float `COUNT(col)` or fully-proven filters) from metadata when a file's physical row count and exact deleted-row count are recorded, issuing **0 data reads** and **0 delete reads**.

Exactness invariants preserved:
- Multiple/overlapping delete sources (where two sources can delete the same row) or Iceberg v2 Parquet position deletes omit `Zone::sum` (or collapse via `ColumnPlan::any_flag`, dropping zones) and fall back to reading deletes.
- Partial zone coverage (`!table.covers(len)`), `LIMIT` (`self.prefix`), `Query.rows` (`selected_rows.is_some()`), only-partly-proven filters, and `COUNT(col)` on nullable or float columns go through normal evaluation.
- Recorded delete counts `< 0` or `> physical_rows` are rejected at format binding (Iceberg, Lance) or ignored by `ZoneTable::exact_bool_sum`, never producing a wrong answer.

## Changes
1. **`scandal-next` (`condition/zones.rs`, `execution/evaluation/scheduler/plan.rs`, `scheduler/catalog.rs`, `scheduler/file.rs`, `pages.rs`, `plan.rs`, `plan/deletes.rs`, `aggregate.rs`)**:
   - `ZoneTable::exact_bool_sum`: Validates boolean zone coverage over `0..rows`, checks each zone's `sum` fits `0..=zone_len`, and returns the exact deleted count (`<= rows`).
   - `Program::answer` & `Program::deleted_rows`: When `keys.is_empty()`, every request `is_row_count()`, every non-delete condition proves `accept.len() == rows`, and the delete column has an unambiguous `ZoneTable` chain covering `0..rows` with `exact_bool_sum`, emit `rows - deleted` directly.
   - `Program::deleted` (`pages.rs`): Attach `sum: Some(0u64.into())` to synthetic empty-delete zones so stretches without delete nodes compose with deleted stretches.
   - `Catalog::excludes` (`scheduler/catalog.rs`), `Scheduler::describe` (`scheduler/file.rs`), `Program::columns_of` / `visit` (`pages.rs`), & `Plan::deletes_over_exact` (`plan/deletes.rs`): Record full-file catalog `accept` proofs into `tables.answers` (clipped to `0..root.rows()`), and skip opening an exact-row `Shape::Unopened` child under `Shape::Deletes` when the query only counts rows and every non-delete condition is already proven over the file. Also fix an early-pruning leak in `columns_of` when an unopened file below `Deletes` is proven all-deleted (`at.missing.take()`).
   - `Plan::resident_rows` & `Plan::scalar_partial`: Fold resident exact delete sums for unfiltered row-count partials before opening a scan.
2. **`scandal-next-iceberg` (`deletes.rs`, `file.rs`, `lib.rs`)**:
   - Attach `Zone { min: deleted == rows, upper: deleted > 0, min_exact: true, max_exact: true, null_count: Some(0), sum: Some(deleted) }` on Puffin DV flag columns (validating `deleted <= rows`), matching `scandal-next-lance-table`.
   - Place `Plan::deletes_over_exact` outside the unopened Parquet data file using manifest `data.row_count`, avoiding data footer reads on metadata `COUNT(*)` and on all-deleted Puffin DV files.
3. **`scandal-next-datafusion` (`stats.rs`)**:
   - `NextTable::statistics`: Use `plan.resident_rows(&session)` when `columns` is `None` (non-dense single-file plan with resident delete zones) to report `Precision::Exact(rows - deleted)` for unfiltered scans.

## Read Counts (Before → After)
- **Lance (`3` fragments, partial deletes with recorded `num_deleted_rows`)**:
  - Unfiltered `COUNT(*)`: `0` data reads + `3` delete reads → **`0` data reads + `0` delete reads**.
  - Mixed fragments (partial, all-deleted, none-deleted): `0` data reads + `1` delete read → **`0` data reads + `0` delete reads**.
  - Filter proven for fragment 0 only (`derived IS NULL`): fragment 0 does **`0` data reads + `0` delete reads** (was `1` delete read); unproven fragments open data as required.
- **Iceberg (`3` files: partial Puffin DV, all-deleted Puffin DV, no deletes)**:
  - Unfiltered `COUNT(*)`: `3` data footer reads + `2` Puffin DV reads → **`0` data reads + `0` delete reads**.
  - Filter proven by manifest bounds (`x >= 10`) on Puffin DV files, undecided on 4th file: **`0` data reads + `0` delete reads** on the 3 proven files; 4th file opens data normally.
  - File with 2 v2 Parquet position-delete sources on unfiltered `COUNT(*)`: **`0` data reads + `2` position-delete reads** (exact union, no double-subtraction).
