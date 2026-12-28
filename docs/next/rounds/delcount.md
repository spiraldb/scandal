# Metadata `COUNT(*)` with Recorded Delete Counts

## Goal & Scope
Answer unfiltered `COUNT(*)` (and equivalent non-null non-float `COUNT(col)`) from metadata when a file's physical row count and exact deleted-row count are recorded, issuing **0 data reads** and **0 delete reads**, while keeping the scan-core change minimal (`198` unified-diff lines in `crates/scandal-next/src` against `a6d0b9c92`).

Exactness invariants preserved:
- Multiple/overlapping delete sources (where two sources can delete the same row) or Iceberg v2 Parquet position deletes omit `Zone::sum` and fall back to opening the file and reading deletes.
- Partial zone coverage (`!table.covers(len)`), `LIMIT` (`self.prefix`), `Query.rows` (`selected_rows.is_some()`), filters (including catalog-proven filters), group keys, and `COUNT(col)` on nullable or float columns go through normal evaluation.
- Recorded delete counts `< 0` or `> physical_rows` are rejected at format binding (Iceberg, Lance) or ignored by `ZoneTable::exact_bool_sum`, never producing a wrong answer.

## Changes
1. **`scandal-next` (`condition/zones.rs`, `plan.rs`, `plan/deletes.rs`, `aggregate.rs`, `execution/evaluation/scheduler/file.rs`)**:
   - `ZoneTable::exact_bool_sum`: Validates boolean zone coverage over `0..rows`, checks each zone's `sum` fits `0..=zone_len`, and returns the exact deleted count (`<= rows`).
   - `Plan::deletes_over_exact`: Wraps an unopened file whose exact row count is known in advance under `Shape::Deletes`.
   - `Plan::resident_rows` & `Plan::scalar_partial`: Compute exact surviving row counts from resident delete-flag zones (over dense subtrees or `Shape::Unopened` children under `Deletes`) without opening leaves or files, and emit row-count partials directly.
   - `Scheduler::describe`: In the file-opening loop, for unfiltered row-count-only queries (`!self.prefix`, `selected_rows.is_none()`, no group keys, `conditions.len() == usize::from(deletes)`), ask `root.scalar_partial(requests)` once the directory entry is resolved and before opening the data file, settling each file independently. In the same loop, refine `Shape::Deletes` wrapping an unopened data file when the file is not yet settled.
   - Removed all scan-core plumbing that existed only for catalog-proven filtered counts (`Catalog::excludes` accept recording, `Search::catalog` tuple return, `Tables::accepts_non_deleted`, `Program::deleted_rows` / `Program::answer` delete handling, and `visit` / `columns_of` `data_needed` / `row_count_ready` branches in `pages.rs`).
2. **`scandal-next-iceberg` (`deletes.rs`, `file.rs`, `lib.rs`)**:
   - Attach `Zone { min: deleted == rows, upper: deleted > 0, min_exact: true, max_exact: true, null_count: Some(0), sum: Some(deleted) }` on Puffin DV flag columns (validating `deleted <= rows`), and attach a zero-sum resident flag column when no position-delete files apply so delete-free files in a mixed table also settle from manifest `data.row_count` without reading footers.
   - Place `Plan::deletes_over_exact` outside the unopened Parquet data file using manifest `data.row_count`.
3. **`scandal-next-datafusion` (`stats.rs`)**:
   - `NextTable::statistics`: Use `plan.resident_rows(&session)` when `columns` is `None` to report `Precision::Exact(rows - deleted)` for unfiltered scans.

## Read Counts (Before → After)
- **Lance (`3` fragments, partial deletes with recorded `num_deleted_rows`)**:
  - Unfiltered `COUNT(*)`: `0` data reads + `3` delete reads → **`0` data reads + `0` delete reads**.
  - Mixed fragments (partial, all-deleted, none-deleted): `0` data reads + `1` delete read → **`0` data reads + `0` delete reads**.
  - Fragment missing `physical_rows` (`None` or `Some(0)`): **`1` data footer read** on that fragment + **`0` delete reads** (settles per fragment once its directory entry refines).
- **Iceberg (`3` files: partial Puffin DV, all-deleted Puffin DV, no deletes)**:
  - Unfiltered `COUNT(*)`: `3` data footer reads + `2` Puffin DV reads → **`0` data reads + `0` delete reads**.
  - Mixed table adding a 4th file with 2 v2 Parquet position-delete sources on unfiltered `COUNT(*)`: files `0..=2` do **`0` data reads + `0` delete reads**; file `3` opens its data footer (`1` read) + both position-delete files (`2` reads).

## What Was Dropped in the Reduction
- Filtered `COUNT(*)` where a non-delete predicate is proven true for an entire file by catalog/manifest or footer zones now opens the data file (and reads partial deletes if any) as before `89211552a`, instead of recording catalog `accept` sets and folding recorded delete sums in `Program::answer`.
- Unfiltered non-count projections on an all-deleted Puffin DV file open the data file footer in `Scheduler::describe` (skipping the Puffin DV read via the resident all-true delete zone) rather than pruning the unopened data child inside `pages::columns_of`.
