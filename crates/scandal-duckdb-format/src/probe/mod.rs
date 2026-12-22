//! `SortedProbe` (`MatchMode::{Include, Exclude}`) and `RandomProbe` (`S3FifoCache` + `Pinned`
//! metadata blocks) integration for pure-Rust `.duckdb` v1.5.2 files.

use std::ops::Range;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use scandal::io::{IoScheduler, ObjectId};
use scandal::kernel::{ProbeKey, SortOrder, ZoneKeySpan};
use scandal::operator::probe::ProbeCache;
use scandal::operator::probe::{RandomProbe, RandomProbeBuilder};
use scandal::operator::probe::{SortedProbe, SortedProbeBuilder, SortedProbeOrderMode};
use scandal::plan::{ColumnSelection, FieldOrdinal, Plan, RowSet};

use crate::DuckDbSession;
use crate::catalog::{DuckDbStatsVecExt, DuckDbTableMeta};
use crate::deser::{MetaReadError, MetadataBlockStore};
use crate::plan::{DuckDbDatabase, DuckDbPlanBuilder};
use crate::types::DuckDbStats;

impl DuckDbTableMeta {
    /// Returns `true` iff any `RowGroup` in this table has committed `RowVersionManager` delete vectors.
    #[inline]
    #[must_use]
    pub fn has_deletes(&self) -> bool {
        self.row_groups.iter().any(|rg| rg.deleted_rows.is_some())
    }

    /// Returns the exact surviving live row count across all `RowGroup`s after subtracting
    /// committed `RowVersionManager` delete vectors (`0` data-block I/O).
    #[must_use]
    pub fn live_row_count(&self) -> u64 {
        self.row_groups
            .iter()
            .map(|rg| {
                rg.tuple_count
                    .saturating_sub(rg.deleted_rows.as_ref().map_or(0, RowSet::len))
            })
            .sum()
    }

    /// Extracts monotonic `(plan_row_range, ZoneKeySpan<K>)` bounds across all non-empty `RowGroup`s
    /// from DuckDB `BaseStatistics` (`0` data-block I/O!) so `SortedProbe` (`ZoneGallop`) skips
    /// disjoint `RowGroup`s in $O(\log R)$ on both `MatchMode::Include` and `MatchMode::Exclude`.
    pub fn sorted_probe_zones<K: ProbeKey>(
        &self,
        store: &MetadataBlockStore,
        key_col: FieldOrdinal,
        order: SortOrder,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
        vortex_ensure!(
            !self.has_deletes(),
            "DuckDB table {:?} has committed delete vectors; SortedProbe/Merge requires delete-free sorted runs",
            self.table_name
        );
        let col_def = self.columns.get(key_col.0).ok_or_else(|| {
            vortex_err!(
                "SortedProbe key FieldOrdinal({}) out of bounds for table {:?}",
                key_col.0,
                self.table_name
            )
        })?;

        let mut spans = Vec::with_capacity(self.row_groups.len());
        let mut plan_row_base = 0_u64;

        for (rg_idx, rg) in self.row_groups.iter().enumerate() {
            let rg_rows = rg.tuple_count;
            if rg_rows == 0 {
                continue;
            }
            let segments = self
                .load_column_segments(store, rg_idx, key_col.0)
                .map_err(|e| match e {
                    MetaReadError::NeedBlock(b) => {
                        vortex_err!("Missing DuckDB metadata block {b} in sorted_probe_zones")
                    }
                    MetaReadError::Corrupt(err) => err,
                })?;

            let data_stats = segments.data.extract_stats_vec();
            let validity_stats = segments.validity.extract_stats_vec();
            let Some(st) = DuckDbStats::merge_row_group_zone_stats(
                &data_stats,
                &validity_stats,
                rg_rows,
                &col_def.vortex_dtype,
                false,
            ) else {
                return Ok(Vec::new());
            };

            let row_range = plan_row_base..plan_row_base.saturating_add(rg_rows);
            plan_row_base = row_range.end;

            if st.null_count == Some(rg_rows) {
                spans.push((row_range, ZoneKeySpan::NullOnly));
                continue;
            }
            if col_def.vortex_dtype.is_float() && st.nan_count != Some(0) {
                return Ok(Vec::new());
            }
            let (Some(min_s), Some(max_s)) = (&st.min, &st.max) else {
                return Ok(Vec::new());
            };
            let (Some(mut min_k), Some(mut max_k)) = (K::from_scalar(min_s), K::from_scalar(max_s))
            else {
                return Ok(Vec::new());
            };
            if min_k.cmp_order(&max_k, order).is_gt() {
                std::mem::swap(&mut min_k, &mut max_k);
            }
            let has_nulls = st.null_count != Some(0);
            spans.push((
                row_range,
                ZoneKeySpan::Bounded {
                    min: min_k,
                    max: max_k,
                    has_nulls,
                },
            ));
        }

        Ok(spans)
    }

    /// Lowers this DuckDB table into an eager RowGroup-indexed [`Plan`] (`Plan::Concat` ->
    /// `Plan::Deleted` -> `Plan::Zoned` -> `Plan::Struct`) suitable for $O(\log R)$ `_row_id`
    /// and key-based [`RandomProbe`] point-lookup waves.
    pub fn random_probe_plan(
        &self,
        object_id: ObjectId,
        store: &Arc<MetadataBlockStore>,
    ) -> VortexResult<Arc<Plan>> {
        DuckDbPlanBuilder::new(object_id, Arc::new(self.clone()), Arc::clone(store))
            .with_lazy_row_groups(false)
            .build()
    }
}

impl DuckDbDatabase {
    /// Extracts `(plan_row_range, ZoneKeySpan<K>)` bounds for `table_name` from `BaseStatistics`.
    pub fn sorted_probe_zones<K: ProbeKey>(
        &self,
        table_name: &str,
        key_col: FieldOrdinal,
        order: SortOrder,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
        let tbl = self
            .catalog()
            .table(table_name)
            .ok_or_else(|| vortex_err!("DuckDB table {table_name:?} not found in catalog"))?;
        tbl.sorted_probe_zones(self.metadata_store(), key_col, order)
    }

    /// Requires resident metadata for the fields actually read. Use
    /// `DuckDbOpenOptions::new()` to discover all column blocks up front.
    /// Opens a [`SortedProbe<K>`] over `table_name` with RowGroup `BaseStatistics` `ZoneKeySpan`s
    /// installed for `ZoneGallop` (chain `.with_match_mode(MatchMode::Exclude).start()` for anti-joins).
    pub fn sorted_probe_builder<K: ProbeKey>(
        &self,
        table_name: &str,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<SortedProbeBuilder<K>> {
        let tbl = self.table_on(table_name, &scheduler)?;
        let spans = tbl.sorted_probe_zones(self.metadata_store(), key_col, order)?;
        let plan = DuckDbPlanBuilder::new(
            self.object_id(),
            Arc::new(tbl.clone()),
            Arc::clone(self.metadata_store()),
        )
        .with_lazy_row_groups(false)
        .build()?;
        Ok(
            SortedProbe::builder(plan, key_col, proj_cols, order, order_mode, scheduler)
                .with_zone_spans(spans),
        )
    }

    /// Requires resident metadata for the fields actually read. Use
    /// `DuckDbOpenOptions::new()` to discover all column blocks up front.
    /// Opens a [`RandomProbe`] (`RandomProbeWave::RowIds` & `RandomProbeWave::Keys`) over `table_name` with a
    /// dedicated `S3FifoCache` (`32 MiB` data + `8 MiB` pinned reserve).
    pub fn open_random_probe(
        &self,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<RandomProbe> {
        let cache = ProbeCache::for_scheduler(&scheduler);
        self.random_probe_builder_with_cache(table_name, proj_cols, scheduler, cache)?
            .start()
    }

    /// Opens a [`RandomProbe`] over `table_name` sharing the structural cache used by `open_cached`.
    pub fn random_probe_builder_with_cache(
        &self,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
        cache: ProbeCache,
    ) -> VortexResult<RandomProbeBuilder> {
        let tbl = self.table_on(table_name, &scheduler)?;
        cache.check_scheduler(&scheduler)?;
        let plan = tbl.random_probe_plan(self.object_id(), self.metadata_store())?;
        Ok(
            RandomProbe::builder_files_with_cache(vec![plan], proj_cols, None, scheduler, cache)
                .with_session(DuckDbSession::new()),
        )
    }
}

/// Extension trait attaching `.duckdb` constructors directly onto [`RandomProbe`].
pub trait DuckDbRandomProbeExt: Sized {
    /// Opens a [`RandomProbe`] over `table_name` in `db` with a dedicated `S3FifoCache` (`Pinned` metadata).
    fn open_duckdb(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;

    /// Opens a [`RandomProbe`] over `table_name` in `db` sharing `cache` (`Pinned` metadata).
    fn open_duckdb_with_cache(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
        cache: ProbeCache,
    ) -> VortexResult<Self>;
}

impl DuckDbRandomProbeExt for RandomProbe {
    fn open_duckdb(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        db.open_random_probe(table_name, proj_cols, scheduler)
    }

    fn open_duckdb_with_cache(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
        cache: ProbeCache,
    ) -> VortexResult<Self> {
        db.random_probe_builder_with_cache(table_name, proj_cols, scheduler, cache)?
            .start()
    }
}

mod sorted;

pub use self::sorted::DuckDbSortedProber;
