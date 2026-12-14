//! Driver 3 (`Merge`: $K$-way LSM compaction / Merge-on-Read) integration for pure-Rust `.duckdb`
//! v1.5.2 files (`KeepAll`, `LastWriteWins`, `Combine`, and `0`-decode `MergeProgress::PassthroughZone`
//! over disjoint `RowGroup`s via DuckDB `BaseStatistics`).

use std::ops::Range;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_err};

use scandal::io::{IoScheduler, ObjectId};
use scandal::kernel::{DuplicateKeyPolicy, SortOrder, ZoneKeySpan};
use scandal::operator::merge::{Merge, MergeKey};
use scandal::plan::{ColMask, FieldId, Plan};

use crate::catalog::DuckDbTableMeta;
use crate::deser::MetadataBlockStore;
use crate::plan::{DuckDbDatabase, DuckDbPlanBuilder};

/// Raw `(Plan, optional_zone_spans)` tuple accepted directly by [`Merge::open_runs`].
pub type RawMergeRun<K> = (Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>);

/// Prepared sorted `.duckdb` v1.5.2 run (`Plan` + RowGroup `BaseStatistics` [`ZoneKeySpan`]s)
/// ready for $K$-way [`Merge`] (`KeepAll`, `LastWriteWins`, `Combine`, and heterogeneous compaction).
#[derive(Clone, Debug)]
pub struct DuckDbMergeRun<K> {
    /// Eager RowGroup-indexed `scandal::Plan` for the sorted `.duckdb` table.
    pub plan: Arc<Plan>,
    /// Monotonic `(plan_row_range, ZoneKeySpan<K>)` spans extracted from `BaseStatistics` (`0` data I/O).
    pub zone_spans: Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>,
}

impl<K> DuckDbMergeRun<K> {
    /// Wraps a lowered `.duckdb` table `plan` and optional `BaseStatistics` `zone_spans`.
    #[must_use]
    pub const fn new(
        plan: Arc<Plan>,
        zone_spans: Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>,
    ) -> Self {
        Self { plan, zone_spans }
    }

    /// Converts this `.duckdb` run into the [`RawMergeRun`] tuple accepted directly by [`Merge::open_runs`]
    /// (including heterogeneous multi-format merges!).
    #[must_use]
    pub fn into_raw_run(self) -> RawMergeRun<K> {
        (self.plan, self.zone_spans)
    }
}

impl<K> From<DuckDbMergeRun<K>> for RawMergeRun<K> {
    fn from(run: DuckDbMergeRun<K>) -> Self {
        run.into_raw_run()
    }
}

impl DuckDbTableMeta {
    /// Lowers this sorted `.duckdb` table into a [`DuckDbMergeRun<K>`] with RowGroup `BaseStatistics`
    /// [`ZoneKeySpan`]s (`0` data-block I/O!) so `Merge` emits `0`-decode `PassthroughZone`s on
    /// disjoint `RowGroup`s.
    pub fn merge_run<K: MergeKey>(
        &self,
        object_id: ObjectId,
        store: &Arc<MetadataBlockStore>,
        key_col: FieldId,
        order: SortOrder,
    ) -> VortexResult<DuckDbMergeRun<K>> {
        let spans = self.sorted_probe_zones::<K>(store, key_col, order)?;
        let plan = DuckDbPlanBuilder::new(object_id, Arc::new(self.clone()), Arc::clone(store))
            .with_lazy_row_groups(false)
            .build()?;
        Ok(DuckDbMergeRun::new(
            plan,
            (!spans.is_empty()).then_some(spans),
        ))
    }
}

impl DuckDbDatabase {
    /// Prepares a sorted `table_name` inside this `.duckdb` database as a [`DuckDbMergeRun<K>`]
    /// (`0` data-block I/O) for pure-DuckDB or heterogeneous multi-format [`Merge`].
    pub fn merge_run<K: MergeKey>(
        &self,
        table_name: &str,
        key_col: FieldId,
        order: SortOrder,
    ) -> VortexResult<DuckDbMergeRun<K>> {
        let tbl = self
            .catalog()
            .table(table_name)
            .ok_or_else(|| vortex_err!("DuckDB table {table_name:?} not found in catalog"))?;
        tbl.merge_run(self.object_id(), self.metadata_store(), key_col, order)
    }

    /// Opens a sans-IO $K$-way [`Merge<K>`] across sorted `.duckdb` `(db, table_name)` runs
    /// (`0..K`, oldest -> newest), installing RowGroup `BaseStatistics` [`ZoneKeySpan`]s so disjoint
    /// `RowGroup`s emit `0`-decode `MergeProgress::PassthroughZone`s.
    pub fn open_merge_runs<K: MergeKey>(
        runs: &[(&Self, &str)],
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Merge<K>> {
        Merge::<K>::open_duckdb_tables(
            runs,
            key_col,
            proj_cols,
            order,
            duplicate_key_policy,
            scheduler,
        )
    }
}

/// Extension trait opening a sans-IO $K$-way [`Merge<K>`] over sorted `.duckdb` v1.5.2 runs.
pub trait DuckDbMergeExt<K: MergeKey>: Sized {
    /// Opens a sans-IO $K$-way [`Merge<K>`] over pre-built [`DuckDbMergeRun<K>`]s (`0..K`, oldest -> newest).
    fn open_duckdb_runs(
        runs: Vec<DuckDbMergeRun<K>>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> Self;

    /// Opens a sans-IO $K$-way [`Merge<K>`] directly over `(db, table_name)` pairs (`0..K`, oldest -> newest).
    fn open_duckdb_tables(
        runs: &[(&DuckDbDatabase, &str)],
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;
}

impl<K: MergeKey> DuckDbMergeExt<K> for Merge<K> {
    fn open_duckdb_runs(
        runs: Vec<DuckDbMergeRun<K>>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let raw_runs = runs.into_iter().map(DuckDbMergeRun::into_raw_run).collect();
        Self::open_runs(
            raw_runs,
            key_col,
            proj_cols,
            order,
            duplicate_key_policy,
            scheduler,
        )
    }

    fn open_duckdb_tables(
        runs: &[(&DuckDbDatabase, &str)],
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        let mut prepared = Vec::with_capacity(runs.len());
        for &(db, table_name) in runs {
            let table = db.table_on(table_name, &scheduler)?;
            prepared.push(table.merge_run::<K>(
                db.object_id(),
                db.metadata_store(),
                key_col,
                order,
            )?);
        }
        Ok(Self::open_duckdb_runs(
            prepared,
            key_col,
            proj_cols,
            order,
            duplicate_key_policy,
            scheduler,
        ))
    }
}
