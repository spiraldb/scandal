//! Pure-Rust DuckDB (`.duckdb` v1.5.2) table & partition lowering for DataFusion 56 via
//! [`scandal_duckdb_format`] (`1-RTT` pipelined S3 open, `BaseStatistics` RowGroup zone pruning,
//! open-time dynamic-filter RowGroup pruning, and `RowVersionManager` delete vectors).

use std::sync::Arc;

use arrow_schema::{DataType, Schema, SchemaRef};
use object_store::path::Path as ObjectPath;
use scandal::compile::{CompiledConjunct, EvidenceEvaluator};
use scandal::io::ObjectId;
use scandal::plan::{EvidenceSource, IoCx, Plan};
use scandal_duckdb_format::catalog::DuckDbStatsVecExt;
use scandal_duckdb_format::{
    DuckDbDatabase, DuckDbOpenOptions, DuckDbPlanBuilder, DuckDbRowGroupEvidence, DuckDbStats,
    DuckDbTableMeta, MetadataBlockStore,
};
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::provider::ScandalObjectEntry;

/// A single `.duckdb` database file + table entry inside [`ScandalPartition::DuckDb`](crate::ScandalPartition::DuckDb).
#[derive(Clone, Debug)]
pub struct DuckDbPartitionEntry {
    /// Backing `.duckdb` object entry (`path` + optional known byte `size`).
    pub file: ScandalObjectEntry,
    /// Target table name inside `.duckdb` (`"table"` or `"schema.table"`).
    pub table_name: String,
    /// Whether `RowVersionManager` delete vectors are active on this table (populated on inspection
    /// or set explicitly by the caller).
    pub has_deletes: bool,
    pub(crate) cached: Option<(Arc<DuckDbTableMeta>, Arc<MetadataBlockStore>)>,
}

impl DuckDbPartitionEntry {
    /// Creates a new `.duckdb` partition entry targeting `table_name` inside `file`.
    #[must_use]
    pub fn new(file: impl Into<ScandalObjectEntry>, table_name: impl Into<String>) -> Self {
        Self {
            file: file.into(),
            table_name: table_name.into(),
            has_deletes: false,
            cached: None,
        }
    }

    /// Explicitly marks whether this `.duckdb` table carries committed delete vectors.
    #[must_use]
    pub const fn with_has_deletes(mut self, has_deletes: bool) -> Self {
        self.has_deletes = has_deletes;
        self
    }
}

/// Ergonomic conversion into one or more `.duckdb` [`ScandalObjectEntry`] specs for
/// [`ScandalTableProvider::try_from_duckdb_object_store`](crate::ScandalTableProvider::try_from_duckdb_object_store).
pub trait IntoDuckDbObjects {
    /// Materializes ordered `.duckdb` object entries.
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry>;
}

impl IntoDuckDbObjects for ScandalObjectEntry {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        vec![self]
    }
}

impl IntoDuckDbObjects for ObjectPath {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        vec![ScandalObjectEntry::new(self)]
    }
}

impl IntoDuckDbObjects for (ObjectPath, u64) {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        vec![ScandalObjectEntry::with_size(self.0, self.1)]
    }
}

impl IntoDuckDbObjects for &str {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        vec![ScandalObjectEntry::from(self)]
    }
}

impl IntoDuckDbObjects for String {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        vec![ScandalObjectEntry::from(self)]
    }
}

impl<T: Into<ScandalObjectEntry>> IntoDuckDbObjects for Vec<T> {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        self.into_iter().map(Into::into).collect()
    }
}

impl<T: Into<ScandalObjectEntry>, const N: usize> IntoDuckDbObjects for [T; N] {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        self.into_iter().map(Into::into).collect()
    }
}

impl IntoDuckDbObjects for &[ScandalObjectEntry] {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        self.to_vec()
    }
}

pub(crate) struct InspectedDuckDbTable {
    pub schema: SchemaRef,
    pub live_rows: u64,
    pub has_deletes: bool,
    pub table: Arc<DuckDbTableMeta>,
    pub meta_store: Arc<MetadataBlockStore>,
}

pub(crate) struct DuckDbFormatBridge;

impl DuckDbFormatBridge {
    /// Opens a `.duckdb` file (`DuckDbOpenOptions::s3()` on cloud `ObjectStore`, `DuckDbOpenOptions::new()`
    /// on local NVMe `pread`) and resolves `table_name` schema, surviving live rows, and cached metadata.
    pub(crate) async fn inspect_table(
        object_id: ObjectId,
        file_len: Option<u64>,
        table_name: &str,
        is_cloud: bool,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<InspectedDuckDbTable> {
        let _ = file_len;
        let opts = if is_cloud {
            DuckDbOpenOptions::s3()
        } else {
            DuckDbOpenOptions::new()
        };
        let db = DuckDbDatabase::open_with_options(object_id, opts, io).await?;
        let tbl = db.catalog().table(table_name).ok_or_else(|| {
            vortex_err!(
                "DuckDB table {table_name:?} not found in catalog (available: {:?})",
                db.catalog()
                    .tables
                    .iter()
                    .map(|t| format!("{}.{}", t.schema_name, t.table_name))
                    .collect::<Vec<_>>()
            )
        })?;
        let arrow_schema: Schema = session.arrow().to_arrow_schema(&tbl.struct_dtype)?;
        let live_rows = tbl.live_row_count();
        let has_deletes = tbl.has_deletes();
        Ok(InspectedDuckDbTable {
            schema: Arc::new(arrow_schema),
            live_rows,
            has_deletes,
            table: Arc::new(tbl.clone()),
            meta_store: Arc::clone(db.metadata_store()),
        })
    }

    /// Extracts exact non-null integer/date `(min, max)` bounds across all non-empty `RowGroup`s of
    /// `table` from `BaseStatistics` (`0` I/O, while pre-warming `table`'s segment cache).
    pub(crate) fn extract_col_int_bounds<F>(
        table: &DuckDbTableMeta,
        meta_store: &MetadataBlockStore,
        col_idx: usize,
        dt: &DataType,
        scalar_to_i64: F,
    ) -> Option<(i64, i64, u64)>
    where
        F: Fn(&Scalar, &DataType) -> Option<i64>,
    {
        let col_def = table.columns.get(col_idx)?;
        let mut lo_acc: Option<i64> = None;
        let mut hi_acc: Option<i64> = None;
        let mut null_sum = 0_u64;
        let mut saw_rg = false;

        for (rg_idx, rg) in table.row_groups.iter().enumerate() {
            if rg.tuple_count == 0 {
                continue;
            }
            saw_rg = true;
            let segs = table
                .load_column_segments(meta_store, rg_idx, col_idx)
                .ok()?;
            let data_stats = segs.data.extract_stats_vec();
            let validity_stats = segs.validity.extract_stats_vec();
            let st = DuckDbStats::merge_row_group_zone_stats(
                &data_stats,
                &validity_stats,
                rg.tuple_count,
                &col_def.vortex_dtype,
                false,
            )?;
            let nc = st.null_count?;
            null_sum = null_sum.saturating_add(nc);
            let lo = scalar_to_i64(st.min.as_ref()?, dt)?;
            let hi = scalar_to_i64(st.max.as_ref()?, dt)?;
            lo_acc = Some(lo_acc.map_or(lo, |c| c.min(lo)));
            hi_acc = Some(hi_acc.map_or(hi, |c| c.max(hi)));
        }

        if !saw_rg {
            return None;
        }
        Some((lo_acc?, hi_acc?, null_sum))
    }

    /// Builds a `scandal::Plan` from pre-cached `DuckDbTableMeta` + `MetadataBlockStore` (`0` I/O),
    /// pruning `RowGroup`s falsified by already-resolved open-time `DynamicFilterPhysicalExpr`
    /// conjuncts before any cloud S3 prefetch is staged!
    pub(crate) fn build_pruned_plan(
        object_id: ObjectId,
        table: &Arc<DuckDbTableMeta>,
        meta_store: &Arc<MetadataBlockStore>,
        static_conjuncts: &[CompiledConjunct],
        open_conjuncts: &[CompiledConjunct],
        has_open_dyn: bool,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<Plan>, u64)> {
        if !has_open_dyn || open_conjuncts.is_empty() {
            let plan = DuckDbPlanBuilder::new(object_id, Arc::clone(table), Arc::clone(meta_store))
                .with_lazy_row_groups(false)
                .build()?;
            return Ok((plan, 0));
        }

        let mut prune_ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut surviving = Vec::with_capacity(table.row_groups.len());
        let mut dyn_pruned = 0_u64;

        for (rg_idx, rg) in table.row_groups.iter().enumerate() {
            if rg.tuple_count == 0 {
                continue;
            }
            let evidence =
                DuckDbRowGroupEvidence::new(Arc::clone(table), Arc::clone(meta_store), rg_idx)
                    .with_object_id(object_id);
            let bounds = evidence.zone_bounds();
            let falsified_by_open = open_conjuncts.iter().any(|c| {
                c.falsify_proof.as_ref().is_some_and(|proof| {
                    matches!(
                        EvidenceEvaluator::eval_compiled_proof_now(
                            proof,
                            &evidence,
                            &bounds,
                            io,
                            &mut prune_ctx,
                        ),
                        Some(Ok(mask)) if !mask.is_empty() && mask.value(0)
                    )
                })
            });
            if falsified_by_open {
                let falsified_by_static = !static_conjuncts.is_empty()
                    && static_conjuncts.iter().any(|c| {
                        c.falsify_proof.as_ref().is_some_and(|proof| {
                            matches!(
                                EvidenceEvaluator::eval_compiled_proof_now(
                                    proof,
                                    &evidence,
                                    &bounds,
                                    io,
                                    &mut prune_ctx,
                                ),
                                Some(Ok(mask)) if !mask.is_empty() && mask.value(0)
                            )
                        })
                    });
                if falsified_by_static {
                    // Keep statically falsified RowGroups in `surviving` so `Scan` attributes
                    // `zones_pruned_static` accurately (`should_cloud_prefetch_all` is disabled
                    // whenever static conjuncts exist, so 0 data I/O is staged).
                    surviving.push(rg_idx);
                } else {
                    dyn_pruned += 1;
                }
            } else {
                surviving.push(rg_idx);
            }
        }

        let plan = DuckDbPlanBuilder::new(object_id, Arc::clone(table), Arc::clone(meta_store))
            .with_lazy_row_groups(false)
            .with_surviving_row_groups(surviving)
            .build()?;
        Ok((plan, dyn_pruned))
    }

    /// Builds an unpruned `scandal::Plan` from pre-cached `DuckDbTableMeta` + `MetadataBlockStore`.
    pub(crate) fn build_cached_plan(
        object_id: ObjectId,
        table: &Arc<DuckDbTableMeta>,
        meta_store: &Arc<MetadataBlockStore>,
    ) -> VortexResult<Arc<Plan>> {
        DuckDbPlanBuilder::new(object_id, Arc::clone(table), Arc::clone(meta_store))
            .with_lazy_row_groups(false)
            .build()
    }

    /// Opens a `.duckdb` file via `io` and lowers `table_name` into a pruned `scandal::Plan`.
    #[expect(clippy::too_many_arguments)]
    pub(crate) async fn open_table_plan(
        object_id: ObjectId,
        file_len: Option<u64>,
        table_name: &str,
        is_cloud: bool,
        static_conjuncts: &[CompiledConjunct],
        open_conjuncts: &[CompiledConjunct],
        has_open_dyn: bool,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<Plan>, u64)> {
        let inspected =
            Self::inspect_table(object_id, file_len, table_name, is_cloud, session, io).await?;
        Self::build_pruned_plan(
            object_id,
            &inspected.table,
            &inspected.meta_store,
            static_conjuncts,
            open_conjuncts,
            has_open_dyn,
            io,
        )
    }
}
