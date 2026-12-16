//! Sans-IO DuckDB RowGroup `ZoneSource` (`BaseStatistics` zone pruning & 0-I/O aggregate folding).

use std::fmt;
use std::ops::ControlFlow::{self, Break, Continue};
use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use scandal::compile::ZoneStats;
use scandal::io::ObjectId;
use scandal::plan::{
    AggRequest, ColumnSelection, EvidenceCost, FieldMaskOps, FieldOrdinal, IoContext,
    ResidentAggregates, ZoneBounds, ZoneSelection, ZoneSource,
};

use crate::catalog::{DuckDbColumnSegments, DuckDbStatsVecExt, DuckDbTableMeta};
use crate::deser::{MetaReadError, MetadataBlockStore};
use crate::header::DEFAULT_BLOCK_ALLOC_SIZE;
use crate::types::DuckDbStats;

/// Per-RowGroup `ZoneSource` backed by pre-fetched or lazily-loaded DuckDB `MetadataBlockStore` (`0` data-block I/O).
#[derive(Clone)]
pub struct DuckDbRowGroupEvidence {
    object_id: Option<ObjectId>,
    table: Arc<DuckDbTableMeta>,
    meta_store: Arc<MetadataBlockStore>,
    row_group_idx: usize,
    rg_rows: u64,
    has_deletes: bool,
    bounds: ZoneBounds,
    col_cache: Arc<RwLock<FxHashMap<FieldOrdinal, Option<ZoneStats>>>>,
}

impl fmt::Debug for DuckDbRowGroupEvidence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckDbRowGroupEvidence")
            .field("table", &self.table.table_name)
            .field("row_group_idx", &self.row_group_idx)
            .field("rg_rows", &self.rg_rows)
            .field("has_deletes", &self.has_deletes)
            .finish_non_exhaustive()
    }
}

impl DuckDbRowGroupEvidence {
    /// Creates a new `DuckDbRowGroupEvidence` for `row_group_idx` in `table`.
    #[must_use]
    pub fn new(
        table: Arc<DuckDbTableMeta>,
        meta_store: Arc<MetadataBlockStore>,
        row_group_idx: usize,
    ) -> Self {
        let rg = &table.row_groups[row_group_idx];
        let rg_rows = rg.tuple_count;
        let has_deletes = rg.deleted_rows.is_some();
        let bounds = ZoneBounds::Fixed {
            rows_per_zone: rg_rows,
            row_count: rg_rows,
        };
        Self {
            object_id: None,
            table,
            meta_store,
            row_group_idx,
            rg_rows,
            has_deletes,
            bounds,
            col_cache: Arc::default(),
        }
    }

    /// Attaches `object_id` so deferred `PersistentColumnData` metadata blocks can be fetched on demand via `IoContext`.
    #[must_use]
    pub const fn with_object_id(mut self, object_id: ObjectId) -> Self {
        self.object_id = Some(object_id);
        self
    }

    fn merge_and_cache(
        &self,
        col: FieldOrdinal,
        segments: &DuckDbColumnSegments,
    ) -> Option<ZoneStats> {
        let col_def = self.table.columns.get(col.0)?;
        let data_stats = segments.data.extract_stats_vec();
        let validity_stats = segments.validity.extract_stats_vec();
        let merged = DuckDbStats::merge_row_group_zone_stats(
            &data_stats,
            &validity_stats,
            self.rg_rows,
            &col_def.vortex_dtype,
            self.has_deletes,
        );
        let mut guard = self.col_cache.write();
        let entry = guard.entry(col).or_insert_with(|| merged.clone());
        entry.clone()
    }

    fn try_column_zone_stats_sync(
        &self,
        col: FieldOrdinal,
    ) -> Result<Option<ZoneStats>, MetaReadError> {
        if let Some(cached) = self.col_cache.read().get(&col) {
            return Ok(cached.clone());
        }
        if self.table.columns.get(col.0).is_none() {
            return Ok(None);
        }
        let segments =
            self.table
                .load_column_segments(&self.meta_store, self.row_group_idx, col.0)?;
        Ok(self.merge_and_cache(col, &segments))
    }

    /// Lazily parses `PersistentColumnData` for `col` ($O(1)$ per referenced column) from already-loaded metadata.
    pub fn column_zone_stats(&self, col: FieldOrdinal) -> VortexResult<Option<ZoneStats>> {
        self.try_column_zone_stats_sync(col).map_err(|e| match e {
            MetaReadError::NeedBlock(b) => {
                vortex_err!("Missing prefetched DuckDB metadata block {b}")
            }
            MetaReadError::Corrupt(err) => err,
        })
    }

    fn bind_resident(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
    ) -> VortexResult<Option<ArrayRef>> {
        let Some(col) = FieldMaskOps::physical_field(input, &self.table.struct_dtype) else {
            return Ok(None);
        };
        let Some(st) = self.column_zone_stats(col)? else {
            return Ok(None);
        };
        ZoneStats::bind_stat_array(&[Some(st)], &self.bounds, input.dtype(), agg, stat_dtype)
    }

    async fn ensure_segments(&self, col: FieldOrdinal, io: &mut IoContext<'_>) -> VortexResult<()> {
        if let Some(object) = self.object_id
            && !self.col_cache.read().contains_key(&col)
            && self.table.columns.get(col.0).is_some()
            && !self
                .table
                .has_cached_column_segments(self.row_group_idx, col.0)
        {
            self.table
                .resolve_columns(
                    &self.meta_store,
                    object,
                    self.row_group_idx,
                    Arc::from([col.0]),
                    io,
                )
                .await?;
        }
        Ok(())
    }

    /// A row group has a single zone. Resolve answers independent of
    /// column metadata before choosing resident or deferred acquisition.
    fn aggregate_input(
        &self,
        request: &AggRequest,
        live: &ZoneSelection,
    ) -> ControlFlow<Vec<Option<Scalar>>, FieldOrdinal> {
        let n = live.selected_count();
        if n == 0 || live.zone_count() != self.bounds.len() || self.has_deletes {
            return Break(vec![None; n]);
        }
        if request.is_row_count() {
            return Break(vec![request.try_satisfy_from_zone_stats(
                None,
                self.rg_rows,
                None,
            )]);
        }
        match request.physical_field(&self.table.struct_dtype) {
            Some(col) => Continue(col),
            None => Break(vec![None]),
        }
    }

    fn aggregate_column(
        &self,
        request: &AggRequest,
        stats: Option<&ZoneStats>,
    ) -> Vec<Option<Scalar>> {
        vec![request.try_satisfy_from_zone_stats(stats, self.rg_rows, None)]
    }
}

impl ZoneSource for DuckDbRowGroupEvidence {
    fn resident_aggregates(
        self: Arc<Self>,
        requests: &[AggRequest],
        live: &ZoneSelection,
    ) -> Option<ResidentAggregates> {
        let requests = requests.to_vec();
        let live = live.clone();
        Some(Box::new(move |_| {
            requests
                .iter()
                .map(|request| {
                    let col = match self.aggregate_input(request, &live) {
                        Break(answer) => return Ok(answer),
                        Continue(col) => col,
                    };
                    // A continuation may cross a block boundary, even when the
                    // first descriptor is resident. Decline only that answer.
                    let stats = match self.try_column_zone_stats_sync(col) {
                        Ok(stats) => stats,
                        Err(MetaReadError::NeedBlock(_)) => None,
                        Err(MetaReadError::Corrupt(error)) => return Err(error),
                    };
                    Ok(self.aggregate_column(request, stats.as_ref()))
                })
                .collect()
        }))
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.bounds.clone())
    }

    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn zone_stat_cost(&self) -> Option<EvidenceCost> {
        self.zone_stat_cost_for(&ColumnSelection::all())
    }

    fn zone_stat_cost_for(&self, columns: &ColumnSelection) -> Option<EvidenceCost> {
        if self.object_id.is_none() {
            return Some(EvidenceCost::InMemory);
        }
        let Some(rg) = self.table.row_groups.get(self.row_group_idx) else {
            return Some(EvidenceCost::InMemory);
        };
        let col_cache = self.col_cache.read();
        let mut missing_blocks = FxHashSet::default();
        let mut account = |col_idx: usize| {
            let Some(ptr) = rg.column_pointers.get(col_idx) else {
                return;
            };
            if !ptr.is_valid()
                || col_cache.contains_key(&FieldOrdinal(col_idx))
                || self
                    .table
                    .has_cached_column_segments(self.row_group_idx, col_idx)
            {
                return;
            }
            if !self.meta_store.is_resident_chain(*ptr) {
                missing_blocks.insert(ptr.block_id());
            }
        };
        if let Some(ids) = columns.indices() {
            ids.iter().for_each(|id| account(id.0));
        } else if let Some(masks) = columns.field_masks() {
            FieldMaskOps::resolve_struct_indices(&self.table.struct_dtype, masks)
                .into_iter()
                .for_each(account);
        } else {
            (0..rg.column_pointers.len()).for_each(account);
        }
        Some(if missing_blocks.is_empty() {
            EvidenceCost::InMemory
        } else {
            let block_bytes = self
                .meta_store
                .header()
                .map_or(DEFAULT_BLOCK_ALLOC_SIZE, |h| h.active_db.block_alloc_size);
            let block_usize = usize::try_from(block_bytes).unwrap_or(usize::MAX);
            EvidenceCost::RequiresIo {
                estimated_bytes: missing_blocks.len().saturating_mul(block_usize),
            }
        })
    }

    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        let Some(col) = FieldMaskOps::physical_field(input, &self.table.struct_dtype) else {
            return Box::pin(async { Ok(None) });
        };
        Box::pin(async move {
            self.ensure_segments(col, io).await?;
            let source = self.clone();
            let input = input.clone();
            let agg = agg.clone();
            let stat_dtype = stat_dtype.clone();
            io.compute(move |_| source.bind_resident(&input, &agg, &stat_dtype))
                .await
        })
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live_zones: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        let col = match self.aggregate_input(req, live_zones) {
            Break(answer) => return Box::pin(async move { Ok(answer) }),
            Continue(col) => col,
        };
        Box::pin(async move {
            self.ensure_segments(col, io).await?;
            let source = self.clone();
            let req = req.clone();
            io.compute(move |_| {
                let stats = source.column_zone_stats(col)?;
                Ok(source.aggregate_column(&req, stats.as_ref()))
            })
            .await
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_error::{VortexResult, vortex_err};

    use scandal::io::ObjectId;
    use scandal::plan::{ColumnSelection, EvidenceCost, FieldOrdinal, ZoneSource};

    use crate::catalog::{DuckDbColumnDef, DuckDbRowGroupMeta, DuckDbTableMeta};
    use crate::deser::{MetaBlockPointer, MetadataBlockStore};
    use crate::header::DEFAULT_BLOCK_ALLOC_SIZE;
    use crate::types::{DuckDbStatValue, DuckDbStats, DuckDbType};

    use super::DuckDbRowGroupEvidence;

    fn make_float_seg(has_null: bool, has_no_null: bool, min: f64, max: f64) -> DuckDbStats {
        DuckDbStats {
            has_null,
            has_no_null,
            distinct_count: 0,
            min_val: Some(DuckDbStatValue::F64(min)),
            max_val: Some(DuckDbStatValue::F64(max)),
            min_is_exact: true,
            max_is_exact: true,
            max_string_length: None,
        }
    }

    #[test]
    fn duckdb_float_zone_stats_derives_zero_nan_count_and_suppresses_nan_bounds() -> VortexResult<()>
    {
        let f64_dt = DType::Primitive(PType::F64, Nullability::Nullable);

        // 1. Finite float segments -> `nan_count == Some(0)` and `is_exact_constant()` works!
        let const_seg = make_float_seg(false, true, 12.5, 12.5);
        let const_zs =
            DuckDbStats::merge_row_group_zone_stats(&[const_seg], &[], 1024, &f64_dt, false)
                .ok_or_else(|| vortex_err!("constant float zone stats"))?;
        assert_eq!(const_zs.nan_count, Some(0));
        assert_eq!(const_zs.null_count, Some(0));
        assert!(
            const_zs.is_exact_constant(),
            "non-NaN constant float RowGroup must satisfy is_exact_constant()"
        );

        // 2. Segment containing `NaN` in `max_val` (DuckDB orders `NaN > +Inf`) -> bounds
        //    suppressed and `nan_count == None` so `NaN` rows are never dropped!
        let nan_seg = make_float_seg(false, true, 1.0, f64::NAN);
        let nan_zs = DuckDbStats::merge_row_group_zone_stats(&[nan_seg], &[], 1024, &f64_dt, false)
            .ok_or_else(|| vortex_err!("NaN float zone stats"))?;
        assert_eq!(nan_zs.min, None);
        assert_eq!(nan_zs.max, None);
        assert_eq!(nan_zs.nan_count, None);
        assert!(!nan_zs.is_exact);

        // 3. `+0.0` min widened to `-0.0` marks `is_exact = false` while keeping `nan_count = Some(0)`.
        let zero_seg = make_float_seg(false, true, 0.0, 0.0);
        let zero_zs =
            DuckDbStats::merge_row_group_zone_stats(&[zero_seg], &[], 1024, &f64_dt, false)
                .ok_or_else(|| vortex_err!("zero float zone stats"))?;
        assert_eq!(zero_zs.nan_count, Some(0));
        assert!(!zero_zs.is_exact);
        Ok(())
    }

    #[test]
    fn duckdb_row_group_evidence_reports_io_cost_for_deferred_metadata_blocks() {
        let col_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let struct_dt = DType::struct_(
            [("a", col_dt.clone()), ("b", col_dt.clone())],
            Nullability::NonNullable,
        );
        let cols = vec![
            DuckDbColumnDef {
                name: "a".to_string(),
                duckdb_type: DuckDbType::BigInt,
                nullable: false,
                vortex_dtype: col_dt.clone(),
            },
            DuckDbColumnDef {
                name: "b".to_string(),
                duckdb_type: DuckDbType::BigInt,
                nullable: false,
                vortex_dtype: col_dt,
            },
        ];
        // Both columns point into unloaded metadata block 7 (`256 KiB`), deduplicating to 1 block read.
        let rg = DuckDbRowGroupMeta {
            row_start: 0,
            tuple_count: 2048,
            column_pointers: vec![
                MetaBlockPointer::new(7, 0),
                MetaBlockPointer::new(7 | (1 << 56), 4087),
            ],
            delete_pointers: Vec::new(),
            deleted_rows: None,
        };
        let table = Arc::new(DuckDbTableMeta::from_parts(
            "main".to_string(),
            "t".to_string(),
            2048,
            2048,
            MetaBlockPointer::default(),
            cols,
            struct_dt,
            vec![rg],
        ));
        let store = Arc::new(MetadataBlockStore::new(4088));

        // With `object_id` attached and block 7 absent from `store`, cost is `RequiresIo { 262_144 }`.
        let ev = DuckDbRowGroupEvidence::new(Arc::clone(&table), Arc::clone(&store), 0)
            .with_object_id(ObjectId(1));
        assert_eq!(
            ev.zone_stat_cost(),
            Some(EvidenceCost::RequiresIo {
                estimated_bytes: usize::try_from(DEFAULT_BLOCK_ALLOC_SIZE).unwrap_or(0),
            })
        );

        // The second sub-block can continue into a cold block. Only the
        // first predicate is provably resident, despite sharing block 7.
        let mut block = vec![0xff; 4088 * 2];
        block[4088..4096].copy_from_slice(&8u64.to_le_bytes());
        store.insert(7, Bytes::from(block));
        assert_eq!(
            ev.zone_stat_cost_for(&ColumnSelection::from_indices(vec![FieldOrdinal(0)])),
            Some(EvidenceCost::InMemory)
        );
        assert!(matches!(
            ev.zone_stat_cost(),
            Some(EvidenceCost::RequiresIo { .. })
        ));

        // Once the continuation is resident, the nonterminal first link
        // no longer implies I/O. Pricing needs no descriptor parsing.
        store.insert(8, Bytes::from(vec![0xff; 4088]));
        assert_eq!(ev.zone_stat_cost(), Some(EvidenceCost::InMemory));
    }
}
