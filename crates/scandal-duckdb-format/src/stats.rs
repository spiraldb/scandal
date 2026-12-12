//! Sans-IO DuckDB RowGroup `EvidenceSource` (`BaseStatistics` zone pruning & 0-I/O aggregate folding).

use std::fmt;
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
use scandal::io::{IoScheduler, ObjectId};
use scandal::plan::{
    AggRequest, EvidenceCost, EvidenceSource, FieldId, FieldMaskOps, IoCx, ZoneBounds, ZoneMask,
};

use crate::catalog::{DuckDbColumnSegments, DuckDbStatsVecExt, DuckDbTableMeta};
use crate::deser::{MetaReadError, MetadataBlockStore};
use crate::header::DEFAULT_BLOCK_ALLOC_SIZE;
use crate::plan::{
    PendingMetaBatch, complete_meta_blocks_batch, fetch_and_insert_meta_blocks,
    submit_meta_blocks_sync,
};
use crate::types::DuckDbStats;

/// Per-RowGroup `EvidenceSource` backed by pre-fetched or lazily-loaded DuckDB `MetadataBlockStore` (`0` data-block I/O).
pub struct DuckDbRowGroupEvidence {
    object_id: Option<ObjectId>,
    table: Arc<DuckDbTableMeta>,
    meta_store: Arc<MetadataBlockStore>,
    row_group_idx: usize,
    rg_rows: u64,
    has_deletes: bool,
    bounds: ZoneBounds,
    col_cache: RwLock<FxHashMap<FieldId, Option<ZoneStats>>>,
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
            zone_len: rg_rows,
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
            col_cache: RwLock::new(FxHashMap::default()),
        }
    }

    /// Attaches `object_id` so deferred `PersistentColumnData` metadata blocks can be fetched on demand via `IoCx`.
    #[must_use]
    pub const fn with_object_id(mut self, object_id: ObjectId) -> Self {
        self.object_id = Some(object_id);
        self
    }

    fn merge_and_cache(&self, col: FieldId, segments: &DuckDbColumnSegments) -> Option<ZoneStats> {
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

    fn try_column_zone_stats_sync(&self, col: FieldId) -> Result<Option<ZoneStats>, MetaReadError> {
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
    pub fn column_zone_stats(&self, col: FieldId) -> VortexResult<Option<ZoneStats>> {
        self.try_column_zone_stats_sync(col).map_err(|e| match e {
            MetaReadError::NeedBlock(b) => {
                vortex_err!("Missing prefetched DuckDB metadata block {b}")
            }
            MetaReadError::Corrupt(err) => err,
        })
    }

    fn stage_or_resolve_zone_stats(
        &self,
        col: FieldId,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Result<Option<ZoneStats>, PendingMetaBatch>> {
        loop {
            match self.try_column_zone_stats_sync(col) {
                Ok(st) => return Ok(Ok(st)),
                Err(MetaReadError::Corrupt(err)) => return Err(err),
                Err(MetaReadError::NeedBlock(bid)) => {
                    let oid = self.object_id.ok_or_else(|| {
                        vortex_err!("Missing prefetched DuckDB metadata block {bid}")
                    })?;
                    let header = self.table.header_copy(&self.meta_store)?;
                    if let Some(pending) =
                        submit_meta_blocks_sync(oid, &header, &[bid], &self.meta_store, io)?
                    {
                        return Ok(Err(pending));
                    }
                }
            }
        }
    }

    async fn finish_pending_zone_stats(
        &self,
        col: FieldId,
        first_pending: PendingMetaBatch,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Option<ZoneStats>> {
        complete_meta_blocks_batch(first_pending, &self.meta_store).await?;
        let mut need = match self.try_column_zone_stats_sync(col) {
            Ok(st) => return Ok(st),
            Err(MetaReadError::NeedBlock(bid)) => bid,
            Err(MetaReadError::Corrupt(err)) => return Err(err),
        };
        let oid = self
            .object_id
            .ok_or_else(|| vortex_err!("Missing prefetched DuckDB metadata block {need}"))?;
        let header = self.table.header_copy(&self.meta_store)?;
        let sub_scope = scheduler.scope();
        let mut sub_sess = scheduler.session(&sub_scope);
        let mut sub_io = IoCx::new(&scheduler, &mut sub_sess, Some(&sub_scope));
        loop {
            fetch_and_insert_meta_blocks(oid, &header, &[need], &self.meta_store, &mut sub_io)
                .await?;
            match self.try_column_zone_stats_sync(col) {
                Ok(st) => return Ok(st),
                Err(MetaReadError::NeedBlock(next_bid)) => need = next_bid,
                Err(MetaReadError::Corrupt(err)) => return Err(err),
            }
        }
    }
}

impl EvidenceSource for DuckDbRowGroupEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn index_cost(&self, _predicate: &BoundExpression) -> Option<EvidenceCost> {
        None
    }

    fn evidence_cost(&self) -> EvidenceCost {
        if self.object_id.is_none() {
            return EvidenceCost::InMemory;
        }
        let Some(rg) = self.table.row_groups.get(self.row_group_idx) else {
            return EvidenceCost::InMemory;
        };
        let col_cache = self.col_cache.read();
        let mut missing_blocks = FxHashSet::default();
        for (col_idx, ptr) in rg.column_pointers.iter().enumerate() {
            if col_cache.contains_key(&FieldId(col_idx))
                || self
                    .table
                    .has_cached_column_segments(self.row_group_idx, col_idx)
            {
                continue;
            }
            let bid = ptr.block_id();
            if bid >= 0 && !self.meta_store.contains(bid) {
                missing_blocks.insert(bid);
            }
        }
        if missing_blocks.is_empty() {
            EvidenceCost::InMemory
        } else {
            let block_bytes = self
                .meta_store
                .header()
                .map_or(DEFAULT_BLOCK_ALLOC_SIZE, |h| h.active_db.block_alloc_size);
            let block_usize = usize::try_from(block_bytes).unwrap_or(usize::MAX);
            EvidenceCost::IoIndex {
                estimated_bytes: missing_blocks.len().saturating_mul(block_usize),
            }
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let Some(path) = FieldMaskOps::pure_field_path(input) else {
            return Box::pin(async { Ok(None) });
        };
        if path.parts().len() > 1 {
            return Box::pin(async { Ok(None) });
        }
        let Some(col) = FieldMaskOps::top_field_id(input) else {
            return Box::pin(async { Ok(None) });
        };
        let bounds = self.bounds.clone();
        let in_dt = input.dtype().clone();
        let agg = agg.clone();
        let stat_dt = stat_dtype.clone();

        match self.stage_or_resolve_zone_stats(col, io) {
            Ok(Ok(st)) => Box::pin(async move {
                if st.is_none() {
                    return Ok(None);
                }
                ZoneStats::bind_stat_array(&[st], &bounds, &in_dt, &agg, &stat_dt)
            }),
            Err(err) => Box::pin(async move { Err(err) }),
            Ok(Err(pending)) => {
                let scheduler = Arc::clone(io.scheduler());
                Box::pin(async move {
                    let st = self
                        .finish_pending_zone_stats(col, pending, scheduler)
                        .await?;
                    if st.is_none() {
                        return Ok(None);
                    }
                    ZoneStats::bind_stat_array(&[st], &bounds, &in_dt, &agg, &stat_dt)
                })
            }
        }
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let n = self.bounds.len();
        if n == 0 {
            return Box::pin(async { Ok(Vec::new()) });
        }
        let is_live = live_zones.live.first().copied().unwrap_or(false);
        if !is_live || self.has_deletes {
            return Box::pin(async move { Ok(vec![None; n]) });
        }
        if req.is_row_count() {
            let partial = req.try_satisfy_from_zone_stats(None, self.rg_rows, None);
            return Box::pin(async move { Ok(vec![partial]) });
        }
        let Some(path) = req.pure_field_path() else {
            return Box::pin(async move { Ok(vec![None; n]) });
        };
        if path.parts().len() > 1 {
            return Box::pin(async move { Ok(vec![None; n]) });
        }
        let Some(col) = req.top_field_id() else {
            return Box::pin(async move { Ok(vec![None; n]) });
        };
        let req_owned = req.clone();
        let rg_rows = self.rg_rows;

        match self.stage_or_resolve_zone_stats(col, io) {
            Ok(Ok(Some(st))) => {
                let partial = req_owned.try_satisfy_from_zone_stats(Some(&st), rg_rows, None);
                Box::pin(async move { Ok(vec![partial]) })
            }
            Ok(Ok(None)) => Box::pin(async move { Ok(vec![None; n]) }),
            Err(err) => Box::pin(async move { Err(err) }),
            Ok(Err(pending)) => {
                let scheduler = Arc::clone(io.scheduler());
                Box::pin(async move {
                    let Some(st) = self
                        .finish_pending_zone_stats(col, pending, scheduler)
                        .await?
                    else {
                        return Ok(vec![None; n]);
                    };
                    let partial = req_owned.try_satisfy_from_zone_stats(Some(&st), rg_rows, None);
                    Ok(vec![partial])
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_error::{VortexResult, vortex_err};

    use scandal::io::ObjectId;
    use scandal::plan::{EvidenceCost, EvidenceSource};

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
            column_pointers: vec![MetaBlockPointer::new(7, 0), MetaBlockPointer::new(7, 128)],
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

        // With `object_id` attached and block 7 absent from `store`, cost is `IoIndex { 262_144 }`.
        let ev = DuckDbRowGroupEvidence::new(Arc::clone(&table), Arc::clone(&store), 0)
            .with_object_id(ObjectId(1));
        assert_eq!(
            ev.evidence_cost(),
            EvidenceCost::IoIndex {
                estimated_bytes: usize::try_from(DEFAULT_BLOCK_ALLOC_SIZE).unwrap_or(0),
            }
        );

        // Once block 7 is loaded into `MetadataBlockStore`, cost drops to `EvidenceCost::InMemory`.
        store.insert(7, Bytes::from_static(&[0_u8; 16]));
        assert_eq!(ev.evidence_cost(), EvidenceCost::InMemory);
    }
}
