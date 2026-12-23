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
    AggRequest, BoundFieldExt, ColumnSelection, EvidenceCost, FieldMaskExt, FieldOrdinal,
    IoContext, ResidentAggregates, ZoneBounds, ZoneSelection, ZoneSource,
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
        let Some(col) = input.physical_field(&self.table.struct_dtype) else {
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
            masks
                .resolve_struct_indices(&self.table.struct_dtype)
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

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [scandal::plan::ZoneStatRequest<'a>],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        Box::pin(async move {
            let mut out = Vec::with_capacity(requests.len());
            for req in requests {
                let Some(col) = req.input.physical_field(&self.table.struct_dtype) else {
                    out.push(None);
                    continue;
                };
                self.ensure_segments(col, io).await?;
                let source = self.clone();
                let input = req.input.clone();
                let agg = req.agg.clone();
                let stat_dtype = req.stat_dtype.clone();
                out.push(
                    io.compute(move |_| source.bind_resident(&input, &agg, &stat_dtype))
                        .await?,
                );
            }
            Ok(out)
        })
    }

    fn eval_aggregates<'a>(
        &'a self,
        reqs: &'a [AggRequest],
        live_zones: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move {
            let mut out = Vec::with_capacity(reqs.len());
            for req in reqs {
                let col = match self.aggregate_input(req, live_zones) {
                    Break(answer) => {
                        out.push(answer);
                        continue;
                    }
                    Continue(col) => col,
                };
                self.ensure_segments(col, io).await?;
                let source = self.clone();
                let req = req.clone();
                out.push(
                    io.compute(move |_| {
                        let stats = source.column_zone_stats(col)?;
                        Ok(source.aggregate_column(&req, stats.as_ref()))
                    })
                    .await?,
                );
            }
            Ok(out)
        })
    }
}

#[cfg(test)]
mod tests;
