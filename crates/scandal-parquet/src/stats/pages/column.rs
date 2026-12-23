//! One page partition per physical leaf, shared across row-group windows, with lazy columnar
//! [`ZoneTable`] extraction for proofs (eliminating Columnar -> Scalar -> Columnar round-trips).

use std::iter;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use arrow_array::Array;
use arrow_schema::Field;
use parking_lot::RwLock;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::{ConstantArray, PrimitiveArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::stats::Stat;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBufferMut, BufferMut};
use vortex_error::{VortexResult, vortex_err};

use scandal::compile::ZoneStats;
use scandal::compile::evidence::{ZoneFacts, ZoneTable};
use scandal::plan::{FieldOrdinal, MetadataRequest, ZoneBounds, ZoneSource};

use super::{ParquetStatsExtractor, ParquetZoneSource};

/// Shared only by windows on the same immutable row group. The two
/// granularities are acquired independently, keyed by physical leaf.
#[derive(Clone, Debug, Default)]
pub(crate) struct RowGroupZoneCache(Arc<RwLock<FxHashMap<usize, LeafStats>>>);

#[derive(Debug, Default)]
struct LeafStats {
    footer: Option<Option<ZoneStats>>,
    pages: Option<Option<Arc<Pages>>>,
    page_ranges: Option<Option<Arc<[Range<u64>]>>>,
    column_table: Option<Option<Arc<ParquetColumnPageTable>>>,
}

#[derive(Debug)]
struct Pages {
    bounds: ZoneBounds,
    stats: Arc<[Option<ZoneStats>]>,
}

impl Pages {
    fn project(
        &self,
        window: &Range<u64>,
        input: &BoundExpression,
    ) -> VortexResult<Arc<ZoneFacts>> {
        let facts =
            ZoneFacts::shared_column(self.bounds.clone(), input.clone(), Arc::clone(&self.stats))?;
        let whole = self
            .bounds
            .zone_row_range(self.bounds.len().saturating_sub(1))
            .is_some_and(|last| window.start == 0 && window.end == last.end);
        Ok(Arc::new(if whole { facts } else { facts.window(window) }))
    }
}

/// Shared row-group-level lazy columnar page statistics for a single physical leaf.
///
/// Extracts ONLY the requested statistic column (`Min`, `Max`, `NullCount`, or `NanCount`) on
/// demand directly as a Vortex `ArrayRef`, avoiding per-page `Scalar` materialization.
#[derive(Debug)]
struct ParquetColumnPageTable {
    parent: Arc<ParquetZoneSource>,
    leaf: usize,
    field: Arc<Field>,
    dtype: DType,
    ranges: Arc<[Range<u64>]>,
    /// Lazy cached proof columns: `[0]=Min, [1]=Max, [2]=NullCount, [3]=NanCount`.
    proofs: [OnceLock<Option<ArrayRef>>; 4],
    /// Lazy cached full-RG per-page `ZoneStats` (only materialized if scalar fallback runs).
    stats: OnceLock<Arc<[Option<ZoneStats>]>>,
}

impl ParquetColumnPageTable {
    fn new(
        parent: Arc<ParquetZoneSource>,
        leaf: usize,
        field: Arc<Field>,
        dtype: DType,
        ranges: Arc<[Range<u64>]>,
    ) -> Self {
        Self {
            parent,
            leaf,
            field,
            dtype,
            ranges,
            proofs: [const { OnceLock::new() }; 4],
            stats: OnceLock::new(),
        }
    }

    fn proof_index(agg: &AggregateFnRef) -> Option<usize> {
        match Stat::from_aggregate_fn(agg)? {
            Stat::Min => Some(0),
            Stat::Max => Some(1),
            Stat::NullCount => Some(2),
            Stat::NaNCount => Some(3),
            _ => None,
        }
    }

    fn full_proof_column(
        &self,
        index: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if let Some(hit) = self.proofs[index].get() {
            return Ok(hit.clone());
        }
        let col = self.compute_full_proof_column(index, ctx)?;
        Ok(self.proofs[index].get_or_init(|| col).clone())
    }

    fn compute_full_proof_column(
        &self,
        index: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let Some(page_index) = self.parent.page_index() else {
            return Ok(None);
        };
        let metadata = &self.parent.metadata;
        let parquet_schema = metadata.file_metadata().schema_descr();
        let col_descr = parquet_schema.column(self.leaf);
        let Some(col_idx_meta) = page_index.column_index(self.parent.row_group_idx, self.leaf)
        else {
            return Ok(None);
        };
        let num_pages = self.ranges.len();
        if usize::try_from(col_idx_meta.num_pages()).ok() != Some(num_pages) {
            return Ok(None);
        }

        let is_float = ParquetStatsExtractor::is_float_column(col_descr.as_ref());
        let order_sound = ParquetStatsExtractor::is_column_order_sound(
            col_descr.as_ref(),
            Some(metadata.file_metadata().column_order(self.leaf)),
        );
        let page_type_untruncated =
            ParquetStatsExtractor::is_page_type_untruncated(col_descr.as_ref());
        let rg_slice = [self.parent.row_group_idx];

        match index {
            0 | 1 => {
                let is_max = index == 1;
                // Truncated variable-width `Max` requires prefix-incrementing (`ZoneStats::from_raw_bounds`),
                // so decline columnar Max on truncated types and let `stats()` handle it soundly.
                if is_max && !page_type_untruncated {
                    return Ok(None);
                }
                let nullable_dt = self.dtype.as_nullable();
                if !order_sound {
                    return Ok(Some(
                        ConstantArray::new(Scalar::null(nullable_dt), num_pages).into_array(),
                    ));
                }
                let converter = StatisticsConverter::from_column_index(
                    self.leaf,
                    self.field.as_ref(),
                    parquet_schema,
                )
                .map_err(|e| vortex_err!("{e}"))?
                .with_missing_null_counts_as_zero(false)
                .with_column_orders(metadata.file_metadata().column_orders().map(Vec::as_slice));

                let arrow_col = if is_max {
                    converter
                        .data_page_maxes(page_index.as_ref(), rg_slice.iter())
                        .map_err(|e| vortex_err!("{e}"))?
                } else {
                    converter
                        .data_page_mins(page_index.as_ref(), rg_slice.iter())
                        .map_err(|e| vortex_err!("{e}"))?
                };
                if arrow_col.len() != num_pages {
                    return Ok(None);
                }

                // For floats, check whether the opposite bound has NaN (to match
                // `extract_page_stats_for_leaf_with_index` rejecting both bounds if either is NaN)
                // and widen signed zeros (`+0.0 -> -0.0` for Min, `-0.0 -> +0.0` for Max).
                if is_float {
                    let peer_arrow = if is_max {
                        converter
                            .data_page_mins(page_index.as_ref(), rg_slice.iter())
                            .map_err(|e| vortex_err!("{e}"))?
                    } else {
                        converter
                            .data_page_maxes(page_index.as_ref(), rg_slice.iter())
                            .map_err(|e| vortex_err!("{e}"))?
                    };
                    let mut invalid = vec![false; num_pages];
                    for (p, inv) in invalid.iter_mut().enumerate() {
                        *inv = col_idx_meta.is_null_page(p)
                            || arrow_col.is_null(p)
                            || peer_arrow.is_null(p);
                    }
                    let peer_vx = ParquetStatsExtractor::import_stat_bounds_array(
                        peer_arrow,
                        self.field.as_ref(),
                        &self.parent.session,
                    )?;
                    let peer_canon = peer_vx.execute::<vortex_array::Canonical>(ctx)?;
                    if let vortex_array::Canonical::Primitive(prim) = peer_canon {
                        match prim.ptype() {
                            vortex_array::dtype::PType::F32 => {
                                for (p, &v) in prim.as_slice::<f32>().iter().enumerate() {
                                    if v.is_nan() {
                                        invalid[p] = true;
                                    }
                                }
                            }
                            vortex_array::dtype::PType::F64 => {
                                for (p, &v) in prim.as_slice::<f64>().iter().enumerate() {
                                    if v.is_nan() {
                                        invalid[p] = true;
                                    }
                                }
                            }
                            _ => return Ok(None),
                        }
                    } else {
                        return Ok(None);
                    }
                    let vx = ParquetStatsExtractor::import_stat_bounds_array(
                        arrow_col,
                        self.field.as_ref(),
                        &self.parent.session,
                    )?;
                    let norm = ParquetStatsExtractor::normalize_float_bound_column(
                        vx, is_max, &invalid, ctx,
                    )?;
                    return Ok(Some(if norm.dtype() == &nullable_dt {
                        norm
                    } else {
                        norm.cast(nullable_dt)?
                    }));
                }

                // Non-float: if any all-null page had a non-null entry in Arrow stats, null it out.
                let any_null_page_conflict =
                    (0..num_pages).any(|p| col_idx_meta.is_null_page(p) && !arrow_col.is_null(p));
                if any_null_page_conflict {
                    return Ok(None);
                }
                let vx = ParquetStatsExtractor::import_stat_bounds_array(
                    arrow_col,
                    self.field.as_ref(),
                    &self.parent.session,
                )?;
                let col = if vx.dtype() == &nullable_dt {
                    vx
                } else {
                    vx.cast(nullable_dt)?
                };
                Ok(Some(col))
            }
            2 => {
                // NullCount
                if !self.dtype.is_nullable() || col_descr.max_def_level() == 0 {
                    return Ok(Some(
                        ConstantArray::new(
                            Scalar::primitive(0u64, Nullability::Nullable),
                            num_pages,
                        )
                        .into_array(),
                    ));
                }
                let converter = StatisticsConverter::from_column_index(
                    self.leaf,
                    self.field.as_ref(),
                    parquet_schema,
                )
                .map_err(|e| vortex_err!("{e}"))?
                .with_missing_null_counts_as_zero(false);
                let null_counts = converter
                    .data_page_null_counts(page_index.as_ref(), rg_slice.iter())
                    .map_err(|e| vortex_err!("{e}"))?;
                let mut vals = BufferMut::<u64>::with_capacity(num_pages);
                let mut valid = BitBufferMut::new_unset(num_pages);
                for (p, range) in self.ranges.iter().enumerate() {
                    if col_idx_meta.is_null_page(p) {
                        vals.push(range.end.saturating_sub(range.start));
                        valid.set(p);
                    } else if p < null_counts.len() && !null_counts.is_null(p) {
                        vals.push(null_counts.value(p));
                        valid.set(p);
                    } else {
                        vals.push(0);
                    }
                }
                Ok(Some(
                    PrimitiveArray::new(vals.freeze(), Validity::from(valid.freeze())).into_array(),
                ))
            }
            _ => {
                // NanCount
                if !is_float {
                    return Ok(Some(
                        ConstantArray::new(
                            Scalar::primitive(0u64, Nullability::Nullable),
                            num_pages,
                        )
                        .into_array(),
                    ));
                }
                let converter = StatisticsConverter::from_column_index(
                    self.leaf,
                    self.field.as_ref(),
                    parquet_schema,
                )
                .map_err(|e| vortex_err!("{e}"))?
                .with_missing_null_counts_as_zero(false);
                let nan_counts = converter
                    .data_page_nan_counts(page_index.as_ref(), rg_slice.iter())
                    .map_err(|e| vortex_err!("{e}"))?;
                let mut vals = BufferMut::<u64>::with_capacity(num_pages);
                let mut valid = BitBufferMut::new_unset(num_pages);
                for p in 0..num_pages {
                    if p < nan_counts.len() && !nan_counts.is_null(p) {
                        vals.push(nan_counts.value(p));
                        valid.set(p);
                    } else {
                        vals.push(0);
                    }
                }
                Ok(Some(
                    PrimitiveArray::new(vals.freeze(), Validity::from(valid.freeze())).into_array(),
                ))
            }
        }
    }

    fn full_stats(&self) -> VortexResult<&Arc<[Option<ZoneStats>]>> {
        if let Some(s) = self.stats.get() {
            return Ok(s);
        }
        let stats: Arc<[Option<ZoneStats>]> =
            if let Some(pages) = self.parent.pages(self.leaf, &self.field)? {
                Arc::clone(&pages.stats)
            } else {
                vec![None; self.ranges.len()].into()
            };
        Ok(self.stats.get_or_init(|| stats))
    }
}

/// Windowed view of [`ParquetColumnPageTable`] implementing [`ZoneTable`] with exact clipped-edge
/// projection for `NullCount` / `NanCount` and zero-copy slicing for `Min` / `Max`.
struct WindowedParquetPageTable {
    table: Arc<ParquetColumnPageTable>,
    window: Range<u64>,
    page_slice: Range<usize>,
}

impl WindowedParquetPageTable {
    fn is_whole_rg(&self) -> bool {
        self.page_slice.start == 0
            && self.page_slice.end == self.table.ranges.len()
            && self.window.start == 0
            && self
                .table
                .ranges
                .last()
                .is_some_and(|r| self.window.end == r.end)
    }

    fn edge_clipped(&self, local_idx: usize) -> Option<(u64, u64)> {
        let orig = &self.table.ranges[self.page_slice.start + local_idx];
        let lo = orig.start.max(self.window.start);
        let hi = orig.end.min(self.window.end);
        let full_len = orig.end.saturating_sub(orig.start);
        let clip_len = hi.saturating_sub(lo);
        (clip_len < full_len).then_some((clip_len, full_len))
    }
}

impl ZoneTable for WindowedParquetPageTable {
    fn zones(&self) -> usize {
        self.page_slice.len()
    }

    fn stats(&self, _ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<ZoneStats>]>> {
        let full = self.table.full_stats()?;
        if self.is_whole_rg() {
            return Ok(Arc::clone(full));
        }
        let mut out = Vec::with_capacity(self.page_slice.len());
        for (local_i, p) in self.page_slice.clone().enumerate() {
            let stat = full[p].as_ref().map(|s| {
                if let Some((clip_len, full_len)) = self.edge_clipped(local_i) {
                    s.project_to_subrange(clip_len, full_len)
                } else {
                    s.clone()
                }
            });
            out.push(stat);
        }
        Ok(out.into())
    }

    fn proof_column(
        &self,
        agg: &AggregateFnRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let Some(index) = ParquetColumnPageTable::proof_index(agg) else {
            return Ok(None);
        };
        let Some(full) = self.table.full_proof_column(index, ctx)? else {
            return Ok(None);
        };
        if self.is_whole_rg() {
            return Ok(Some(full));
        }
        let sliced = full.slice(self.page_slice.clone())?;
        // For Min/Max, directional bounds stay valid on clipped subranges!
        if index <= 1 {
            return Ok(Some(sliced));
        }
        // For NullCount / NanCount, adjust at-most-2 clipped edge pages (first & last).
        let n = self.page_slice.len();
        if n == 0 {
            return Ok(Some(sliced));
        }
        let first_clip = self.edge_clipped(0);
        let last_clip = if n > 1 {
            self.edge_clipped(n - 1)
        } else {
            None
        };
        if first_clip.is_none() && last_clip.is_none() {
            return Ok(Some(sliced));
        }
        // Constant 0 NullCount (required column) or NanCount (non-float) stays constant 0 across any subrange.
        if index >= 2 && sliced.as_opt::<vortex_array::arrays::Constant>().is_some() {
            return Ok(Some(sliced));
        }
        let prim = sliced.execute::<PrimitiveArray>(ctx)?;
        let src = prim.as_slice::<u64>();
        let src_mask = prim.as_ref().validity()?.execute_mask(prim.len(), ctx)?;
        let mut vals = BufferMut::<u64>::with_capacity(n);
        let mut valid = BitBufferMut::new_unset(n);
        for (i, &v) in src.iter().enumerate() {
            let is_v = src_mask.value(i);
            let clip = if i == 0 {
                first_clip
            } else if i == n - 1 {
                last_clip
            } else {
                None
            };
            match (is_v, clip) {
                (false, _) => vals.push(0),
                (true, None) => {
                    vals.push(v);
                    valid.set(i);
                }
                (true, Some((clip_len, full_len))) => {
                    if v == 0 {
                        vals.push(0);
                        valid.set(i);
                    } else if index == 2 && v == full_len {
                        vals.push(clip_len);
                        valid.set(i);
                    } else {
                        vals.push(0);
                    }
                }
            }
        }
        Ok(Some(
            PrimitiveArray::new(vals.freeze(), Validity::from(valid.freeze())).into_array(),
        ))
    }
}

impl ParquetZoneSource {
    /// Computes page row ranges strictly from `OffsetIndex` (never decodes `ColumnIndex` stats).
    pub(super) fn offset_page_ranges(&self, leaf: usize) -> Option<Arc<[Range<u64>]>> {
        if let Some(hit) = self
            .shared_cache
            .0
            .read()
            .get(&leaf)
            .and_then(|e| e.page_ranges.clone())
        {
            return hit;
        }
        let computed = self
            .page_index()
            .and_then(|pi| pi.offset_index(self.row_group_idx, leaf))
            .and_then(|oi| ParquetStatsExtractor::compute_page_row_ranges(oi, self.rg_rows));
        let mut cache = self.shared_cache.0.write();
        cache
            .entry(leaf)
            .or_default()
            .page_ranges
            .get_or_insert(computed)
            .clone()
    }

    fn column_page_table(
        self: &Arc<Self>,
        leaf: usize,
        field: &Arc<Field>,
        dtype: &DType,
    ) -> Option<Arc<ParquetColumnPageTable>> {
        if let Some(hit) = self
            .shared_cache
            .0
            .read()
            .get(&leaf)
            .and_then(|e| e.column_table.clone())
        {
            return hit;
        }
        let table = self.offset_page_ranges(leaf).and_then(|ranges| {
            let pi = self.page_index()?;
            let col_idx = pi.column_index(self.row_group_idx, leaf)?;
            if usize::try_from(col_idx.num_pages()).ok() != Some(ranges.len()) {
                return None;
            }
            Some(Arc::new(ParquetColumnPageTable::new(
                Arc::clone(self),
                leaf,
                Arc::clone(field),
                dtype.clone(),
                ranges,
            )))
        });
        let mut cache = self.shared_cache.0.write();
        cache
            .entry(leaf)
            .or_default()
            .column_table
            .get_or_insert(table)
            .clone()
    }

    fn cached_column_page_table(&self, leaf: usize) -> Option<Arc<ParquetColumnPageTable>> {
        self.shared_cache
            .0
            .try_read()?
            .get(&leaf)?
            .column_table
            .clone()?
    }

    fn pages(&self, leaf: usize, field: &Field) -> VortexResult<Option<Arc<Pages>>> {
        if let Some(hit) = self
            .shared_cache
            .0
            .read()
            .get(&leaf)
            .and_then(|e| e.pages.clone())
        {
            return Ok(hit);
        }
        let pages = ParquetStatsExtractor::extract_page_stats_for_leaf_with_index(
            &self.metadata,
            self.page_index(),
            self.row_group_idx,
            leaf,
            field,
            &self.session,
        )?
        .map(|(ranges, stats)| {
            Arc::new(Pages {
                bounds: ZoneBounds::Ragged(ranges),
                stats: stats.into_iter().map(Some).collect(),
            })
        });
        let mut cache = self.shared_cache.0.write();
        Ok(cache
            .entry(leaf)
            .or_default()
            .pages
            .get_or_insert(pages)
            .clone())
    }

    pub(crate) fn page_facts(
        &self,
        input: &BoundExpression,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some((leaf, field)) = self.resolve_stat_leaf(input)? else {
            return Ok(None);
        };
        let Some(pages) = self.pages(leaf, &field)? else {
            return Ok(None);
        };
        pages.project(&self.window, input).map(Some)
    }

    fn cached_pages(&self, leaf: usize) -> Option<Arc<Pages>> {
        self.shared_cache.0.try_read()?.get(&leaf)?.pages.clone()?
    }

    pub(super) fn cached_footer(&self, leaf: usize) -> Option<ZoneStats> {
        if let Some(open) = &self.open_rg_stats
            && let Some(stat) = open
                .get(&leaf)
                .and_then(|v| v.get(self.row_group_idx))
                .and_then(Clone::clone)
        {
            return Some(stat.project_to_subrange(self.rows(), self.rg_rows));
        }
        let stat = self
            .shared_cache
            .0
            .try_read()?
            .get(&leaf)?
            .footer
            .clone()??;
        Some(stat.project_to_subrange(self.rows(), self.rg_rows))
    }

    pub(super) fn footer(&self, leaf: usize, field: &Field) -> VortexResult<Option<ZoneStats>> {
        if let Some(open) = &self.open_rg_stats
            && let Some(by_rg) = open.get(&leaf)
            && let Some(stat) = by_rg.get(self.row_group_idx)
        {
            return Ok(stat
                .as_ref()
                .map(|s| s.project_to_subrange(self.rows(), self.rg_rows)));
        }
        let cached = self
            .shared_cache
            .0
            .read()
            .get(&leaf)
            .and_then(|e| e.footer.clone());
        let stat = if let Some(hit) = cached {
            hit
        } else {
            let stat = self.extract_single_rg_stat_for_leaf(leaf, field)?;
            let mut cache = self.shared_cache.0.write();
            cache
                .entry(leaf)
                .or_default()
                .footer
                .get_or_insert(stat)
                .clone()
        };
        Ok(stat.map(|s| s.project_to_subrange(self.rows(), self.rg_rows)))
    }

    fn extract_single_rg_stat_for_leaf(
        &self,
        leaf_idx: usize,
        arrow_field: &Field,
    ) -> VortexResult<Option<ZoneStats>> {
        let Some(mut stats) = ParquetStatsExtractor::extract_leaf_row_group_stats(
            &self.metadata,
            leaf_idx,
            arrow_field,
            &self.session,
            iter::once(self.metadata.row_group(self.row_group_idx)),
        )?
        else {
            return Ok(None);
        };
        stats.next().transpose()
    }
}

/// Bound around the decoded field, including dictionary decoding. A page
/// describes neither the dictionary's value table nor its integer codes.
#[derive(Clone, Debug)]
pub struct ParquetColumnZoneSource {
    parent: Arc<ParquetZoneSource>,
    leaf: usize,
    field: Arc<Field>,
    dtype: DType,
    bounds: Arc<OnceLock<ZoneBounds>>,
    facts: Arc<OnceLock<Arc<ZoneFacts>>>,
}

impl ParquetColumnZoneSource {
    pub fn new(parent: Arc<ParquetZoneSource>, col: FieldOrdinal) -> Option<Self> {
        let schema = &parent.schema_map;
        let (leaf, field) = ParquetStatsExtractor::single_leaf(schema, col)?;
        let dtype = schema
            .vortex_dtype()
            .as_struct_fields_opt()?
            .field_by_index(col.0)?;
        let index = parent.page_index()?;
        index.column_index(parent.row_group_idx, leaf)?;
        index.offset_index(parent.row_group_idx, leaf)?;
        Some(Self::bind(
            Arc::clone(&parent),
            leaf,
            Arc::clone(field),
            dtype,
        ))
    }

    pub(crate) fn for_input(
        parent: &Arc<ParquetZoneSource>,
        input: &BoundExpression,
        rows: u64,
    ) -> Option<Self> {
        if rows != parent.rows() {
            return None;
        }
        let (leaf, field) = parent.resolve_stat_leaf(input).ok()??;
        Some(Self::bind(
            Arc::clone(parent),
            leaf,
            field,
            input.dtype().clone(),
        ))
    }

    fn bind(parent: Arc<ParquetZoneSource>, leaf: usize, field: Arc<Field>, dtype: DType) -> Self {
        Self {
            parent,
            leaf,
            field,
            dtype,
            bounds: Arc::default(),
            facts: Arc::default(),
        }
    }

    /// Computes page bounds strictly from `OffsetIndex` when a matching `ColumnIndex` exists
    /// (without decoding `ColumnIndex` statistics!), falling back to the parent row-group bounds
    /// when this leaf has no `ColumnIndex` (matching `resident_zone_facts`).
    fn compute_bounds(&self) -> ZoneBounds {
        if let Some(pi) = self.parent.page_index()
            && let Some(col_idx) = pi.column_index(self.parent.row_group_idx, self.leaf)
            && let Some(ranges) = self.parent.offset_page_ranges(self.leaf)
            && usize::try_from(col_idx.num_pages()).ok() == Some(ranges.len())
        {
            let full = ZoneBounds::Ragged(ranges);
            let window = &self.parent.window;
            let whole = window.start == 0 && window.end == self.parent.rg_rows;
            if whole {
                return full;
            }
            return full.window(window);
        }
        self.parent.zone_bounds()
    }

    fn facts(&self, cached_only: bool) -> VortexResult<Option<&Arc<ZoneFacts>>> {
        if let Some(facts) = self.facts.get() {
            return Ok(Some(facts));
        }
        let pages = if cached_only {
            self.parent.cached_pages(self.leaf)
        } else {
            self.parent.pages(self.leaf, &self.field)?
        };
        let input = BoundExpression::new_root(self.dtype.clone());
        let facts = if let Some(pages) = pages {
            pages.project(&self.parent.window, &input)?
        } else {
            // A peer may have finer cuts. Its proof can still use this
            // column's row-group bounds over the same physical window.
            if cached_only {
                return Ok(None);
            }
            let Some(stat) = self.parent.footer(self.leaf, &self.field)? else {
                return Ok(None);
            };
            Arc::new(ZoneFacts::column(
                self.parent.zone_bounds(),
                input,
                vec![Some(stat)],
            )?)
        };
        Ok(Some(self.facts.get_or_init(|| facts)))
    }
}

impl ZoneSource for ParquetColumnZoneSource {
    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.bounds.get_or_init(|| self.compute_bounds()).clone())
    }

    fn resident_snapshot(&self) -> Option<Arc<dyn ZoneSource>> {
        Some(Arc::new(self.clone()))
    }

    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.get_or_init(|| self.compute_bounds()).clone()
    }

    fn resident_zone_table(
        &self,
        input: &BoundExpression,
    ) -> VortexResult<Option<Arc<dyn ZoneTable>>> {
        if !input.is_root() || input.dtype() != &self.dtype {
            return Ok(None);
        }
        let Some(table) = self
            .parent
            .column_page_table(self.leaf, &self.field, &self.dtype)
        else {
            return Ok(None);
        };
        let full = ZoneBounds::Ragged(Arc::clone(&table.ranges));
        let page_slice = full.overlapping(self.parent.window.clone());
        Ok(Some(Arc::new(WindowedParquetPageTable {
            table,
            window: self.parent.window.clone(),
            page_slice,
        })))
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))));
        };
        if !input.is_root() || input.dtype() != &self.dtype {
            return Ok(None);
        }
        Ok(self.facts(false)?.cloned())
    }

    fn requires_fine_zones(&self) -> bool {
        self.zone_bounds().len() > 1
    }

    fn zone_ranking_hints(
        &self,
        request: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        if let Some(facts) = self.facts(true).ok().flatten() {
            return facts.zone_ranking_hints(request, facts.bounds(), zones);
        }
        let MetadataRequest::Bound(bound) = request else {
            return None;
        };
        if !bound.input.is_root() || bound.input.dtype() != &self.dtype {
            return None;
        }
        let table = self.parent.cached_column_page_table(self.leaf)?;
        let col = table.proofs[usize::from(bound.upper)].get()?.as_ref()?;
        let full = ZoneBounds::Ragged(Arc::clone(&table.ranges));
        let page_slice = full.overlapping(self.parent.window.clone());
        let mut ctx = vortex_array::ExecutionCtx::new(self.parent.session.clone());
        Some(
            zones
                .iter()
                .map(|&z| {
                    let p = page_slice.start.checked_add(z)?;
                    if p >= page_slice.end {
                        return None;
                    }
                    let s = col.execute_scalar(p, &mut ctx).ok()?;
                    (!s.is_null()).then_some(s)
                })
                .collect(),
        )
    }
}
