//! Lazy field plans and physical previews for one row-group window.
mod lowering;
use crate::dictionary::DictionaryPolicy;
use crate::metadata::ParquetRangeSlicer;
use crate::pages::{PageRangePlanner, ParquetPageDecoder};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::cache::PlanCacheIdentity;
use scandal::io::{FetchPriority, IoIntent, IoRequest};
use scandal::plan::{
    ColumnSelection, FieldMask, FieldMaskExt, FieldOrdinal, FieldSource, LeafNode, Plan,
    ReadPreview, RowSet, SeekGranularity, SplitAdvice,
};
use std::ops::Range;
use std::sync::Arc;
use vortex_array::dtype::{DType, FieldNames, StructFields};
use vortex_error::{VortexResult, vortex_err};

use super::{ParquetRowGroupShared, parquet_column_split_advice};

/// Lazy $O(K)$ `FieldSource` over a Parquet RowGroup (or page-aligned window `[start..end)`).
///
/// Unprojected columns are **never** allocated or lowered (`S2` 10,000-column guarantee!).
pub struct ParquetRowGroupFieldSource {
    shared: Arc<ParquetRowGroupShared>,
    window_range: Range<u64>,
    seek: Option<SeekGranularity>,
    sorted_key_col: Option<FieldOrdinal>,
    dictionary_policy: DictionaryPolicy,
    zone_source: Option<Arc<crate::stats::ParquetZoneSource>>,
    cached_fields: RwLock<FxHashMap<usize, Arc<Plan>>>,
}

impl std::fmt::Debug for ParquetRowGroupFieldSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetRowGroupFieldSource")
            .field("row_group_idx", &self.shared.row_group_idx)
            .field("window_range", &self.window_range)
            .field("num_roots", &self.shared.schema_map.num_roots())
            .finish_non_exhaustive()
    }
}

impl ParquetRowGroupFieldSource {
    /// Creates a new lazy $O(K)$ `ParquetRowGroupFieldSource` from shared RowGroup state.
    #[must_use]
    pub fn from_shared(shared: Arc<ParquetRowGroupShared>, window_range: Range<u64>) -> Self {
        Self {
            shared,
            window_range,
            seek: None,
            sorted_key_col: None,
            dictionary_policy: DictionaryPolicy::Only(ColumnSelection::all()),
            zone_source: None,
            cached_fields: RwLock::new(FxHashMap::default()),
        }
    }

    pub(crate) fn with_seek_hint(mut self, seek: SeekGranularity) -> Self {
        self.seek = Some(seek);
        self
    }

    /// Marks `key_col` as a sorted `SortedProbe` probe key so it lowers directly to
    /// [`crate::ParquetColumnChunk`] (`LeafNode::probe_sorted`) even when 100% dictionary-encoded.
    #[must_use]
    pub const fn with_sorted_key_col(mut self, key_col: Option<FieldOrdinal>) -> Self {
        self.sorted_key_col = key_col;
        self
    }

    /// Restrict dictionary lowering to the given columns. Without a mask,
    /// standalone plans retain all eligible dictionaries.
    #[must_use]
    pub fn with_dict_pushdown_cols(mut self, cols: Option<ColumnSelection>) -> Self {
        self.dictionary_policy = DictionaryPolicy::Only(cols.unwrap_or_else(ColumnSelection::all));
        self
    }

    pub(crate) fn with_dictionary_policy(mut self, policy: DictionaryPolicy) -> Self {
        self.dictionary_policy = policy;
        self
    }

    pub(crate) fn with_zone_source(
        mut self,
        source: Option<Arc<crate::ParquetZoneSource>>,
    ) -> Self {
        self.zone_source = source;
        self
    }

    /// Helper constructs projected `StructFields` when needed.
    pub fn projected_dtype(&self, cols: &ColumnSelection) -> VortexResult<DType> {
        let DType::Struct(sf, nullability) = self.shared.schema_map.vortex_dtype() else {
            return Ok(self.shared.schema_map.vortex_dtype().clone());
        };
        let Some(ids) = cols.indices() else {
            return Ok(self.shared.schema_map.vortex_dtype().clone());
        };
        let mut names = Vec::with_capacity(ids.len());
        let mut types = Vec::with_capacity(ids.len());
        for &id in ids {
            let name = sf
                .field_name(id.0)
                .cloned()
                .ok_or_else(|| vortex_err!("FieldOrdinal({}) out of bounds", id.0))?;
            let dt = sf
                .field_by_index(id.0)
                .ok_or_else(|| vortex_err!("FieldOrdinal({}) out of bounds", id.0))?;
            names.push(name);
            types.push(dt);
        }
        let field_names: FieldNames = names.into_iter().collect();
        Ok(DType::Struct(
            StructFields::new(field_names, types),
            *nullability,
        ))
    }
}

impl FieldSource for ParquetRowGroupFieldSource {
    fn file_row_offset(&self) -> Option<u64> {
        self.shared
            .schema_map
            .file_row_offset(self.shared.row_group_idx)?
            .checked_add(self.window_range.start)
    }

    fn flat_field_leaf(&self, field: FieldOrdinal) -> VortexResult<Option<Arc<dyn LeafNode>>> {
        let plan = self.lower_single_field(field, false)?;
        Ok(match plan.as_ref() {
            Plan::Leaf(leaf) => Some(Arc::clone(leaf)),
            _ => None,
        })
    }

    fn field_zones(
        &self,
        input: &vortex_array::expr::BoundExpression,
        rows: u64,
    ) -> Option<Arc<dyn scandal::plan::ZoneSource>> {
        let column = crate::stats::ParquetColumnZoneSource::for_input(
            self.zone_source.as_ref()?,
            input,
            rows,
        )?;
        Some(Arc::new(column))
    }

    fn preview_reads(
        &self,
        field: FieldOrdinal,
        row_count: u64,
        rows: &RowSet,
    ) -> Option<ReadPreview> {
        let shared = &self.shared;
        let leaves = shared.schema_map.leaf_range(field)?;
        if leaves.len() != 1
            || self.window_range.end.checked_sub(self.window_range.start)? != row_count
        {
            return None;
        }
        let leaf = leaves.start;
        let dtype = self
            .dtype()
            .as_struct_fields_opt()?
            .field_by_index(field.0)?;
        let meta = shared
            .metadata
            .column_chunk(shared.row_group_idx, leaf)
            .ok()?;
        let descr = shared.metadata.file_metadata().schema_descr().column(leaf);
        if !ParquetPageDecoder::supports_flat_column(&descr, &dtype) {
            return None;
        }

        let bounds = PageRangePlanner::validate_chunk_bounds(meta, shared.file_len).ok()?;
        let state = shared.shared_dicts.column(leaf);
        let locations = state
            .locations
            .get_or_init(|| self.sound_page_locations(leaf, &bounds));
        let data_page_offset = u64::try_from(meta.data_page_offset()).unwrap_or(bounds.start);
        let ranges = PageRangePlanner::plan_validated(
            bounds,
            data_page_offset,
            locations.as_deref(),
            shared.rg_rows,
            &self.window_range,
            rows,
            true,
        )
        .ok()?;
        let reads = ParquetRangeSlicer::build_targets(shared.object_id, &ranges)
            .ok()?
            .into_iter()
            .map(|target| IoRequest::new(target, IoIntent::Fetch(FetchPriority::Normal)))
            .collect();
        // Dictionary values may be shared, already decoded or read separately.
        // Never speculate on a combined dictionary and data range.
        Some(if meta.dictionary_page_offset().is_some() {
            ReadPreview::Estimate(reads)
        } else {
            ReadPreview::Exact(reads)
        })
    }

    fn resident_field_plan(&self, field: scandal::plan::FieldOrdinal) -> Option<Arc<Plan>> {
        self.cached_fields.try_read()?.get(&field.0).cloned()
    }

    fn may_have_field_index(&self, _field: FieldOrdinal) -> bool {
        false
    }

    fn dtype(&self) -> &DType {
        self.shared.schema_map.vortex_dtype()
    }

    fn field_plans(
        &self,
        masks: &[scandal::plan::FieldMask],
    ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let is_all = masks.iter().any(scandal::plan::FieldMask::matches_all);
        if is_all {
            let n = self.shared.schema_map.num_roots();
            let mut out = Vec::with_capacity(n);
            for idx in 0..n {
                out.push((idx, self.get_or_lower_field(FieldOrdinal(idx))?));
            }
            return Ok(out);
        }

        let dt = self.shared.schema_map.vortex_dtype();
        let sf_opt = dt.as_struct_fields_opt();
        let indices = masks.resolve_struct_indices(dt);
        let mut out = Vec::with_capacity(indices.len());
        for idx in indices {
            if idx >= self.shared.schema_map.num_roots() {
                continue;
            }
            let fid = FieldOrdinal(idx);
            let plan = if let Some(sf) = sf_opt
                && let Some(fname) = sf.field_name(idx)
            {
                let sub_masks = masks.step(&scandal::plan::Field::Name(fname.clone()));
                if sub_masks.iter().any(scandal::plan::FieldMask::matches_all) {
                    self.get_or_lower_field(fid)?
                } else {
                    self.lower_projected_subfield(fid, &sub_masks)?
                }
            } else {
                self.get_or_lower_field(fid)?
            };
            out.push((idx, plan));
        }
        Ok(out)
    }

    fn seek_granularity(&self) -> Option<SeekGranularity> {
        Some(self.seek.unwrap_or_else(|| self.shared.seek_hint(None)))
    }

    fn split_advice(&self, masks: &[FieldMask]) -> Option<SplitAdvice> {
        let dt = self.shared.schema_map.vortex_dtype();
        let indices = masks.resolve_struct_indices(dt);
        let page_index = self.shared.page_index();
        let schema_descr = self.shared.metadata.file_metadata().schema_descr();
        let mut candidates = Vec::new();
        for idx in indices {
            let Some(leaves) = self.shared.schema_map.leaf_range(FieldOrdinal(idx)) else {
                continue;
            };
            for leaf_idx in leaves {
                let Ok(col_meta) = self
                    .shared
                    .metadata
                    .column_chunk(self.shared.row_group_idx, leaf_idx)
                else {
                    continue;
                };
                let col_descr = schema_descr.column(leaf_idx);
                let page_locations = page_index
                    .and_then(|pi| pi.offset_index(self.shared.row_group_idx, leaf_idx))
                    .map(|oi| oi.page_locations().as_slice());
                candidates.push(parquet_column_split_advice(
                    col_meta,
                    &col_descr,
                    page_locations,
                    self.shared.rg_rows,
                    &self.window_range,
                ));
            }
        }
        SplitAdvice::choose_anchor(candidates)
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        let object = self.shared.object_identity.clone()?;
        Some(
            PlanCacheIdentity::new("parquet", object, self.window_range.clone())
                .with_extra(self.shared.row_group_idx.to_le_bytes().to_vec()),
        )
    }
}
