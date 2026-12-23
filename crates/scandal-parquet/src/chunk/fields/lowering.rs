//! Lower flat, dictionary and shredded fields from validated physical metadata.
use crate::dictionary::{DictionaryLayout, DictionaryPolicy};
use crate::metadata::{arrow_field_to_vortex_dtype, pq_err};
use crate::pages::{PageRangePlanner, ParquetPageDecoder};
use crate::shredded_pack::{CompiledNestedField, ShreddedPack, ShreddedSubFieldLeaf};
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use scandal::plan::{FieldOrdinal, Plan, ShareId};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use vortex_array::dtype::DType;
use vortex_array::memory::MemorySessionExt;
use vortex_error::{VortexResult, vortex_err};

use super::ParquetRowGroupFieldSource;
use crate::chunk::{
    CachedRootDict, ParquetColumnChunk, ParquetDictCodesLeaf, ParquetDictValuesLeaf,
    is_all_dictionary_encoded,
};

impl ParquetRowGroupFieldSource {
    pub(super) fn get_or_lower_field(
        &self,
        field_ordinal: FieldOrdinal,
    ) -> VortexResult<Arc<Plan>> {
        if let Some(existing) = self.cached_fields.read().get(&field_ordinal.0) {
            return Ok(Arc::clone(existing));
        }
        let mut lowered = self.lower_single_field(field_ordinal, true)?;
        if let Some(ref zones) = self.zone_source
            && let Some(column) =
                crate::stats::ParquetColumnZoneSource::new(Arc::clone(zones), field_ordinal)
        {
            lowered = Arc::new(Plan::zoned(lowered, Arc::new(column)));
        }
        let mut guard = self.cached_fields.write();
        let entry = guard
            .entry(field_ordinal.0)
            .or_insert_with(|| Arc::clone(&lowered));
        Ok(Arc::clone(entry))
    }

    pub(super) fn lower_single_field(
        &self,
        field_ordinal: FieldOrdinal,
        allow_dictionary: bool,
    ) -> VortexResult<Arc<Plan>> {
        let root_idx = field_ordinal.0;
        let leaf_range = self
            .shared
            .schema_map
            .leaf_range(field_ordinal)
            .ok_or_else(|| {
                vortex_err!(
                    "Parquet FieldOrdinal({root_idx}) out of bounds (num_roots = {})",
                    self.shared.schema_map.num_roots()
                )
            })?;
        let arrow_field = self
            .shared
            .schema_map
            .arrow_schema()
            .fields()
            .get(root_idx)
            .cloned()
            .ok_or_else(|| vortex_err!("Missing Arrow field at {root_idx}"))?;

        let field_dtype = match self.shared.schema_map.vortex_dtype() {
            DType::Struct(sf, _) => sf
                .field_by_index(root_idx)
                .ok_or_else(|| vortex_err!("Missing Vortex struct field {root_idx}"))?,
            _ => arrow_field_to_vortex_dtype(arrow_field.as_ref(), &self.shared.session)?,
        };

        let parquet_schema = self.shared.metadata.file_metadata().schema_descr();
        if leaf_range.len() == 1 {
            let leaf_idx = leaf_range.start;
            let col_descr = parquet_schema.column(leaf_idx);
            if ParquetPageDecoder::supports_flat_column(&col_descr, &field_dtype) {
                let col_meta = self
                    .shared
                    .metadata
                    .column_chunk(self.shared.row_group_idx, leaf_idx)
                    .map_err(pq_err)?;
                let chunk_bounds =
                    PageRangePlanner::validate_chunk_bounds(col_meta, self.shared.file_len)?;
                let state = self.shared.shared_dicts.column(leaf_idx);
                let page_locations = state
                    .locations
                    .get_or_init(|| self.sound_page_locations(leaf_idx, &chunk_bounds))
                    .clone();

                // Gate `Plan::Dict` strictly on `R18` (bypassing `Plan::Dict` for `sorted_key_col`
                // so `ParquetColumnChunk::probe_sorted` probes `RLE_DICTIONARY` pages via
                // `CompressedProbe`, and for plain `FIXED_LEN_BYTE_ARRAY` `DType::Binary` so Arrow
                // export consistently emits `VarBinArray` -> `DataType::Binary`!).
                let is_plain_fixed_binary = col_descr.physical_type()
                    == PhysicalType::FIXED_LEN_BYTE_ARRAY
                    && matches!(field_dtype, DType::Binary(_));
                let layout = DictionaryLayout {
                    rows: self.shared.rg_rows,
                    uncompressed_bytes: u64::try_from(col_meta.uncompressed_size()).ok(),
                    code_width: size_of::<u32>(),
                    independent_codes: page_locations
                        .as_ref()
                        .and_then(|pages| pages.first())
                        .is_some_and(|page| page.offset == col_meta.data_page_offset()),
                    null_free: col_descr.max_def_level() == 0
                        || col_meta.statistics().and_then(|s| s.null_count_opt()) == Some(0),
                };
                // Don't split unfiltered fixed-width numeric/decimal/date projections into
                // 2-leaf `Plan::Dict` + `Buffer<u32>` + `take()` flattening during normal scans
                // (`random_access == false`) unless the column is hinted for dict filter/group-by
                // or is variable-width (`Utf8` / `Binary`).
                let is_variable_width = matches!(field_dtype, DType::Utf8(_) | DType::Binary(_));
                let should_lower_dict = match &self.dictionary_policy {
                    DictionaryPolicy::Only(mask) => mask.may_contain(field_ordinal),
                    DictionaryPolicy::Projection {
                        hints,
                        random_access,
                    } => {
                        hints.may_contain(field_ordinal)
                            || ((*random_access || is_variable_width)
                                && self.dictionary_policy.retain(
                                    field_ordinal,
                                    &field_dtype,
                                    layout,
                                ))
                    }
                };
                let col_meta_arc =
                    Arc::clone(state.col_meta.get_or_init(|| Arc::new(col_meta.clone())));
                if self.sorted_key_col != Some(field_ordinal)
                    && !is_plain_fixed_binary
                    && is_all_dictionary_encoded(col_meta)
                    && self.shared.rg_rows > 0
                    && col_meta.statistics().and_then(|s| s.null_count_opt())
                        != Some(self.shared.rg_rows)
                    && allow_dictionary
                    && should_lower_dict
                    && let Some(cached) = state
                        .dictionary
                        .get_or_init(|| {
                            self.root_dictionary(
                                Arc::clone(&col_meta_arc),
                                &col_descr,
                                &field_dtype,
                            )
                        })
                        .as_ref()
                {
                    let codes_leaf = ParquetDictCodesLeaf::from_validated(
                        self.shared.object_id,
                        self.shared.file_len,
                        self.shared.rg_rows,
                        self.window_range.clone(),
                        col_meta_arc,
                        col_descr,
                        page_locations,
                        field_dtype.is_nullable(),
                    )
                    .with_boundary_page_cache(self.shared.shared_dicts.boundary_page_cache());
                    return Ok(Arc::new(Plan::dict(
                        Arc::new(Plan::Leaf(Arc::new(codes_leaf))),
                        Arc::clone(&cached.values_plan),
                        cached.share_id,
                    )));
                }

                // Drive `prefer_dict_array` strictly from `DictionaryPolicy` (AGENTS.md §7) so
                // consumers that retain dictionaries (e.g. DuckDB or dictionary-hinted filter /
                // group-by columns) keep `DictArray`, while unhinted projections that prefer flat
                // canonical output expand directly via `decode_vortex_pages` (`expand_fixed`).
                let prefer_dict_array = allow_dictionary
                    && self.sorted_key_col != Some(field_ordinal)
                    && !is_plain_fixed_binary
                    && col_meta.dictionary_page_offset().is_some()
                    && should_lower_dict;
                let chunk = ParquetColumnChunk::from_validated(
                    self.shared.session.allocator(),
                    self.shared.object_id,
                    self.shared.file_len,
                    self.shared.rg_rows,
                    self.window_range.clone(),
                    col_meta_arc,
                    col_descr,
                    page_locations,
                    field_dtype,
                    prefer_dict_array,
                    state,
                )
                .with_boundary_page_cache(self.shared.shared_dicts.boundary_page_cache());
                return Ok(Arc::new(Plan::Leaf(Arc::new(chunk))));
            }
        }

        // Genuinely nested / repeated / `Variant` columns (`List`, `Struct`, `FixedSizeList`, `Variant`) -> `ShreddedPack`.
        let pack = self.build_shredded_pack(field_ordinal, leaf_range, arrow_field, field_dtype);
        Ok(Arc::new(Plan::Leaf(Arc::new(pack))))
    }

    pub(super) fn lower_projected_subfield(
        &self,
        field_ordinal: FieldOrdinal,
        sub_masks: &[scandal::plan::FieldMask],
    ) -> VortexResult<Arc<Plan>> {
        if sub_masks.iter().any(scandal::plan::FieldMask::matches_all) {
            return self.get_or_lower_field(field_ordinal);
        }
        let root_idx = field_ordinal.0;
        let Some(leaf_range) = self.shared.schema_map.leaf_range(field_ordinal) else {
            return self.get_or_lower_field(field_ordinal);
        };
        let Some(arrow_field) = self
            .shared
            .schema_map
            .arrow_schema()
            .fields()
            .get(root_idx)
            .cloned()
        else {
            return self.get_or_lower_field(field_ordinal);
        };
        let field_dtype = match self.shared.schema_map.vortex_dtype() {
            DType::Struct(sf, _) => sf
                .field_by_index(root_idx)
                .ok_or_else(|| vortex_err!("Missing Vortex struct field {root_idx}"))?,
            _ => arrow_field_to_vortex_dtype(arrow_field.as_ref(), &self.shared.session)?,
        };
        if leaf_range.len() == 1 {
            let parquet_schema = self.shared.metadata.file_metadata().schema_descr();
            let col_descr = parquet_schema.column(leaf_range.start);
            if ParquetPageDecoder::supports_flat_column(&col_descr, &field_dtype) {
                return self.get_or_lower_field(field_ordinal);
            }
        }
        // Compile projected masks directly (once per RG, cached in `shared_dicts`) without
        // compiling the unprojected full-root `FieldLevels`!
        let parquet_schema = self.shared.metadata.file_metadata().schema_descr();
        let full_arrow_fields = self.shared.arrow_meta.schema().fields();
        let projected = self
            .shared
            .shared_dicts
            .nested_projected(root_idx, sub_masks, || {
                CompiledNestedField::compile_projected_masks(
                    parquet_schema,
                    full_arrow_fields,
                    root_idx,
                    &leaf_range,
                    Arc::clone(&arrow_field),
                    field_dtype.clone(),
                    sub_masks,
                    &self.shared.session,
                )
            })?;
        let pack = self.build_shredded_pack_with_compiled(
            leaf_range,
            arrow_field,
            field_dtype,
            Ok(Arc::clone(&projected)),
        );
        Ok(Arc::new(Plan::Leaf(Arc::new(ShreddedSubFieldLeaf::new(
            pack, projected,
        )))))
    }

    fn build_shredded_pack(
        &self,
        field_ordinal: FieldOrdinal,
        leaf_range: Range<usize>,
        arrow_field: Arc<arrow_schema::Field>,
        field_dtype: DType,
    ) -> ShreddedPack {
        let parquet_schema = self.shared.metadata.file_metadata().schema_descr();
        let full_arrow_fields = self.shared.arrow_meta.schema().fields();
        let compiled_root = self.shared.shared_dicts.nested_root(field_ordinal.0, || {
            CompiledNestedField::compile_root(
                parquet_schema,
                full_arrow_fields,
                field_ordinal.0,
                &leaf_range,
                Arc::clone(&arrow_field),
                field_dtype.clone(),
            )
        });
        self.build_shredded_pack_with_compiled(leaf_range, arrow_field, field_dtype, compiled_root)
    }

    fn build_shredded_pack_with_compiled(
        &self,
        leaf_range: Range<usize>,
        arrow_field: Arc<arrow_schema::Field>,
        field_dtype: DType,
        compiled_root: Result<Arc<CompiledNestedField>, Arc<vortex_error::VortexError>>,
    ) -> ShreddedPack {
        let has_all_offset_indexes = self.leaves_have_offset_index(&leaf_range);
        ShreddedPack::from_compiled(
            self.shared.object_id,
            self.shared.row_group_idx,
            self.shared.rg_rows,
            self.window_range.clone(),
            leaf_range,
            Arc::clone(&self.shared.metadata),
            self.shared.page_index.clone(),
            Arc::clone(self.shared.arrow_meta.schema()),
            arrow_field,
            field_dtype,
            compiled_root,
            has_all_offset_indexes,
            self.shared.session.clone(),
        )
        .with_file_len(self.shared.file_len)
        .with_shared_dicts(Arc::clone(&self.shared.shared_dicts))
    }

    fn root_dictionary(
        &self,
        col_meta: Arc<ColumnChunkMetaData>,
        col_descr: &ColumnDescPtr,
        field_dtype: &DType,
    ) -> Option<CachedRootDict> {
        let share_id = ShareId(self.shared.next_share_id.fetch_add(1, Ordering::Relaxed));
        // Only codes carry the logical column's nullability.
        let leaf = ParquetDictValuesLeaf::try_new(
            self.shared.object_id,
            self.shared.file_len,
            share_id,
            col_meta,
            Arc::clone(col_descr),
            field_dtype.as_nonnullable(),
        )?;
        Some(CachedRootDict {
            share_id,
            values_plan: Arc::new(Plan::Leaf(Arc::new(leaf))),
        })
    }

    pub(super) fn sound_page_locations(
        &self,
        leaf_idx: usize,
        chunk_bounds: &Range<u64>,
    ) -> Option<Arc<[PageLocation]>> {
        let pi = self.shared.page_index()?;
        let oi = pi.offset_index(self.shared.row_group_idx, leaf_idx)?;
        let locs = oi.page_locations();
        if PageRangePlanner::offset_index_is_sound(locs, chunk_bounds, self.shared.rg_rows) {
            Some(Arc::from(locs.as_slice()))
        } else {
            None
        }
    }

    fn leaves_have_offset_index(&self, leaf_range: &Range<usize>) -> bool {
        let Some(pi) = self.shared.page_index() else {
            return false;
        };
        leaf_range.clone().all(|leaf_idx| {
            pi.offset_index(self.shared.row_group_idx, leaf_idx)
                .is_some_and(|oi| !oi.page_locations().is_empty())
        })
    }
}
