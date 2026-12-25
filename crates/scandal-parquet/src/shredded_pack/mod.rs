//! Sans-IO `ShreddedPack` (`LeafNode`) for Parquet nested, repeated,
//! `FixedSizeList`, `Map`, and `Variant` columns (`R5`, `S1`, `S3`, `S4`, `S5`), powered by
//! `parquet::arrow::array_reader::ArrayReaderBuilder` (via `ParquetRecordBatchReader::try_new_with_row_groups`).
//!
//! Operates strictly in parent row coordinates `0..N_parent` (`R5`):
//! - Plans minimal `OffsetIndex` byte ranges via `PageRangePlanner::plan_validated` (`S5` sparse vector skip).
//! - Streams decompressed pages via `SparseRowGroup` (`FastPageDecompressor` + `ThreadCodecPool` +
//!   `PageBufferPool` + RowGroup-shared dict & boundary page caches + `SerializedPageReader` fallback).
//! - Drives `rg_runs: &[Range<u64>]` using `RowSelection` (or cluster-filter on fragmented bitmaps),
//!   then imports zero-copy into Vortex arrays.

mod page_io;
mod schema;

pub use page_io::nested_pages;
pub use schema::{count_arrow_leaves, import_arrow_to_vortex};

#[cfg(test)]
pub(crate) mod tests;

use std::ops::Range;
use std::sync::Arc;

use arrow_array::BooleanArray;
use arrow_buffer::{BooleanBuffer, Buffer as ArrowBuffer};
use arrow_schema::{DataType, Field, SchemaRef};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder, RowSelectionPolicy,
};
use parquet::file::metadata::page_index::PageIndexProvider;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataBuilder};
use vortex_array::arrays::StructArray;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexError, VortexResult, vortex_ensure, vortex_err};
use vortex_mask::{AllOr, Mask};
use vortex_session::VortexSession;

struct ShreddedDecodePlan {
    decode_runs: Vec<Range<u64>>,
    decode_rows: usize,
    expected_parents: usize,
    post_filter_mask: Option<Mask>,
    use_selector_builder: bool,
}

use scandal::io::{FetchPriority, IoIntent, IoRequest, ObjectId};
use scandal::plan::{
    DecodeContext, FieldMask, FieldOrdinal, LeafNode, Plan, ReadBuffers, RowSet, SeekGranularity,
    SplitAdvice, SplitCost,
};

use super::chunk::{
    SharedRowGroupDictCache, parquet_column_split_advice, slice_range_pairs_from_read_buffers,
};
use super::metadata::{ParquetRangeSlicer, pq_err};
use super::pages::decompress::{PageRangePlanner, SparseChunkReader};
use page_io::{SparseRowGroup, cached_sound_locations, plan_multi_leaf_ranges};
pub(crate) use schema::CompiledNestedField;
use schema::{build_row_selection, empty_nested_array};

/// Parquet nested/shredded column node (`List`, `FixedSizeList`, `Map`, `Struct`, `Variant`),
/// operating strictly in `0..N_parent` (`R5`) via `ArrayReaderBuilder`.
#[derive(Clone, Debug)]
pub struct ShreddedPack {
    object_id: ObjectId,
    file_len: u64,
    row_group_idx: usize,
    rg_rows: u64,
    window_range: Range<u64>,
    leaf_range: Range<usize>,
    subfield_count: usize,
    metadata: Arc<ParquetMetaData>,
    page_index: Option<Arc<dyn PageIndexProvider>>,
    full_arrow_schema: SchemaRef,
    compiled_root: Result<Arc<CompiledNestedField>, Arc<VortexError>>,
    dtype: DType,
    has_offset_index: bool,
    session: VortexSession,
    shared_dicts: Option<Arc<SharedRowGroupDictCache>>,
}

impl ShreddedPack {
    /// Constructs a `ShreddedPack` over `leaf_range` for top-level `root_field_id`.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        object_id: ObjectId,
        row_group_idx: usize,
        rg_rows: u64,
        window_range: Range<u64>,
        root_field_id: FieldOrdinal,
        leaf_range: Range<usize>,
        arrow_meta: ArrowReaderMetadata,
        arrow_field: Arc<Field>,
        dtype: DType,
        has_offset_index: bool,
        session: VortexSession,
    ) -> Self {
        let metadata = Arc::clone(arrow_meta.metadata());
        let full_arrow_schema = Arc::clone(arrow_meta.schema());
        let parquet_schema = metadata.file_metadata().schema_descr();
        let compiled_root = CompiledNestedField::compile_root(
            parquet_schema,
            full_arrow_schema.fields(),
            root_field_id.0,
            &leaf_range,
            Arc::clone(&arrow_field),
            dtype.clone(),
        )
        .map(Arc::new)
        .map_err(Arc::new);

        Self::from_compiled(
            object_id,
            row_group_idx,
            rg_rows,
            window_range,
            leaf_range,
            metadata,
            None,
            full_arrow_schema,
            arrow_field,
            dtype,
            compiled_root,
            has_offset_index,
            session,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn from_compiled(
        object_id: ObjectId,
        row_group_idx: usize,
        rg_rows: u64,
        window_range: Range<u64>,
        leaf_range: Range<usize>,
        metadata: Arc<ParquetMetaData>,
        page_index: Option<Arc<dyn PageIndexProvider>>,
        full_arrow_schema: SchemaRef,
        arrow_field: Arc<Field>,
        dtype: DType,
        compiled_root: Result<Arc<CompiledNestedField>, Arc<VortexError>>,
        has_offset_index: bool,
        session: VortexSession,
    ) -> Self {
        let subfield_count = Self::subfield_count(arrow_field.data_type());
        Self {
            object_id,
            file_len: u64::MAX,
            row_group_idx,
            rg_rows,
            window_range,
            leaf_range,
            subfield_count,
            metadata,
            page_index,
            full_arrow_schema,
            compiled_root,
            dtype,
            has_offset_index,
            session,
            shared_dicts: None,
        }
    }

    /// Sets the validated backing file byte length for hostile-footer bounds checks.
    #[must_use]
    pub const fn with_file_len(mut self, file_len: u64) -> Self {
        self.file_len = file_len;
        self
    }

    /// Overrides the `ParquetMetaData` handle (ensuring Phase-2 `OffsetIndex`-enriched metadata is used).
    #[must_use]
    pub fn with_metadata(mut self, metadata: Arc<ParquetMetaData>) -> Self {
        self.metadata = metadata;
        self
    }

    /// Attaches the RowGroup-shared dictionary, boundary-page, and location cache.
    #[must_use]
    pub(crate) fn with_shared_dicts(mut self, shared_dicts: Arc<SharedRowGroupDictCache>) -> Self {
        self.shared_dicts = Some(shared_dicts);
        self
    }

    /// Creates a sub-leaf `LeafNode` for child `sub_field_idx` inside a `List<Struct<...>>` or
    /// `Struct<...>` column, sharing this `ShreddedPack`'s Dremel topology cache key (`S4`)!
    pub fn subfield_leaf(&self, sub_field_idx: usize) -> VortexResult<ShreddedSubFieldLeaf> {
        vortex_ensure!(
            sub_field_idx < self.subfield_count,
            "Nested sub-field {sub_field_idx} out of bounds ({})",
            self.subfield_count
        );
        let root_node = self.root_compiled()?;
        let parquet_schema = self.metadata.file_metadata().schema_descr();
        let projected = root_node.project_subfields(
            parquet_schema,
            self.full_arrow_schema.fields(),
            self.leaf_range.start,
            &[FieldOrdinal(sub_field_idx)],
            &self.session,
        )?;
        Ok(ShreddedSubFieldLeaf {
            pack: self.clone(),
            projected: Arc::new(projected),
        })
    }

    /// Projects this `ShreddedPack` under nested `masks: &[FieldMask]` into a pruned `Plan::Leaf`,
    /// reading strictly the referenced physical Parquet leaf columns (`0` I/O on unreferenced leaves!).
    pub fn into_projected_leaf(self, masks: &[FieldMask]) -> VortexResult<Arc<Plan>> {
        if masks.iter().any(FieldMask::matches_all) {
            return Ok(Arc::new(Plan::Leaf(Arc::new(self))));
        }
        let projected = Arc::new(self.root_compiled()?.project_masks(
            self.metadata.file_metadata().schema_descr(),
            self.full_arrow_schema.fields(),
            self.leaf_range.start,
            masks,
            &self.session,
        )?);
        Ok(Arc::new(Plan::Leaf(Arc::new(ShreddedSubFieldLeaf {
            pack: self,
            projected,
        }))))
    }

    /// Computes exact byte ranges required to decode `rows` (`0..N_parent`) for `leaves`
    /// using native `PageRangePlanner`.
    pub fn planned_ranges(&self, rows: &RowSet, leaves: &[usize]) -> VortexResult<Vec<Range<u64>>> {
        let force_include_dictionary = self.select_decode_plan(leaves, rows)?.use_selector_builder;
        self.planned_ranges_with_dict_policy(rows, leaves, force_include_dictionary)
    }

    fn planned_ranges_with_dict_policy(
        &self,
        rows: &RowSet,
        leaves: &[usize],
        force_include_dictionary: bool,
    ) -> VortexResult<Vec<Range<u64>>> {
        plan_multi_leaf_ranges(
            &self.metadata,
            self.page_index.as_ref(),
            self.row_group_idx,
            self.file_len,
            self.rg_rows,
            &self.window_range,
            rows,
            leaves,
            self.shared_dicts.as_deref(),
            force_include_dictionary,
        )
    }

    /// Returns `true` iff every page intersecting `span_rg` in every leaf of `leaves` overlapped
    /// `rows` inside `self.window_range` (and was therefore fetched by `plan_multi_leaf_ranges`).
    ///
    /// Always checks per-leaf `cached_sound_locations` rather than `self.has_offset_index`,
    /// because `plan_multi_leaf_ranges` skips gap pages per leaf even when another leaf in the
    /// nested column lacks an `OffsetIndex`.
    fn all_span_pages_loaded(&self, leaves: &[usize], rows: &RowSet, span_rg: Range<u64>) -> bool {
        let win_start = self.window_range.start;
        let win_end = self.window_range.end.min(self.rg_rows);
        leaves.iter().all(|&leaf_idx| {
            let Ok(col_meta) = self.metadata.column_chunk(self.row_group_idx, leaf_idx) else {
                return false;
            };
            let Ok(bounds) = PageRangePlanner::validate_chunk_bounds(col_meta, self.file_len)
            else {
                return false;
            };
            let Some(locs) = cached_sound_locations(
                &self.metadata,
                self.page_index.as_ref(),
                self.row_group_idx,
                leaf_idx,
                &bounds,
                self.rg_rows,
                self.shared_dicts.as_deref(),
            ) else {
                return true;
            };
            let start_p = locs
                .partition_point(|l| u64::try_from(l.first_row_index).unwrap_or(0) <= span_rg.start)
                .saturating_sub(1);
            for (off, loc) in locs[start_p..].iter().enumerate() {
                let p_start = u64::try_from(loc.first_row_index).unwrap_or(0);
                if p_start >= span_rg.end {
                    break;
                }
                let p_end = locs
                    .get(start_p + off + 1)
                    .and_then(|n| u64::try_from(n.first_row_index).ok())
                    .unwrap_or(self.rg_rows);
                if p_end <= span_rg.start {
                    continue;
                }
                // A page outside `window_range` was never fetched by `plan_multi_leaf_ranges`.
                let c_start = p_start.max(win_start);
                let c_end = p_end.min(win_end);
                if c_start >= c_end
                    || !rows.overlaps_range((c_start - win_start)..(c_end - win_start))
                {
                    return false;
                }
            }
            true
        })
    }

    /// Computes the decode runs, optional Arrow post-filter mask, and whether `ParquetRecordBatchReaderBuilder`
    /// with `RowSelectionPolicy::Selectors` must be used. Shared between `reads()` and `decode_field()`
    /// so `force_include_dictionary` in `reads()` is always 1:1 with `decode_field()`.
    fn select_decode_plan(
        &self,
        leaves: &[usize],
        rows: &RowSet,
    ) -> VortexResult<ShreddedDecodePlan> {
        let win_len = self
            .window_range
            .end
            .saturating_sub(self.window_range.start);
        if rows.is_empty() || win_len == 0 || self.window_range.start >= self.rg_rows {
            return Ok(ShreddedDecodePlan {
                decode_runs: Vec::new(),
                decode_rows: 0,
                expected_parents: 0,
                post_filter_mask: None,
                use_selector_builder: false,
            });
        }

        // Check for fragmented bitmap `RowSet`: decode the contiguous parent span and apply
        // Arrow `filter` once instead of passing thousands of 1-row `RowSelector`s to `ArrayReader`.
        let effective_win_len = win_len.min(self.rg_rows - self.window_range.start);
        let bitmap_cluster_filter = if rows.is_bitmap() {
            let Some(local_mask) = rows.slice_to_mask(0..effective_win_len) else {
                return Ok(ShreddedDecodePlan {
                    decode_runs: Vec::new(),
                    decode_rows: 0,
                    expected_parents: 0,
                    post_filter_mask: None,
                    use_selector_builder: false,
                });
            };
            let total_selected = local_mask.true_count();
            if total_selected == 0 {
                return Ok(ShreddedDecodePlan {
                    decode_runs: Vec::new(),
                    decode_rows: 0,
                    expected_parents: 0,
                    post_filter_mask: None,
                    use_selector_builder: false,
                });
            }
            let first_rel = local_mask.first().unwrap_or(0);
            let last_rel = local_mask.last().unwrap_or(0) + 1;
            let span = last_rel - first_rel;
            let limit = (span / 64).max(16);
            let fragmented = total_selected > limit
                && matches!(local_mask.bit_buffer(), AllOr::Some(bits)
                    if bits.set_slices().nth(limit).is_some());
            if fragmented {
                let first_rg = self.window_range.start.saturating_add(first_rel as u64);
                let last_rg = self
                    .window_range
                    .start
                    .saturating_add(last_rel as u64)
                    .min(self.rg_rows);
                if self.all_span_pages_loaded(leaves, rows, first_rg..last_rg) {
                    let sub_mask = local_mask.slice(first_rel..last_rel);
                    Some((first_rg..last_rg, sub_mask, total_selected))
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        let (decode_runs, decode_rows, expected_parents, post_filter_mask) =
            if let Some((span_rg, sub_mask, total_selected)) = bitmap_cluster_filter {
                let span_len = usize::try_from(span_rg.end - span_rg.start)?;
                (vec![span_rg], span_len, total_selected, Some(sub_mask))
            } else {
                let rg_runs =
                    PageRangePlanner::to_rg_row_runs(rows, &self.window_range, self.rg_rows);
                let expected: usize = rg_runs
                    .iter()
                    .map(|r| usize::try_from(r.end.saturating_sub(r.start)).unwrap_or(0))
                    .sum();
                (rg_runs, expected, expected, None)
            };

        if expected_parents == 0 {
            return Ok(ShreddedDecodePlan {
                decode_runs,
                decode_rows,
                expected_parents,
                post_filter_mask,
                use_selector_builder: false,
            });
        }

        // `ParquetRecordBatchReader::try_new_with_row_groups` uses `RowSelectionPolicy::Auto`
        // (`threshold = 32`) with `loaded_row_ranges = None`: when selector runs are dense
        // (`selectors * 32 >= rg_rows`), `parquet-rs` switches to `MaskCursor` and can scan
        // `0..last.end` across unloaded prefix or gap pages. Whenever any page in `0..last.end`
        // was omitted from `planned_ranges`, enforce `RowSelectionPolicy::Selectors` via
        // `ParquetRecordBatchReaderBuilder` (and keep `include_dictionary = true` in `reads()`).
        let is_full_rg = decode_runs.len() == 1 && decode_runs[0] == (0..self.rg_rows);
        let max_selectors = decode_runs.len().saturating_mul(2).saturating_add(1);
        let rg_rows_usize = usize::try_from(self.rg_rows).unwrap_or(usize::MAX);
        let use_selector_builder = !is_full_rg
            && max_selectors.saturating_mul(32) >= rg_rows_usize
            && decode_runs
                .last()
                .is_some_and(|last| !self.all_span_pages_loaded(leaves, rows, 0..last.end));

        Ok(ShreddedDecodePlan {
            decode_runs,
            decode_rows,
            expected_parents,
            post_filter_mask,
            use_selector_builder,
        })
    }

    fn root_compiled(&self) -> VortexResult<&Arc<CompiledNestedField>> {
        match &self.compiled_root {
            Ok(node) => Ok(node),
            Err(err) => Err(vortex_err!("Invalid ShreddedPack schema: {err}")),
        }
    }

    fn sliced_pack(&self, rows: Range<u64>) -> Self {
        let local_len = self.row_count();
        let start = self
            .window_range
            .start
            .saturating_add(rows.start.min(local_len));
        let end = self
            .window_range
            .start
            .saturating_add(rows.end.min(local_len))
            .max(start);
        let mut copy = self.clone();
        copy.window_range = start..end;
        copy
    }

    fn field_split_advice(&self, leaves: &[usize]) -> SplitAdvice {
        let Some(&first_leaf) = leaves.first() else {
            return SplitAdvice::default();
        };
        let Ok(col_meta) = self.metadata.column_chunk(self.row_group_idx, first_leaf) else {
            return SplitAdvice::default();
        };
        let col_descr = self
            .metadata
            .file_metadata()
            .schema_descr()
            .column(first_leaf);
        let locs = PageRangePlanner::validate_chunk_bounds(col_meta, self.file_len)
            .ok()
            .and_then(|bounds| {
                cached_sound_locations(
                    &self.metadata,
                    self.page_index.as_ref(),
                    self.row_group_idx,
                    first_leaf,
                    &bounds,
                    self.rg_rows,
                    self.shared_dicts.as_deref(),
                )
            });
        let mut advice = parquet_column_split_advice(
            col_meta,
            &col_descr,
            locs.as_deref(),
            self.rg_rows,
            &self.window_range,
        );
        // Sum estimated compressed bytes across all projected leaves in the shredded pack.
        let total_bytes: u64 = leaves
            .iter()
            .filter_map(|&leaf| self.metadata.column_chunk(self.row_group_idx, leaf).ok())
            .map(|c| u64::try_from(c.compressed_size().max(0)).unwrap_or(0))
            .sum();
        let win_rows = self.row_count();
        advice.estimated_bytes = if self.rg_rows > 0 && win_rows < self.rg_rows {
            total_bytes.saturating_mul(win_rows) / self.rg_rows
        } else {
            total_bytes
        };
        if !self.has_offset_index {
            advice.interior_cost = SplitCost::Expensive;
        }
        advice
    }

    fn field_reads(&self, field: &CompiledNestedField, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if let Ok(ranges) = self.planned_ranges(rows, &field.leaves)
            && let Ok(targets) = ParquetRangeSlicer::build_targets(self.object_id, &ranges)
        {
            for target in targets {
                out.push(IoRequest::new(
                    target,
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
        }
    }

    fn decode_field(
        &self,
        compiled: &CompiledNestedField,
        rows: &RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        let plan = self.select_decode_plan(&compiled.leaves, rows)?;
        let ShreddedDecodePlan {
            decode_runs,
            decode_rows,
            expected_parents,
            post_filter_mask,
            use_selector_builder,
        } = plan;

        if expected_parents == 0 {
            return empty_nested_array(compiled.arrow_field.as_ref(), &compiled.dtype);
        }

        // Handle 0-leaf projections (e.g. empty `Struct {}` projection):
        if compiled.leaves.is_empty() {
            if let DType::Struct(sf, nullability) = &compiled.dtype
                && sf.nfields() == 0
            {
                let validity = if nullability.is_nullable() {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                };
                return Ok(StructArray::try_new(
                    FieldNames::default(),
                    Vec::new(),
                    expected_parents,
                    validity,
                )?
                .into_array());
            }
            return empty_nested_array(compiled.arrow_field.as_ref(), &compiled.dtype);
        }

        let rg_rows_usize = usize::try_from(self.rg_rows)
            .map_err(|e| vortex_err!("RowGroup row count overflow: {e}"))?;
        let needed =
            self.planned_ranges_with_dict_policy(rows, &compiled.leaves, use_selector_builder)?;
        let slices = slice_range_pairs_from_read_buffers(self.object_id, &needed, bufs)?;
        let sparse_reader = SparseChunkReader::from_slices(self.file_len, &slices)?;
        let selection = build_row_selection(&decode_runs, rg_rows_usize)?;

        let mut reader = if use_selector_builder {
            let meta_for_builder = if let Some(pi) = &self.page_index {
                Arc::new(
                    ParquetMetaDataBuilder::from(self.metadata.as_ref().clone())
                        .set_page_index(Some(Arc::clone(pi)))
                        .build(),
                )
            } else {
                Arc::clone(&self.metadata)
            };
            let arrow_meta =
                ArrowReaderMetadata::try_new(meta_for_builder, ArrowReaderOptions::new())
                    .map_err(pq_err)?;
            let proj = ProjectionMask::leaves(
                arrow_meta.parquet_schema(),
                compiled.leaves.iter().copied(),
            );
            let mut builder =
                ParquetRecordBatchReaderBuilder::new_with_metadata(sparse_reader, arrow_meta)
                    .with_row_groups(vec![self.row_group_idx])
                    .with_projection(proj)
                    .with_batch_size(decode_rows)
                    .with_row_selection_policy(RowSelectionPolicy::Selectors);
            if let Some(sel) = selection {
                builder = builder.with_row_selection(sel);
            }
            builder.build().map_err(pq_err)?
        } else {
            let rg = SparseRowGroup {
                metadata: &self.metadata,
                page_index: self.page_index.as_ref(),
                row_group_idx: self.row_group_idx,
                rg_rows: rg_rows_usize,
                file_len: self.file_len,
                window_range: self.window_range.clone(),
                reader: Arc::new(sparse_reader),
                shared_dicts: self.shared_dicts.as_ref(),
            };
            ParquetRecordBatchReader::try_new_with_row_groups(
                &compiled.field_levels,
                &rg,
                decode_rows,
                selection,
            )
            .map_err(pq_err)?
        };

        let batch = reader
            .next()
            .transpose()
            .map_err(|e| vortex_err!("Parquet ArrayReader error: {e}"))?
            .ok_or_else(|| {
                vortex_err!("Parquet ArrayReader yielded 0 batches for {decode_rows} rows")
            })?;
        vortex_ensure!(
            batch.num_rows() == decode_rows && batch.num_columns() == 1,
            "Parquet ArrayReader batch shape ({} rows, {} cols) != expected ({decode_rows} rows, 1 col)",
            batch.num_rows(),
            batch.num_columns()
        );
        vortex_ensure!(
            reader
                .next()
                .transpose()
                .map_err(|e| vortex_err!("Parquet ArrayReader trailing error: {e}"))?
                .is_none(),
            "Parquet ArrayReader yielded unexpected trailing batch"
        );

        let mut arrow_arr = Arc::clone(batch.column(0));
        if let Some(mask) = post_filter_mask {
            let bits = mask.to_bit_buffer();
            let arrow_buf = ArrowBuffer::from_slice_ref(bits.inner().as_slice());
            let bool_buf = BooleanBuffer::new(arrow_buf, bits.offset(), bits.len());
            let predicate = BooleanArray::new(bool_buf, None);
            arrow_arr = arrow_select::filter::filter(arrow_arr.as_ref(), &predicate)
                .map_err(|e| vortex_err!("Arrow nested filter error: {e}"))?;
            vortex_ensure!(
                arrow_arr.len() == expected_parents,
                "Filtered nested Arrow array len {} != expected {expected_parents}",
                arrow_arr.len()
            );
        }

        import_arrow_to_vortex(
            arrow_arr,
            compiled.arrow_field.as_ref(),
            &compiled.dtype,
            &self.session,
        )
    }

    fn subfield_count(dt: &DataType) -> usize {
        let item = match dt {
            DataType::List(elem)
            | DataType::LargeList(elem)
            | DataType::ListView(elem)
            | DataType::LargeListView(elem) => elem.data_type(),
            _ => dt,
        };
        match item {
            DataType::Struct(fields) => fields.len(),
            _ => 0,
        }
    }
}

impl LeafNode for ShreddedPack {
    fn row_count(&self) -> u64 {
        self.window_range
            .end
            .saturating_sub(self.window_range.start)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        if self.has_offset_index {
            SeekGranularity::Row
        } else {
            SeekGranularity::RowGroup
        }
    }

    fn split_advice(&self) -> SplitAdvice {
        match &self.compiled_root {
            Ok(root) => self.field_split_advice(&root.leaves),
            Err(_) => SplitAdvice::default(),
        }
    }

    fn slice_window(&self, rows: Range<u64>) -> Option<Arc<dyn LeafNode>> {
        Some(Arc::new(self.sliced_pack(rows)))
    }

    fn reads(
        &self,
        rows: &RowSet,
        _buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        if let Ok(root) = &self.compiled_root {
            self.field_reads(root, rows, out);
        }
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decode_field(self.root_compiled()?, rows, bufs)
    }
}

/// Single sub-field `LeafNode` inside a nested `ShreddedPack` (`List<Struct<f_0 .. f_{M-1}>>`),
/// used for late-materialization across nested struct leaves while sharing Dremel `offsets`/`validity`
/// in `DecodeContext::col_cache_mut()` (`S4`).
#[derive(Debug)]
pub struct ShreddedSubFieldLeaf {
    pack: ShreddedPack,
    projected: Arc<CompiledNestedField>,
}

impl ShreddedSubFieldLeaf {
    pub(crate) fn new(pack: ShreddedPack, projected: Arc<CompiledNestedField>) -> Self {
        Self { pack, projected }
    }
}

impl LeafNode for ShreddedSubFieldLeaf {
    fn row_count(&self) -> u64 {
        self.pack.row_count()
    }

    fn dtype(&self) -> &DType {
        &self.projected.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        self.pack.seekable_granularity()
    }

    fn split_advice(&self) -> SplitAdvice {
        self.pack.field_split_advice(&self.projected.leaves)
    }

    fn slice_window(&self, rows: Range<u64>) -> Option<Arc<dyn LeafNode>> {
        Some(Arc::new(Self {
            pack: self.pack.sliced_pack(rows),
            projected: Arc::clone(&self.projected),
        }))
    }

    fn reads(
        &self,
        rows: &RowSet,
        _buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        self.pack.field_reads(&self.projected, rows, out);
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.pack.decode_field(&self.projected, rows, bufs)
    }
}
