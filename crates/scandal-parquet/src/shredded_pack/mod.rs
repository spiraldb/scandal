//! Zero-Arrow `ShreddedPack` (`NestedNode` & `LeafNode`) for Parquet nested, repeated,
//! `FixedSizeList`, and `Variant` columns (`R5`, `S1`, `S3`, `S4`, `S5`).
//!
//! Operates **strictly in parent row coordinates `0..N_parent`** (`R5`) with **zero `parquet::arrow`
//! `ParquetPushDecoder`, `RecordBatch`, or `from_arrow_array` calls**:
//! - Plans minimal `OffsetIndex` byte ranges via `PageRangePlanner::plan_ranges` (`S5` sparse vector skip).
//! - Streams 1-level `List<T>` (`statpopgen_5k`) via RLE-direct `rep_levels` -> `offsets` + branchless
//!   register-LUT dictionary gather directly into a single Vortex `ListArray`.
//! - Decodes arbitrary-depth `Struct` (16+ levels `S3`), `List<List<...>>`, `List<Struct<50>>`
//!   (sharing decoded Dremel list `offsets` + `validity` in `ColumnCache`, `S4`), `FixedSizeList`,
//!   and `ParquetVariant` (`S1`, `R14`) natively into Vortex arrays.

mod dremel;
mod fast_list;
mod page_io;
mod schema;

#[cfg(test)]
mod tests;

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_schema::{DataType, Field, Fields};
use bytes::Bytes;
use futures::future::BoxFuture;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::file::metadata::ParquetMetaData;
use vortex_array::arrays::list::{ListArrayExt, ListArraySlotsExt};
use vortex_array::arrays::listview::{ListViewArrayExt, ListViewArraySlotsExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{List, ListArray, ListView, ListViewArray, Struct, StructArray};
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use scandal::io::{
    IoIntent, IoRequest, IoRequestId, ObjectId, Priority, ReadBatchBuilder, ReadBatchStep,
};
use scandal::morsel::ColumnCache;
use scandal::plan::{
    EvalCx, FieldId, FieldMask, IoCx, LeafNode, NestedNode, Plan, ReadBuffers, RowSet,
    SeekGranularity,
};

use super::chunk::{SharedRowGroupDictCache, slice_range_pairs_from_read_buffers};
use super::metadata::ParquetRangeSlicer;
use super::pages::decompress::{PageRangePlanner, SparseChunkReader};
use dremel::{DremelShellCache, decode_dremel_tree, empty_nested_array};
use fast_list::{try_decode_fast_1level_list, try_decode_fast_fixed_size_list};
use page_io::{load_leaf_pages, plan_multi_leaf_ranges};
use schema::DremelNode;

/// Shared tag base in `ColumnCache::get_shared`/`insert_shared` for Dremel list shells (`S4`).
const DREMEL_CACHE_TAG_BASE: u64 = 0xD1E3_E100_0000_0000;

/// Telemetry counters verifying `S4` Dremel `ColumnCache` sharing across nested struct leaves.
#[derive(Debug, Default)]
pub struct DremelCacheStats {
    pub misses: AtomicUsize,
    pub hits: AtomicUsize,
}

impl DremelCacheStats {
    /// Number of initial Dremel topology decodes cached into `ColumnCache`.
    #[must_use]
    pub fn misses(&self) -> usize {
        self.misses.load(Ordering::Relaxed)
    }

    /// Number of sibling struct-leaf decodes reusing cached Dremel offsets & validity.
    #[must_use]
    pub fn hits(&self) -> usize {
        self.hits.load(Ordering::Relaxed)
    }
}

/// Parquet nested/shredded column node (`List`, `FixedSizeList`, `Struct`, `Variant`),
/// operating strictly in `0..N_parent` (`R5`) with 100% native zero-Arrow Dremel decoding.
#[derive(Clone, Debug)]
pub struct ShreddedPack {
    object_id: ObjectId,
    file_len: u64,
    row_group_idx: usize,
    rg_rows: u64,
    window_range: Range<u64>,
    root_field_id: FieldId,
    leaf_range: Range<usize>,
    sub_field_leaf_ranges: Arc<[Range<usize>]>,
    metadata: Arc<ParquetMetaData>,
    compiled_root: Result<Arc<DremelNode>, Arc<VortexError>>,
    dtype: DType,
    has_offset_index: bool,
    session: VortexSession,
    shared_dicts: Option<Arc<SharedRowGroupDictCache>>,
    cache_stats: Arc<DremelCacheStats>,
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
        root_field_id: FieldId,
        leaf_range: Range<usize>,
        arrow_meta: ArrowReaderMetadata,
        arrow_field: Arc<Field>,
        dtype: DType,
        has_offset_index: bool,
        session: VortexSession,
    ) -> Self {
        let metadata = Arc::clone(arrow_meta.metadata());
        let parquet_schema = metadata.file_metadata().schema_descr();
        let compiled_root = DremelNode::compile_root(
            parquet_schema,
            root_field_id.0,
            &leaf_range,
            arrow_field.as_ref(),
            &dtype,
            &session,
        )
        .map(Arc::new)
        .map_err(Arc::new);
        let sub_field_leaf_ranges =
            Self::compute_subfield_leaf_ranges(arrow_field.data_type(), &leaf_range);

        Self {
            object_id,
            file_len: u64::MAX,
            row_group_idx,
            rg_rows,
            window_range,
            root_field_id,
            leaf_range,
            sub_field_leaf_ranges,
            metadata,
            compiled_root,
            dtype,
            has_offset_index,
            session,
            shared_dicts: None,
            cache_stats: Arc::new(DremelCacheStats::default()),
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

    /// Attaches RowGroup-shared dictionary cache so nested dictionary pages decode once across morsels.
    #[must_use]
    pub fn with_shared_dicts(mut self, shared_dicts: Arc<SharedRowGroupDictCache>) -> Self {
        self.shared_dicts = Some(shared_dicts);
        self
    }

    /// Wraps this `ShreddedPack` directly into `Plan::Nested`.
    #[must_use]
    pub fn into_nested_plan(self) -> Arc<Plan> {
        Arc::new(Plan::Nested(Arc::new(self)))
    }

    /// Creates a sub-leaf `LeafNode` for child `sub_field_idx` inside a `List<Struct<...>>` or
    /// `Struct<...>` column, sharing this `ShreddedPack`'s Dremel topology cache key (`S4`)!
    pub fn subfield_leaf(&self, sub_field_idx: usize) -> VortexResult<ShreddedSubFieldLeaf> {
        let sub_leaves_range = self
            .sub_field_leaf_ranges
            .get(sub_field_idx)
            .cloned()
            .ok_or_else(|| {
                vortex_err!(
                    "Nested sub-field {sub_field_idx} out of bounds ({})",
                    self.sub_field_leaf_ranges.len()
                )
            })?;
        let root_node = self.root_node()?;
        let (projected_node, projected_dtype) =
            root_node.project_subfields(&self.dtype, &[FieldId(sub_field_idx)])?;
        Ok(ShreddedSubFieldLeaf {
            pack: self.clone(),
            sub_leaves: Arc::from_iter(sub_leaves_range),
            projected_node: Arc::new(projected_node),
            projected_dtype,
        })
    }

    /// Projects this `ShreddedPack` under nested `masks: &[FieldMask]` into a pruned `Plan::Leaf`,
    /// reading strictly the referenced physical Parquet leaf columns (`0` I/O on unreferenced leaves!).
    pub fn into_projected_leaf(self, masks: &[FieldMask]) -> VortexResult<Arc<Plan>> {
        if masks.iter().any(FieldMask::matches_all) {
            return Ok(Arc::new(Plan::Leaf(Arc::new(self))));
        }
        let (projected_node, leaves, projected_dtype) = self.resolve_node_and_leaves(masks)?;
        Ok(Arc::new(Plan::Leaf(Arc::new(ShreddedSubFieldLeaf {
            pack: self,
            sub_leaves: Arc::from(leaves),
            projected_node,
            projected_dtype,
        }))))
    }

    /// Returns telemetry counters for Dremel `ColumnCache` reuse (`S4`).
    #[must_use]
    pub fn cache_stats(&self) -> &Arc<DremelCacheStats> {
        &self.cache_stats
    }

    /// Computes exact byte ranges required to decode `rows` (`0..N_parent`) for `leaves`
    /// using native `PageRangePlanner` (zero `ParquetPushDecoder`!).
    pub fn planned_ranges(&self, rows: &RowSet, leaves: &[usize]) -> VortexResult<Vec<Range<u64>>> {
        plan_multi_leaf_ranges(
            &self.metadata,
            self.row_group_idx,
            self.file_len,
            self.rg_rows,
            &self.window_range,
            rows,
            leaves,
        )
    }

    /// Decodes multiple sub-fields of a `List<Struct<f_0 .. f_{M-1}>>` one by one or in stages
    /// while sharing the Dremel list shell (`offsets` + `validity`) from `ColumnCache`
    /// and reassembling a single `List<Struct<...>>` (`S4`).
    pub fn reassemble_shared_list_struct(
        sub_lists: Vec<(String, ArrayRef)>,
    ) -> VortexResult<ArrayRef> {
        if sub_lists.is_empty() {
            vortex_bail!("Cannot reassemble empty sub_lists");
        }
        let mut names = Vec::with_capacity(sub_lists.len());
        let mut elem_cols = Vec::with_capacity(sub_lists.len());
        let mut shared_list: Option<(ArrayRef, Validity)> = None;
        let mut shared_lv: Option<(ArrayRef, ArrayRef, Validity)> = None;

        for (name, arr) in sub_lists {
            if let Some(list_arr) = arr.as_opt::<List>() {
                if shared_list.is_none() {
                    shared_list = Some((list_arr.offsets().clone(), list_arr.list_validity()));
                }
                let elements = list_arr.elements();
                let inner_col = match elements.as_opt::<Struct>() {
                    Some(st) => st.unmasked_field(0).clone(),
                    None => elements.clone(),
                };
                names.push(name);
                elem_cols.push(inner_col);
                continue;
            }
            let lv = arr
                .as_opt::<ListView>()
                .ok_or_else(|| vortex_err!("Expected List/ListViewArray for sub-field {name}"))?;
            if shared_lv.is_none() {
                shared_lv = Some((
                    lv.offsets().clone(),
                    lv.sizes().clone(),
                    lv.listview_validity(),
                ));
            }
            let elements = lv.elements();
            let inner_col = match elements.as_opt::<Struct>() {
                Some(st) => st.unmasked_field(0).clone(),
                None => elements.clone(),
            };
            names.push(name);
            elem_cols.push(inner_col);
        }

        let elem_len = elem_cols.first().map_or(0, ArrayRef::len);
        let field_names: FieldNames = names.into_iter().collect();
        let elem_struct =
            StructArray::try_new(field_names, elem_cols, elem_len, Validity::NonNullable)?
                .into_array();

        if let Some((offsets, list_validity)) = shared_list {
            let rebuilt = unsafe { ListArray::new_unchecked(elem_struct, offsets, list_validity) };
            return Ok(rebuilt.into_array());
        }
        let (offsets, sizes, list_validity) =
            shared_lv.ok_or_else(|| vortex_err!("Missing list shell"))?;
        let rebuilt =
            unsafe { ListViewArray::new_unchecked(elem_struct, offsets, sizes, list_validity) };
        Ok(rebuilt.into_array())
    }

    fn root_node(&self) -> VortexResult<&Arc<DremelNode>> {
        match &self.compiled_root {
            Ok(node) => Ok(node),
            Err(err) => Err(vortex_err!("Invalid ShreddedPack Dremel schema: {err}")),
        }
    }

    fn resolve_node_and_leaves(
        &self,
        masks: &[FieldMask],
    ) -> VortexResult<(Arc<DremelNode>, Vec<usize>, DType)> {
        let root_node = self.root_node()?;
        if masks.iter().any(FieldMask::matches_all) || matches!(self.dtype, DType::Extension(_)) {
            return Ok((
                Arc::clone(root_node),
                self.leaf_range.clone().collect(),
                self.dtype.clone(),
            ));
        }
        let (proj_node, proj_dtype) = root_node.project_masks(&self.dtype, masks)?;
        let mut leaves = Vec::new();
        proj_node.collect_leaves(&mut leaves);
        leaves.sort_unstable();
        leaves.dedup();
        Ok((Arc::new(proj_node), leaves, proj_dtype))
    }

    fn decode_from_slices(
        &self,
        rows: &RowSet,
        node: &DremelNode,
        proj_dtype: &DType,
        slices: &[(Range<u64>, Bytes)],
        col_cache: Option<&mut ColumnCache>,
    ) -> VortexResult<ArrayRef> {
        let rg_runs = PageRangePlanner::to_rg_row_runs(rows, &self.window_range, self.rg_rows);
        if rg_runs.is_empty() {
            return empty_nested_array(node, proj_dtype);
        }

        let reader = Arc::new(SparseChunkReader::from_slices(self.file_len, slices)?);

        // Fast 1-level `List<T>` path (`max_rep == 1`, single leaf, e.g. `statpopgen_5k`!):
        if let DremelNode::List {
            item_rep: 1,
            elem,
            nullable,
            ..
        } = node
            && let DremelNode::Leaf(spec) = elem.as_ref()
            && spec.max_rep == 1
        {
            let dict_slot = self
                .shared_dicts
                .as_ref()
                .map(|sd| sd.fallback_slot(spec.leaf_idx));
            let (pages, dict) = load_leaf_pages(
                &self.metadata,
                self.row_group_idx,
                spec.leaf_idx,
                &spec.dtype,
                self.file_len,
                self.rg_rows,
                &rg_runs,
                &reader,
                dict_slot.as_deref(),
            )?;
            let descr = self
                .metadata
                .file_metadata()
                .schema_descr()
                .column(spec.leaf_idx);
            if let Some(fast_arr) =
                try_decode_fast_1level_list(spec, *nullable, &descr, &pages, dict.as_ref())?
            {
                return Ok(fast_arr);
            }
        }

        // Fast 1-level `FixedSizeList<T, D>` path (`S5` filtered vector hydration: skips 100% of
        // Dremel level decoding and gathers strictly the selected `RowSet` vector byte slices!).
        if let DremelNode::FixedSizeList {
            item_rep: 1,
            list_size,
            elem,
            nullable,
            ..
        } = node
            && let DremelNode::Leaf(spec) = elem.as_ref()
            && spec.max_rep == 1
            && *list_size > 0
        {
            let dict_slot = self
                .shared_dicts
                .as_ref()
                .map(|sd| sd.fallback_slot(spec.leaf_idx));
            let (pages, _dict) = load_leaf_pages(
                &self.metadata,
                self.row_group_idx,
                spec.leaf_idx,
                &spec.dtype,
                self.file_len,
                self.rg_rows,
                &rg_runs,
                &reader,
                dict_slot.as_deref(),
            )?;
            let descr = self
                .metadata
                .file_metadata()
                .schema_descr()
                .column(spec.leaf_idx);
            if let Some(fast_fsl) =
                try_decode_fast_fixed_size_list(spec, *list_size, *nullable, &descr, &pages)?
            {
                return Ok(fast_fsl);
            }
        }

        // Only populate `ColumnCache` Dremel shell when this root column has multiple struct sub-fields (`S4`)!
        let shell_cache = if !self.sub_field_leaf_ranges.is_empty() {
            let root_tag = (self.row_group_idx as u64)
                .wrapping_mul(1_000_003)
                .wrapping_add((self.root_field_id.0 as u64).wrapping_mul(3));
            col_cache.map(|cc| DremelShellCache {
                col_cache: cc,
                rows,
                offsets_tag: DREMEL_CACHE_TAG_BASE.wrapping_add(root_tag),
                validity_tag: DREMEL_CACHE_TAG_BASE.wrapping_add(root_tag + 1),
                stats: &self.cache_stats,
            })
        } else {
            None
        };

        decode_dremel_tree(
            node,
            proj_dtype,
            &self.metadata,
            self.row_group_idx,
            self.file_len,
            self.rg_rows,
            &rg_runs,
            &reader,
            self.shared_dicts.as_deref(),
            shell_cache,
            &self.session,
        )
    }

    fn compute_subfield_leaf_ranges(
        dt: &DataType,
        leaf_range: &Range<usize>,
    ) -> Arc<[Range<usize>]> {
        let struct_fields: Option<&Fields> = match dt {
            DataType::Struct(fields) => Some(fields),
            DataType::List(elem)
            | DataType::LargeList(elem)
            | DataType::ListView(elem)
            | DataType::LargeListView(elem) => match elem.data_type() {
                DataType::Struct(fields) => Some(fields),
                _ => None,
            },
            _ => None,
        };
        let Some(fields) = struct_fields else {
            return Arc::from([]);
        };
        let mut ranges = Vec::with_capacity(fields.len());
        let mut cur = leaf_range.start;
        for f in fields {
            let cnt = Self::count_arrow_leaves(f.data_type());
            let end = (cur + cnt).min(leaf_range.end);
            ranges.push(cur..end);
            cur = end;
        }
        Arc::from(ranges)
    }

    fn count_arrow_leaves(dt: &DataType) -> usize {
        match dt {
            DataType::Struct(fields) => fields
                .iter()
                .map(|f| Self::count_arrow_leaves(f.data_type()))
                .sum(),
            DataType::List(elem)
            | DataType::LargeList(elem)
            | DataType::ListView(elem)
            | DataType::LargeListView(elem)
            | DataType::FixedSizeList(elem, _) => Self::count_arrow_leaves(elem.data_type()),
            DataType::Map(entries, _) => Self::count_arrow_leaves(entries.data_type()),
            _ => 1,
        }
    }
}

impl NestedNode for ShreddedPack {
    fn row_count(&self) -> u64 {
        self.window_range
            .end
            .saturating_sub(self.window_range.start)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute(
        &self,
        rows: &RowSet,
        masks: &[FieldMask],
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>> {
        let rows = rows.clone();
        let scheduler = Arc::clone(io.scheduler());
        // Stage required read batch synchronously on the caller's `IoCx` session before awaiting!
        let prep =
            self.resolve_node_and_leaves(masks)
                .and_then(|(proj_node, leaves, proj_dtype)| {
                    let needed = self.planned_ranges(&rows, &leaves)?;
                    let targets = ParquetRangeSlicer::build_targets(self.object_id, &needed)?;
                    let batch = if targets.is_empty() {
                        None
                    } else {
                        let mut builder = ReadBatchBuilder::with_capacity(targets.len());
                        for &t in &targets {
                            let _ = builder.add_fetch(t);
                        }
                        let b = io.session_mut().submit_batch(builder, Priority::Demand);
                        scheduler.flush(io.session_mut(), None);
                        Some((b, targets))
                    };
                    Ok((proj_node, proj_dtype, needed, batch))
                });

        Box::pin(async move {
            let (proj_node, proj_dtype, needed, maybe_batch) = prep?;
            let Some((batch, targets)) = maybe_batch else {
                return empty_nested_array(&proj_node, &proj_dtype);
            };
            let handles = std::future::poll_fn(|cx| match batch.poll() {
                ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
                ReadBatchStep::Blocked(waiter) => {
                    if waiter.register(cx.waker().clone()) {
                        match batch.poll() {
                            ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
                            ReadBatchStep::Blocked(_) => std::task::Poll::Pending,
                        }
                    } else {
                        std::task::Poll::Pending
                    }
                }
            })
            .await
            .map_err(|e| vortex_err!("{e}"))?;

            let entries: Vec<_> = targets.into_iter().zip(handles).collect();
            let mut slices = Vec::with_capacity(needed.len());
            for r in &needed {
                let bytes = ParquetRangeSlicer::slice_exact(r, &entries)?;
                slices.push((r.clone(), bytes));
            }
            self.decode_from_slices(&rows, &proj_node, &proj_dtype, &slices, None)
        })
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

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        let leaves: Vec<usize> = self.leaf_range.clone().collect();
        if let Ok(ranges) = self.planned_ranges(rows, &leaves)
            && let Ok(targets) = ParquetRangeSlicer::build_targets(self.object_id, &ranges)
        {
            for target in targets {
                out.push(IoRequest::new(
                    IoRequestId(0),
                    target,
                    IoIntent::Fetch(Priority::Demand),
                ));
            }
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let root_node = self.root_node()?;
        let leaves: Vec<usize> = self.leaf_range.clone().collect();
        let needed = self.planned_ranges(rows, &leaves)?;
        let slices = slice_range_pairs_from_read_buffers(self.object_id, &needed, bufs)?;
        self.decode_from_slices(
            rows,
            root_node,
            &self.dtype,
            &slices,
            Some(cx.col_cache_mut()),
        )
    }
}

/// Single sub-field `LeafNode` inside a nested `ShreddedPack` (`List<Struct<f_0 .. f_{M-1}>>`),
/// used for late-materialization across nested struct leaves while sharing Dremel `offsets`/`validity`
/// in `EvalCx::col_cache_mut()` (`S4`).
#[derive(Debug)]
pub struct ShreddedSubFieldLeaf {
    pack: ShreddedPack,
    sub_leaves: Arc<[usize]>,
    projected_node: Arc<DremelNode>,
    projected_dtype: DType,
}

impl LeafNode for ShreddedSubFieldLeaf {
    fn row_count(&self) -> u64 {
        LeafNode::row_count(&self.pack)
    }

    fn dtype(&self) -> &DType {
        &self.projected_dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        self.pack.seekable_granularity()
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if let Ok(ranges) = self.pack.planned_ranges(rows, &self.sub_leaves)
            && let Ok(targets) = ParquetRangeSlicer::build_targets(self.pack.object_id, &ranges)
        {
            for target in targets {
                out.push(IoRequest::new(
                    IoRequestId(0),
                    target,
                    IoIntent::Fetch(Priority::Demand),
                ));
            }
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let needed = self.pack.planned_ranges(rows, &self.sub_leaves)?;
        let slices = slice_range_pairs_from_read_buffers(self.pack.object_id, &needed, bufs)?;
        self.pack.decode_from_slices(
            rows,
            &self.projected_node,
            &self.projected_dtype,
            &slices,
            Some(cx.col_cache_mut()),
        )
    }
}
