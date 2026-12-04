//! `ShreddedPack` (`NestedNode` & `LeafNode`) for Parquet nested, repeated, `FixedSizeList`, and `Variant` columns (`R5`, `S1`, `S3`, `S4`, `S5`).
//!
//! Operates **strictly in parent row coordinates `0..N_parent`** (`R5`):
//! - Translates parent `RowSet` (`Range`, `Runs`, `Indices`, `Bitmap`, `Roaring`) into RowGroup-local
//!   `RowSelection` so `OffsetIndex` skips unselected pages — including skipping unmatching
//!   `FixedSizeList<f32, 1536>` vector pages before decode (`S5`).
//! - Projects sub-fields inside nested `Struct`s (`List<Struct<50>>` / `Struct<...>`) in $O(K_{\text{sub}})$
//!   via `ColMask`, and caches decoded Dremel list/struct offsets & validity once in `ColumnCache`
//!   across sibling struct leaves (`S4`).
//! - Preserves per-chunk shredded `arrow.parquet.variant` (`ParquetVariantArray`) without
//!   concatenating mismatched shredding schemas before `variant_get` (`R14`, `S1`).

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Fields};
use futures::future::BoxFuture;
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::push_decoder::{ParquetPushDecoder, ParquetPushDecoderBuilder, RowGroupSelection};
use vortex_array::arrays::list::{ListArrayExt, ListArraySlotsExt};
use vortex_array::arrays::listview::{ListViewArrayExt, ListViewArraySlotsExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ListArray, ListViewArray, StructArray};
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::{ArrayRef, IntoArray};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use crate::io::{IoIntent, IoRequest, IoRequestId, ObjectId, Priority};
use crate::morsel::ColumnCache;
use crate::plan::{
    ColMask, EvalCx, FieldId, IoCx, LeafNode, NestedNode, Plan, ReadBuffers, RowSet,
    SeekGranularity,
};

use super::chunk::{
    ParquetColumnChunk, batches_col_to_vortex, row_set_to_rg_selection,
    slice_ranges_from_read_buffers,
};
use super::metadata::{ParquetRangeSlicer, pq_err};

/// Synthetic `FieldId` namespace in `ColumnCache` for shared Dremel list offsets & validity (`S4`).
const DREMEL_CACHE_TAG_BASE: usize = usize::MAX - (1 << 20);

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

/// Parquet nested/shredded column node (`List`, `FixedSizeList`, `Map`, `Struct`, `Variant`),
/// operating strictly in `0..N_parent` (`R5`).
#[derive(Clone, Debug)]
pub struct ShreddedPack {
    object_id: ObjectId,
    row_group_idx: usize,
    rg_rows: u64,
    window_range: Range<u64>,
    root_field_id: FieldId,
    leaf_range: Range<usize>,
    sub_field_leaf_ranges: Arc<[Range<usize>]>,
    arrow_meta: ArrowReaderMetadata,
    arrow_field: Arc<Field>,
    dtype: DType,
    has_offset_index: bool,
    session: VortexSession,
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
        let sub_field_leaf_ranges =
            Self::compute_subfield_leaf_ranges(arrow_field.data_type(), &leaf_range);
        Self {
            object_id,
            row_group_idx,
            rg_rows,
            window_range,
            root_field_id,
            leaf_range,
            sub_field_leaf_ranges,
            arrow_meta,
            arrow_field,
            dtype,
            has_offset_index,
            session,
            cache_stats: Arc::new(DremelCacheStats::default()),
        }
    }

    /// Wraps this `ShreddedPack` directly into `Plan::Nested`.
    #[must_use]
    pub fn into_nested_plan(self) -> Arc<Plan> {
        Arc::new(Plan::Nested(Arc::new(self)))
    }

    /// Creates a sub-leaf `LeafNode` for child `sub_field_idx` inside a `List<Struct<...>>` or
    /// `Struct<...>` column, sharing this `ShreddedPack`'s Dremel topology cache key (`S4`)!
    pub fn subfield_leaf(&self, sub_field_idx: usize) -> VortexResult<ShreddedSubFieldLeaf> {
        let sub_leaves = self
            .sub_field_leaf_ranges
            .get(sub_field_idx)
            .cloned()
            .ok_or_else(|| {
                vortex_err!(
                    "Nested sub-field {sub_field_idx} out of bounds ({})",
                    self.sub_field_leaf_ranges.len()
                )
            })?;
        let projected_arrow = Self::project_arrow_field(&self.arrow_field, &[FieldId(sub_field_idx)])?;
        let projected_dtype = self.session.arrow().from_arrow_field(&projected_arrow)?;
        Ok(ShreddedSubFieldLeaf {
            pack: self.clone(),
            sub_field_idx,
            sub_leaves,
            projected_arrow: Arc::new(projected_arrow),
            projected_dtype,
        })
    }

    /// Returns telemetry counters for Dremel `ColumnCache` reuse (`S4`).
    #[must_use]
    pub fn cache_stats(&self) -> &Arc<DremelCacheStats> {
        &self.cache_stats
    }

    fn compute_subfield_leaf_ranges(dt: &DataType, leaf_range: &Range<usize>) -> Arc<[Range<usize>]> {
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
            DataType::Struct(fields) => fields.iter().map(|f| Self::count_arrow_leaves(f.data_type())).sum(),
            DataType::List(elem)
            | DataType::LargeList(elem)
            | DataType::ListView(elem)
            | DataType::LargeListView(elem)
            | DataType::FixedSizeList(elem, _) => Self::count_arrow_leaves(elem.data_type()),
            DataType::Map(entries, _) => Self::count_arrow_leaves(entries.data_type()),
            _ => 1,
        }
    }

    fn resolve_leaves_and_field(&self, cols: &ColMask) -> VortexResult<(Vec<usize>, Arc<Field>, DType)> {
        // Never sub-slice canonical extension types (like `arrow.parquet.variant`) directly here
        // unless `ColMask::all()`, so `ParquetVariantArray` metadata stays intact.
        if cols.is_all()
            || self.sub_field_leaf_ranges.is_empty()
            || self.arrow_field.extension_type_name().is_some()
        {
            return Ok((
                self.leaf_range.clone().collect(),
                Arc::clone(&self.arrow_field),
                self.dtype.clone(),
            ));
        }
        let ids = cols.indices().unwrap_or(&[]);
        let mut leaves = Vec::new();
        for &id in ids {
            let r = self.sub_field_leaf_ranges.get(id.0).ok_or_else(|| {
                vortex_err!("Sub-field FieldId({}) out of bounds", id.0)
            })?;
            leaves.extend(r.clone());
        }
        let proj_field = Arc::new(Self::project_arrow_field(&self.arrow_field, ids)?);
        let proj_dtype = self.session.arrow().from_arrow_field(proj_field.as_ref())?;
        Ok((leaves, proj_field, proj_dtype))
    }

    fn project_arrow_field(field: &Field, ids: &[FieldId]) -> VortexResult<Field> {
        match field.data_type() {
            DataType::Struct(fields) => {
                let mut sub = Vec::with_capacity(ids.len());
                for &id in ids {
                    let f = fields
                        .get(id.0)
                        .ok_or_else(|| vortex_err!("Struct field {} out of bounds", id.0))?;
                    sub.push(Arc::clone(f));
                }
                Ok(field
                    .clone()
                    .with_data_type(DataType::Struct(Fields::from(sub))))
            }
            DataType::List(elem) => {
                let proj_elem = Self::project_arrow_field(elem.as_ref(), ids)?;
                Ok(field
                    .clone()
                    .with_data_type(DataType::List(Arc::new(proj_elem))))
            }
            DataType::LargeList(elem) => {
                let proj_elem = Self::project_arrow_field(elem.as_ref(), ids)?;
                Ok(field
                    .clone()
                    .with_data_type(DataType::LargeList(Arc::new(proj_elem))))
            }
            _ => vortex_bail!("Sub-field projection unsupported on {:?}", field.data_type()),
        }
    }

    fn build_decoder(&self, rows: &RowSet, leaves: &[usize]) -> VortexResult<ParquetPushDecoder> {
        let parquet_schema = self.arrow_meta.parquet_schema();
        let proj = ProjectionMask::leaves(parquet_schema, leaves.iter().copied());
        let selection = row_set_to_rg_selection(rows, &self.window_range, self.rg_rows)?;
        ParquetPushDecoderBuilder::new_with_metadata(self.arrow_meta.clone())
            .with_projection(proj)
            .with_batch_size(ParquetColumnChunk::DEFAULT_BATCH_SIZE)
            .with_row_group_selections(vec![RowGroupSelection::new(self.row_group_idx, selection)])
            .build()
            .map_err(pq_err)
    }

    /// Computes exact byte ranges required to decode `rows` (`0..N_parent`) for `leaves`.
    pub fn planned_ranges(&self, rows: &RowSet, leaves: &[usize]) -> VortexResult<Vec<Range<u64>>> {
        if rows.is_empty() || self.window_range.is_empty() || leaves.is_empty() {
            return Ok(Vec::new());
        }
        let mut decoder = self.build_decoder(rows, leaves)?;
        match decoder.try_next_reader().map_err(pq_err)? {
            DecodeResult::NeedsData(ranges) => Ok(ranges),
            DecodeResult::Data(_) | DecodeResult::Finished => Ok(Vec::new()),
        }
    }

    fn decode_from_buffers(
        &self,
        rows: &RowSet,
        leaves: &[usize],
        proj_field: &Field,
        proj_dtype: &DType,
        bufs: &ReadBuffers,
        col_cache: Option<&mut ColumnCache>,
    ) -> VortexResult<ArrayRef> {
        if rows.is_empty() || self.window_range.is_empty() {
            return batches_col_to_vortex(&[], 0, proj_field, proj_dtype, &self.session);
        }
        let mut decoder = self.build_decoder(rows, leaves)?;
        let mut batches: Vec<RecordBatch> = Vec::new();
        loop {
            match decoder.try_next_reader().map_err(pq_err)? {
                DecodeResult::NeedsData(needed) => {
                    let slices = slice_ranges_from_read_buffers(self.object_id, &needed, bufs)?;
                    decoder.push_ranges(needed, slices).map_err(pq_err)?;
                }
                DecodeResult::Data(reader) => {
                    for batch_res in reader {
                        let b = batch_res.map_err(|e| vortex_err!("{e}"))?;
                        batches.push(b);
                    }
                }
                DecodeResult::Finished => break,
            }
        }
        let decoded = batches_col_to_vortex(&batches, 0, proj_field, proj_dtype, &self.session)?;
        if let Some(cache) = col_cache {
            return self.share_dremel_shell(rows, decoded, cache);
        }
        Ok(decoded)
    }

    /// Shares decoded Dremel list `offsets` (and `sizes` for `ListView`) in `ColumnCache` across
    /// sibling struct leaves of the same `List<Struct<...>>` column (`S4`)!
    fn share_dremel_shell(
        &self,
        rows: &RowSet,
        decoded: ArrayRef,
        cache: &mut ColumnCache,
    ) -> VortexResult<ArrayRef> {
        let offsets_key = FieldId(DREMEL_CACHE_TAG_BASE.saturating_add(self.root_field_id.0 * 3));
        let sizes_key = FieldId(DREMEL_CACHE_TAG_BASE.saturating_add(self.root_field_id.0 * 3 + 1));

        if let Some(list_arr) = decoded.as_opt::<vortex_array::arrays::List>() {
            let elements = list_arr.elements().clone();
            let offsets = list_arr.offsets().clone();
            let validity = list_arr.list_validity();

            if let Some(cached_offsets) = cache.get(offsets_key, rows).cloned() {
                self.cache_stats.hits.fetch_add(1, Ordering::Relaxed);
                let rebuilt = unsafe { ListArray::new_unchecked(elements, cached_offsets, validity) };
                return Ok(rebuilt.into_array());
            }

            self.cache_stats.misses.fetch_add(1, Ordering::Relaxed);
            cache.insert(offsets_key, rows.clone(), offsets.clone());
            let rebuilt = unsafe { ListArray::new_unchecked(elements, offsets, validity) };
            return Ok(rebuilt.into_array());
        }

        if let Some(lv) = decoded.as_opt::<vortex_array::arrays::ListView>() {
            let elements = lv.elements().clone();
            let offsets = lv.offsets().clone();
            let sizes = lv.sizes().clone();
            let validity = lv.listview_validity();

            if let (Some(cached_offsets), Some(cached_sizes)) = (
                cache.get(offsets_key, rows).cloned(),
                cache.get(sizes_key, rows).cloned(),
            ) {
                self.cache_stats.hits.fetch_add(1, Ordering::Relaxed);
                let rebuilt = unsafe {
                    ListViewArray::new_unchecked(elements, cached_offsets, cached_sizes, validity)
                };
                return Ok(rebuilt.into_array());
            }

            self.cache_stats.misses.fetch_add(1, Ordering::Relaxed);
            cache.insert(offsets_key, rows.clone(), offsets.clone());
            cache.insert(sizes_key, rows.clone(), sizes.clone());

            let rebuilt = unsafe { ListViewArray::new_unchecked(elements, offsets, sizes, validity) };
            return Ok(rebuilt.into_array());
        }

        Ok(decoded)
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
        let mut shared_list: Option<(ArrayRef, vortex_array::validity::Validity)> = None;
        let mut shared_lv: Option<(ArrayRef, ArrayRef, vortex_array::validity::Validity)> = None;

        for (name, arr) in sub_lists {
            if let Some(list_arr) = arr.as_opt::<vortex_array::arrays::List>() {
                if shared_list.is_none() {
                    shared_list = Some((list_arr.offsets().clone(), list_arr.list_validity()));
                }
                let elements = list_arr.elements();
                let inner_col = match elements.as_opt::<vortex_array::arrays::Struct>() {
                    Some(st) => st.unmasked_field(0).clone(),
                    None => elements.clone(),
                };
                names.push(name);
                elem_cols.push(inner_col);
                continue;
            }
            let lv = arr
                .as_opt::<vortex_array::arrays::ListView>()
                .ok_or_else(|| vortex_err!("Expected List/ListViewArray for sub-field {name}"))?;
            if shared_lv.is_none() {
                shared_lv = Some((
                    lv.offsets().clone(),
                    lv.sizes().clone(),
                    lv.listview_validity(),
                ));
            }
            let elements = lv.elements();
            let inner_col = match elements.as_opt::<vortex_array::arrays::Struct>() {
                Some(st) => st.unmasked_field(0).clone(),
                None => elements.clone(),
            };
            names.push(name);
            elem_cols.push(inner_col);
        }

        let elem_len = elem_cols.first().map_or(0, ArrayRef::len);
        let field_names: FieldNames = names.into_iter().collect();
        let elem_struct = StructArray::try_new(
            field_names,
            elem_cols,
            elem_len,
            vortex_array::validity::Validity::NonNullable,
        )?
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
}

impl NestedNode for ShreddedPack {
    fn row_count(&self) -> u64 {
        self.window_range.end.saturating_sub(self.window_range.start)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute(
        &self,
        rows: &RowSet,
        cols: &ColMask,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>> {
        let rows = rows.clone();
        let cols = cols.clone();
        let scheduler = Arc::clone(io.scheduler());
        // Stage initial required read batch synchronously on the caller's `IoCx` session before awaiting!
        let prep = self
            .resolve_leaves_and_field(&cols)
            .and_then(|(leaves, proj_field, proj_dtype)| {
                let needed = self.planned_ranges(&rows, &leaves)?;
                let targets = ParquetRangeSlicer::build_targets(self.object_id, &needed)?;
                let batch = if targets.is_empty() {
                    None
                } else {
                    let mut builder = crate::io::ReadBatchBuilder::with_capacity(targets.len());
                    for &t in &targets {
                        let _ = builder.add_fetch(t);
                    }
                    let b = io.session_mut().submit_batch(builder, Priority::Demand);
                    scheduler.flush(io.session_mut(), None);
                    Some((b, targets))
                };
                Ok((leaves, proj_field, proj_dtype, needed, batch))
            });

        Box::pin(async move {
            let (leaves, proj_field, proj_dtype, needed, maybe_batch) = prep?;
            let Some((batch, targets)) = maybe_batch else {
                return batches_col_to_vortex(&[], 0, &proj_field, &proj_dtype, &self.session);
            };
            let handles = std::future::poll_fn(|cx| match batch.poll() {
                crate::io::ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
                crate::io::ReadBatchStep::Blocked(waiter) => {
                    if waiter.register(cx.waker().clone()) {
                        match batch.poll() {
                            crate::io::ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
                            crate::io::ReadBatchStep::Blocked(_) => std::task::Poll::Pending,
                        }
                    } else {
                        std::task::Poll::Pending
                    }
                }
            })
            .await
            .map_err(|e| vortex_err!("{e}"))?;

            let entries: Vec<_> = targets.into_iter().zip(handles).collect();
            let fetched_slices: Vec<_> = needed
                .iter()
                .map(|r| ParquetRangeSlicer::slice_exact(r, &entries))
                .collect::<VortexResult<_>>()?;

            let mut decoder = self.build_decoder(&rows, &leaves)?;
            decoder.push_ranges(needed, fetched_slices).map_err(pq_err)?;
            let mut batches = Vec::new();
            loop {
                match decoder.try_next_reader().map_err(pq_err)? {
                    DecodeResult::NeedsData(more) => {
                        let sub_scope = scheduler.scope();
                        let mut sub_sess = scheduler.session(&sub_scope);
                        let more_slices = ParquetRangeSlicer::fetch_ranges(
                            self.object_id,
                            &more,
                            Priority::Demand,
                            &scheduler,
                            &mut sub_sess,
                            Some(&sub_scope),
                        )
                        .await?;
                        decoder.push_ranges(more, more_slices).map_err(pq_err)?;
                    }
                    DecodeResult::Data(reader) => {
                        for b in reader {
                            batches.push(b.map_err(|e| vortex_err!("{e}"))?);
                        }
                    }
                    DecodeResult::Finished => break,
                }
            }
            batches_col_to_vortex(&batches, 0, &proj_field, &proj_dtype, &self.session)
        })
    }
}

impl LeafNode for ShreddedPack {
    fn row_count(&self) -> u64 {
        self.window_range.end.saturating_sub(self.window_range.start)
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
        let leaves: Vec<usize> = self.leaf_range.clone().collect();
        self.decode_from_buffers(
            rows,
            &leaves,
            &self.arrow_field,
            &self.dtype,
            bufs,
            Some(cx.col_cache_mut()),
        )
    }
}

/// Single sub-field `LeafNode` inside a nested `ShreddedPack` (`List<Struct<f_0 .. f_{M-1}>>`),
/// used for late-materialization across nested struct leaves while sharing Dremel `offsets`/`sizes`
/// in `EvalCx::col_cache_mut()` (`S4`).
#[derive(Debug)]
pub struct ShreddedSubFieldLeaf {
    pack: ShreddedPack,
    sub_field_idx: usize,
    sub_leaves: Range<usize>,
    projected_arrow: Arc<Field>,
    projected_dtype: DType,
}

impl ShreddedSubFieldLeaf {
    /// Sub-field index within the nested struct.
    #[must_use]
    pub const fn sub_field_idx(&self) -> usize {
        self.sub_field_idx
    }
}

impl LeafNode for ShreddedSubFieldLeaf {
    fn row_count(&self) -> u64 {
        self.pack.window_range.end.saturating_sub(self.pack.window_range.start)
    }

    fn dtype(&self) -> &DType {
        &self.projected_dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        if self.pack.has_offset_index {
            SeekGranularity::Row
        } else {
            SeekGranularity::RowGroup
        }
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        let leaves: Vec<usize> = self.sub_leaves.clone().collect();
        if let Ok(ranges) = self.pack.planned_ranges(rows, &leaves)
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
        let leaves: Vec<usize> = self.sub_leaves.clone().collect();
        self.pack.decode_from_buffers(
            rows,
            &leaves,
            &self.projected_arrow,
            &self.projected_dtype,
            bufs,
            Some(cx.col_cache_mut()),
        )
    }
}
