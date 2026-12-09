//! Sans-IO `ShreddedPack` (`NestedNode` & `LeafNode`) for Parquet nested, repeated,
//! `FixedSizeList`, `Map`, and `Variant` columns (`R5`, `S1`, `S3`, `S4`, `S5`), powered by
//! `parquet::arrow::array_reader::ArrayReaderBuilder` (via `ParquetRecordBatchReader::try_new_with_row_groups`).
//!
//! Operates strictly in parent row coordinates `0..N_parent` (`R5`):
//! - Plans minimal `OffsetIndex` byte ranges via `PageRangePlanner::plan_ranges` (`S5` sparse vector skip).
//! - Streams decompressed pages via `SparseRowGroup` (`FastPageDecompressor` + `ThreadCodecPool` +
//!   `DecompressedPageCache` + `SerializedPageReader` fallback).
//! - Drives `rg_runs: &[Range<u64>]` using `RowSelection` (`skip_records` + `read_records` +
//!   `consume_batch()`) in a single fused Arrow batch, then imports zero-copy into Vortex arrays.
//! - Shares decoded outer `List` shells (`offsets` + `validity`) in `ColumnCache` across sibling
//!   `ShreddedSubFieldLeaf`s (`S4` `List<Struct<50>>`).

mod page_io;
mod schema;

#[cfg(test)]
mod tests;

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_schema::{DataType, Field, Fields, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReader};
use parquet::file::metadata::ParquetMetaData;
use vortex_array::arrays::list::{ListArrayExt, ListArraySlotsExt};
use vortex_array::arrays::listview::{ListViewArrayExt, ListViewArraySlotsExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    ConstantArray, List, ListArray, ListView, ListViewArray, Struct, StructArray,
};
use vortex_array::dtype::{DType, FieldNames, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_ensure, vortex_err};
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
use super::metadata::{ParquetRangeSlicer, pq_err};
use super::pages::decompress::{PageRangePlanner, SparseChunkReader};
use page_io::{SparseRowGroup, plan_multi_leaf_ranges};
use schema::{
    CompiledNestedField, build_row_selection, count_arrow_leaves, empty_nested_array,
    import_arrow_to_vortex,
};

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

struct ShellCacheCtx<'a> {
    col_cache: &'a mut ColumnCache,
    rows: &'a RowSet,
    offsets_tag: u64,
    validity_tag: u64,
    stats: &'a DremelCacheStats,
}

/// Parquet nested/shredded column node (`List`, `FixedSizeList`, `Map`, `Struct`, `Variant`),
/// operating strictly in `0..N_parent` (`R5`) via `ArrayReaderBuilder`.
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
    full_arrow_schema: SchemaRef,
    compiled_root: Result<Arc<CompiledNestedField>, Arc<VortexError>>,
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
        let metadata = Arc::clone(arrow_meta.metadata());
        let full_arrow_schema = Arc::clone(arrow_meta.schema());
        let parquet_schema = metadata.file_metadata().schema_descr();
        let sub_field_leaf_ranges =
            Self::compute_subfield_leaf_ranges(arrow_field.data_type(), &leaf_range);
        let compiled_root = CompiledNestedField::compile_root(
            parquet_schema,
            full_arrow_schema.fields(),
            root_field_id.0,
            &leaf_range,
            arrow_field,
            dtype.clone(),
        )
        .map(Arc::new)
        .map_err(Arc::new);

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
            full_arrow_schema,
            compiled_root,
            dtype,
            has_offset_index,
            session,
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

    /// Attaches RowGroup-shared dictionary cache handle (retained for API compatibility).
    #[must_use]
    pub fn with_shared_dicts(self, _shared_dicts: Arc<SharedRowGroupDictCache>) -> Self {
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
        let root_node = self.root_compiled()?;
        let parquet_schema = self.metadata.file_metadata().schema_descr();
        let projected = root_node.project_subfields(
            parquet_schema,
            self.full_arrow_schema.fields(),
            self.leaf_range.start,
            &[FieldId(sub_field_idx)],
            &self.session,
        )?;
        Ok(ShreddedSubFieldLeaf {
            pack: self.clone(),
            sub_leaves: Arc::from_iter(sub_leaves_range),
            projected: Arc::new(projected),
        })
    }

    /// Projects this `ShreddedPack` under nested `masks: &[FieldMask]` into a pruned `Plan::Leaf`,
    /// reading strictly the referenced physical Parquet leaf columns (`0` I/O on unreferenced leaves!).
    pub fn into_projected_leaf(self, masks: &[FieldMask]) -> VortexResult<Arc<Plan>> {
        if masks.iter().any(FieldMask::matches_all) {
            return Ok(Arc::new(Plan::Leaf(Arc::new(self))));
        }
        let projected = self.resolve_projected(masks)?;
        let sub_leaves = Arc::clone(&projected.leaves);
        Ok(Arc::new(Plan::Leaf(Arc::new(ShreddedSubFieldLeaf {
            pack: self,
            sub_leaves,
            projected,
        }))))
    }

    /// Returns telemetry counters for Dremel `ColumnCache` reuse (`S4`).
    #[must_use]
    pub fn cache_stats(&self) -> &Arc<DremelCacheStats> {
        &self.cache_stats
    }

    /// Computes exact byte ranges required to decode `rows` (`0..N_parent`) for `leaves`
    /// using native `PageRangePlanner`.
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

    /// Reassembles multiple decoded sub-fields of a `List<Struct<f_0 .. f_{M-1}>>` sharing the
    /// Dremel list shell (`offsets` + `validity`) from `ColumnCache` into a single `List<Struct<...>>` (`S4`).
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
            // SAFETY: `offsets` and `list_validity` come directly from the validated sibling `ListArray`,
            // whose element count equals `elem_len == elem_struct.len()`.
            let rebuilt = unsafe { ListArray::new_unchecked(elem_struct, offsets, list_validity) };
            return Ok(rebuilt.into_array());
        }
        let (offsets, sizes, list_validity) =
            shared_lv.ok_or_else(|| vortex_err!("Missing list shell"))?;
        // SAFETY: `offsets`, `sizes`, and `list_validity` come directly from the validated sibling `ListViewArray`.
        let rebuilt =
            unsafe { ListViewArray::new_unchecked(elem_struct, offsets, sizes, list_validity) };
        Ok(rebuilt.into_array())
    }

    fn root_compiled(&self) -> VortexResult<&Arc<CompiledNestedField>> {
        match &self.compiled_root {
            Ok(node) => Ok(node),
            Err(err) => Err(vortex_err!("Invalid ShreddedPack schema: {err}")),
        }
    }

    fn resolve_projected(&self, masks: &[FieldMask]) -> VortexResult<Arc<CompiledNestedField>> {
        let root_node = self.root_compiled()?;
        if masks.iter().any(FieldMask::matches_all) || matches!(self.dtype, DType::Extension(_)) {
            return Ok(Arc::clone(root_node));
        }
        let parquet_schema = self.metadata.file_metadata().schema_descr();
        Ok(Arc::new(root_node.project_masks(
            parquet_schema,
            self.full_arrow_schema.fields(),
            self.leaf_range.start,
            masks,
            &self.session,
        )?))
    }

    fn decode_from_slices(
        &self,
        rows: &RowSet,
        compiled: &CompiledNestedField,
        slices: &[(Range<u64>, Bytes)],
        col_cache: Option<&mut ColumnCache>,
    ) -> VortexResult<ArrayRef> {
        let rg_runs = PageRangePlanner::to_rg_row_runs(rows, &self.window_range, self.rg_rows);
        let expected_parents: usize = rg_runs
            .iter()
            .map(|r| usize::try_from(r.end.saturating_sub(r.start)).unwrap_or(0))
            .sum();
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
        let sparse_reader = Arc::new(SparseChunkReader::from_slices(self.file_len, slices)?);
        let rg = SparseRowGroup {
            metadata: &self.metadata,
            row_group_idx: self.row_group_idx,
            rg_rows: rg_rows_usize,
            file_len: self.file_len,
            reader: sparse_reader,
        };

        let selection = build_row_selection(&rg_runs, rg_rows_usize)?;
        let mut reader = ParquetRecordBatchReader::try_new_with_row_groups(
            &compiled.field_levels,
            &rg,
            expected_parents,
            selection,
        )
        .map_err(pq_err)?;

        let batch = reader
            .next()
            .transpose()
            .map_err(|e| vortex_err!("Parquet ArrayReader error: {e}"))?
            .ok_or_else(|| {
                vortex_err!("Parquet ArrayReader yielded 0 batches for {expected_parents} rows")
            })?;
        vortex_ensure!(
            batch.num_rows() == expected_parents && batch.num_columns() == 1,
            "Parquet ArrayReader batch shape ({} rows, {} cols) != expected ({expected_parents} rows, 1 col)",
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

        let arrow_arr = Arc::clone(batch.column(0));
        let imported = import_arrow_to_vortex(
            arrow_arr,
            compiled.arrow_field.as_ref(),
            &compiled.dtype,
            &self.session,
        )?;

        // Share outer `ListArray` shell (`offsets` + `validity`) in `ColumnCache` when this root
        // column has multiple struct sub-fields (`S4` `List<Struct<50>>`)!
        if !self.sub_field_leaf_ranges.is_empty()
            && let Some(cc) = col_cache
        {
            let root_tag = (self.row_group_idx as u64)
                .wrapping_mul(1_000_003)
                .wrapping_add((self.root_field_id.0 as u64).wrapping_mul(3));
            let cache_ctx = ShellCacheCtx {
                col_cache: cc,
                rows,
                offsets_tag: DREMEL_CACHE_TAG_BASE.wrapping_add(root_tag),
                validity_tag: DREMEL_CACHE_TAG_BASE.wrapping_add(root_tag + 1),
                stats: &self.cache_stats,
            };
            return apply_shared_list_shell(imported, cache_ctx);
        }

        Ok(imported)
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
            let cnt = count_arrow_leaves(f.data_type());
            let end = (cur + cnt).min(leaf_range.end);
            ranges.push(cur..end);
            cur = end;
        }
        Arc::from(ranges)
    }
}

fn apply_shared_list_shell(
    imported: ArrayRef,
    cache_ctx: ShellCacheCtx<'_>,
) -> VortexResult<ArrayRef> {
    let Some(list_arr) = imported.as_opt::<List>() else {
        return Ok(imported);
    };
    let nullable = imported.dtype().is_nullable();
    if let Some(cached_offsets) = cache_ctx
        .col_cache
        .get_shared(cache_ctx.offsets_tag, cache_ctx.rows)
        .cloned()
    {
        cache_ctx.stats.hits.fetch_add(1, Ordering::Relaxed);
        let list_validity = if !nullable {
            Validity::NonNullable
        } else if let Some(val_arr) = cache_ctx
            .col_cache
            .get_shared(cache_ctx.validity_tag, cache_ctx.rows)
            .cloned()
        {
            if val_arr
                .as_constant()
                .and_then(|s| s.as_bool_opt().and_then(|b| b.value()))
                == Some(false)
            {
                Validity::AllInvalid
            } else {
                Validity::Array(val_arr)
            }
        } else {
            Validity::AllValid
        };
        let elements = list_arr.elements().clone();
        // SAFETY: `cached_offsets` and `list_validity` were cached from the identical Dremel list
        // topology of sibling leaf 0 for this `(row_group_idx, root_field_id, RowSet)` and cover
        // `0..elements.len()`.
        let shared = unsafe { ListArray::new_unchecked(elements, cached_offsets, list_validity) };
        return Ok(shared.into_array());
    }

    cache_ctx.stats.misses.fetch_add(1, Ordering::Relaxed);
    cache_ctx.col_cache.insert_shared(
        cache_ctx.offsets_tag,
        cache_ctx.rows.clone(),
        list_arr.offsets().clone(),
    );
    match list_arr.list_validity() {
        Validity::Array(val_arr) => {
            cache_ctx.col_cache.insert_shared(
                cache_ctx.validity_tag,
                cache_ctx.rows.clone(),
                val_arr,
            );
        }
        Validity::AllInvalid => {
            let sentinel = ConstantArray::new(
                Scalar::bool(false, Nullability::NonNullable),
                list_arr.len(),
            )
            .into_array();
            cache_ctx.col_cache.insert_shared(
                cache_ctx.validity_tag,
                cache_ctx.rows.clone(),
                sentinel,
            );
        }
        Validity::NonNullable | Validity::AllValid => {}
    }
    Ok(imported)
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
        let prep = self.resolve_projected(masks).and_then(|proj| {
            let needed = self.planned_ranges(&rows, &proj.leaves)?;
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
            Ok((proj, needed, batch))
        });

        Box::pin(async move {
            let (proj, needed, maybe_batch) = prep?;
            let Some((batch, targets)) = maybe_batch else {
                return self.decode_from_slices(&rows, &proj, &[], None);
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
            self.decode_from_slices(&rows, &proj, &slices, None)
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
        let root_node = self.root_compiled()?;
        let needed = self.planned_ranges(rows, &root_node.leaves)?;
        let slices = slice_range_pairs_from_read_buffers(self.object_id, &needed, bufs)?;
        self.decode_from_slices(rows, root_node, &slices, Some(cx.col_cache_mut()))
    }
}

/// Single sub-field `LeafNode` inside a nested `ShreddedPack` (`List<Struct<f_0 .. f_{M-1}>>`),
/// used for late-materialization across nested struct leaves while sharing Dremel `offsets`/`validity`
/// in `EvalCx::col_cache_mut()` (`S4`).
#[derive(Debug)]
pub struct ShreddedSubFieldLeaf {
    pack: ShreddedPack,
    sub_leaves: Arc<[usize]>,
    projected: Arc<CompiledNestedField>,
}

impl LeafNode for ShreddedSubFieldLeaf {
    fn row_count(&self) -> u64 {
        LeafNode::row_count(&self.pack)
    }

    fn dtype(&self) -> &DType {
        &self.projected.dtype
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
        self.pack
            .decode_from_slices(rows, &self.projected, &slices, Some(cx.col_cache_mut()))
    }
}
