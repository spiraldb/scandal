//! Sans-IO `ShreddedPack` (`LeafNode`) for Parquet nested, repeated,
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
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use arrow_schema::{DataType, Field, SchemaRef};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReader};
use parquet::file::metadata::ParquetMetaData;
use vortex_array::arrays::list::{ListArrayExt, ListArraySlotsExt};
use vortex_array::arrays::{ConstantArray, List, ListArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexError, VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use scandal::io::{FetchPriority, IoIntent, IoRequest, ObjectId};
use scandal::morsel::ColumnCache;
use scandal::plan::{
    DecodeContext, FieldMask, FieldOrdinal, LeafNode, Plan, ReadBuffers, RowSet, SeekGranularity,
};

use super::chunk::slice_range_pairs_from_read_buffers;
use super::metadata::{ParquetRangeSlicer, pq_err};
use super::pages::decompress::{PageRangePlanner, SparseChunkReader};
use page_io::{SparseRowGroup, plan_multi_leaf_ranges};
use schema::{
    CompiledNestedField, build_row_selection, empty_nested_array, import_arrow_to_vortex,
};

/// Each pack reserves adjacent offsets and validity tags. Only projections
/// and clones of that pack share its object, row group, window and root.
static NEXT_SHELL_TAG: AtomicU64 = AtomicU64::new(0xD1E3_E100_0000_0000);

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
    tag: u64,
    session: &'a VortexSession,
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
    shell_tag: u64,
    leaf_range: Range<usize>,
    subfield_count: usize,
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
        let subfield_count = Self::subfield_count(arrow_field.data_type());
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
            shell_tag: NEXT_SHELL_TAG.fetch_add(2, Ordering::Relaxed),
            leaf_range,
            subfield_count,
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

    fn root_compiled(&self) -> VortexResult<&Arc<CompiledNestedField>> {
        match &self.compiled_root {
            Ok(node) => Ok(node),
            Err(err) => Err(vortex_err!("Invalid ShreddedPack schema: {err}")),
        }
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
        cx: &mut DecodeContext<'_>,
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
        let needed = self.planned_ranges(rows, &compiled.leaves)?;
        let slices = slice_range_pairs_from_read_buffers(self.object_id, &needed, bufs)?;
        let sparse_reader = Arc::new(SparseChunkReader::from_slices(self.file_len, &slices)?);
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
        if self.subfield_count > 0 {
            let cache_ctx = ShellCacheCtx {
                col_cache: cx.col_cache_mut(),
                rows,
                tag: self.shell_tag,
                session: &self.session,
                stats: &self.cache_stats,
            };
            return apply_shared_list_shell(imported, cache_ctx);
        }

        Ok(imported)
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
        .get_shared(cache_ctx.tag, cache_ctx.rows)
        .cloned()
    {
        cache_ctx.stats.hits.fetch_add(1, Ordering::Relaxed);
        let list_validity = if !nullable {
            Validity::NonNullable
        } else if let Some(val_arr) = cache_ctx
            .col_cache
            .get_shared(cache_ctx.tag + 1, cache_ctx.rows)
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
        // ColumnCache also accepts tags supplied by other format code.
        // Validate the shell before attaching it to this leaf's elements.
        let shared = ListArray::try_new(
            elements,
            cached_offsets,
            list_validity,
            &mut ExecutionCtx::new(cache_ctx.session.clone()),
        )?;
        return Ok(shared.into_array());
    }

    cache_ctx.stats.misses.fetch_add(1, Ordering::Relaxed);
    cache_ctx.col_cache.insert_shared(
        cache_ctx.tag,
        cache_ctx.rows.clone(),
        list_arr.offsets().clone(),
    );
    match list_arr.list_validity() {
        Validity::Array(val_arr) => {
            cache_ctx
                .col_cache
                .insert_shared(cache_ctx.tag + 1, cache_ctx.rows.clone(), val_arr);
        }
        Validity::AllInvalid => {
            let sentinel = ConstantArray::new(
                Scalar::bool(false, Nullability::NonNullable),
                list_arr.len(),
            )
            .into_array();
            cache_ctx
                .col_cache
                .insert_shared(cache_ctx.tag + 1, cache_ctx.rows.clone(), sentinel);
        }
        Validity::NonNullable | Validity::AllValid => {}
    }
    Ok(imported)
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
        if let Ok(root) = &self.compiled_root {
            self.field_reads(root, rows, out);
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decode_field(self.root_compiled()?, rows, bufs, cx)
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

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        self.pack.field_reads(&self.projected, rows, out);
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.pack.decode_field(&self.projected, rows, bufs, cx)
    }
}
