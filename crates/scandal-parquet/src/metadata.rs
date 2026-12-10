//! Sans-IO two-phase Parquet metadata & page-index loader driven via `scandal::io::IoScheduler`.
//!
//! Phase 1 decodes the Parquet footer with [`PageIndexPolicy::Skip`] (zero page-index or Bloom I/O).
//! After RowGroup min/max pruning, Phase 2 uses [`ParquetMetaDataPushDecoder::try_new_with_metadata`]
//! with [`ColumnChunkMask`] to fetch `ColumnIndex` and `OffsetIndex` **only** for surviving row
//! groups and required leaf columns, slicing coalesced `BufferHandle`s back to exact `Range<u64>`s
//! to satisfy `PushBuffers`'s strict range contract.

use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use parquet::DecodeResult;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::errors::ParquetError;
use parquet::file::metadata::{
    ColumnChunkMask, PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder,
};
use parquet::schema::types::{SchemaDescriptor, Type as SchemaType};
use rustc_hash::FxHashSet;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldName, FieldNames, MapDType, Nullability, StructFields};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use scandal::cache::PlanCacheIdentity;
use scandal::compile::CompiledConjunct;
use scandal::io::{
    ByteRead, IoScheduler, IoScope, IoSession, ObjectId, ObjectIdentity, Priority,
    ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::plan::{ColMask, FieldId, IoCx, LazyNode, Plan};

use super::ParquetPlanBuilder;
use super::bloom::ParquetBloomStore;
use super::stats::ParquetStatsExtractor;

/// Maximum chunk size for a single `ByteRead::Range` (`u32` length).
const MAX_SINGLE_READ_BYTES: u64 = 1 << 30;

/// Converts a `ParquetError` into a `VortexError`.
#[inline]
pub(crate) fn pq_err(err: ParquetError) -> VortexError {
    vortex_err!("{err}")
}

/// Converts an Arrow [`Field`] into a Vortex [`DType`], preserving registered extension plugins
/// (`arrow.uuid`, `arrow.json`, `arrow.parquet.variant`) while recursively supporting plain
/// `DataType::FixedSizeBinary(N)` (`-> DType::Binary`) and `DataType::Map` (`-> DType::Map`)
/// even when nested inside `Struct`, `List`, `FixedSizeList`, or `Map`.
pub(crate) fn arrow_field_to_vortex_dtype(
    field: &Field,
    session: &VortexSession,
) -> VortexResult<DType> {
    let nullability: Nullability = field.is_nullable().into();
    if field.extension_type_name().is_some() {
        return match session.arrow().from_arrow_field(field) {
            Ok(dt) => Ok(dt),
            Err(err) => {
                // If the caller passed a bare `VortexSession::empty()` without `vortex-uuid`
                // initialized, degrade `FixedSizeBinary(N)` gracefully to `DType::Binary`
                // instead of failing file open.
                if matches!(field.data_type(), DataType::FixedSizeBinary(_)) {
                    Ok(DType::Binary(nullability))
                } else {
                    Err(err)
                }
            }
        };
    }

    match field.data_type() {
        DataType::FixedSizeBinary(_) => Ok(DType::Binary(nullability)),
        DataType::Struct(fields) => {
            let mut names: Vec<FieldName> = Vec::with_capacity(fields.len());
            let mut dtypes: Vec<DType> = Vec::with_capacity(fields.len());
            for f in fields {
                names.push(f.name().as_str().into());
                dtypes.push(arrow_field_to_vortex_dtype(f.as_ref(), session)?);
            }
            Ok(DType::Struct(
                StructFields::new(names.into_iter().collect(), dtypes),
                nullability,
            ))
        }
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => Ok(DType::List(
            Arc::new(arrow_field_to_vortex_dtype(elem.as_ref(), session)?),
            nullability,
        )),
        DataType::FixedSizeList(elem, size) => {
            let sz = u32::try_from(*size)
                .map_err(|e| vortex_err!("Invalid FixedSizeList size {size}: {e}"))?;
            Ok(DType::FixedSizeList(
                Arc::new(arrow_field_to_vortex_dtype(elem.as_ref(), session)?),
                sz,
                nullability,
            ))
        }
        DataType::Map(entries, keys_sorted) => {
            vortex_ensure!(
                !entries.is_nullable(),
                "Arrow Map entries field must be non-nullable"
            );
            let DataType::Struct(fields) = entries.data_type() else {
                vortex_bail!(
                    "Arrow Map entries field must have Struct type, got {:?}",
                    entries.data_type()
                );
            };
            vortex_ensure!(
                fields.len() == 2,
                "Arrow Map entries struct must contain 2 fields, got {}",
                fields.len()
            );
            vortex_ensure!(
                !fields[0].is_nullable(),
                "Arrow Map key field must be non-nullable"
            );
            let key_dt = arrow_field_to_vortex_dtype(fields[0].as_ref(), session)?;
            let val_dt = arrow_field_to_vortex_dtype(fields[1].as_ref(), session)?;
            Ok(DType::Map(
                MapDType::try_new(key_dt, val_dt, *keys_sorted)?,
                nullability,
            ))
        }
        DataType::Dictionary(_, value_type) => arrow_field_to_vortex_dtype(
            &Field::new(
                field.name(),
                value_type.as_ref().clone(),
                field.is_nullable(),
            ),
            session,
        ),
        DataType::RunEndEncoded(_, values_field) => arrow_field_to_vortex_dtype(
            &Field::new(
                field.name(),
                values_field.data_type().clone(),
                field.is_nullable(),
            ),
            session,
        ),
        _ => session.arrow().from_arrow_field(field),
    }
}

/// Converts a top-level Arrow [`Schema`] into a non-nullable Vortex [`DType::Struct`].
pub(crate) fn arrow_schema_to_vortex_dtype(
    schema: &Schema,
    session: &VortexSession,
) -> VortexResult<DType> {
    let fields = schema.fields();
    let mut names: Vec<FieldName> = Vec::with_capacity(fields.len());
    let mut dtypes: Vec<DType> = Vec::with_capacity(fields.len());
    for f in fields {
        names.push(f.name().as_str().into());
        dtypes.push(arrow_field_to_vortex_dtype(f.as_ref(), session)?);
    }
    Ok(DType::Struct(
        StructFields::new(names.into_iter().collect(), dtypes),
        Nullability::NonNullable,
    ))
}

/// Precomputed $O(1)$ mapping between top-level Arrow/Parquet root fields (`FieldId`) and
/// contiguous physical leaf column ranges `[leaf_start..leaf_end)` in `SchemaDescriptor`.
#[derive(Clone, Debug)]
pub struct ParquetSchemaMap {
    arrow_meta: ArrowReaderMetadata,
    arrow_schema: SchemaRef,
    vortex_dtype: DType,
    root_leaf_ranges: Arc<[Range<usize>]>,
    leaf_to_root: Arc<[usize]>,
}

impl ParquetSchemaMap {
    /// Builds an $O(1)$ root-to-leaf column map from `ParquetMetaData` and `VortexSession`.
    pub fn try_new(
        metadata: &Arc<ParquetMetaData>,
        options: ArrowReaderOptions,
        session: &VortexSession,
    ) -> VortexResult<Self> {
        Self::try_new_selective(metadata, options, None, session)
    }

    /// Builds an $O(1)$ root-to-leaf column map, converting **only** `needed_roots` into Vortex
    /// field `DType`s (`O(K)` on 1,000+ column wide tables instead of `O(N)` `from_arrow_field` allocs!).
    pub fn try_new_selective(
        metadata: &Arc<ParquetMetaData>,
        options: ArrowReaderOptions,
        needed_roots: Option<&[FieldId]>,
        session: &VortexSession,
    ) -> VortexResult<Self> {
        let arrow_meta =
            ArrowReaderMetadata::try_new(Arc::clone(metadata), options).map_err(pq_err)?;
        let arrow_schema = Arc::clone(arrow_meta.schema());
        let vortex_dtype = match needed_roots {
            None => arrow_schema_to_vortex_dtype(arrow_schema.as_ref(), session)?,
            Some(ids) => {
                let wanted: FxHashSet<usize> = ids.iter().map(|f| f.0).collect();
                let fields = arrow_schema.fields();
                let mut names: Vec<FieldName> = Vec::with_capacity(fields.len());
                let mut dtypes = Vec::with_capacity(fields.len());
                for (idx, f) in fields.iter().enumerate() {
                    names.push(f.name().as_str().into());
                    if wanted.contains(&idx) {
                        dtypes.push(arrow_field_to_vortex_dtype(f.as_ref(), session)?);
                    } else {
                        dtypes.push(DType::Null);
                    }
                }
                let field_names: FieldNames = names.into_iter().collect();
                DType::Struct(
                    StructFields::new(field_names, dtypes),
                    Nullability::NonNullable,
                )
            }
        };

        let parquet_schema = metadata.file_metadata().schema_descr();
        let root_fields = parquet_schema.root_schema().get_fields();
        let mut root_leaf_ranges = Vec::with_capacity(root_fields.len());
        let mut leaf_to_root = Vec::with_capacity(parquet_schema.num_columns());

        let mut cursor = 0usize;
        for (root_idx, root_type) in root_fields.iter().enumerate() {
            let count = Self::count_leaves(root_type);
            let end = cursor.saturating_add(count);
            root_leaf_ranges.push(cursor..end);
            leaf_to_root.resize(end, root_idx);
            cursor = end;
        }

        if cursor != parquet_schema.num_columns() {
            vortex_bail!(
                "Parquet schema leaf count mismatch: counted {cursor}, descriptor has {}",
                parquet_schema.num_columns()
            );
        }

        Ok(Self {
            arrow_meta,
            arrow_schema,
            vortex_dtype,
            root_leaf_ranges: Arc::from(root_leaf_ranges),
            leaf_to_root: Arc::from(leaf_to_root),
        })
    }

    /// Returns the cached `ArrowReaderMetadata` built without destructive `with_schema` overrides (preserves `INT96`!).
    #[must_use]
    pub fn arrow_metadata(&self) -> &ArrowReaderMetadata {
        &self.arrow_meta
    }

    /// Refreshes the cached `ArrowReaderMetadata` with an enriched `ParquetMetaData` (e.g. after Phase 2 page-index load)
    /// so `ParquetPushDecoder` sees the loaded `ColumnIndex` and `OffsetIndex`!
    pub fn refresh_metadata(&mut self, metadata: &Arc<ParquetMetaData>) -> VortexResult<()> {
        self.arrow_meta =
            ArrowReaderMetadata::try_new(Arc::clone(metadata), ArrowReaderOptions::new())
                .map_err(pq_err)?;
        Ok(())
    }

    fn count_leaves(tp: &SchemaType) -> usize {
        if tp.is_primitive() {
            1
        } else {
            tp.get_fields().iter().map(|f| Self::count_leaves(f)).sum()
        }
    }

    /// Returns the Arrow `SchemaRef` (preserving `arrow.parquet.variant`, `arrow.uuid`, `arrow.json`).
    #[must_use]
    pub fn arrow_schema(&self) -> &SchemaRef {
        &self.arrow_schema
    }

    /// Returns the full file-level Vortex `DType::Struct`.
    #[must_use]
    pub fn vortex_dtype(&self) -> &DType {
        &self.vortex_dtype
    }

    /// Number of top-level root columns.
    #[must_use]
    pub fn num_roots(&self) -> usize {
        self.root_leaf_ranges.len()
    }

    /// Returns the contiguous Parquet leaf column indices `[start..end)` for top-level `field`.
    #[must_use]
    pub fn leaf_range(&self, field: FieldId) -> Option<Range<usize>> {
        self.root_leaf_ranges.get(field.0).cloned()
    }

    /// Returns the top-level `FieldId` owning physical `leaf_idx`.
    #[must_use]
    pub fn root_for_leaf(&self, leaf_idx: usize) -> Option<FieldId> {
        self.leaf_to_root.get(leaf_idx).copied().map(FieldId)
    }

    /// Resolves a nested `FieldPath` (e.g. `user.address.zip`) to `(physical_leaf_idx, Arrow Field)`
    /// when every step traverses non-repeated `Struct` groups down to a single primitive leaf!
    #[must_use]
    pub fn resolve_leaf_for_path(
        &self,
        path: &scandal::plan::FieldPath,
        parquet_schema: &SchemaDescriptor,
    ) -> Option<(usize, Arc<Field>)> {
        let parts = path.parts();
        let (scandal::plan::Field::Name(root_name), rest) = parts.split_first()? else {
            return None;
        };
        let root_idx = self
            .arrow_schema
            .fields()
            .iter()
            .position(|f| f.name() == root_name.as_ref())?;
        let leaf_range = self.leaf_range(FieldId(root_idx))?;
        let mut cur_arrow = Arc::clone(&self.arrow_schema.fields()[root_idx]);
        let mut cur_pq = Arc::clone(&parquet_schema.root_schema().get_fields()[root_idx]);
        let mut leaf_cursor = leaf_range.start;

        for step in rest {
            let scandal::plan::Field::Name(sub_name) = step else {
                return None;
            };
            let arrow_schema::DataType::Struct(sub_fields) = cur_arrow.data_type() else {
                return None;
            };
            if cur_pq.is_primitive() {
                return None;
            }
            let pq_children = cur_pq.get_fields();
            if pq_children.len() != sub_fields.len() {
                return None;
            }
            let mut found_idx = None;
            for (i, af) in sub_fields.iter().enumerate() {
                if af.name() == sub_name.as_ref() {
                    found_idx = Some(i);
                    break;
                }
                leaf_cursor = leaf_cursor.saturating_add(Self::count_leaves(&pq_children[i]));
            }
            let child_idx = found_idx?;
            cur_arrow = Arc::clone(&sub_fields[child_idx]);
            cur_pq = Arc::clone(&pq_children[child_idx]);
        }

        if !cur_pq.is_primitive() || leaf_cursor >= parquet_schema.num_columns() {
            return None;
        }
        let col_descr = parquet_schema.column(leaf_cursor);
        if col_descr.max_rep_level() > 0 {
            return None;
        }
        Some((leaf_cursor, cur_arrow))
    }

    /// Expands `&[FieldMask]` into sorted physical Parquet leaf column indices in $O(K_{\text{sub}})$,
    /// pruning unreferenced nested `Struct` and shredded `Variant` leaves during Phase-2 `OffsetIndex` loading!
    #[must_use]
    pub fn expand_leaf_masks(
        &self,
        masks: &[scandal::plan::FieldMask],
        parquet_schema: &SchemaDescriptor,
    ) -> Vec<usize> {
        if masks.iter().any(scandal::plan::FieldMask::matches_all) {
            return (0..parquet_schema.num_columns()).collect();
        }
        let indices =
            scandal::plan::FieldMaskOps::resolve_struct_indices(&self.vortex_dtype, masks);
        let sf_opt = self.vortex_dtype.as_struct_fields_opt();
        let root_pq_fields = parquet_schema.root_schema().get_fields();
        let mut leaves = Vec::new();
        for idx in indices {
            let Some(range) = self.leaf_range(FieldId(idx)) else {
                continue;
            };
            let Some(sf) = sf_opt else {
                leaves.extend(range);
                continue;
            };
            let Some(fname) = sf.field_name(idx) else {
                leaves.extend(range);
                continue;
            };
            let sub_masks = scandal::plan::FieldMaskOps::step(
                masks,
                &scandal::plan::Field::Name(fname.clone()),
            );
            if sub_masks.iter().any(scandal::plan::FieldMask::matches_all)
                || idx >= root_pq_fields.len()
            {
                leaves.extend(range);
            } else {
                Self::collect_pq_type_masked_leaves(
                    &root_pq_fields[idx],
                    range.start,
                    &sub_masks,
                    &mut leaves,
                );
            }
        }
        leaves.sort_unstable();
        leaves.dedup();
        leaves
    }

    fn collect_pq_type_masked_leaves(
        pq_type: &SchemaType,
        leaf_base: usize,
        masks: &[scandal::plan::FieldMask],
        out: &mut Vec<usize>,
    ) {
        if pq_type.is_primitive() || masks.iter().any(scandal::plan::FieldMask::matches_all) {
            let cnt = Self::count_leaves(pq_type);
            out.extend(leaf_base..(leaf_base + cnt));
            return;
        }
        let mut cur = leaf_base;
        for child in pq_type.get_fields() {
            let cnt = Self::count_leaves(child);
            let cname = scandal::plan::FieldName::from(child.name());
            let sub_masks =
                scandal::plan::FieldMaskOps::step(masks, &scandal::plan::Field::Name(cname));
            if !sub_masks.is_empty() {
                Self::collect_pq_type_masked_leaves(child, cur, &sub_masks, out);
            } else if matches!(child.name(), "metadata" | "value") {
                // Preserve Variant `metadata` & `value` leaves if `pq_type` is a Variant group.
                out.extend(cur..(cur + cnt));
            }
            cur += cnt;
        }
    }
    /// Expands a top-level `ColMask` into sorted physical leaf column indices in $O(K)$.
    #[must_use]
    pub fn expand_leaf_columns(
        &self,
        cols: &ColMask,
        parquet_schema: &SchemaDescriptor,
    ) -> Vec<usize> {
        if let Some(masks) = cols.field_masks() {
            return self.expand_leaf_masks(masks, parquet_schema);
        }
        match cols.indices() {
            None => (0..parquet_schema.num_columns()).collect(),
            Some(ids) => {
                let mut leaves = Vec::with_capacity(ids.len());
                for &id in ids {
                    if let Some(range) = self.leaf_range(id) {
                        leaves.extend(range);
                    }
                }
                leaves
            }
        }
    }
}

/// Exact byte-range slicer bridging coalesced `scandal::io` buffers to `parquet::util::PushBuffers`.
pub struct ParquetRangeSlicer;

impl ParquetRangeSlicer {
    /// Converts logical byte `ranges` into `ReadTarget`s for `object_id`.
    pub fn build_targets(
        object_id: ObjectId,
        ranges: &[Range<u64>],
    ) -> VortexResult<Vec<ReadTarget>> {
        let mut out = Vec::with_capacity(ranges.len());
        for range in ranges {
            if range.end < range.start {
                vortex_bail!("Invalid inverted Parquet byte range: {range:?}");
            }
            let len = range.end - range.start;
            if len == 0 {
                continue;
            }
            if len > MAX_SINGLE_READ_BYTES {
                let mut pos = range.start;
                while pos < range.end {
                    let chunk = (range.end - pos).min(MAX_SINGLE_READ_BYTES);
                    let chunk_u32 = u32::try_from(chunk)
                        .map_err(|e| vortex_err!("Parquet chunk len overflow: {e}"))?;
                    out.push(ReadTarget::new(object_id, ByteRead::range(pos, chunk_u32)));
                    pos += chunk;
                }
            } else {
                let len_u32 = u32::try_from(len)
                    .map_err(|e| vortex_err!("Parquet range len overflow: {e}"))?;
                out.push(ReadTarget::new(
                    object_id,
                    ByteRead::range(range.start, len_u32),
                ));
            }
        }
        Ok(out)
    }

    /// Slices fetched `(ReadTarget, BufferHandle)` entries back to exact `Bytes` matching `range`,
    /// guaranteeing `PushBuffers`'s strict single-buffer-per-range invariant.
    pub fn slice_exact(
        range: &Range<u64>,
        entries: &[(ReadTarget, BufferHandle)],
    ) -> VortexResult<Bytes> {
        if range.start == range.end {
            return Ok(Bytes::new());
        }
        let needed_len = usize::try_from(range.end.saturating_sub(range.start))
            .map_err(|e| vortex_err!("Range too large for usize: {e}"))?;

        // Fast path: find a single fetched buffer covering `[range.start .. range.end)`.
        for (target, handle) in entries {
            if let ByteRead::Range { offset, len, .. } = target.read {
                let buf_end = offset.saturating_add(u64::from(len));
                if offset <= range.start && range.end <= buf_end {
                    let host = handle.as_host_opt().ok_or_else(|| {
                        vortex_err!("Expected host BufferHandle for Parquet decode")
                    })?;
                    let rel_start = usize::try_from(range.start - offset)
                        .map_err(|e| vortex_err!("Slice offset overflow: {e}"))?;
                    let rel_end = rel_start.saturating_add(needed_len);
                    if rel_end > host.len() {
                        vortex_bail!(
                            "Fetched buffer shorter ({}) than required slice {rel_start}..{rel_end}",
                            host.len()
                        );
                    }
                    return Ok(host.slice(rel_start..rel_end).into_bytes());
                }
            }
        }

        // Fallback for multi-GB column chunks split at `MAX_SINGLE_READ_BYTES`: stitch contiguous sub-chunks.
        let mut assembled = Vec::with_capacity(needed_len);
        let mut cursor = range.start;
        while cursor < range.end {
            let mut progressed = false;
            for (target, handle) in entries {
                if let ByteRead::Range { offset, len, .. } = target.read {
                    let buf_end = offset.saturating_add(u64::from(len));
                    if offset <= cursor && cursor < buf_end {
                        let host = handle.as_host_opt().ok_or_else(|| {
                            vortex_err!("Expected host BufferHandle for Parquet decode")
                        })?;
                        let rel_start = usize::try_from(cursor - offset)
                            .map_err(|e| vortex_err!("Slice offset overflow: {e}"))?;
                        let take_end = buf_end.min(range.end);
                        let take_len = usize::try_from(take_end - cursor)
                            .map_err(|e| vortex_err!("Take len overflow: {e}"))?;
                        assembled
                            .extend_from_slice(&host.as_slice()[rel_start..rel_start + take_len]);
                        cursor = take_end;
                        progressed = true;
                        break;
                    }
                }
            }
            if !progressed {
                vortex_bail!(
                    "Missing fetched bytes for Parquet range {range:?} at offset {cursor}"
                );
            }
        }
        Ok(Bytes::from(assembled))
    }

    /// Drives an async batch fetch of `ranges` through `IoScheduler` (`IoCx` sans-IO coroutine).
    pub async fn fetch_ranges(
        object_id: ObjectId,
        ranges: &[Range<u64>],
        priority: Priority,
        scheduler: &Arc<IoScheduler>,
        session: &mut IoSession,
        scope: Option<&IoScope>,
    ) -> VortexResult<Vec<Bytes>> {
        let targets = Self::build_targets(object_id, ranges)?;
        if targets.is_empty() {
            return Ok(vec![Bytes::new(); ranges.len()]);
        }
        let mut builder = ReadBatchBuilder::with_capacity(targets.len());
        for &target in &targets {
            let _ = builder.add_fetch(target);
        }
        let batch = session.submit_batch(builder, priority);
        scheduler.flush(session, scope);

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

        let entries: Vec<(ReadTarget, BufferHandle)> = targets.into_iter().zip(handles).collect();
        ranges
            .iter()
            .map(|r| Self::slice_exact(r, &entries))
            .collect()
    }
}

/// Sans-IO two-phase Parquet metadata & selective page-index loader.
#[derive(Clone, Debug)]
pub struct ParquetMetadataLoader {
    object_id: ObjectId,
    file_len: u64,
    tail_prefetch_bytes: u64,
    /// Footer tail bytes already read while resolving the object's length.
    prefetched_tail: Option<(Range<u64>, Bytes)>,
}

impl ParquetMetadataLoader {
    /// Default tail prefetch size (64 KiB captures both 8-byte tail and typical Thrift footers in 1 RTT).
    pub const DEFAULT_TAIL_PREFETCH: u64 = 64 * 1024;

    /// Creates a new sans-IO metadata loader for `(object_id, file_len)`.
    #[must_use]
    pub const fn new(object_id: ObjectId, file_len: u64) -> Self {
        // Scale tail prefetch to 4 MiB on >= 256 MiB files (capturing 10,000-column ~2.5 MiB
        // Thrift footers in a single S3 RTT!) and 512 KiB on >= 16 MiB files, keeping 64 KiB on compact files!
        let tail = if file_len >= (256 << 20) {
            4 * 1024 * 1024
        } else if file_len >= (16 << 20) {
            512 * 1024
        } else {
            Self::DEFAULT_TAIL_PREFETCH
        };
        Self {
            object_id,
            file_len,
            tail_prefetch_bytes: tail,
            prefetched_tail: None,
        }
    }

    /// A loader for an object whose length may not be known yet.
    ///
    /// When the scheduler doesn't know the length, one suffix read of
    /// [`Self::DEFAULT_TAIL_PREFETCH`] bytes resolves it, and those bytes become the footer tail,
    /// so the footer still costs a single round trip.
    pub async fn resolve(object_id: ObjectId, io: &mut IoCx<'_>) -> VortexResult<Self> {
        if let Some(len) = io.scheduler().object_len(object_id) {
            return Ok(Self::new(object_id, len));
        }
        let tail_len = u32::try_from(Self::DEFAULT_TAIL_PREFETCH).unwrap_or(u32::MAX);
        let mut builder = ReadBatchBuilder::with_capacity(1);
        let _ = builder.add_fetch(ReadTarget::new(object_id, ByteRead::suffix(tail_len)));
        let batch = io.session_mut().submit_batch(builder, Priority::Pioneer);
        let scheduler = Arc::clone(io.scheduler());
        scheduler.flush(io.session_mut(), None);
        let mut handles = std::future::poll_fn(|cx| {
            loop {
                match batch.poll() {
                    ReadBatchStep::Ready(res) => return std::task::Poll::Ready(res),
                    ReadBatchStep::Blocked(waiter) => {
                        if !waiter.register(cx.waker().clone()) {
                            return std::task::Poll::Pending;
                        }
                    }
                }
            }
        })
        .await
        .map_err(|e| vortex_err!("{e}"))?;
        let file_len = scheduler
            .object_len(object_id)
            .ok_or_else(|| vortex_err!("Parquet suffix read did not resolve the object length"))?;
        let tail = handles
            .pop()
            .and_then(|handle| handle.as_host_opt().cloned())
            .ok_or_else(|| vortex_err!("expected a host buffer for the Parquet footer tail"))?;
        let tail = tail.into_bytes();
        let start = file_len.saturating_sub(tail.len() as u64);
        let mut loader = Self::new(object_id, file_len);
        loader.prefetched_tail = Some((start..file_len, tail));
        Ok(loader)
    }

    /// The object this loader reads.
    #[must_use]
    pub const fn object_id(&self) -> ObjectId {
        self.object_id
    }

    /// The object's length in bytes.
    #[must_use]
    pub const fn file_len(&self) -> u64 {
        self.file_len
    }

    /// Configures the speculative footer tail prefetch window (`0` disables speculative tail read).
    #[must_use]
    pub const fn with_tail_prefetch(mut self, tail_prefetch_bytes: u64) -> Self {
        self.tail_prefetch_bytes = tail_prefetch_bytes;
        self
    }

    /// Phase 1: Loads `ParquetMetaData` with `PageIndexPolicy::Skip` (zero page-index I/O).
    pub async fn load_footer(&self, io: &mut IoCx<'_>) -> VortexResult<Arc<ParquetMetaData>> {
        let (meta, _tail) = self.load_footer_with_tail(io).await?;
        Ok(meta)
    }

    async fn load_footer_with_tail(
        &self,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<ParquetMetaData>, Option<(Range<u64>, Bytes)>)> {
        let mut decoder = ParquetMetaDataPushDecoder::try_new(self.file_len)
            .map_err(pq_err)?
            .with_page_index_policy(PageIndexPolicy::Skip);

        let mut cached_tail = None;
        if let Some((tail_range, bytes)) = &self.prefetched_tail {
            cached_tail = Some((tail_range.clone(), bytes.clone()));
            decoder
                .push_range(tail_range.clone(), bytes.clone())
                .map_err(pq_err)?;
        } else if self.tail_prefetch_bytes > 0 && self.file_len >= 8 {
            let tail_len = self.tail_prefetch_bytes.min(self.file_len);
            let tail_range = (self.file_len - tail_len)..self.file_len;
            let scheduler = Arc::clone(io.scheduler());
            let mut bufs = ParquetRangeSlicer::fetch_ranges(
                self.object_id,
                std::slice::from_ref(&tail_range),
                Priority::Pioneer,
                &scheduler,
                io.session_mut(),
                None,
            )
            .await?;
            if let Some(bytes) = bufs.pop() {
                cached_tail = Some((tail_range.clone(), bytes.clone()));
                decoder.push_range(tail_range, bytes).map_err(pq_err)?;
            }
        }

        loop {
            match decoder.try_decode().map_err(pq_err)? {
                DecodeResult::Data(meta) => return Ok((Arc::new(meta), cached_tail)),
                DecodeResult::NeedsData(ranges) => {
                    let scheduler = Arc::clone(io.scheduler());
                    let bufs = ParquetRangeSlicer::fetch_ranges(
                        self.object_id,
                        &ranges,
                        Priority::Pioneer,
                        &scheduler,
                        io.session_mut(),
                        None,
                    )
                    .await?;
                    decoder.push_ranges(ranges, bufs).map_err(pq_err)?;
                }
                DecodeResult::Finished => {
                    vortex_bail!("ParquetMetaDataPushDecoder unexpectedly returned Finished")
                }
            }
        }
    }

    /// Phase 2: Lazily loads `ColumnIndex` (for `filter_leaves`) and `OffsetIndex` (for `offset_leaves`)
    /// **only** for `surviving_row_groups`, leaving pruned row groups and unprojected columns untouched!
    pub async fn load_page_indexes(
        &self,
        metadata: Arc<ParquetMetaData>,
        surviving_row_groups: &[usize],
        filter_leaves: &[usize],
        offset_leaves: &[usize],
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<ParquetMetaData>> {
        self.load_page_indexes_with_tail(
            metadata,
            surviving_row_groups,
            filter_leaves,
            offset_leaves,
            None,
            io,
        )
        .await
    }

    async fn load_page_indexes_with_tail(
        &self,
        metadata: Arc<ParquetMetaData>,
        surviving_row_groups: &[usize],
        filter_leaves: &[usize],
        offset_leaves: &[usize],
        cached_tail: Option<&(Range<u64>, Bytes)>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<ParquetMetaData>> {
        if surviving_row_groups.is_empty() || (filter_leaves.is_empty() && offset_leaves.is_empty())
        {
            return Ok(metadata);
        }

        let col_idx_policy = if filter_leaves.is_empty() {
            PageIndexPolicy::Skip
        } else {
            PageIndexPolicy::Optional
        };
        let off_idx_policy = if offset_leaves.is_empty() {
            PageIndexPolicy::Skip
        } else {
            PageIndexPolicy::Optional
        };

        let col_mask = ColumnChunkMask::row_groups_and_columns(
            surviving_row_groups.iter().copied(),
            filter_leaves.iter().copied(),
        );
        let off_mask = ColumnChunkMask::row_groups_and_columns(
            surviving_row_groups.iter().copied(),
            offset_leaves.iter().copied(),
        );

        let mut decoder =
            ParquetMetaDataPushDecoder::try_new_with_metadata(self.file_len, (*metadata).clone())
                .map_err(pq_err)?
                .with_column_index_policy(col_idx_policy)
                .with_offset_index_policy(off_idx_policy)
                .with_column_index_mask(col_mask)
                .with_offset_index_mask(off_mask);

        if let Some((tail_range, tail_bytes)) = cached_tail {
            decoder
                .push_range(tail_range.clone(), tail_bytes.clone())
                .map_err(pq_err)?;
        }

        loop {
            match decoder.try_decode().map_err(pq_err)? {
                DecodeResult::Data(enriched) => return Ok(Arc::new(enriched)),
                DecodeResult::NeedsData(ranges) => {
                    let scheduler = Arc::clone(io.scheduler());
                    let bufs = ParquetRangeSlicer::fetch_ranges(
                        self.object_id,
                        &ranges,
                        Priority::Pioneer,
                        &scheduler,
                        io.session_mut(),
                        None,
                    )
                    .await?;
                    decoder.push_ranges(ranges, bufs).map_err(pq_err)?;
                }
                DecodeResult::Finished => {
                    vortex_bail!(
                        "ParquetMetaDataPushDecoder Phase 2 unexpectedly returned Finished"
                    )
                }
            }
        }
    }

    /// Runs full two-phase metadata load:
    /// 1. Reads footer (`PageIndexPolicy::Skip`).
    /// 2. Prunes RowGroups against `conjuncts` using hardened `ParquetStatsExtractor`.
    /// 3. Fetches `ColumnIndex` + `OffsetIndex` ONLY for surviving RowGroups and required columns.
    pub async fn load_pruned(
        &self,
        cols: &ColMask,
        conjuncts: &[CompiledConjunct],
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<ParquetMetaData>, ParquetSchemaMap, Vec<usize>)> {
        self.load_pruned_with_options(cols, conjuncts, true, session, io)
            .await
    }

    /// Two-phase metadata load with optional `OffsetIndex` skipping (used by 0-I/O footer-only
    /// aggregate scans so S3 issues strictly **1 GET** for the footer tail!).
    pub async fn load_pruned_with_options(
        &self,
        cols: &ColMask,
        conjuncts: &[CompiledConjunct],
        load_offset_index: bool,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<ParquetMetaData>, ParquetSchemaMap, Vec<usize>)> {
        self.load_pruned_with_extra_cols(cols, conjuncts, &[], load_offset_index, session, io)
            .await
    }

    /// Two-phase metadata load with extra `ColumnIndex`-fetched root columns (used by sorted `SemiJoin`
    /// so `key_col` receives `ColumnIndex` + `OffsetIndex` in 1 S3 GET without fabricating predicates).
    pub async fn load_pruned_with_extra_cols(
        &self,
        cols: &ColMask,
        conjuncts: &[CompiledConjunct],
        extra_indexed_cols: &[FieldId],
        load_offset_index: bool,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<ParquetMetaData>, ParquetSchemaMap, Vec<usize>)> {
        let (base_meta, cached_tail) = self.load_footer_with_tail(io).await?;
        self.load_pruned_from_footer(
            base_meta,
            cached_tail,
            cols,
            conjuncts,
            extra_indexed_cols,
            load_offset_index,
            session,
            io,
        )
        .await
    }

    /// Runs selective `ColumnIndex`/`OffsetIndex` loading and row-group pruning using an already
    /// parsed `base_meta` footer, avoiding a duplicate footer read/Thrift parse.
    #[allow(clippy::too_many_arguments)]
    pub async fn load_pruned_from_footer(
        &self,
        base_meta: Arc<ParquetMetaData>,
        cached_tail: Option<(Range<u64>, Bytes)>,
        cols: &ColMask,
        conjuncts: &[CompiledConjunct],
        extra_indexed_cols: &[FieldId],
        load_offset_index: bool,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<ParquetMetaData>, ParquetSchemaMap, Vec<usize>)> {
        let resolved_proj_roots: Option<Vec<FieldId>> = if cols.is_all() {
            None
        } else if let Some(proj_ids) = cols.indices() {
            Some(proj_ids.to_vec())
        } else if let Some(masks) = cols.field_masks() {
            let root_fields = base_meta
                .file_metadata()
                .schema_descr()
                .root_schema()
                .get_fields();
            let mut ids = Vec::new();
            for (idx, rf) in root_fields.iter().enumerate() {
                let step = scandal::plan::FieldMaskOps::step(
                    masks,
                    &scandal::plan::Field::Name(scandal::plan::FieldName::from(rf.name())),
                );
                if !step.is_empty() {
                    ids.push(FieldId(idx));
                }
            }
            Some(ids)
        } else {
            None
        };
        let selective_roots: Option<Vec<FieldId>> = match resolved_proj_roots {
            Some(mut roots) => {
                roots.extend_from_slice(extra_indexed_cols);
                let mut all_needed = false;
                for c in conjuncts {
                    if let Some(f_ids) = c.filter_cols.indices() {
                        roots.extend_from_slice(f_ids);
                    } else if let Some(f_masks) = c.filter_cols.field_masks() {
                        let root_fields = base_meta
                            .file_metadata()
                            .schema_descr()
                            .root_schema()
                            .get_fields();
                        for (idx, rf) in root_fields.iter().enumerate() {
                            let step = scandal::plan::FieldMaskOps::step(
                                f_masks,
                                &scandal::plan::Field::Name(scandal::plan::FieldName::from(
                                    rf.name(),
                                )),
                            );
                            if !step.is_empty() {
                                roots.push(FieldId(idx));
                            }
                        }
                    } else {
                        all_needed = true;
                        break;
                    }
                }
                if all_needed { None } else { Some(roots) }
            }
            None => None,
        };
        let schema_map = ParquetSchemaMap::try_new_selective(
            &base_meta,
            ArrowReaderOptions::new(),
            selective_roots.as_deref(),
            session,
        )?;

        // Tier 1: Prune RowGroups via hardened footer min/max/null statistics (0 extra I/O).
        let tier1_rgs =
            ParquetStatsExtractor::prune_row_groups(&base_meta, &schema_map, conjuncts, session)?;
        if tier1_rgs.is_empty() {
            return Ok((base_meta, schema_map, tier1_rgs));
        }

        // Tier 2: Probe SBBF Bloom filters BEFORE fetching any ColumnIndex/OffsetIndex (`#151`)
        // so a Bloom miss skips BOTH data pages AND page-index I/O!
        let bloom_store = ParquetBloomStore::new(self.object_id, Arc::clone(&base_meta));
        let surviving_rgs = bloom_store
            .prune_row_groups(&tier1_rgs, conjuncts, &schema_map, io)
            .await?;
        if surviving_rgs.is_empty()
            || (!load_offset_index && conjuncts.is_empty() && extra_indexed_cols.is_empty())
        {
            return Ok((base_meta, schema_map, surviving_rgs));
        }

        let parquet_schema = base_meta.file_metadata().schema_descr();
        let mut filter_leaves = Vec::new();
        for c in conjuncts {
            filter_leaves.extend(schema_map.expand_leaf_columns(&c.filter_cols, parquet_schema));
        }
        if !extra_indexed_cols.is_empty() {
            let extra_mask = ColMask::from_indices(extra_indexed_cols.to_vec());
            filter_leaves.extend(schema_map.expand_leaf_columns(&extra_mask, parquet_schema));
        }
        filter_leaves.sort_unstable();
        filter_leaves.dedup();

        let mut offset_leaves = if load_offset_index {
            schema_map.expand_leaf_columns(cols, parquet_schema)
        } else {
            Vec::new()
        };
        offset_leaves.extend_from_slice(&filter_leaves);
        offset_leaves.sort_unstable();
        offset_leaves.dedup();

        if filter_leaves.is_empty() && offset_leaves.is_empty() {
            return Ok((base_meta, schema_map, surviving_rgs));
        }

        if conjuncts.is_empty() && extra_indexed_cols.is_empty() {
            let col_ids;
            let referenced_cols = match cols.indices() {
                Some(ids) => ids,
                None => {
                    col_ids = (0..parquet_schema.num_columns())
                        .map(FieldId)
                        .collect::<Vec<_>>();
                    &col_ids
                }
            };
            if surviving_rgs.len() >= ParquetPlanBuilder::DEFAULT_EXPECTED_WORKERS.clamp(16, 64)
                && ParquetPlanBuilder::can_skip_offset_index(
                    &base_meta,
                    &schema_map,
                    referenced_cols,
                    ParquetPlanBuilder::DEFAULT_EXPECTED_WORKERS,
                    false,
                )
            {
                return Ok((base_meta, schema_map, surviving_rgs));
            }
        }

        let enriched = self
            .load_page_indexes_with_tail(
                Arc::clone(&base_meta),
                &surviving_rgs,
                &filter_leaves,
                &offset_leaves,
                cached_tail.as_ref(),
                io,
            )
            .await?;

        Ok((enriched, schema_map, surviving_rgs))
    }
}

/// Lazy file-level Parquet node (`Plan::Lazy`) that defers footer + selective page-index loading
/// until `Scout` / `Splitter` expansion.
#[derive(Debug)]
pub struct ParquetLazyFileNode {
    object_id: ObjectId,
    /// `None` until the object's length is known; resolved on expansion.
    loader: Option<ParquetMetadataLoader>,
    preloaded_footer: Option<Arc<ParquetMetaData>>,
    object_identity: Option<ObjectIdentity>,
    row_count: u64,
    dtype: DType,
    conjuncts: Arc<[CompiledConjunct]>,
    session: VortexSession,
    expected_workers: usize,
}

impl ParquetLazyFileNode {
    /// Creates a new `ParquetLazyFileNode`.
    #[must_use]
    pub fn new(
        loader: ParquetMetadataLoader,
        row_count: u64,
        dtype: DType,
        conjuncts: Arc<[CompiledConjunct]>,
        session: VortexSession,
    ) -> Self {
        Self {
            object_id: loader.object_id,
            loader: Some(loader),
            preloaded_footer: None,
            object_identity: None,
            row_count,
            dtype,
            conjuncts,
            session,
            expected_workers: ParquetPlanBuilder::DEFAULT_EXPECTED_WORKERS,
        }
    }

    /// Creates a `ParquetLazyFileNode` with an already-parsed footer, skipping the footer I/O
    /// and Thrift parse during expansion while still loading `ColumnIndex`/`OffsetIndex` and
    /// pruning row groups.
    #[must_use]
    pub fn with_preloaded_footer(
        object_id: ObjectId,
        file_len: u64,
        metadata: Arc<ParquetMetaData>,
        row_count: u64,
        dtype: DType,
        conjuncts: Arc<[CompiledConjunct]>,
        session: VortexSession,
    ) -> Self {
        Self {
            object_id,
            loader: Some(ParquetMetadataLoader::new(object_id, file_len)),
            preloaded_footer: Some(metadata),
            object_identity: None,
            row_count,
            dtype,
            conjuncts,
            session,
            expected_workers: ParquetPlanBuilder::DEFAULT_EXPECTED_WORKERS,
        }
    }

    /// A lazy file whose length and row count are not known yet, as for a file in a listing. The
    /// length is resolved on expansion with the footer's first read; until then the node reports
    /// zero rows. `dtype` must be the file's schema.
    #[must_use]
    pub fn with_unknown_len(
        object_id: ObjectId,
        dtype: DType,
        conjuncts: Arc<[CompiledConjunct]>,
        session: VortexSession,
    ) -> Self {
        Self {
            object_id,
            loader: None,
            preloaded_footer: None,
            object_identity: None,
            row_count: 0,
            dtype,
            conjuncts,
            session,
            expected_workers: ParquetPlanBuilder::DEFAULT_EXPECTED_WORKERS,
        }
    }

    /// Attaches a physical storage [`ObjectIdentity`] for KV caching across lazy file opens.
    #[must_use]
    pub fn with_object_identity(mut self, identity: ObjectIdentity) -> Self {
        self.object_identity = Some(identity);
        self
    }

    /// Attaches an optional physical storage [`ObjectIdentity`] for KV caching.
    #[must_use]
    pub fn with_object_identity_opt(mut self, identity: Option<ObjectIdentity>) -> Self {
        self.object_identity = identity;
        self
    }

    /// Sets the expected worker count used for row-group splitting during expansion.
    #[must_use]
    pub const fn with_expected_workers(mut self, expected_workers: usize) -> Self {
        self.expected_workers = if expected_workers == 0 {
            1
        } else {
            expected_workers
        };
        self
    }
}

impl LazyNode for ParquetLazyFileNode {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        let object = self.object_identity.clone()?;
        // `ParquetLazyFileNode` may be constructed before footer open with a placeholder
        // `row_count` (e.g. `1`), so tag the whole-file lazy boundary explicitly (`0..0` +
        // `"lazy_whole_file"`) so it never collides with row-group window `0..1` and remains
        // stable across lazy opens.
        Some(
            PlanCacheIdentity::new("parquet", object, 0..0).with_extra(b"lazy_whole_file".to_vec()),
        )
    }

    fn expand(
        &self,
        masks: &[scandal::plan::FieldMask],
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
        let (cols, dynamic_zone_cols) = if masks.iter().any(scandal::plan::FieldMask::matches_all) {
            (ColMask::all(), Vec::new())
        } else {
            let root_ids: Vec<FieldId> =
                scandal::plan::FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
                    .into_iter()
                    .map(FieldId)
                    .collect();
            let dynamic_zone_cols = if self.conjuncts.is_empty() {
                root_ids.clone()
            } else {
                Vec::new()
            };
            // Preserve nested `FieldMask`s on `ColMask` while keeping `indices()` populated for `selective_roots`!
            let col_mask = if masks.iter().all(|m| match m {
                scandal::plan::FieldMask::All => true,
                scandal::plan::FieldMask::Prefix(fp) | scandal::plan::FieldMask::Exact(fp) => {
                    fp.parts().len() <= 1
                }
            }) {
                ColMask::from_indices(root_ids)
            } else {
                ColMask::from_masks(masks.to_vec())
            };
            (col_mask, dynamic_zone_cols)
        };
        let scheduler = Arc::clone(io.scheduler());
        Box::pin(async move {
            let sub_scope = scheduler.scope();
            let mut sub_sess = scheduler.session(&sub_scope);
            let mut sub_io = IoCx::new(&scheduler, &mut sub_sess, Some(&sub_scope));
            let loader = match &self.loader {
                Some(loader) => loader.clone(),
                None => ParquetMetadataLoader::resolve(self.object_id, &mut sub_io).await?,
            };
            let (meta, schema_map, surviving_rgs) = if let Some(preloaded) = &self.preloaded_footer
            {
                loader
                    .load_pruned_from_footer(
                        Arc::clone(preloaded),
                        None,
                        &cols,
                        &self.conjuncts,
                        &[],
                        true,
                        &self.session,
                        &mut sub_io,
                    )
                    .await?
            } else {
                loader
                    .load_pruned(&cols, &self.conjuncts, &self.session, &mut sub_io)
                    .await?
            };
            // A listed file's schema was taken from another file: hold it to that schema.
            if self.loader.is_none() {
                vortex_ensure!(
                    matches_table_schema(schema_map.vortex_dtype(), &self.dtype),
                    "Parquet file schema {} does not match the table schema {}",
                    schema_map.vortex_dtype(),
                    self.dtype
                );
            }
            let resolved_identity = self.object_identity.clone().or_else(|| {
                scheduler
                    .registration(loader.object_id)
                    .map(|spec| spec.identity)
            });
            ParquetPlanBuilder::new(self.session.clone(), loader.object_id)
                .with_object_identity_opt(resolved_identity)
                .with_file_len(loader.file_len)
                .with_surviving_row_groups(surviving_rgs)
                .with_conjuncts(self.conjuncts.to_vec())
                .with_projected_cols(cols)
                .with_dynamic_zone_cols(dynamic_zone_cols)
                .with_expected_workers(self.expected_workers)
                .build_pruned_with_schema_map(meta, schema_map, &mut sub_io)
                .await
        })
    }
}

/// Whether a file's pruned schema fits the table's: the same columns by name, and the same type
/// for every column the file decodes. A pruned schema types the columns it skips as `Null`.
fn matches_table_schema(file: &DType, table: &DType) -> bool {
    let (Some(file), Some(table)) = (file.as_struct_fields_opt(), table.as_struct_fields_opt())
    else {
        return file == table;
    };
    file.names() == table.names()
        && file
            .fields()
            .zip(table.fields())
            .all(|(file, table)| matches!(file, DType::Null) || file == table)
}
