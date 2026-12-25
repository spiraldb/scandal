//! Sans-IO two-phase Parquet metadata & page-index loader driven via `scandal::io::IoScheduler`.
//!
//! Phase 1 decodes the Parquet footer with [`PageIndexPolicy::Skip`] (zero page-index or Bloom I/O).
//! After row group pruning, selective loads request each surviving chunk's
//! index range. Only an explicit all-index open uses the covering range.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use parquet::DecodeResult;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder};
use parquet::schema::types::{SchemaDescriptor, Type as SchemaType};
use rustc_hash::FxHashSet;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldName, FieldNames, MapDType, Nullability, StructFields};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use scandal::cache::PlanCacheIdentity;
use scandal::compile::CompiledConjunct;
use scandal::format::{ExpansionRequest, FooterLayout};
use scandal::io::{ByteRead, FetchPriority, ObjectId, ObjectIdentity, ReadTarget};
use scandal::plan::{ColumnSelection, FieldMaskExt, FieldOrdinal, IoContext, LazyNode, Plan};

use super::ParquetFile;
use super::page_index::{ChunkIndexes, PageIndexLeaves, PageIndexScan};
use super::stats::ParquetStatsExtractor;

/// Maximum chunk size for a single `ByteRead::Range` (`u32` length).
pub(crate) const MAX_SINGLE_READ_BYTES: u64 = 1 << 30;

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

/// Precomputed $O(1)$ mapping between top-level Arrow/Parquet root fields (`FieldOrdinal`) and
/// contiguous physical leaf column ranges `[leaf_start..leaf_end)` in `SchemaDescriptor`.
#[derive(Clone, Debug)]
pub struct ParquetSchemaMap {
    pub(crate) signed_decimal_bytes: bool,
    file_offsets: OnceLock<Option<Vec<u64>>>,
    arrow_meta: ArrowReaderMetadata,
    arrow_schema: SchemaRef,
    vortex_dtype: DType,
    root_leaf_ranges: Arc<[Range<usize>]>,
    leaf_to_root: Arc<[usize]>,
}

impl ParquetSchemaMap {
    // PARQUET-1655. Older Arrow releases can identify themselves by the
    // independent parquet-cpp version (e.g. 1.5.1-SNAPSHOT for PyArrow 3).
    pub(crate) fn writer_compares_signed_bytes(metadata: &ParquetMetaData) -> bool {
        let Some(version) = metadata.file_metadata().created_by().and_then(|writer| {
            writer.strip_prefix("parquet-cpp version ")
                .or_else(|| writer.strip_prefix("parquet-cpp-arrow version "))
        }) else {
            return false;
        };
        let mut parts = version.split(['.', '-', '+', ' ']).map(str::parse::<u32>);
        matches!(parts.next(), Some(Ok(0..=3)))
            && matches!(parts.next(), Some(Ok(_)))
            && matches!(parts.next(), Some(Ok(_)))
    }

    /// Prefix sums include pruned groups and are built only for position-dependent fields.
    pub(crate) fn file_row_offset(&self, group: usize) -> Option<u64> {
        self.file_offsets
            .get_or_init(|| {
                let mut offset = 0_u64;
                self.arrow_meta
                    .metadata()
                    .row_groups()
                    .iter()
                    .map(|rg| {
                        let start = offset;
                        offset = offset.checked_add(u64::try_from(rg.num_rows()).ok()?)?;
                        Some(start)
                    })
                    .collect()
            })
            .as_ref()?
            .get(group)
            .copied()
    }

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
        needed_roots: Option<&[FieldOrdinal]>,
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
            signed_decimal_bytes: Self::writer_compares_signed_bytes(metadata),
            file_offsets: OnceLock::new(),
            arrow_meta,
            arrow_schema,
            vortex_dtype,
            root_leaf_ranges: Arc::from(root_leaf_ranges),
            leaf_to_root: Arc::from(leaf_to_root),
        })
    }

    /// Resolve projection and predicate dependencies without converting unused root types.
    pub(crate) fn for_scan(
        metadata: &Arc<ParquetMetaData>,
        cols: &ColumnSelection,
        conjuncts: &[CompiledConjunct],
        extra: &[FieldOrdinal],
        session: &VortexSession,
    ) -> VortexResult<Self> {
        let schema = metadata.file_metadata().schema_descr();
        let mut roots = extra.to_vec();
        for mask in std::iter::once(cols).chain(conjuncts.iter().map(|c| &c.filter_cols)) {
            if let Some(ids) = mask.indices() {
                roots.extend_from_slice(ids);
            } else if let Some(paths) = mask.field_masks() {
                for (idx, field) in schema.root_schema().get_fields().iter().enumerate() {
                    let name = scandal::plan::Field::Name(FieldName::from(field.name()));
                    if !paths.step(&name).is_empty() {
                        roots.push(FieldOrdinal(idx));
                    }
                }
            } else {
                return Self::try_new(metadata, ArrowReaderOptions::new(), session);
            }
        }
        Self::try_new_selective(metadata, ArrowReaderOptions::new(), Some(&roots), session)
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

    /// Resolves a single-leaf top-level field's physical Parquet leaf index directly from
    /// `ParquetMetaData` without constructing `ArrowReaderMetadata` or converting schemas.
    ///
    /// Matches [`ParquetSchemaMap::try_new_selective`]'s exact `root_leaf_ranges` mapping and
    /// total leaf-count validation so every returned leaf index is 1:1 with `ParquetFile::single_leaf`.
    #[must_use]
    pub(crate) fn single_leaf_in_metadata(
        metadata: &ParquetMetaData,
        field: FieldOrdinal,
    ) -> Option<usize> {
        let parquet_schema = metadata.file_metadata().schema_descr();
        let root_fields = parquet_schema.root_schema().get_fields();
        if field.0 >= root_fields.len() {
            return None;
        }
        let mut leaf_cursor = 0usize;
        let mut resolved = None;
        for (idx, f) in root_fields.iter().enumerate() {
            let count = Self::count_leaves(f);
            if idx == field.0 && count == 1 {
                resolved = Some(leaf_cursor);
            }
            leaf_cursor = leaf_cursor.checked_add(count)?;
        }
        if leaf_cursor != parquet_schema.num_columns() {
            return None;
        }
        resolved.filter(|&leaf| leaf < parquet_schema.num_columns())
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
    pub fn leaf_range(&self, field: FieldOrdinal) -> Option<Range<usize>> {
        self.root_leaf_ranges.get(field.0).cloned()
    }

    /// Returns the top-level `FieldOrdinal` owning physical `leaf_idx`.
    #[must_use]
    pub fn root_for_leaf(&self, leaf_idx: usize) -> Option<FieldOrdinal> {
        self.leaf_to_root.get(leaf_idx).copied().map(FieldOrdinal)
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
        let leaf_range = self.leaf_range(FieldOrdinal(root_idx))?;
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
        let indices = masks.resolve_struct_indices(&self.vortex_dtype);
        let sf_opt = self.vortex_dtype.as_struct_fields_opt();
        let root_pq_fields = parquet_schema.root_schema().get_fields();
        let mut leaves = Vec::new();
        for idx in indices {
            let Some(range) = self.leaf_range(FieldOrdinal(idx)) else {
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
            let sub_masks = masks.step(&scandal::plan::Field::Name(fname.clone()));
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
            let sub_masks = masks.step(&scandal::plan::Field::Name(cname));
            if !sub_masks.is_empty() {
                Self::collect_pq_type_masked_leaves(child, cur, &sub_masks, out);
            } else if matches!(child.name(), "metadata" | "value") {
                // Preserve Variant `metadata` & `value` leaves if `pq_type` is a Variant group.
                out.extend(cur..(cur + cnt));
            }
            cur += cnt;
        }
    }
    /// Expands a top-level `ColumnSelection` into sorted physical leaf column indices in $O(K)$.
    #[must_use]
    pub fn expand_leaf_columns(
        &self,
        cols: &ColumnSelection,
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
            if let ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } = target.read
            {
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
        // The scheduler preserves target order. Public callers can supply
        // unordered and overlapping chunks, so order those before stitching.
        let mut chunks: Vec<_> = entries
            .iter()
            .filter_map(|(target, handle)| {
                let ByteRead::Range {
                    byte_offset,
                    len_bytes,
                    ..
                } = target.read
                else {
                    return None;
                };
                Some((
                    byte_offset,
                    byte_offset.saturating_add(u64::from(len_bytes)),
                    handle,
                ))
            })
            .collect();
        chunks.sort_by_key(|&(offset, _, _)| offset);
        let mut assembled = Vec::with_capacity(needed_len);
        let mut cursor = range.start;
        for (offset, end, handle) in chunks {
            if offset > cursor || cursor == range.end {
                break;
            }
            if end <= cursor {
                continue;
            }
            let host = handle
                .as_host_opt()
                .ok_or_else(|| vortex_err!("Expected host BufferHandle for Parquet decode"))?;
            let stop = end.min(range.end);
            let part = host
                .as_slice()
                .get(usize::try_from(cursor - offset)?..usize::try_from(stop - offset)?)
                .ok_or_else(|| vortex_err!("Short Parquet response at {cursor}"))?;
            assembled.extend_from_slice(part);
            cursor = stop;
        }
        if cursor != range.end {
            vortex_bail!("Missing fetched bytes for Parquet range {range:?} at offset {cursor}");
        }
        Ok(Bytes::from(assembled))
    }

    /// Submits an async batch fetch for `ranges` and returns raw `(targets, handles)` without an
    /// extra `io.compute` hop, so callers with their own decode job can slice inside that job.
    pub(crate) async fn fetch_targets(
        object_id: ObjectId,
        ranges: &[Range<u64>],
        priority: FetchPriority,
        io: &mut IoContext<'_>,
    ) -> VortexResult<(Vec<ReadTarget>, Vec<BufferHandle>)> {
        let targets = Self::build_targets(object_id, ranges)?;
        if targets.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let handles = io
            .submit_fetch(targets.iter().copied(), priority)
            .wait()
            .await?;
        Ok((targets, handles))
    }

    /// Synchronously slices `(targets, handles)` returned by [`Self::fetch_targets`] back into
    /// one `Bytes` per requested range in `ranges`.
    pub(crate) fn slice_fetched_ranges(
        ranges: &[Range<u64>],
        targets: Vec<ReadTarget>,
        handles: Vec<BufferHandle>,
    ) -> VortexResult<Vec<Bytes>> {
        if targets.is_empty() {
            return Ok(vec![Bytes::new(); ranges.len()]);
        }
        let entries: Vec<_> = targets.into_iter().zip(handles).collect();
        let mut remaining = entries.as_slice();
        ranges
            .iter()
            .map(|range| {
                let chunks =
                    usize::try_from((range.end - range.start).div_ceil(MAX_SINGLE_READ_BYTES))?;
                let (parts, rest) = remaining
                    .split_at_checked(chunks)
                    .ok_or_else(|| vortex_err!("Missing Parquet range buffers"))?;
                remaining = rest;
                Self::slice_exact(range, parts)
            })
            .collect()
    }

    /// Drives an async batch fetch of `ranges` through `IoScheduler` (`IoContext` sans-IO coroutine).
    pub async fn fetch_ranges(
        object_id: ObjectId,
        ranges: &[Range<u64>],
        priority: FetchPriority,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Vec<Bytes>> {
        let (targets, mut handles) = Self::fetch_targets(object_id, ranges, priority, io).await?;
        if targets.is_empty() {
            return Ok(vec![Bytes::new(); ranges.len()]);
        }
        // One contiguous response is a cheap buffer view. Multi-range lookup
        // and stitching split ranges can walk or copy the entire response.
        if let [range] = ranges
            && let [target] = targets.as_slice()
            && let Some(handle) = handles.pop()
        {
            return Ok(vec![Self::slice_exact(range, &[(*target, handle)])?]);
        }
        let ranges = ranges.to_vec();
        io.compute(move |_| Self::slice_fetched_ranges(&ranges, targets, handles))
            .await
    }
}

enum MetadataStep {
    Done(Arc<ParquetMetaData>),
    Fetch(Box<ParquetMetaDataPushDecoder>, Vec<Range<u64>>),
}

impl MetadataStep {
    fn advance(mut decoder: ParquetMetaDataPushDecoder) -> VortexResult<Self> {
        match decoder.try_decode().map_err(pq_err)? {
            DecodeResult::Data(metadata) => Ok(Self::Done(Arc::new(metadata))),
            DecodeResult::NeedsData(ranges) => Ok(Self::Fetch(Box::new(decoder), ranges)),
            DecodeResult::Finished => {
                vortex_bail!("ParquetMetaDataPushDecoder unexpectedly returned Finished")
            }
        }
    }
}

/// Sans-IO two-phase Parquet metadata & selective page-index loader.
#[derive(Clone, Debug)]
pub struct ParquetMetadataLoader {
    object_id: ObjectId,
    file_len: u64,
    tail_prefetch_bytes: Option<u64>,
    /// Footer tail bytes already read while resolving the object's length.
    prefetched_tail: Option<(Range<u64>, Bytes)>,
}

impl ParquetMetadataLoader {
    pub(crate) const FOOTER_LAYOUT: FooterLayout = FooterLayout::SizeScaled;

    /// Default tail prefetch size (64 KiB captures both 8-byte tail and typical Thrift footers in 1 RTT).
    pub const DEFAULT_TAIL_PREFETCH: u64 = FooterLayout::SMALL_FILE_TAIL as u64;

    /// Creates a new sans-IO metadata loader for `(object_id, file_len)`.
    #[must_use]
    pub const fn new(object_id: ObjectId, file_len: u64) -> Self {
        Self {
            object_id,
            file_len,
            tail_prefetch_bytes: None,
            prefetched_tail: None,
        }
    }

    /// A loader for an object whose length may not be known yet.
    ///
    /// A supplied opening suffix already carries the first footer bytes.
    /// Otherwise a suffix resolves an unknown length in the same read.
    pub async fn resolve(object_id: ObjectId, io: &mut IoContext<'_>) -> VortexResult<Self> {
        if let Some(len) = io.scheduler().object_len(object_id) {
            return Ok(Self::new(object_id, len));
        }
        let tail = io
            .read_footer_tail(object_id, Self::FOOTER_LAYOUT, None, None)
            .await?;
        let file_len = io
            .scheduler()
            .object_len(object_id)
            .ok_or_else(|| vortex_err!("Parquet suffix read did not resolve the object length"))?;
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
        self.tail_prefetch_bytes = Some(tail_prefetch_bytes);
        self
    }

    /// Phase 1: Loads `ParquetMetaData` with `PageIndexPolicy::Skip` (zero page-index I/O).
    pub async fn load_footer(&self, io: &mut IoContext<'_>) -> VortexResult<Arc<ParquetMetaData>> {
        let (meta, _tail) = self.load_footer_with_tail(io).await?;
        Ok(meta)
    }

    pub(crate) async fn load_footer_with_tail(
        &self,
        io: &mut IoContext<'_>,
    ) -> VortexResult<(Arc<ParquetMetaData>, Option<(Range<u64>, Bytes)>)> {
        io.check_footer_extent(self.object_id, self.file_len)?;
        let cached_tail = match &self.prefetched_tail {
            Some(tail) => Some(tail.clone()),
            None if self.file_len < 8 || self.tail_prefetch_bytes == Some(0) => None,
            None => Some(self.read_tail(io).await?),
        };

        let metadata = self
            .decode(io, cached_tail.clone(), |len| {
                Ok(ParquetMetaDataPushDecoder::try_new(len)?
                    .with_page_index_policy(PageIndexPolicy::Skip))
            })
            .await?;
        Ok((metadata, cached_tail))
    }

    async fn read_tail(&self, io: &mut IoContext<'_>) -> VortexResult<(Range<u64>, Bytes)> {
        // Explicit multi-chunk windows use the same stitching as column reads.
        let window = self.tail_prefetch_bytes.map(|n| n.min(self.file_len));
        if let Some(len) = window.filter(|&n| n > MAX_SINGLE_READ_BYTES) {
            let range = self.file_len - len..self.file_len;
            let mut buffers = ParquetRangeSlicer::fetch_ranges(
                self.object_id,
                std::slice::from_ref(&range),
                FetchPriority::Pioneer,
                io,
            )
            .await?;
            let bytes = buffers
                .pop()
                .ok_or_else(|| vortex_err!("missing Parquet tail"))?;
            return Ok((range, bytes));
        }
        let bytes = io
            .read_footer_tail(
                self.object_id,
                Self::FOOTER_LAYOUT,
                Some(self.file_len),
                window.map(u32::try_from).transpose()?,
            )
            .await?
            .into_bytes();
        let start = self
            .file_len
            .checked_sub(bytes.len() as u64)
            .ok_or_else(|| vortex_err!("Parquet tail exceeds file length"))?;
        Ok((start..self.file_len, bytes))
    }

    /// Phase 2: Lazily loads `ColumnIndex` (for `filter_leaves`) and `OffsetIndex` (for `offset_leaves`)
    /// **only** for `surviving_row_groups`, leaving pruned row groups and unprojected columns untouched!
    pub async fn load_page_indexes(
        &self,
        metadata: Arc<ParquetMetaData>,
        surviving_row_groups: &[usize],
        filter_leaves: &[usize],
        offset_leaves: &[usize],
        io: &mut IoContext<'_>,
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

    pub(crate) async fn load_all_page_indexes(
        &self,
        metadata: Arc<ParquetMetaData>,
        tail: Option<(Range<u64>, Bytes)>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<ParquetMetaData>> {
        self.decode(io, tail, move |len| {
            Ok(ParquetMetaDataPushDecoder::try_new_with_metadata(
                len,
                Arc::unwrap_or_clone(metadata),
            )?
            .with_page_index_policy(PageIndexPolicy::Optional))
        })
        .await
    }

    pub(crate) async fn load_page_indexes_with_tail(
        &self,
        metadata: Arc<ParquetMetaData>,
        surviving_row_groups: &[usize],
        filter_leaves: &[usize],
        offset_leaves: &[usize],
        cached_tail: Option<&(Range<u64>, Bytes)>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<ParquetMetaData>> {
        if surviving_row_groups.is_empty() || (filter_leaves.is_empty() && offset_leaves.is_empty())
        {
            return Ok(metadata);
        }

        io.check_footer_extent(self.object_id, self.file_len)?;
        let indexed = ChunkIndexes {
            row_groups: surviving_row_groups.to_vec(),
            column_index_leaves: Arc::from(filter_leaves),
            offset_index_leaves: Arc::from(offset_leaves),
            optional_offsets: None,
        }
        .read(self.object_id, &metadata, cached_tail, io)
        .await?;
        io.check_footer_extent(self.object_id, self.file_len)?;
        Ok(indexed)
    }

    /// Build and advance the decoder in the same job, suspending only for missing ranges.
    async fn decode(
        &self,
        io: &mut IoContext<'_>,
        tail: Option<(Range<u64>, Bytes)>,
        start: impl FnOnce(u64) -> Result<ParquetMetaDataPushDecoder, ParquetError> + Send + 'static,
    ) -> VortexResult<Arc<ParquetMetaData>> {
        let len = self.file_len;
        io.check_footer_extent(self.object_id, len)?;
        let mut step = io
            .compute(move |_| {
                let mut decoder = start(len).map_err(pq_err)?;
                if let Some((range, bytes)) = tail {
                    decoder.push_range(range, bytes).map_err(pq_err)?;
                }
                MetadataStep::advance(decoder)
            })
            .await?;
        loop {
            match step {
                MetadataStep::Done(metadata) => return Ok(metadata),
                MetadataStep::Fetch(mut decoder, ranges) => {
                    let bufs = ParquetRangeSlicer::fetch_ranges(
                        self.object_id,
                        &ranges,
                        FetchPriority::Pioneer,
                        io,
                    )
                    .await?;
                    io.check_footer_extent(self.object_id, len)?;
                    step = io
                        .compute(move |_| {
                            decoder.push_ranges(ranges, bufs).map_err(pq_err)?;
                            MetadataStep::advance(*decoder)
                        })
                        .await?;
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
        cols: &ColumnSelection,
        conjuncts: &[CompiledConjunct],
        session: &VortexSession,
        io: &mut IoContext<'_>,
    ) -> VortexResult<(Arc<ParquetMetaData>, ParquetSchemaMap, Vec<usize>)> {
        self.load_pruned_with_options(cols, conjuncts, true, session, io)
            .await
    }

    /// Two-phase metadata load with optional `OffsetIndex` skipping (used by 0-I/O footer-only
    /// aggregate scans so S3 issues strictly **1 GET** for the footer tail!).
    pub async fn load_pruned_with_options(
        &self,
        cols: &ColumnSelection,
        conjuncts: &[CompiledConjunct],
        load_offset_index: bool,
        session: &VortexSession,
        io: &mut IoContext<'_>,
    ) -> VortexResult<(Arc<ParquetMetaData>, ParquetSchemaMap, Vec<usize>)> {
        self.load_pruned_with_extra_cols(cols, conjuncts, &[], load_offset_index, session, io)
            .await
    }

    /// Two-phase metadata load with extra `ColumnIndex`-fetched root columns (used by sorted `SortedProbe`
    /// so `key_col` receives `ColumnIndex` + `OffsetIndex` in 1 S3 GET without fabricating predicates).
    pub async fn load_pruned_with_extra_cols(
        &self,
        cols: &ColumnSelection,
        conjuncts: &[CompiledConjunct],
        extra_indexed_cols: &[FieldOrdinal],
        load_offset_index: bool,
        session: &VortexSession,
        io: &mut IoContext<'_>,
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
        cols: &ColumnSelection,
        conjuncts: &[CompiledConjunct],
        extra_indexed_cols: &[FieldOrdinal],
        load_offset_index: bool,
        session: &VortexSession,
        io: &mut IoContext<'_>,
    ) -> VortexResult<(Arc<ParquetMetaData>, ParquetSchemaMap, Vec<usize>)> {
        let cols = cols.clone();
        let conjuncts = conjuncts.to_vec();
        let extra = extra_indexed_cols.to_vec();
        let session = session.clone();
        let (base_meta, schema_map, surviving_rgs, leaves) = io
            .compute(move |_| {
                let schema_map =
                    ParquetSchemaMap::for_scan(&base_meta, &cols, &conjuncts, &extra, &session)?;
                // Only resident facts can reject groups during file discovery.
                let groups = ParquetStatsExtractor::prune_row_groups(
                    &base_meta,
                    &schema_map,
                    &conjuncts,
                    &session,
                )?;
                let leaves = PageIndexLeaves::for_scan(
                    &base_meta,
                    &schema_map,
                    PageIndexScan {
                        cols: &cols,
                        conjuncts: &conjuncts,
                        extra_indexed_cols: &extra,
                        load_offset_index,
                        surviving_row_groups: groups.len(),
                        morsels: Default::default(),
                    },
                );
                Ok((base_meta, schema_map, groups, leaves))
            })
            .await?;
        let Some(leaves) = leaves else {
            return Ok((base_meta, schema_map, surviving_rgs));
        };

        let enriched = self
            .load_page_indexes_with_tail(
                base_meta,
                &surviving_rgs,
                &leaves.filter,
                &leaves.offset,
                cached_tail.as_ref(),
                io,
            )
            .await?;

        Ok((enriched, schema_map, surviving_rgs))
    }
}

/// A scheduler-bound file that opens its footer at expansion and delegates planning
/// to the same path as an already opened [`ParquetFile`].
#[derive(Debug)]
pub struct ParquetLazyFileNode {
    object_id: ObjectId,
    /// `None` until the object's length is known; resolved on expansion.
    loader: Option<ParquetMetadataLoader>,
    preloaded_footer: Option<Arc<ParquetMetaData>>,
    object_identity: Option<ObjectIdentity>,
    row_count: u64,
    exact_rows: bool,
    dtype: DType,
    session: VortexSession,
}

impl ParquetLazyFileNode {
    /// Like [`Self::new`], with an exact physical row count from the caller's metadata.
    #[must_use]
    pub fn new_exact(
        loader: ParquetMetadataLoader,
        row_count: u64,
        dtype: DType,
        session: VortexSession,
    ) -> Self {
        let mut node = Self::new(loader, row_count, dtype, session);
        node.exact_rows = true;
        node
    }

    /// Creates a lazy file with a row estimate. Use [`Self::new_exact`] for splitting.
    #[must_use]
    pub fn new(
        loader: ParquetMetadataLoader,
        row_count: u64,
        dtype: DType,
        session: VortexSession,
    ) -> Self {
        Self {
            object_id: loader.object_id,
            loader: Some(loader),
            preloaded_footer: None,
            object_identity: None,
            row_count,
            exact_rows: false,
            dtype,
            session,
        }
    }

    /// Creates a `ParquetLazyFileNode` with an already-parsed footer, skipping the footer I/O
    /// and Thrift parse during expansion. Page indexes remain optional.
    #[must_use]
    pub fn with_preloaded_footer(
        object_id: ObjectId,
        file_len: u64,
        metadata: Arc<ParquetMetaData>,
        row_count: u64,
        dtype: DType,
        session: VortexSession,
    ) -> Self {
        Self {
            object_id,
            loader: Some(ParquetMetadataLoader::new(object_id, file_len)),
            exact_rows: u64::try_from(metadata.file_metadata().num_rows()) == Ok(row_count),
            preloaded_footer: Some(metadata),
            object_identity: None,
            row_count,
            dtype,
            session,
        }
    }

    /// A lazy file whose length and row count are not known yet, as for a file in a listing. The
    /// length is resolved on expansion with the footer's first read; until then the node reports
    /// zero rows. `dtype` must be the file's schema.
    #[must_use]
    pub fn with_unknown_len(object_id: ObjectId, dtype: DType, session: VortexSession) -> Self {
        Self {
            object_id,
            loader: None,
            preloaded_footer: None,
            object_identity: None,
            row_count: 0,
            exact_rows: false,
            dtype,
            session,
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
}

impl LazyNode for ParquetLazyFileNode {
    fn accepts_root_deletes(&self) -> bool {
        true
    }

    fn row_domain(&self) -> scandal::RowDomain {
        if self.exact_rows {
            scandal::RowDomain::Exact(self.row_count)
        } else {
            scandal::RowDomain::Estimated(self.row_count)
        }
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

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            let scope = io.child_scope();
            let mut session = scope.session();
            let mut io = IoContext::new(&scope, &mut session);
            let resolved;
            let loader = match &self.loader {
                Some(loader) => loader,
                None => {
                    resolved = ParquetMetadataLoader::resolve(self.object_id, &mut io).await?;
                    &resolved
                }
            };
            let file = ParquetFile::open_for_scan(
                loader,
                self.preloaded_footer.as_ref(),
                request,
                self.session.clone(),
                &mut io,
            )
            .await?;
            // A listed file's schema was taken from another file: hold it to that schema.
            if self.loader.is_none() {
                vortex_ensure!(
                    request.accepts_expansion(&self.dtype, file.dtype()),
                    "Parquet file schema {} does not match the table schema {}",
                    file.dtype(),
                    self.dtype
                );
            }
            if request.can_answer_from_metadata(&file) {
                return Ok(Arc::new(Plan::Lazy(Arc::new(file))));
            }
            let plan = file
                .plan_bound(
                    self.object_id,
                    request,
                    &mut io,
                    self.object_identity.clone(),
                )
                .await?;
            Ok(plan.into_plan(request))
        })
    }
}
