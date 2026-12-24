//! Sans-IO Parquet column-chunk `LeafNode`, 100%-dict `Plan::Dict` lowering (`R18`), and $O(K)$ `FieldSource`.
//!
//! - Flat materialization shares the ArrayReader dispatcher with direct
//!   page consumers. Dictionary codes and values can be read independently.
//! - **`is_all_dictionary_encoded` (`R18`)**: Lowers to `Plan::Dict` **only** when `dictionary_page_offset`
//!   is present AND `page_encoding_stats_mask` / `page_encoding_stats` proves 100% of data pages
//!   use `RLE_DICTIONARY` or `PLAIN_DICTIONARY`.
//! - **`SeekGranularity` (`R15`)**: Returns `SeekGranularity::Row` when a sound non-empty `OffsetIndex`
//!   exists and `SeekGranularity::RowGroup` when `OffsetIndex` is absent.

mod dictionary;
mod fields;
mod leaf;
mod probe;

pub use dictionary::{ParquetDictCodesLeaf, ParquetDictValuesLeaf};
pub use fields::ParquetRowGroupFieldSource;

use crate::metadata::{ParquetRangeSlicer, ParquetSchemaMap};
use crate::pages::decompress::SharedBoundaryPageCache;
use crate::pages::vortex_page::ParquetPageDict;
use crate::pages::{DecodedDictValues, PageRangePlanner};
use bytes::Bytes;
use parking_lot::RwLock;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::basic::{Compression, Encoding, PageType, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use rustc_hash::FxHashMap;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::plan::{Plan, ReadBuffers, SeekGranularity, ShareId, SplitAdvice, SplitCost};
use std::ops::Range;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, OnceLock};
use vortex_array::dtype::DType;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

/// Checks `R18`: returns `true` iff `col_meta` has a dictionary page AND either
/// `page_encoding_stats_mask` / `page_encoding_stats` proves **100%** of data pages are
/// dictionary-encoded, or (when encoding stats are omitted on non-`BOOLEAN` chunks)
/// `col_meta.encodings()` contains dictionary encoding and no non-dictionary value encoding.
#[must_use]
#[allow(deprecated)]
pub fn is_all_dictionary_encoded(col_meta: &ColumnChunkMetaData) -> bool {
    if col_meta.column_type() == PhysicalType::INT96 {
        return false;
    }
    let Some(dict_off) = col_meta.dictionary_page_offset() else {
        return false;
    };
    let data_off = col_meta.data_page_offset();
    if dict_off < 0 || data_off <= dict_off {
        return false;
    }

    let mut encodings = data_page_encodings(col_meta).peekable();
    if encodings.peek().is_some() {
        return encodings.all(uses_dictionary);
    }

    // Without `page_encoding_stats`, only treat the chunk as 100%-dict when no other value
    // encoding (like `PLAIN`, `DELTA_*`, `BYTE_STREAM_SPLIT`, `ALP`) appears in `encodings()`.
    // (For `BOOLEAN`, `RLE`/`BIT_PACKED` can be value encodings rather than level encodings.)
    if col_meta.column_type() == PhysicalType::BOOLEAN {
        return false;
    }
    let mut saw_dict = false;
    for enc in col_meta.encodings() {
        if uses_dictionary(enc) {
            saw_dict = true;
        } else if !matches!(enc, Encoding::RLE | Encoding::BIT_PACKED) {
            return false;
        }
    }
    saw_dict
}

/// Only data pages count. A PLAIN dictionary page says nothing about fallback.
pub(crate) fn data_page_encodings(
    meta: &ColumnChunkMetaData,
) -> impl Iterator<Item = Encoding> + '_ {
    let mask = meta
        .page_encoding_stats_mask()
        .into_iter()
        .flat_map(|mask| mask.encodings());
    let stats = meta
        .page_encoding_stats()
        .into_iter()
        .flatten()
        .filter(|entry| {
            entry.count > 0
                && matches!(
                    entry.page_type,
                    PageType::DATA_PAGE | PageType::DATA_PAGE_V2
                )
        })
        .map(|entry| entry.encoding);
    mask.chain(stats)
}

#[allow(deprecated)]
pub(crate) fn uses_dictionary(encoding: Encoding) -> bool {
    matches!(
        encoding,
        Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
    )
}

/// Slices fetched `ReadBuffers` into `(Range<u64>, Bytes)` pairs for `ParquetPageDecoder` and `ShreddedPack`
/// in **$O(P)$** (zero $O(P^2)$ `slice_exact` inner rescans!), supporting both exact 1:1 `ReadTarget`
/// hits and sub-range hits inside a wider coalesced `ReadBuffers` entry (e.g. Wave-1 late-mat fusion).
pub(crate) fn slice_range_pairs_from_read_buffers(
    object_id: ObjectId,
    needed_ranges: &[Range<u64>],
    bufs: &ReadBuffers,
) -> VortexResult<Vec<(Range<u64>, Bytes)>> {
    let mut out = Vec::with_capacity(needed_ranges.len());
    for r in needed_ranges {
        vortex_ensure!(
            r.start <= r.end,
            "Invalid inverted Parquet byte range {r:?}"
        );
        for chunk in ParquetRangeSlicer::chunks(r) {
            let bytes = bufs.slice_range(object_id, chunk.clone()).ok_or_else(|| {
                vortex_err!("Missing ReadBuffer covering Parquet range {chunk:?} for {object_id:?}")
            })?;
            out.push((chunk, bytes));
        }
    }
    Ok(out)
}

/// Sans-IO `LeafNode` for a single flat Parquet column chunk (or `OffsetIndex`-backed window).
#[derive(Debug)]
pub struct ParquetColumnChunk {
    allocator: BufferAllocatorRef,
    object_id: ObjectId,
    file_len: u64,
    rg_rows: u64,
    window_range: Range<u64>,
    col_meta: Arc<ColumnChunkMetaData>,
    col_descr: ColumnDescPtr,
    page_locations: Option<Arc<[PageLocation]>>,
    dtype: DType,
    prefer_dict_array: bool,
    state: Arc<ColumnState>,
    boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
}

#[derive(Clone, Debug)]
pub(crate) struct CachedRootDict {
    share_id: ShareId,
    values_plan: Arc<Plan>,
}

type NestedRootCache = FxHashMap<
    usize,
    Result<Arc<crate::shredded_pack::CompiledNestedField>, Arc<vortex_error::VortexError>>,
>;
type NestedProjectedEntry = (
    Vec<scandal::plan::FieldMask>,
    Arc<crate::shredded_pack::CompiledNestedField>,
);
type NestedProjectedCache = FxHashMap<usize, Vec<NestedProjectedEntry>>;

/// Sparse $O(K)$ per-RowGroup cache sharing `(ShareId, ParquetDictValuesLeaf)`,
/// `CompiledNestedField`, and fallback `DecodedDictValues` across intra-RowGroup morsel windows
/// without allocating $O(N_{\text{cols}})$ arrays!
#[derive(Debug)]
pub struct SharedRowGroupDictCache {
    boundary_pages: Arc<SharedBoundaryPageCache>,
    columns: RwLock<FxHashMap<usize, Arc<ColumnState>>>,
    nested_roots: RwLock<NestedRootCache>,
    nested_projected: RwLock<NestedProjectedCache>,
}

#[derive(Debug, Default)]
pub(crate) struct ColumnState {
    pub(crate) col_meta: OnceLock<Arc<ColumnChunkMetaData>>,
    pub(crate) values: Arc<OnceLock<Arc<DecodedDictValues>>>,
    pub(crate) vortex_dict: Arc<OnceLock<Arc<ParquetPageDict>>>,
    pub(crate) page: Arc<OnceLock<Page>>,
    pub(crate) dictionary: OnceLock<Option<CachedRootDict>>,
    pub(crate) locations: OnceLock<Option<Arc<[PageLocation]>>>,
}

impl Default for SharedRowGroupDictCache {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedRowGroupDictCache {
    /// Creates an empty sparse `SharedRowGroupDictCache`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            boundary_pages: Arc::new(SharedBoundaryPageCache::new()),
            columns: RwLock::new(FxHashMap::default()),
            nested_roots: RwLock::new(FxHashMap::default()),
            nested_projected: RwLock::new(FxHashMap::default()),
        }
    }

    /// Returns the RowGroup-shared boundary page cache.
    #[must_use]
    pub(crate) fn boundary_page_cache(&self) -> Arc<SharedBoundaryPageCache> {
        Arc::clone(&self.boundary_pages)
    }

    pub(crate) fn column(&self, leaf: usize) -> Arc<ColumnState> {
        if let Some(state) = self.columns.read().get(&leaf) {
            return Arc::clone(state);
        }
        Arc::clone(self.columns.write().entry(leaf).or_default())
    }

    pub(crate) fn nested_root(
        &self,
        root_idx: usize,
        build: impl FnOnce() -> vortex_error::VortexResult<crate::shredded_pack::CompiledNestedField>,
    ) -> Result<Arc<crate::shredded_pack::CompiledNestedField>, Arc<vortex_error::VortexError>>
    {
        if let Some(hit) = self.nested_roots.read().get(&root_idx) {
            return hit.clone();
        }
        let compiled = build().map(Arc::new).map_err(Arc::new);
        self.nested_roots
            .write()
            .entry(root_idx)
            .or_insert(compiled)
            .clone()
    }

    pub(crate) fn nested_projected(
        &self,
        root_idx: usize,
        masks: &[scandal::plan::FieldMask],
        build: impl FnOnce() -> vortex_error::VortexResult<crate::shredded_pack::CompiledNestedField>,
    ) -> vortex_error::VortexResult<Arc<crate::shredded_pack::CompiledNestedField>> {
        if let Some(entries) = self.nested_projected.read().get(&root_idx)
            && let Some((_, hit)) = entries.iter().find(|(m, _)| m.as_slice() == masks)
        {
            return Ok(Arc::clone(hit));
        }
        let compiled = Arc::new(build()?);
        let mut guard = self.nested_projected.write();
        let entries = guard.entry(root_idx).or_default();
        if let Some((_, hit)) = entries.iter().find(|(m, _)| m.as_slice() == masks) {
            return Ok(Arc::clone(hit));
        }
        entries.push((masks.to_vec(), Arc::clone(&compiled)));
        Ok(compiled)
    }
}

/// Immutable + shared per-RowGroup state shared across all intra-RowGroup morsel windows.
#[derive(Debug)]
pub struct ParquetRowGroupShared {
    /// Logical object identifier for I/O scheduling.
    pub object_id: ObjectId,
    /// Optional physical storage identity for KV caching.
    pub object_identity: Option<ObjectIdentity>,
    /// Validated byte length of the backing Parquet object.
    pub file_len: u64,
    /// RowGroup index within the Parquet file.
    pub row_group_idx: usize,
    /// Total rows in this RowGroup.
    pub rg_rows: u64,
    /// Parsed Parquet file metadata.
    pub metadata: Arc<ParquetMetaData>,
    /// Optional layered page index provider (avoids cloning `ParquetMetaData` per RowGroup).
    pub(crate) page_index: Option<Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
    /// Arrow reader metadata.
    pub arrow_meta: ArrowReaderMetadata,
    /// Shared schema mapping for the file.
    pub schema_map: Arc<ParquetSchemaMap>,
    /// Vortex session.
    pub session: VortexSession,
    /// Monotonic share ID generator for `Plan::Share`.
    pub next_share_id: Arc<AtomicU64>,
    /// Shared per-RowGroup dictionary cache.
    pub shared_dicts: Arc<SharedRowGroupDictCache>,
}

impl ParquetRowGroupShared {
    pub(crate) fn page_index(
        &self,
    ) -> Option<&Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>> {
        self.page_index
            .as_ref()
            .or_else(|| self.metadata.page_index())
    }

    /// The file binding includes predicate and dynamic dependencies. Keep
    /// that upper bound even after individual conjuncts have been proven.
    pub(crate) fn seek_hint(&self, projected: Option<&[usize]>) -> SeekGranularity {
        let Some(index) = self.page_index() else {
            return SeekGranularity::RowGroup;
        };
        let group = self.metadata.row_group(self.row_group_idx);
        let indexed = |leaf| {
            // Check cached locations without allocating `Arc<[PageLocation]>` for unlowered leaves;
            // each demanded leaf validates & caches its own `Arc<[PageLocation]>` lazily on lowering.
            if let Some(cached) = self
                .shared_dicts
                .columns
                .read()
                .get(&leaf)
                .and_then(|s| s.locations.get())
            {
                return cached.is_some();
            }
            let Some(offset) = index.offset_index(self.row_group_idx, leaf) else {
                return false;
            };
            group.columns().get(leaf).is_some_and(|column| {
                PageRangePlanner::validate_chunk_bounds(column, self.file_len).is_ok_and(|range| {
                    PageRangePlanner::offset_index_is_sound(
                        offset.page_locations(),
                        &range,
                        self.rg_rows,
                    )
                })
            })
        };
        let all_indexed = match projected {
            Some(leaves) => !leaves.is_empty() && leaves.iter().copied().all(indexed),
            None => (0..group.num_columns()).all(indexed),
        };
        if all_indexed {
            SeekGranularity::Row
        } else {
            SeekGranularity::RowGroup
        }
    }
}

pub(crate) fn parquet_column_split_advice(
    col_meta: &ColumnChunkMetaData,
    col_descr: &ColumnDescPtr,
    page_locations: Option<&[PageLocation]>,
    rg_rows: u64,
    window_range: &Range<u64>,
) -> SplitAdvice {
    let locs = page_locations.filter(|p| !p.is_empty());
    let interior_cost = if locs.is_none() {
        SplitCost::Expensive
    } else {
        match col_meta.compression() {
            Compression::ZSTD(_) | Compression::GZIP(_) | Compression::BROTLI(_) => {
                SplitCost::Expensive
            }
            Compression::SNAPPY | Compression::LZ4 | Compression::LZ4_RAW => SplitCost::Moderate,
            Compression::UNCOMPRESSED => match col_descr.physical_type() {
                PhysicalType::BYTE_ARRAY => SplitCost::Moderate,
                _ => SplitCost::Cheap,
            },
            _ => SplitCost::Moderate,
        }
    };
    let preferred_cuts: Arc<[u64]> = match locs {
        Some(locs) => locs
            .iter()
            .filter_map(|loc| u64::try_from(loc.first_row_index).ok())
            .filter(|&r| r > window_range.start && r < window_range.end)
            .map(|r| r - window_range.start)
            .collect::<Vec<_>>()
            .into(),
        None => Arc::from([]),
    };
    let total_bytes = u64::try_from(col_meta.compressed_size().max(0)).unwrap_or(0);
    let win_rows = window_range.end.saturating_sub(window_range.start);
    let estimated_bytes = if rg_rows > 0 && win_rows < rg_rows {
        total_bytes.saturating_mul(win_rows) / rg_rows
    } else {
        total_bytes
    };
    SplitAdvice {
        interior_cost,
        alignment_rows: 0,
        preferred_cuts,
        estimated_bytes,
    }
}
