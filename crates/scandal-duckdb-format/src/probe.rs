//! `Probe::Sorted` (`MatchMode::{Include, Exclude}`) and `Probe::Random` (`S3FifoCache` + `Pinned`
//! metadata blocks) integration for pure-Rust `.duckdb` v1.5.2 files.

use std::cmp::Ordering as CmpOrdering;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::{ExtensionArray, PrimitiveArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal::budget::{CacheTier, PinnedKind, S3FifoCache};
use scandal::io::{ByteRead, IoScheduler, ObjectId, Priority, ReadTarget};
use scandal::kernel::{ProbeKey, SortOrder, ZoneGallop, ZoneKeySpan};
use scandal::plan::{
    ColMask, DeleteSource, FieldId, IoCx, KeySlice, LeafNode, Plan, ReadBuffers, RowSet,
};
use scandal::probe::random::RandomProbe;
use scandal::probe::sorted::{SortedProbe, SortedProbeOrderMode};

use crate::DuckDbSession;
use crate::catalog::{DuckDbCatalog, DuckDbSegmentDesc, DuckDbStatsVecExt, DuckDbTableMeta};
use crate::codec::DuckDbColumnDecoder;
use crate::deser::{MetaBlockPointer, MetaReadError, MetadataBlockStore};
use crate::header::{BLOCK_START, DuckDbChecksum, DuckDbFileHeader};
use crate::lazy::DuckDbOpenOptions;
use crate::plan::{
    DuckDbColumnLeaf, DuckDbDatabase, DuckDbPlanBuilder, await_read_batch, submit_targets_sync,
};
use crate::types::{DuckDbCompression, DuckDbStatValue, DuckDbStats};

const DEFAULT_DUCKDB_DATA_CACHE_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_DUCKDB_PINNED_CACHE_BYTES: usize = 8 * 1024 * 1024;

impl DuckDbTableMeta {
    /// Returns `true` iff any `RowGroup` in this table has committed `RowVersionManager` delete vectors.
    #[inline]
    #[must_use]
    pub fn has_deletes(&self) -> bool {
        self.row_groups.iter().any(|rg| rg.deleted_rows.is_some())
    }

    /// Returns the exact surviving live row count across all `RowGroup`s after subtracting
    /// committed `RowVersionManager` delete vectors (`0` data-block I/O).
    #[must_use]
    pub fn live_row_count(&self) -> u64 {
        self.row_groups
            .iter()
            .map(|rg| {
                rg.tuple_count
                    .saturating_sub(rg.deleted_rows.as_ref().map_or(0, RowSet::len))
            })
            .sum()
    }

    /// Extracts monotonic `(plan_row_range, ZoneKeySpan<K>)` bounds across all non-empty `RowGroup`s
    /// from DuckDB `BaseStatistics` (`0` data-block I/O!) so `SortedProbe` (`ZoneGallop`) skips
    /// disjoint `RowGroup`s in $O(\log R)$ on both `MatchMode::Include` and `MatchMode::Exclude`.
    pub fn sorted_probe_zones<K: ProbeKey>(
        &self,
        store: &MetadataBlockStore,
        key_col: FieldId,
        order: SortOrder,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
        vortex_ensure!(
            !self.has_deletes(),
            "DuckDB table {:?} has committed delete vectors; SortedProbe/Merge requires delete-free sorted runs",
            self.table_name
        );
        let col_def = self.columns.get(key_col.0).ok_or_else(|| {
            vortex_err!(
                "SortedProbe key FieldId({}) out of bounds for table {:?}",
                key_col.0,
                self.table_name
            )
        })?;

        let mut spans = Vec::with_capacity(self.row_groups.len());
        let mut plan_row_base = 0_u64;

        for (rg_idx, rg) in self.row_groups.iter().enumerate() {
            let rg_rows = rg.tuple_count;
            if rg_rows == 0 {
                continue;
            }
            let segments = self
                .load_column_segments(store, rg_idx, key_col.0)
                .map_err(|e| match e {
                    MetaReadError::NeedBlock(b) => {
                        vortex_err!("Missing DuckDB metadata block {b} in sorted_probe_zones")
                    }
                    MetaReadError::Corrupt(err) => err,
                })?;

            let data_stats = segments.data.extract_stats_vec();
            let validity_stats = segments.validity.extract_stats_vec();
            let Some(st) = DuckDbStats::merge_row_group_zone_stats(
                &data_stats,
                &validity_stats,
                rg_rows,
                &col_def.vortex_dtype,
                false,
            ) else {
                return Ok(Vec::new());
            };

            let row_range = plan_row_base..plan_row_base.saturating_add(rg_rows);
            plan_row_base = row_range.end;

            if st.null_count == Some(rg_rows) {
                spans.push((row_range, ZoneKeySpan::NullOnly));
                continue;
            }
            if col_def.vortex_dtype.is_float() && st.nan_count != Some(0) {
                return Ok(Vec::new());
            }
            let (Some(min_s), Some(max_s)) = (&st.min, &st.max) else {
                return Ok(Vec::new());
            };
            let (Some(mut min_k), Some(mut max_k)) = (K::from_scalar(min_s), K::from_scalar(max_s))
            else {
                return Ok(Vec::new());
            };
            if min_k.cmp_order(&max_k, order).is_gt() {
                std::mem::swap(&mut min_k, &mut max_k);
            }
            let has_nulls = st.null_count != Some(0);
            spans.push((
                row_range,
                ZoneKeySpan::Bounded {
                    min: min_k,
                    max: max_k,
                    has_nulls,
                },
            ));
        }

        Ok(spans)
    }

    /// Lowers this DuckDB table into an eager RowGroup-indexed [`Plan`] (`Plan::Concat` ->
    /// `Plan::Deleted` -> `Plan::Indexed` -> `Plan::Struct`) suitable for $O(\log R)$ `_row_id`
    /// and key-based [`RandomProbe`] point-lookup waves.
    pub fn random_probe_plan(
        &self,
        object_id: ObjectId,
        store: &Arc<MetadataBlockStore>,
    ) -> VortexResult<Arc<Plan>> {
        let base_plan =
            DuckDbPlanBuilder::new(object_id, Arc::new(self.clone()), Arc::clone(store))
                .with_lazy_row_groups(false)
                .build()?;
        Ok(DuckDbProbeDeleteSource::adapt_plan(&base_plan, self))
    }
}

/// Zero-I/O `DeleteSource` adapter for [`RandomProbe`] (`ResolvingDeletes` resolves `fetch_deleted`
/// synchronously in 0 I/O and caches chunk-local `deleted_rows` across waves).
#[derive(Clone, Debug)]
struct DuckDbProbeDeleteSource {
    deleted_rows: RowSet,
}

impl DuckDbProbeDeleteSource {
    fn adapt_plan(plan: &Arc<Plan>, table: &DuckDbTableMeta) -> Arc<Plan> {
        let non_empty_deletes: Vec<Option<RowSet>> = table
            .row_groups
            .iter()
            .filter(|rg| rg.tuple_count > 0)
            .map(|rg| rg.deleted_rows.clone())
            .collect();

        match plan.as_ref() {
            Plan::Deleted { data, .. } => {
                if let Some(Some(deleted)) = non_empty_deletes.first() {
                    return Arc::new(Plan::Deleted {
                        data: Arc::clone(data),
                        deletes: Arc::new(Self {
                            deleted_rows: deleted.clone(),
                        }),
                    });
                }
                Arc::clone(plan)
            }
            Plan::Concat {
                row_count,
                dtype,
                children,
            } => {
                let adapted: Vec<Arc<Plan>> = children
                    .iter()
                    .enumerate()
                    .map(
                        |(idx, child)| match (child.as_ref(), non_empty_deletes.get(idx)) {
                            (Plan::Deleted { data, .. }, Some(Some(deleted))) => {
                                Arc::new(Plan::Deleted {
                                    data: Arc::clone(data),
                                    deletes: Arc::new(Self {
                                        deleted_rows: deleted.clone(),
                                    }),
                                })
                            }
                            _ => Arc::clone(child),
                        },
                    )
                    .collect();
                Arc::new(Plan::Concat {
                    row_count: *row_count,
                    dtype: dtype.clone(),
                    children: adapted,
                })
            }
            _ => Arc::clone(plan),
        }
    }
}

impl DeleteSource for DuckDbProbeDeleteSource {
    fn initial_mask(&self) -> Option<&RowSet> {
        None
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        let out = self.deleted_rows.intersect(surviving);
        Box::pin(async move { Ok(out) })
    }
}

impl DuckDbDatabase {
    /// Pins this database's `12 KiB` header (`PinnedKind::Footer`) and all loaded `MetadataManager`
    /// blocks (`PinnedKind::ZoneMap`) into `cache` so cold `CacheTier::Data` point-lookup churn
    /// never evicts `.duckdb` structural metadata.
    pub fn pin_metadata_in_cache(
        &self,
        cache: &S3FifoCache<ReadTarget, BufferHandle>,
    ) -> VortexResult<usize> {
        let mut pinned_count = 0_usize;
        if let Some(raw_hdr) = self.metadata_store().raw_header()
            && let Ok(hdr_len_u32) = u32::try_from(raw_hdr.len())
        {
            let hdr_target = ReadTarget::new(self.object_id(), ByteRead::range(0, hdr_len_u32));
            let weight = raw_hdr.len();
            let handle = BufferHandle::new_host(ByteBuffer::from(raw_hdr));
            if cache.insert(
                hdr_target,
                handle,
                weight,
                CacheTier::Pinned(PinnedKind::Footer),
            ) {
                pinned_count += 1;
            }
        }

        let header = &self.catalog().header;
        let alloc_u32 = u32::try_from(header.active_db.block_alloc_size)
            .map_err(|e| vortex_err!("block_alloc_size exceeds u32: {e}"))?;
        for (bid, raw_block) in self.metadata_store().raw_blocks_snapshot() {
            let off = header.active_db.block_file_offset(bid)?;
            let target = ReadTarget::new(self.object_id(), ByteRead::range(off, alloc_u32));
            let weight = raw_block.len();
            let handle = BufferHandle::new_host(ByteBuffer::from(raw_block));
            if cache.insert(
                target,
                handle,
                weight,
                CacheTier::Pinned(PinnedKind::ZoneMap),
            ) {
                pinned_count += 1;
            }
        }
        Ok(pinned_count)
    }

    /// Opens a `.duckdb` database consulting `cache` (`S3FifoCache`) before issuing physical I/O
    /// and pinning newly fetched header + metadata blocks under `CacheTier::Pinned`.
    pub async fn open_cached(
        object_id: ObjectId,
        cache: &S3FifoCache<ReadTarget, BufferHandle>,
        options: DuckDbOpenOptions,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        let hdr_u32 = u32::try_from(BLOCK_START).unwrap_or(12_288);
        let hdr_usize = hdr_u32 as usize;
        let hdr_target = ReadTarget::new(object_id, ByteRead::range(0, hdr_u32));

        let raw_hdr = if let Some(hit) = cache.get(&hdr_target) {
            let host = hit
                .as_host_opt()
                .ok_or_else(|| vortex_err!("Expected host BufferHandle for cached header"))?;
            vortex_ensure!(
                host.len() >= hdr_usize,
                "Short cached DuckDB header: expected {hdr_usize}, got {}",
                host.len()
            );
            Bytes::from_owner(host.slice(0..hdr_usize))
        } else {
            let batch = submit_targets_sync(&[hdr_target], Priority::Pioneer, io);
            let handles = await_read_batch(batch).await?;
            let host = handles[0]
                .as_host_opt()
                .ok_or_else(|| vortex_err!("Expected host BufferHandle for header read"))?;
            vortex_ensure!(
                host.len() >= hdr_usize,
                "Short DuckDB header read: expected {hdr_usize}, got {}",
                host.len()
            );
            let sliced = host.slice(0..hdr_usize);
            let _ = cache.insert(
                hdr_target,
                BufferHandle::new_host(sliced.clone()),
                hdr_usize,
                CacheTier::Pinned(PinnedKind::Footer),
            );
            Bytes::from_owner(sliced)
        };

        let header = DuckDbFileHeader::parse_prefix(raw_hdr.as_ref())?;
        let meta_store = MetadataBlockStore::with_header(header.clone());
        meta_store.set_raw_header(raw_hdr);

        if !header.active_db.has_meta_block() {
            let catalog = DuckDbCatalog::parse(header, &meta_store)
                .map_err(|e| vortex_err!("Catalog parse error: {e:?}"))?;
            return Ok(Self::from_raw_parts(
                object_id,
                Arc::new(catalog),
                Arc::new(meta_store),
                options,
            ));
        }

        if !options.defer_column_metadata {
            let mut initial_blocks = Vec::new();
            let free_ptr = MetaBlockPointer::new(header.active_db.free_list, 0);
            if free_ptr.is_valid() {
                initial_blocks.push(free_ptr.block_id());
            }
            let root_ptr = MetaBlockPointer::new(header.active_db.meta_block, 0);
            if root_ptr.is_valid() && !initial_blocks.contains(&root_ptr.block_id()) {
                initial_blocks.push(root_ptr.block_id());
            }
            fetch_or_pin_meta_blocks(object_id, &header, &initial_blocks, cache, &meta_store, io)
                .await?;

            loop {
                match DuckDbCatalog::read_registered_metadata_blocks(&header, &meta_store) {
                    Ok(all_ids) => {
                        let missing: Vec<i64> = all_ids
                            .into_iter()
                            .filter(|&bid| !meta_store.contains(bid))
                            .collect();
                        if !missing.is_empty() {
                            fetch_or_pin_meta_blocks(
                                object_id,
                                &header,
                                &missing,
                                cache,
                                &meta_store,
                                io,
                            )
                            .await?;
                        }
                        break;
                    }
                    Err(MetaReadError::NeedBlock(bid)) => {
                        fetch_or_pin_meta_blocks(
                            object_id,
                            &header,
                            &[bid],
                            cache,
                            &meta_store,
                            io,
                        )
                        .await?;
                    }
                    Err(MetaReadError::Corrupt(err)) => return Err(err),
                }
            }
        } else {
            let root_ptr = MetaBlockPointer::new(header.active_db.meta_block, 0);
            if root_ptr.is_valid() {
                fetch_or_pin_meta_blocks(
                    object_id,
                    &header,
                    &[root_ptr.block_id()],
                    cache,
                    &meta_store,
                    io,
                )
                .await?;
            }
        }

        let catalog = loop {
            match DuckDbCatalog::parse(header.clone(), &meta_store) {
                Ok(cat) => break cat,
                Err(MetaReadError::NeedBlock(bid)) => {
                    fetch_or_pin_meta_blocks(object_id, &header, &[bid], cache, &meta_store, io)
                        .await?;
                }
                Err(MetaReadError::Corrupt(err)) => return Err(err),
            }
        };

        Ok(Self::from_raw_parts(
            object_id,
            Arc::new(catalog),
            Arc::new(meta_store),
            options,
        ))
    }

    /// Extracts `(plan_row_range, ZoneKeySpan<K>)` bounds for `table_name` from `BaseStatistics`.
    pub fn sorted_probe_zones<K: ProbeKey>(
        &self,
        table_name: &str,
        key_col: FieldId,
        order: SortOrder,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
        let tbl = self
            .catalog()
            .table(table_name)
            .ok_or_else(|| vortex_err!("DuckDB table {table_name:?} not found in catalog"))?;
        tbl.sorted_probe_zones(self.metadata_store(), key_col, order)
    }

    /// Opens a [`SortedProbe<K>`] over `table_name` with RowGroup `BaseStatistics` `ZoneKeySpan`s
    /// installed for `ZoneGallop` (chain `.with_match_mode(MatchMode::Exclude)` for anti-joins).
    pub fn open_sorted_probe<K: ProbeKey>(
        &self,
        table_name: &str,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<SortedProbe<K>> {
        let tbl = self
            .catalog()
            .table(table_name)
            .ok_or_else(|| vortex_err!("DuckDB table {table_name:?} not found in catalog"))?;
        let spans = tbl.sorted_probe_zones(self.metadata_store(), key_col, order)?;
        let plan = DuckDbPlanBuilder::new(
            self.object_id(),
            Arc::new(tbl.clone()),
            Arc::clone(self.metadata_store()),
        )
        .with_lazy_row_groups(false)
        .build()?;
        Ok(
            SortedProbe::open(plan, key_col, proj_cols, order, order_mode, scheduler)
                .with_zone_spans(spans),
        )
    }

    /// Opens a [`RandomProbe`] (`ProbeWave::RowIds` & `ProbeWave::Keys`) over `table_name` with a
    /// dedicated `S3FifoCache` (`32 MiB` data + `8 MiB` pinned reserve) pre-seeded with `.duckdb` metadata.
    pub fn open_random_probe(
        &self,
        table_name: &str,
        proj_cols: ColMask,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<RandomProbe> {
        let cache = Arc::new(S3FifoCache::new(
            DEFAULT_DUCKDB_DATA_CACHE_BYTES,
            DEFAULT_DUCKDB_PINNED_CACHE_BYTES,
        ));
        self.open_random_probe_with_cache(table_name, proj_cols, scheduler, cache)
    }

    /// Opens a [`RandomProbe`] over `table_name` sharing `cache` and pinning all `.duckdb` metadata
    /// blocks under `CacheTier::Pinned`.
    pub fn open_random_probe_with_cache(
        &self,
        table_name: &str,
        proj_cols: ColMask,
        scheduler: Arc<IoScheduler>,
        cache: Arc<S3FifoCache<ReadTarget, BufferHandle>>,
    ) -> VortexResult<RandomProbe> {
        let tbl = self
            .catalog()
            .table(table_name)
            .ok_or_else(|| vortex_err!("DuckDB table {table_name:?} not found in catalog"))?;
        let _ = self.pin_metadata_in_cache(&cache)?;
        let plan = tbl.random_probe_plan(self.object_id(), self.metadata_store())?;
        Ok(
            RandomProbe::open_files_with_cache(vec![plan], proj_cols, None, scheduler, cache)
                .with_session(DuckDbSession::new()),
        )
    }
}

/// Extension trait attaching `.duckdb` constructors directly onto [`RandomProbe`].
pub trait DuckDbRandomProbeExt: Sized {
    /// Opens a [`RandomProbe`] over `table_name` in `db` with a dedicated `S3FifoCache` (`Pinned` metadata).
    fn open_duckdb(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColMask,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;

    /// Opens a [`RandomProbe`] over `table_name` in `db` sharing `cache` (`Pinned` metadata).
    fn open_duckdb_with_cache(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColMask,
        scheduler: Arc<IoScheduler>,
        cache: Arc<S3FifoCache<ReadTarget, BufferHandle>>,
    ) -> VortexResult<Self>;
}

impl DuckDbRandomProbeExt for RandomProbe {
    fn open_duckdb(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColMask,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        db.open_random_probe(table_name, proj_cols, scheduler)
    }

    fn open_duckdb_with_cache(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColMask,
        scheduler: Arc<IoScheduler>,
        cache: Arc<S3FifoCache<ReadTarget, BufferHandle>>,
    ) -> VortexResult<Self> {
        db.open_random_probe_with_cache(table_name, proj_cols, scheduler, cache)
    }
}

async fn fetch_or_pin_meta_blocks(
    object_id: ObjectId,
    header: &DuckDbFileHeader,
    block_ids: &[i64],
    cache: &S3FifoCache<ReadTarget, BufferHandle>,
    store: &MetadataBlockStore,
    io: &mut IoCx<'_>,
) -> VortexResult<()> {
    let alloc_u32 = u32::try_from(header.active_db.block_alloc_size)
        .map_err(|e| vortex_err!("block_alloc_size exceeds u32: {e}"))?;
    let alloc_usize = alloc_u32 as usize;

    let mut uncached_ids = Vec::new();
    let mut uncached_offsets = Vec::new();
    let mut uncached_targets = Vec::new();

    for &bid in block_ids {
        if bid < 0 || store.contains(bid) || uncached_ids.contains(&bid) {
            continue;
        }
        let off = header.active_db.block_file_offset(bid)?;
        let target = ReadTarget::new(object_id, ByteRead::range(off, alloc_u32));
        if let Some(hit) = cache.get(&target) {
            let host = hit
                .as_host_opt()
                .ok_or_else(|| vortex_err!("Expected host BufferHandle for cached meta block"))?;
            vortex_ensure!(
                host.len() >= alloc_usize,
                "Short cached DuckDB metadata block {bid}: need {alloc_usize}, got {}",
                host.len()
            );
            store.insert_raw(bid, Bytes::from_owner(host.slice(0..alloc_usize)));
        } else {
            uncached_ids.push(bid);
            uncached_offsets.push(off);
            uncached_targets.push(target);
        }
    }

    if uncached_targets.is_empty() {
        return Ok(());
    }

    // Sort by block_id so `IoScheduler` coalesces adjacent metadata blocks cleanly.
    let mut order_idx: Vec<usize> = (0..uncached_ids.len()).collect();
    order_idx.sort_unstable_by_key(|&i| uncached_ids[i]);
    let sorted_targets: Vec<ReadTarget> = order_idx.iter().map(|&i| uncached_targets[i]).collect();

    let batch = submit_targets_sync(&sorted_targets, Priority::Pioneer, io);
    let handles = await_read_batch(batch).await?;

    for (&orig_i, handle) in order_idx.iter().zip(handles.iter()) {
        let bid = uncached_ids[orig_i];
        let off = uncached_offsets[orig_i];
        let target = uncached_targets[orig_i];
        let host = handle
            .as_host_opt()
            .ok_or_else(|| vortex_err!("Expected host BufferHandle for meta block {bid}"))?;
        vortex_ensure!(
            host.len() >= alloc_usize,
            "Short DuckDB metadata block {bid}: need {alloc_usize}, got {}",
            host.len()
        );
        let sliced = host.slice(0..alloc_usize);
        DuckDbChecksum::verify_block(sliced.as_slice(), off)?;
        let _ = cache.insert(
            target,
            BufferHandle::new_host(sliced.clone()),
            alloc_usize,
            CacheTier::Pinned(PinnedKind::ZoneMap),
        );
        store.insert_raw(bid, Bytes::from_owner(sliced));
    }
    Ok(())
}

/// Stateless sorted key-stream prober implementing [`scandal::plan::LeafNode::probe_sorted`] for [`DuckDbColumnLeaf`].
pub struct DuckDbSortedProber;

impl DuckDbSortedProber {
    /// Probes `keys` against sorted `leaf`, pruning disjoint intra-RowGroup `ColumnSegment`s via
    /// segment `DuckDbStats` before galloping (`ZoneGallop::partition_point_from`) over surviving segments.
    pub fn probe_leaf(
        leaf: &DuckDbColumnLeaf,
        keys: &KeySlice<'_>,
        order: SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        let storage_dtype = probe_storage_dtype(leaf.dtype())?;
        if keys.len == 0 || leaf.rg_rows() == 0 {
            return Some(Ok(RowSet::empty()));
        }
        Some(Self::probe_leaf_inner(
            leaf,
            storage_dtype,
            keys,
            order,
            bufs,
        ))
    }

    fn probe_leaf_inner(
        leaf: &DuckDbColumnLeaf,
        storage_dtype: &DType,
        keys: &KeySlice<'_>,
        order: SortOrder,
        bufs: &ReadBuffers,
    ) -> VortexResult<RowSet> {
        let parsed_keys = ParsedProbeKeys::parse(storage_dtype, keys)?;

        let mut candidate_segs: Vec<&DuckDbSegmentDesc> = Vec::new();
        let mut candidate_ranges: Vec<Range<u64>> = Vec::new();
        for seg in &leaf.segments().data {
            if seg.tuple_count == 0 {
                continue;
            }
            if seg_definitely_disjoint(seg, &parsed_keys) {
                continue;
            }
            let r = seg.row_start..seg.row_start.saturating_add(seg.tuple_count);
            candidate_ranges.push(r);
            candidate_segs.push(seg);
        }

        if candidate_segs.is_empty() {
            return Ok(RowSet::empty());
        }

        let candidate_rows = RowSet::from_ranges(candidate_ranges);
        let block_map = leaf.build_block_payload_map(&candidate_rows, bufs)?;

        let session = DuckDbSession::new();
        let mut ctx = session.create_execution_ctx();
        let mut matched_runs: Vec<Range<u64>> = Vec::new();

        for seg in candidate_segs {
            let seg_end = seg.row_start.saturating_add(seg.tuple_count);
            let validity_has_no_nulls = leaf
                .segments()
                .validity
                .iter()
                .filter(|v| {
                    v.row_start < seg_end
                        && v.row_start.saturating_add(v.tuple_count) > seg.row_start
                })
                .all(|v| v.stats.has_no_null && !v.stats.has_null);

            // Fast path: `Constant` integer segment -> O(log K) binary search with 0 array decode!
            if seg.compression == DuckDbCompression::Constant
                && seg.stats.has_no_null
                && !seg.stats.has_null
                && validity_has_no_nulls
                && let Some(hit) = constant_segment_matches(&seg.stats, &parsed_keys, order)
            {
                if hit {
                    matched_runs.push(seg.row_start..seg_end);
                }
                continue;
            }

            let seg_range = seg.row_start..seg_end;
            let seg_rs = RowSet::from_range(seg_range);
            let decoded = DuckDbColumnDecoder::decode_column(
                leaf.col_def(),
                leaf.segments(),
                &block_map,
                &seg_rs,
            )?;
            let storage_arr = peel_extension_storage(decoded, &mut ctx)?;
            let local_matches = probe_decoded_segment(&storage_arr, &parsed_keys, order, &mut ctx)?;
            for r in local_matches.to_runs_vec() {
                matched_runs.push((seg.row_start + r.start)..(seg.row_start + r.end));
            }
        }

        Ok(RowSet::from_ranges(matched_runs))
    }
}

fn probe_storage_dtype(dtype: &DType) -> Option<&DType> {
    match dtype {
        DType::Primitive(
            PType::I8
            | PType::I16
            | PType::I32
            | PType::I64
            | PType::U8
            | PType::U16
            | PType::U32
            | PType::U64
            | PType::F32
            | PType::F64,
            _,
        )
        | DType::Utf8(_)
        | DType::Binary(_) => Some(dtype),
        DType::Extension(ext) => match ext.storage_dtype() {
            st @ DType::Primitive(PType::I32 | PType::I64, _) => Some(st),
            _ => None,
        },
        _ => None,
    }
}

fn peel_extension_storage(
    arr: ArrayRef,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if matches!(arr.dtype(), DType::Extension(_)) {
        let ext = arr.execute::<ExtensionArray>(ctx)?;
        Ok(ext.storage_array().clone())
    } else {
        Ok(arr)
    }
}

enum ParsedProbeKeys<'a> {
    Signed(Vec<i64>),
    Unsigned(Vec<u64>),
    Float(Vec<f64>),
    Bytes(Vec<&'a [u8]>),
}

impl<'a> ParsedProbeKeys<'a> {
    fn parse(storage_dtype: &DType, keys: &'a KeySlice<'a>) -> VortexResult<Self> {
        match storage_dtype {
            DType::Primitive(PType::I8 | PType::I16 | PType::I32 | PType::I64, _) => {
                vortex_ensure!(
                    keys.len > 0 && keys.data.len().is_multiple_of(keys.len),
                    "Invalid signed KeySlice len {} for {} keys",
                    keys.data.len(),
                    keys.len
                );
                let width = keys.data.len() / keys.len;
                let out: Vec<i64> = match width {
                    #[expect(clippy::cast_possible_wrap)]
                    1 => keys.data.iter().map(|&b| i64::from(b as i8)).collect(),
                    2 => keys
                        .data
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|c| i64::from(i16::from_le_bytes(*c)))
                        .collect(),
                    4 => keys
                        .data
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|c| i64::from(i32::from_le_bytes(*c)))
                        .collect(),
                    8 => keys
                        .data
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| i64::from_le_bytes(*c))
                        .collect(),
                    _ => vortex_bail!("Unsupported signed integer KeySlice width {width}"),
                };
                Ok(Self::Signed(out))
            }
            DType::Primitive(PType::U8 | PType::U16 | PType::U32 | PType::U64, _) => {
                vortex_ensure!(
                    keys.len > 0 && keys.data.len().is_multiple_of(keys.len),
                    "Invalid unsigned KeySlice len {} for {} keys",
                    keys.data.len(),
                    keys.len
                );
                let width = keys.data.len() / keys.len;
                let out: Vec<u64> = match width {
                    1 => keys.data.iter().map(|&b| u64::from(b)).collect(),
                    2 => keys
                        .data
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|c| u64::from(u16::from_le_bytes(*c)))
                        .collect(),
                    4 => keys
                        .data
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|c| u64::from(u32::from_le_bytes(*c)))
                        .collect(),
                    8 => keys
                        .data
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| u64::from_le_bytes(*c))
                        .collect(),
                    _ => vortex_bail!("Unsupported unsigned integer KeySlice width {width}"),
                };
                Ok(Self::Unsigned(out))
            }
            DType::Primitive(PType::F32 | PType::F64, _) => {
                vortex_ensure!(
                    keys.len > 0 && keys.data.len().is_multiple_of(keys.len),
                    "Invalid float KeySlice len {} for {} keys",
                    keys.data.len(),
                    keys.len
                );
                let width = keys.data.len() / keys.len;
                let out: Vec<f64> = match width {
                    4 => keys
                        .data
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|c| f64::from(f32::from_le_bytes(*c)))
                        .collect(),
                    8 => keys
                        .data
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| f64::from_le_bytes(*c))
                        .collect(),
                    _ => vortex_bail!("Unsupported float KeySlice width {width}"),
                };
                Ok(Self::Float(out))
            }
            DType::Utf8(_) | DType::Binary(_) => {
                let mut out = Vec::with_capacity(keys.len);
                let mut pos = 0_usize;
                for _ in 0..keys.len {
                    let Some(hdr) = keys.data.get(pos..pos + 4) else {
                        vortex_bail!("Truncated variable-width KeySlice length prefix at {pos}");
                    };
                    let item_len =
                        usize::try_from(u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]))
                            .map_err(|e| vortex_err!("KeySlice item length overflow: {e}"))?;
                    pos += 4;
                    let end = pos
                        .checked_add(item_len)
                        .ok_or_else(|| vortex_err!("KeySlice item end overflow"))?;
                    let Some(slice) = keys.data.get(pos..end) else {
                        vortex_bail!(
                            "Truncated variable-width KeySlice payload {pos}..{end} (len={})",
                            keys.data.len()
                        );
                    };
                    out.push(slice);
                    pos = end;
                }
                vortex_ensure!(
                    pos == keys.data.len(),
                    "Trailing {} bytes in variable-width KeySlice",
                    keys.data.len() - pos
                );
                Ok(Self::Bytes(out))
            }
            other => vortex_bail!("Unsupported DType {other} in DuckDbColumnLeaf::probe_sorted"),
        }
    }
}

fn seg_definitely_disjoint(seg: &DuckDbSegmentDesc, keys: &ParsedProbeKeys<'_>) -> bool {
    if seg.compression != DuckDbCompression::Empty && !seg.stats.has_no_null {
        return true;
    }
    if !seg.stats.min_is_exact || !seg.stats.max_is_exact {
        return false;
    }
    match (keys, &seg.stats.min_val, &seg.stats.max_val) {
        (
            ParsedProbeKeys::Signed(ks),
            Some(DuckDbStatValue::I64(a)),
            Some(DuckDbStatValue::I64(b)),
        ) => {
            let (Some(&f), Some(&l)) = (ks.first(), ks.last()) else {
                return true;
            };
            let (lo, hi) = if a <= b { (*a, *b) } else { (*b, *a) };
            let (k_min, k_max) = if f <= l { (f, l) } else { (l, f) };
            k_max < lo || k_min > hi
        }
        (
            ParsedProbeKeys::Unsigned(ks),
            Some(DuckDbStatValue::U64(a)),
            Some(DuckDbStatValue::U64(b)),
        ) => {
            let (Some(&f), Some(&l)) = (ks.first(), ks.last()) else {
                return true;
            };
            let (lo, hi) = if a <= b { (*a, *b) } else { (*b, *a) };
            let (k_min, k_max) = if f <= l { (f, l) } else { (l, f) };
            k_max < lo || k_min > hi
        }
        _ => false,
    }
}

fn constant_segment_matches(
    stats: &DuckDbStats,
    keys: &ParsedProbeKeys<'_>,
    order: SortOrder,
) -> Option<bool> {
    if !stats.min_is_exact || !stats.max_is_exact {
        return None;
    }
    match (keys, &stats.min_val, &stats.max_val) {
        (
            ParsedProbeKeys::Signed(ks),
            Some(DuckDbStatValue::I64(a)),
            Some(DuckDbStatValue::I64(b)),
        ) if a == b => Some(ks.binary_search_by(|k| order.cmp_ord(k, a)).is_ok()),
        (
            ParsedProbeKeys::Unsigned(ks),
            Some(DuckDbStatValue::U64(a)),
            Some(DuckDbStatValue::U64(b)),
        ) if a == b => Some(ks.binary_search_by(|k| order.cmp_ord(k, a)).is_ok()),
        _ => None,
    }
}

enum ValidMapping {
    All(usize),
    Contiguous { base: usize, len: usize },
    Positions(Vec<usize>),
}

fn resolve_valid_mapping(
    validity: &Validity,
    n: usize,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<ValidMapping> {
    match validity {
        Validity::NonNullable | Validity::AllValid => Ok(ValidMapping::All(n)),
        Validity::AllInvalid => Ok(ValidMapping::Contiguous { base: 0, len: 0 }),
        Validity::Array(_) => {
            let mask = validity.execute_mask(n, ctx)?;
            if mask.all_true() {
                return Ok(ValidMapping::All(n));
            }
            if mask.all_false() {
                return Ok(ValidMapping::Contiguous { base: 0, len: 0 });
            }
            let true_cnt = mask.true_count();
            let mut first_valid = None;
            let mut last_valid = 0_usize;
            for i in 0..n {
                if mask.value(i) {
                    if first_valid.is_none() {
                        first_valid = Some(i);
                    }
                    last_valid = i;
                }
            }
            if let Some(lo) = first_valid {
                let span = last_valid + 1 - lo;
                if span == true_cnt {
                    return Ok(ValidMapping::Contiguous {
                        base: lo,
                        len: span,
                    });
                }
            }
            let mut pos = Vec::with_capacity(true_cnt);
            for i in 0..n {
                if mask.value(i) {
                    pos.push(i);
                }
            }
            Ok(ValidMapping::Positions(pos))
        }
    }
}

fn map_valid_runs_to_segment(runs: Vec<Range<u64>>, mapping: &ValidMapping) -> RowSet {
    match mapping {
        ValidMapping::All(_) => RowSet::from_ranges(runs),
        ValidMapping::Contiguous { base, .. } => {
            let b = *base as u64;
            if b == 0 {
                RowSet::from_ranges(runs)
            } else {
                RowSet::from_ranges(runs.into_iter().map(|r| (r.start + b)..(r.end + b)))
            }
        }
        ValidMapping::Positions(pos) => {
            let mut indices = Vec::new();
            for r in runs {
                let s = usize::try_from(r.start).unwrap_or(0);
                let e = usize::try_from(r.end).unwrap_or(0).min(pos.len());
                for &orig in &pos[s..e] {
                    indices.push(orig as u64);
                }
            }
            RowSet::from_indices(indices)
        }
    }
}

impl ValidMapping {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::All(len) | Self::Contiguous { len, .. } => *len,
            Self::Positions(pos) => pos.len(),
        }
    }

    #[inline]
    fn idx_of(&self, i: usize) -> usize {
        match self {
            Self::All(_) => i,
            Self::Contiguous { base, .. } => *base + i,
            Self::Positions(pos) => pos[i],
        }
    }
}

fn probe_decoded_segment(
    arr: &ArrayRef,
    keys: &ParsedProbeKeys<'_>,
    order: SortOrder,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<RowSet> {
    let n = arr.len();
    if n == 0 {
        return Ok(RowSet::empty());
    }

    match arr.dtype() {
        DType::Primitive(pt, _) => {
            let ptype = *pt;
            let prim = arr.clone().execute::<PrimitiveArray>(ctx)?;
            let mapping = resolve_valid_mapping(&prim.validity()?, n, ctx)?;
            let vlen = mapping.len();
            if vlen == 0 {
                return Ok(RowSet::empty());
            }
            let runs = match (ptype, keys) {
                (PType::I8, ParsedProbeKeys::Signed(ks)) => {
                    let s = prim.as_slice::<i8>();
                    gallop_ord_runs(vlen, |i| i64::from(s[mapping.idx_of(i)]), ks, order)
                }
                (PType::I16, ParsedProbeKeys::Signed(ks)) => {
                    let s = prim.as_slice::<i16>();
                    gallop_ord_runs(vlen, |i| i64::from(s[mapping.idx_of(i)]), ks, order)
                }
                (PType::I32, ParsedProbeKeys::Signed(ks)) => {
                    let s = prim.as_slice::<i32>();
                    gallop_ord_runs(vlen, |i| i64::from(s[mapping.idx_of(i)]), ks, order)
                }
                (PType::I64, ParsedProbeKeys::Signed(ks)) => {
                    let s = prim.as_slice::<i64>();
                    gallop_ord_runs(vlen, |i| s[mapping.idx_of(i)], ks, order)
                }
                (PType::U8, ParsedProbeKeys::Unsigned(ks)) => {
                    let s = prim.as_slice::<u8>();
                    gallop_ord_runs(vlen, |i| u64::from(s[mapping.idx_of(i)]), ks, order)
                }
                (PType::U16, ParsedProbeKeys::Unsigned(ks)) => {
                    let s = prim.as_slice::<u16>();
                    gallop_ord_runs(vlen, |i| u64::from(s[mapping.idx_of(i)]), ks, order)
                }
                (PType::U32, ParsedProbeKeys::Unsigned(ks)) => {
                    let s = prim.as_slice::<u32>();
                    gallop_ord_runs(vlen, |i| u64::from(s[mapping.idx_of(i)]), ks, order)
                }
                (PType::U64, ParsedProbeKeys::Unsigned(ks)) => {
                    let s = prim.as_slice::<u64>();
                    gallop_ord_runs(vlen, |i| s[mapping.idx_of(i)], ks, order)
                }
                (PType::F32, ParsedProbeKeys::Float(ks)) => {
                    let s = prim.as_slice::<f32>();
                    gallop_float_runs(vlen, |i| f64::from(s[mapping.idx_of(i)]), ks, order)
                }
                (PType::F64, ParsedProbeKeys::Float(ks)) => {
                    let s = prim.as_slice::<f64>();
                    gallop_float_runs(vlen, |i| s[mapping.idx_of(i)], ks, order)
                }
                _ => vortex_bail!("Mismatched Primitive PType {ptype} vs KeySlice in probe_sorted"),
            };
            Ok(map_valid_runs_to_segment(runs, &mapping))
        }
        DType::Utf8(_) | DType::Binary(_) => {
            let ParsedProbeKeys::Bytes(b_keys) = keys else {
                vortex_bail!("Expected Bytes KeySlice for string/binary probe_sorted");
            };
            let vbv = arr.clone().execute::<VarBinViewArray>(ctx)?;
            let mapping = resolve_valid_mapping(&vbv.validity()?, n, ctx)?;
            let runs = match &mapping {
                ValidMapping::All(vlen) => {
                    gallop_ord_runs(*vlen, |i| vbv_slice_at(&vbv, i), b_keys, order)
                }
                ValidMapping::Contiguous { base, len } => {
                    if *len == 0 {
                        return Ok(RowSet::empty());
                    }
                    let b = *base;
                    gallop_ord_runs(*len, |i| vbv_slice_at(&vbv, b + i), b_keys, order)
                }
                ValidMapping::Positions(pos) => {
                    if pos.is_empty() {
                        return Ok(RowSet::empty());
                    }
                    gallop_ord_runs(pos.len(), |i| vbv_slice_at(&vbv, pos[i]), b_keys, order)
                }
            };
            Ok(map_valid_runs_to_segment(runs, &mapping))
        }
        other => vortex_bail!("Unsupported decoded DType {other} in DuckDbSortedProber"),
    }
}

#[inline]
fn vbv_slice_at(vbv: &VarBinViewArray, idx: usize) -> &[u8] {
    let v = &vbv.views()[idx];
    if v.is_inlined() {
        v.as_inlined().value()
    } else {
        let out_ref = v.as_view();
        let off = out_ref.offset as usize;
        let len = out_ref.size as usize;
        &vbv.buffer(out_ref.buffer_index as usize).as_slice()[off..off + len]
    }
}

#[inline]
fn gallop_ord_runs<T: Ord, F: Fn(usize) -> T>(
    len: usize,
    val_at: F,
    keys: &[T],
    order: SortOrder,
) -> Vec<Range<u64>> {
    if len == 0 || keys.is_empty() {
        return Vec::new();
    }
    let mut runs = Vec::with_capacity(keys.len());
    let mut cursor = 0_usize;
    for key in keys {
        if cursor >= len {
            break;
        }
        let lo = ZoneGallop::partition_point_from(cursor, len, |idx| {
            order.cmp_ord(&val_at(idx), key) == CmpOrdering::Less
        });
        cursor = lo;
        if lo < len && &val_at(lo) == key {
            let hi = ZoneGallop::partition_point_from(lo, len, |idx| &val_at(idx) == key);
            runs.push(lo as u64..hi as u64);
            cursor = hi;
        }
    }
    runs
}

#[inline]
fn gallop_float_runs<F: Fn(usize) -> f64>(
    len: usize,
    val_at: F,
    keys: &[f64],
    order: SortOrder,
) -> Vec<Range<u64>> {
    if len == 0 || keys.is_empty() {
        return Vec::new();
    }
    let mut runs = Vec::with_capacity(keys.len());
    let mut cursor = 0_usize;
    for &key in keys {
        if cursor >= len {
            break;
        }
        if key.is_nan() && !order.nan_eq {
            continue;
        }
        let lo = ZoneGallop::partition_point_from(cursor, len, |idx| {
            order.cmp_f64_order(val_at(idx), key) == CmpOrdering::Less
        });
        cursor = lo;
        if lo < len && order.float_eq(val_at(lo), key) {
            let hi =
                ZoneGallop::partition_point_from(lo, len, |idx| order.float_eq(val_at(idx), key));
            runs.push(lo as u64..hi as u64);
            cursor = hi;
        }
    }
    runs
}
