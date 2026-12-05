//! Vortex (`core2025.05+`) format lowering into `scandal::Plan` and the 6 plug-in traits.

pub mod dynamic_zones;
pub mod field_table;
pub mod leaf;
pub mod list_pack;
#[cfg(feature = "merge")]
pub mod merge;
#[cfg(feature = "merge")]
pub mod passthrough_writer;
pub mod registry;
#[cfg(feature = "probe")]
pub mod sorted_probe;
pub mod stats;
pub mod variant;

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_file::{DeserializeStep, EOF_SIZE, Footer, MAX_POSTSCRIPT_SIZE, SegmentSpec};
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::dict::Dict;
use vortex_layout::layouts::list::List;
use vortex_layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::compile::CompiledConjunct;
use scandal::io::{
    ByteRead, IoIntent, IoRequest, IoScheduler, IoScope, IoSession, ObjectId, PhysicalRead,
    Priority, ReadBatchBuilder, ReadBatchStep, ReadResult, ReadTarget,
};
use scandal::kernel::RowSet;
use scandal::plan::{
    ColMask, EvalCx, IoCx, KeySlice, LazyNode, LeafNode, Plan, ReadBuffers, SeekGranularity,
    SortOrder,
};

pub use dynamic_zones::VortexDynamicZones;
pub use field_table::VortexFieldTable;
pub use leaf::{FlatLowerer, VortexFlatLeaf};
pub use list_pack::{ListLowerer, ListViewLowerer, VortexListLeaf, VortexListNode};
#[cfg(feature = "merge")]
pub use merge::{VortexMergeExt, VortexMergeRun};
#[cfg(feature = "merge")]
pub use passthrough_writer::{
    PassthroughRunSource, PassthroughWriteResult, PassthroughWriteStats, VortexPassthroughWriter,
};
pub use registry::{
    DecodedSegmentCache, DecodedZoneStatsCache, VortexLayoutLowerer, VortexLowerCx,
    VortexLowererRegistry, VortexSharedState,
};
#[cfg(feature = "probe")]
pub use sorted_probe::{
    VortexSemiJoinZones, VortexSortedProbeExt, VortexZoneMetaFetch, VortexZoneMetaSpec,
};
pub use stats::{
    LegacyStatsLowerer, VortexFileZoneSource, VortexZonePruner, VortexZoneSource, ZonedLowerer,
};
pub use variant::VortexVariantProjector;

/// Default target rows per morsel when partitioning multi-block Vortex `StructLayout`s (`16,384` rows = 2 zones).
pub const DEFAULT_VORTEX_MORSEL_ROWS: u64 = 16_384;

/// Default initial tail read size on high-TTFB cloud object storage (`1 MiB`), matching upstream
/// `vortex-file` so sub-1-MiB files resolve in 1 RTT (`0` data GETs) and wide 1,000-column
/// footers never pay a second `NeedMoreData` RTT.
pub const OBJECT_STORE_INITIAL_READ_SIZE: u32 = 1 << 20;

/// `VortexLayoutLowerer` for Vortex `StructLayout` (`vortex.struct`).
///
/// Lowers into `Plan::Struct` backed by a lazy $O(K)$ [`VortexFieldTable`], or partitions
/// top-level multi-block `StructLayout`s into a `Plan::Concat` of chunk/fanout-aligned
/// `Plan::Struct` morsel windows so `Scan` scales across `1..16` worker threads.
#[derive(Debug, Default)]
pub struct StructLowerer;

impl VortexLayoutLowerer for StructLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.struct")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let full_rows = layout.row_count();
        if let Some(window) = cx.row_window() {
            let clamped = window.start.min(full_rows)..window.end.min(full_rows);
            let win_rows = clamped.end.saturating_sub(clamped.start);
            let table = VortexFieldTable::with_window(
                Arc::clone(layout),
                cx.registry().clone(),
                Arc::clone(cx.segments()),
                Arc::clone(cx.segment_map()),
                cx.session().clone(),
                cx.object_id(),
                Arc::clone(cx.next_share_id()),
                Some(clamped),
                Arc::clone(cx.shared_state()),
            );
            return Ok(Arc::new(Plan::Struct {
                row_count: win_rows,
                fields: Arc::new(table),
            }));
        }

        let windows = match cx.target_morsel_rows() {
            Some(target) => compute_struct_morsel_windows(layout, target)?,
            None => compute_natural_chunk_windows(layout)?,
        };
        if windows.len() <= 1 {
            let table = VortexFieldTable::with_window(
                Arc::clone(layout),
                cx.registry().clone(),
                Arc::clone(cx.segments()),
                Arc::clone(cx.segment_map()),
                cx.session().clone(),
                cx.object_id(),
                Arc::clone(cx.next_share_id()),
                None,
                Arc::clone(cx.shared_state()),
            );
            return Ok(Arc::new(Plan::Struct {
                row_count: full_rows,
                fields: Arc::new(table),
            }));
        }

        let mut children = Vec::with_capacity(windows.len());
        for win in windows {
            let win_rows = win.end.saturating_sub(win.start);
            let table = VortexFieldTable::with_window(
                Arc::clone(layout),
                cx.registry().clone(),
                Arc::clone(cx.segments()),
                Arc::clone(cx.segment_map()),
                cx.session().clone(),
                cx.object_id(),
                Arc::clone(cx.next_share_id()),
                Some(win),
                Arc::clone(cx.shared_state()),
            );
            children.push(Arc::new(Plan::Struct {
                row_count: win_rows,
                fields: Arc::new(table),
            }));
        }

        Ok(Arc::new(Plan::Concat {
            row_count: full_rows,
            dtype: layout.dtype().clone(),
            children,
        }))
    }
}

fn compute_natural_chunk_windows(layout: &LayoutRef) -> VortexResult<Vec<Range<u64>>> {
    let full_rows = layout.row_count();
    if full_rows == 0 {
        return Ok(vec![0..0]);
    }
    let num_fields = layout.nslots().saturating_sub(1);
    let sample_fields = num_fields.min(8);
    let mut max_fanout = 1u64;
    let mut chunk_ends: Vec<u64> = Vec::new();
    for idx in 0..sample_fields {
        if let Some(field_layout) = layout.slot(idx + 1)? {
            inspect_field_splits(&field_layout, full_rows, &mut max_fanout, &mut chunk_ends)?;
        }
    }
    if chunk_ends.is_empty() {
        return Ok(vec![0..full_rows]);
    }
    chunk_ends.sort_unstable();
    chunk_ends.dedup();
    let mut windows = Vec::with_capacity(chunk_ends.len() + 1);
    let mut cur = 0u64;
    for &end in &chunk_ends {
        if end > cur && end <= full_rows {
            windows.push(cur..end);
            cur = end;
        }
    }
    if cur < full_rows {
        windows.push(cur..full_rows);
    }
    Ok(windows)
}

fn compute_struct_morsel_windows(
    layout: &LayoutRef,
    base_target_rows: u64,
) -> VortexResult<Vec<Range<u64>>> {
    let full_rows = layout.row_count();
    if full_rows == 0 || base_target_rows == 0 {
        return Ok(vec![0..full_rows]);
    }

    // Inspect at most the first 8 field slots (keeping open O(1) on 1,000+ column tables!)
    // to detect high-fanout List columns (e.g. `statpopgen_5k`: 5,000 rows * 4,000 elems = 20M elems)
    // and natural `ChunkedLayout` chunk boundaries.
    let num_fields = layout.nslots().saturating_sub(1);
    let sample_fields = num_fields.min(8);
    let mut max_fanout = 1u64;
    let mut chunk_ends: Vec<u64> = Vec::new();

    for idx in 0..sample_fields {
        if let Some(field_layout) = layout.slot(idx + 1)? {
            inspect_field_splits(&field_layout, full_rows, &mut max_fanout, &mut chunk_ends)?;
        }
    }

    let target_rows = if max_fanout > 1 {
        (base_target_rows / max_fanout).clamp(256, base_target_rows)
    } else {
        base_target_rows
    };

    if full_rows <= target_rows {
        return Ok(vec![0..full_rows]);
    }

    // Prefer natural chunk boundaries when available and fine-grained enough; when the file
    // already has >= 16 natural chunks (and no high-fanout lists), preserve exact chunk boundaries
    // without intra-chunk sub-splitting so chunk-local `FlatLayout` segments decode zero-cache in L2!
    if !chunk_ends.is_empty() {
        chunk_ends.sort_unstable();
        chunk_ends.dedup();
        if chunk_ends.len() >= 16 && max_fanout == 1 {
            let mut windows = Vec::with_capacity(chunk_ends.len() + 1);
            let mut cur = 0u64;
            for &end in &chunk_ends {
                if end > cur && end <= full_rows {
                    windows.push(cur..end);
                    cur = end;
                }
            }
            if cur < full_rows {
                windows.push(cur..full_rows);
            }
            if windows.len() > 1 {
                return Ok(windows);
            }
        }
        let mut windows = Vec::new();
        let mut cur = 0u64;
        for &end in &chunk_ends {
            if end <= cur || end > full_rows {
                continue;
            }
            if end - cur >= target_rows {
                let mut pos = cur;
                while end - pos > target_rows * 2 {
                    let step = align_step(target_rows, max_fanout);
                    let next = (pos + step).min(end);
                    windows.push(pos..next);
                    pos = next;
                }
                windows.push(pos..end);
                cur = end;
            }
        }
        if cur < full_rows {
            let mut pos = cur;
            while full_rows - pos > target_rows * 2 {
                let step = align_step(target_rows, max_fanout);
                let next = (pos + step).min(full_rows);
                windows.push(pos..next);
                pos = next;
            }
            windows.push(pos..full_rows);
        }
        if windows.len() > 1 {
            return Ok(windows);
        }
    }

    let step = align_step(target_rows, max_fanout);
    let mut windows = Vec::new();
    let mut pos = 0u64;
    while pos < full_rows {
        let next = (pos + step).min(full_rows);
        windows.push(pos..next);
        pos = next;
    }
    Ok(windows)
}

fn align_step(target_rows: u64, max_fanout: u64) -> u64 {
    if max_fanout > 16 {
        (target_rows / 64).max(1) * 64
    } else if target_rows >= 8192 {
        (target_rows / 8192) * 8192
    } else {
        target_rows.max(256)
    }
}

fn inspect_field_splits(
    layout: &LayoutRef,
    outer_rows: u64,
    max_fanout: &mut u64,
    chunk_ends: &mut Vec<u64>,
) -> VortexResult<()> {
    let id = layout.encoding_id();
    if id == LayoutId::new("vortex.zoned")
        || id == LayoutId::new("vortex.stats")
        || id == LayoutId::new("vortex.indexed")
    {
        if let Some(data) = layout.slot(0)? {
            inspect_field_splits(&data, outer_rows, max_fanout, chunk_ends)?;
        }
    } else if id == LayoutId::new("vortex.dict") {
        if let Some(codes) = layout.slot(1)? {
            inspect_field_splits(&codes, outer_rows, max_fanout, chunk_ends)?;
        }
    } else if let Some(chunked) = layout.as_opt::<Chunked>() {
        if matches!(layout.dtype(), vortex_array::dtype::DType::List(..)) {
            *max_fanout = (*max_fanout).max(64);
        }
        let mut acc = 0u64;
        for c_idx in 0..chunked.nchildren() {
            acc = acc.saturating_add(chunked.child_row_count(c_idx));
            chunk_ends.push(acc);
        }
    } else if layout.is::<List>()
        && let Some(elems) = layout.slot(0)?
    {
        let fanout = elems.row_count() / outer_rows.max(1);
        *max_fanout = (*max_fanout).max(fanout.max(1));
    } else if matches!(layout.dtype(), vortex_array::dtype::DType::List(..)) {
        *max_fanout = (*max_fanout).max(64);
    }
    Ok(())
}

/// `VortexLayoutLowerer` for Vortex `ChunkedLayout` (`vortex.chunked`).
///
/// Uses serialized child row counts to skip non-overlapping chunks in $O(C)$ without
/// materializing untouched chunk layouts from the flatbuffer!
#[derive(Debug, Default)]
pub struct ChunkedLowerer;

impl VortexLayoutLowerer for ChunkedLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.chunked")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let full_rows = layout.row_count();
        let window = cx
            .row_window()
            .map(|w| w.start.min(full_rows)..w.end.min(full_rows))
            .unwrap_or(0..full_rows);
        let out_rows = window.end.saturating_sub(window.start);

        if let Some(chunked) = layout.as_opt::<Chunked>() {
            let nchildren = chunked.nchildren();
            let mut children = Vec::new();
            if window.start < window.end && nchildren > 0 {
                let offsets = cx
                    .shared_state()
                    .get_or_build_chunk_offsets(layout, chunked);
                let first_idx = offsets
                    .partition_point(|&end| end <= window.start)
                    .saturating_sub(1);
                for idx in first_idx..nchildren {
                    let chunk_start = offsets[idx];
                    if chunk_start >= window.end {
                        break;
                    }
                    let chunk_end = offsets[idx + 1];
                    let lo = window.start.max(chunk_start);
                    let hi = window.end.min(chunk_end);
                    if lo < hi
                        && let Some(child_layout) = layout.slot(idx)?
                    {
                        let sub_win = if lo == chunk_start && hi == chunk_end {
                            None
                        } else {
                            Some((lo - chunk_start)..(hi - chunk_start))
                        };
                        children.push(cx.with_row_window(sub_win).lower(&child_layout)?);
                    }
                }
            }
            if children.len() == 1
                && let Some(only) = children.pop()
            {
                return Ok(only);
            }
            return Ok(Arc::new(Plan::Concat {
                row_count: out_rows,
                dtype: layout.dtype().clone(),
                children,
            }));
        }

        let layout_children = layout.children()?;
        let mut children = Vec::with_capacity(layout_children.len());
        let mut chunk_start = 0u64;
        for child in &layout_children {
            let c_len = child.row_count();
            let chunk_end = chunk_start.saturating_add(c_len);
            let lo = window.start.max(chunk_start);
            let hi = window.end.min(chunk_end);
            if lo < hi {
                let sub_win = if lo == chunk_start && hi == chunk_end {
                    None
                } else {
                    Some((lo - chunk_start)..(hi - chunk_start))
                };
                children.push(cx.with_row_window(sub_win).lower(child)?);
            }
            chunk_start = chunk_end;
        }
        if children.len() == 1
            && let Some(only) = children.pop()
        {
            return Ok(only);
        }
        Ok(Arc::new(Plan::Concat {
            row_count: out_rows,
            dtype: layout.dtype().clone(),
            children,
        }))
    }
}

/// `VortexLayoutLowerer` for Vortex `DictLayout` (`vortex.dict`).
///
/// Wires `Plan::Dict` with a shared `ShareId` across morsels so `values` (`slot(0)`) are
/// lowered and cached once while `codes` (`slot(1)`) are sliced to the active morsel window.
#[derive(Debug, Default)]
pub struct DictLowerer;

impl VortexLayoutLowerer for DictLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.dict")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let Some(values_layout) = layout.slot(0)? else {
            vortex_bail!("DictLayout missing values child slot 0");
        };
        let Some(codes_layout) = layout.slot(1)? else {
            vortex_bail!("DictLayout missing codes child slot 1");
        };

        let layout_key = values_layout.segment_ids().first().map_or_else(
            || Arc::as_ptr(layout) as *const () as usize,
            |seg_id| (**seg_id as usize).saturating_add(1) | (1usize << 62),
        );
        let (share_id, values) = cx.shared_state().get_or_try_insert_dict(layout_key, || {
            // `values` live in dictionary domain `0..D` (NOT parent row_window!).
            // Retain decoded `values` segment in `DecodedSegmentCache` across all morsels!
            let vals = cx
                .with_row_window(None)
                .with_retained_segments()
                .lower(&values_layout)?;
            Ok((cx.alloc_share_id(), vals))
        })?;

        let codes = cx.lower(&codes_layout)?;
        let all_values_referenced = layout
            .as_opt::<Dict>()
            .is_some_and(|d| d.has_all_values_referenced());
        Ok(Arc::new(Plan::Dict {
            codes,
            values,
            all_values_referenced,
            share_id,
        }))
    }
}

/// `VortexLayoutLowerer` for Vortex `IndexedLayout` (`vortex.indexed`), forwarding to its data child.
#[derive(Debug, Default)]
pub struct IndexedLowerer;

impl VortexLayoutLowerer for IndexedLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.indexed")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = layout.slot(0)? else {
            vortex_bail!("IndexedLayout missing data child slot 0");
        };
        cx.lower(&data_layout)
    }
}

/// Ergonomic public entry point for lowering a Vortex `LayoutRef` into a `scandal::Plan`.
#[derive(Debug, Clone)]
pub struct VortexPlanBuilder {
    registry: VortexLowererRegistry,
    session: VortexSession,
    object_id: ObjectId,
    target_morsel_rows: Option<u64>,
    initial_read_size: Option<u32>,
}

impl VortexPlanBuilder {
    /// Returns the natural `ChunkedLayout` row windows of `root` when the file already contains
    /// `>= 16` natural chunks and no high-fanout nested lists (`max_fanout == 1`), so morsel
    /// partitioning aligns 1-to-1 with `FlatLayout` segments without intra-segment sub-splitting.
    pub fn natural_chunk_windows(root: &LayoutRef) -> VortexResult<Option<Vec<Range<u64>>>> {
        let full_rows = root.row_count();
        if full_rows == 0 || !root.dtype().is_struct() {
            return Ok(None);
        }
        let num_fields = root.nslots().saturating_sub(1);
        let sample_fields = num_fields.min(8);
        let mut max_fanout = 1_u64;
        let mut chunk_ends: Vec<u64> = Vec::new();
        for idx in 0..sample_fields {
            if let Some(field_layout) = root.slot(idx + 1)? {
                inspect_field_splits(&field_layout, full_rows, &mut max_fanout, &mut chunk_ends)?;
            }
        }
        if max_fanout != 1 || chunk_ends.is_empty() {
            return Ok(None);
        }
        chunk_ends.sort_unstable();
        chunk_ends.dedup();
        if chunk_ends.len() < 16 {
            return Ok(None);
        }
        let mut windows = Vec::with_capacity(chunk_ends.len() + 1);
        let mut cur = 0_u64;
        for &end in &chunk_ends {
            if end > cur && end <= full_rows {
                windows.push(cur..end);
                cur = end;
            }
        }
        if cur < full_rows {
            windows.push(cur..full_rows);
        }
        if windows.len() >= 16 {
            Ok(Some(windows))
        } else {
            Ok(None)
        }
    }
    /// Creates a new `VortexPlanBuilder` with built-in Vortex layout lowerers.
    #[must_use]
    pub fn new(session: VortexSession, object_id: ObjectId) -> Self {
        Self {
            registry: VortexLowererRegistry::with_builtins(),
            session,
            object_id,
            target_morsel_rows: Some(DEFAULT_VORTEX_MORSEL_ROWS),
            initial_read_size: None,
        }
    }

    /// Configures intra-chunk morsel target rows (`None` aligns morsels strictly to natural
    /// `ChunkedLayout` boundaries — ideal for high-latency cloud object storage so zero chunks
    /// are split across separate round-trips!).
    #[must_use]
    pub const fn with_target_morsel_rows(mut self, target_morsel_rows: Option<u64>) -> Self {
        self.target_morsel_rows = target_morsel_rows;
        self
    }

    /// Overrides the initial footer tail read size (`None` selects `64 KiB` on local NVMe
    /// and `1 MiB` [`OBJECT_STORE_INITIAL_READ_SIZE`] on high-TTFB cloud object storage).
    #[must_use]
    pub const fn with_initial_read_size(mut self, bytes: u32) -> Self {
        self.initial_read_size = Some(bytes);
        self
    }

    /// Replaces or extends the [`VortexLowererRegistry`] with custom layout lowerers.
    #[must_use]
    pub fn with_registry(mut self, registry: VortexLowererRegistry) -> Self {
        self.registry = registry;
        self
    }

    /// Registers a single custom [`VortexLayoutLowerer`].
    pub fn register_lowerer(&mut self, lowerer: Arc<dyn VortexLayoutLowerer>) -> &mut Self {
        self.registry.register(lowerer);
        self
    }

    /// Lowers `layout` into a `scandal::Plan` using `segments` and `segment_map`.
    pub fn build(
        &self,
        layout: &LayoutRef,
        segments: Arc<dyn SegmentSource>,
        segment_map: Arc<[SegmentSpec]>,
    ) -> VortexResult<Arc<Plan>> {
        let next_share_id = Arc::new(AtomicU64::new(1));
        let cx = VortexLowerCx::new(
            &self.registry,
            segments,
            segment_map,
            &self.session,
            self.object_id,
            next_share_id,
        )
        .with_target_morsel_rows(self.target_morsel_rows);
        self.registry.lower(layout, &cx)
    }

    /// Announces non-preloaded segment [`ReadTarget`]s of `cols` in `plan` via `IoIntent::Announce`
    /// onto `session` (retained by `scope`).
    ///
    /// Zero physical I/O is initiated by `Announce` (`seed_priority == None`), so pruned zones or
    /// early `LIMIT` termination never fetch unreached regions. When the first worker fetches a
    /// live chunk on a cloud object store, `IoScheduler` coalesces adjacent announced chunks
    /// within `CoalesceConfig::distance` into a single `PhysicalRead` wave and caches detached
    /// slices in `EntryState::Held` (`R4`, `S9`) for synchronous 0-RTT hits across morsels!
    pub fn announce_plan_reads(
        plan: &Plan,
        cols: &ColMask,
        scheduler: &IoScheduler,
        session: &mut IoSession,
        scope: &IoScope,
    ) -> VortexResult<usize> {
        Self::stage_plan_reads(plan, cols, IoIntent::Announce, scheduler, session, scope)
    }

    /// Prefetches non-preloaded segment [`ReadTarget`]s of `cols` in `plan` via `IoIntent::Prefetch`
    /// (`Priority::Prefetch` — strictly below `Pioneer` and `Demand`, governed by `SegmentBudget`)
    /// so an NVMe I/O pump overlaps `pread` ahead of compute workers (`~0%` worker `io_wait_pct`)!
    pub fn prefetch_plan_reads(
        plan: &Plan,
        cols: &ColMask,
        scheduler: &IoScheduler,
        session: &mut IoSession,
        scope: &IoScope,
    ) -> VortexResult<usize> {
        Self::stage_plan_reads(plan, cols, IoIntent::Prefetch, scheduler, session, scope)
    }

    fn stage_plan_reads(
        plan: &Plan,
        cols: &ColMask,
        intent: IoIntent,
        scheduler: &IoScheduler,
        session: &mut IoSession,
        scope: &IoScope,
    ) -> VortexResult<usize> {
        let mut reqs = Vec::new();
        let masks = root_plan_dtype(plan).map_or_else(
            || vec![scandal::plan::FieldMask::All],
            |dt| cols.to_field_masks(dt),
        );
        collect_plan_targets(plan, &masks, &mut reqs)?;
        if reqs.is_empty() {
            return Ok(0);
        }
        let mut seen = rustc_hash::FxHashSet::default();
        let mut staged = 0usize;
        for req in reqs {
            if seen.insert(req.target) {
                let _ = session.submit(req.target, intent);
                staged += 1;
            }
        }
        scheduler.flush(session, Some(scope));
        Ok(staged)
    }

    /// Sans-IO Vortex footer opener through `IoCx` / `IoScheduler`:
    ///
    /// 1. Issues a single `Suffix` read (`64 KiB` on NVMe or `1 MiB` on cloud object storage,
    ///    or `Range` when `known_file_size` is provided) through `IoScheduler` (`Priority::Pioneer`).
    /// 2. Drives `Footer::deserializer` (fetching at most one prefix extension if footer metadata
    ///    exceeds the initial tail read).
    /// 3. Pre-populates `VortexSharedState` with detached slices of every segment already covered
    ///    by the initial tail read so sub-1-MiB files and trailing columns resolve in **0 extra GETs**!
    pub async fn open_sans_io(
        &self,
        known_file_size: Option<u64>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Footer, Arc<Plan>)> {
        self.open_pruned_sans_io(known_file_size, &[], io).await
    }

    /// Sans-IO Vortex footer opener with file-level & per-zone `ZonedLayout` statistics pruning:
    ///
    /// - Evaluates `conjuncts` against `Footer::statistics()` (Tier 1, 0 I/O) and per-column
    ///   `ZonedLayout` zone maps (Tier 2, resolved from `preloaded` tail buffers in 0 extra GETs),
    ///   lowering **only** surviving row windows so pruned column chunks are never fetched or decoded!
    /// - When `conjuncts` is empty, wraps the root `Plan` in [`VortexFileZoneSource`] so 0-I/O
    ///   pushdown aggregates (`COUNT(*)`, `MIN`, `MAX`, `SUM`) resolve directly from footer stats!
    pub async fn open_pruned_sans_io(
        &self,
        known_file_size: Option<u64>,
        conjuncts: &[CompiledConjunct],
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Footer, Arc<Plan>)> {
        let local_default_tail =
            u32::try_from(usize::from(MAX_POSTSCRIPT_SIZE) + EOF_SIZE).unwrap_or(65_536);
        let default_tail = if let Some(explicit) = self.initial_read_size {
            explicit.max(u32::try_from(EOF_SIZE).unwrap_or(8))
        } else if known_file_size.is_none()
            && io
                .scheduler()
                .registration(self.object_id)
                .and_then(|spec| spec.coalesce)
                .is_some_and(|c| c.distance >= 512 * 1024)
        {
            OBJECT_STORE_INITIAL_READ_SIZE
        } else {
            local_default_tail
        };
        let initial_target = match known_file_size {
            Some(sz) => {
                let tail_len = u64::from(default_tail).min(sz);
                let tail_u32 = u32::try_from(tail_len).unwrap_or(default_tail);
                ReadTarget::new(self.object_id, ByteRead::range(sz - tail_len, tail_u32))
            }
            None => ReadTarget::new(self.object_id, ByteRead::suffix(default_tail)),
        };

        let tail_handle = fetch_single_target(io, initial_target).await?;
        let tail_host = tail_handle
            .as_host_opt()
            .cloned()
            .ok_or_else(|| vortex_err!("expected host buffer for Vortex footer read"))?;

        let file_size = known_file_size
            .or_else(|| io.scheduler().object_len(self.object_id))
            .ok_or_else(|| {
                vortex_err!("IoScheduler did not resolve Vortex object_len on Suffix read")
            })?;

        let mut deserializer =
            Footer::deserializer(tail_host, self.session.clone()).with_size(file_size);
        let footer = loop {
            match deserializer.deserialize()? {
                DeserializeStep::NeedMoreData { offset, len } => {
                    let len_u32 = u32::try_from(len)
                        .map_err(|e| vortex_err!("footer prefix len overflow: {e}"))?;
                    let more_target =
                        ReadTarget::new(self.object_id, ByteRead::range(offset, len_u32));
                    let more_handle = fetch_single_target(io, more_target).await?;
                    let more_host = more_handle
                        .as_host_opt()
                        .cloned()
                        .ok_or_else(|| vortex_err!("expected host buffer for footer prefix"))?;
                    deserializer.prefix_data(more_host);
                }
                DeserializeStep::NeedFileSize => {
                    vortex_bail!("FooterDeserializer requested file_size after with_size")
                }
                DeserializeStep::Done(footer) => break footer,
            }
        };
        for (idx, spec) in footer.segment_map().iter().enumerate() {
            let end = spec
                .offset
                .checked_add(u64::from(spec.length))
                .ok_or_else(|| vortex_err!("SegmentId({idx}) range overflowed u64"))?;
            if end > file_size {
                vortex_bail!(
                    "SegmentId({idx}) range {}..{end} exceeds Vortex file size {file_size}",
                    spec.offset
                );
            }
        }

        // Extract all segments already covered by the initial tail read (`0` additional GETs!),
        // detaching small slices via `DetachPolicy::slice_host` (`R4`/`S9`).
        let full_tail = deserializer.buffer();
        let tail_start = file_size.saturating_sub(full_tail.len() as u64);
        let preloaded = extract_covered_segments(tail_start, full_tail, footer.segment_map())?;

        let full_rows = footer.layout().row_count();
        let zone_stats_cache = Arc::new(DecodedZoneStatsCache::new());
        #[expect(clippy::single_range_in_vec_init)]
        let surviving_windows = if conjuncts.is_empty() {
            vec![0..full_rows]
        } else {
            let (wins, _) = VortexZonePruner::prune_windows_cached(
                &footer,
                conjuncts,
                &preloaded,
                Some(&zone_stats_cache),
                self.object_id,
                &self.session,
                io,
            )
            .await?;
            wins
        };

        if surviving_windows.is_empty() {
            let empty_plan = Arc::new(Plan::Leaf(Arc::new(EmptyVortexLeaf {
                dtype: footer.layout().dtype().clone(),
            })));
            return Ok((footer, empty_plan));
        }

        let shared_state = Arc::new(
            VortexSharedState::with_preloaded_segments(preloaded)
                .with_zone_stats_cache(zone_stats_cache),
        );
        let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableSegmentSource);
        let next_share_id = Arc::new(AtomicU64::new(1));
        let base_cx = VortexLowerCx::new(
            &self.registry,
            segments,
            Arc::clone(footer.segment_map()),
            &self.session,
            self.object_id,
            next_share_id,
        )
        .with_target_morsel_rows(self.target_morsel_rows)
        .with_window_and_state(None, shared_state);

        if surviving_windows.len() == 1 && surviving_windows[0] == (0..full_rows) {
            let data_plan = self.registry.lower(footer.layout(), &base_cx)?;
            let plan = if conjuncts.is_empty() {
                Arc::new(Plan::Indexed {
                    data: data_plan,
                    evidence: Arc::new(VortexFileZoneSource::new(
                        full_rows,
                        footer.statistics().cloned().map(Arc::new),
                        footer.layout().dtype().clone(),
                    )),
                })
            } else {
                data_plan
            };
            return Ok((footer, plan));
        }

        // Partition surviving pruned windows (sub-splitting by `target_morsel_rows` on NVMe only
        // when total surviving rows exceed `65,536`, keeping selective pruned tails inline!).
        let raw_surv_rows: u64 = surviving_windows
            .iter()
            .map(|w| w.end.saturating_sub(w.start))
            .sum();
        let mut morsel_windows = Vec::new();
        for win in surviving_windows {
            if let Some(target) = self.target_morsel_rows
                && target > 0
                && raw_surv_rows > 65_536
            {
                let mut pos = win.start;
                while pos < win.end {
                    let next = (pos + target).min(win.end);
                    morsel_windows.push(pos..next);
                    pos = next;
                }
            } else {
                morsel_windows.push(win);
            }
        }

        let mut children = Vec::with_capacity(morsel_windows.len());
        let mut total_surv_rows = 0u64;
        for win in morsel_windows {
            total_surv_rows = total_surv_rows.saturating_add(win.end.saturating_sub(win.start));
            children.push(base_cx.with_row_window(Some(win)).lower(footer.layout())?);
        }
        let plan = if children.len() == 1
            && let Some(only) = children.pop()
        {
            only
        } else {
            Arc::new(Plan::Concat {
                row_count: total_surv_rows,
                dtype: footer.layout().dtype().clone(),
                children,
            })
        };
        Ok((footer, plan))
    }
}

#[derive(Debug)]
struct EmptyVortexLeaf {
    dtype: DType,
}

impl LeafNode for EmptyVortexLeaf {
    fn row_count(&self) -> u64 {
        0
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<vortex_array::ArrayRef> {
        vortex_array::Canonical::try_empty(&self.dtype).map(vortex_array::IntoArray::into_array)
    }

    fn probe_sorted(
        &self,
        _keys: &KeySlice<'_>,
        _order: &SortOrder,
        _bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        None
    }
}

async fn fetch_single_target(io: &mut IoCx<'_>, target: ReadTarget) -> VortexResult<BufferHandle> {
    let mut b = ReadBatchBuilder::with_capacity(1);
    b.add_fetch(target);
    let batch = io.session_mut().submit_batch(b, Priority::Pioneer);
    let scheduler = Arc::clone(io.scheduler());
    scheduler.flush(io.session_mut(), None);
    std::future::poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(Ok(mut bufs)) => {
            if let Some(h) = bufs.pop() {
                std::task::Poll::Ready(Ok(h))
            } else {
                std::task::Poll::Ready(Err(vortex_err!("empty ReadBatch result")))
            }
        }
        ReadBatchStep::Ready(Err(err)) => std::task::Poll::Ready(Err(vortex_err!("{err}"))),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            std::task::Poll::Pending
        }
    })
    .await
}

fn extract_covered_segments(
    tail_start: u64,
    tail_buf: &ByteBuffer,
    segment_map: &[SegmentSpec],
) -> VortexResult<rustc_hash::FxHashMap<u32, BufferHandle>> {
    let mut out = rustc_hash::FxHashMap::default();
    if tail_buf.is_empty() {
        return Ok(out);
    }
    let tail_end = tail_start.saturating_add(tail_buf.len() as u64);
    for (idx, spec) in segment_map.iter().enumerate() {
        if spec.offset < tail_start {
            continue;
        }
        let seg_end = spec.offset.saturating_add(u64::from(spec.length));
        if seg_end > tail_end {
            continue;
        }
        let Ok(seg_id) = u32::try_from(idx) else {
            continue;
        };
        let s = usize::try_from(spec.offset - tail_start)
            .map_err(|e| vortex_err!("segment start overflow: {e}"))?;
        let e = s
            .checked_add(usize::try_from(spec.length).unwrap_or(usize::MAX))
            .filter(|&end| end <= tail_buf.len())
            .ok_or_else(|| vortex_err!("covered segment slice out of bounds"))?;
        let sliced =
            scandal::budget::DetachPolicy::slice_host(tail_buf, s..e, spec.alignment, true);
        out.insert(seg_id, BufferHandle::new_host(sliced));
    }
    Ok(out)
}

fn root_plan_dtype(plan: &Plan) -> Option<&DType> {
    match plan {
        Plan::Leaf(leaf) => Some(leaf.dtype()),
        Plan::Struct { fields, .. } => Some(fields.dtype()),
        Plan::Nested(nested) => Some(nested.dtype()),
        Plan::Lazy(lazy) => Some(lazy.dtype()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => root_plan_dtype(data),
        Plan::Concat { dtype, .. } => Some(dtype),
        Plan::Dict { values, .. } => root_plan_dtype(values),
    }
}

fn collect_plan_targets(
    plan: &Plan,
    masks: &[scandal::plan::FieldMask],
    reqs: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let all = RowSet::from_range(0..leaf.row_count());
            leaf.reads(&all, reqs);
        }
        Plan::Struct { fields, .. } => {
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in fields.fields(masks)? {
                let sub_masks = if let Some(sf) = sf_opt
                    && let Some(fname) = sf.field_name(idx)
                {
                    let step_field = scandal::plan::Field::Name(fname.clone());
                    scandal::plan::FieldMaskOps::step(masks, &step_field)
                } else {
                    vec![scandal::plan::FieldMask::All]
                };
                collect_plan_targets(&child, &sub_masks, reqs)?;
            }
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_plan_targets(data, masks, reqs)?;
        }
        Plan::Concat { children, .. } => {
            for child in children {
                collect_plan_targets(child, masks, reqs)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            let all_masks = [scandal::plan::FieldMask::All];
            collect_plan_targets(codes, &all_masks, reqs)?;
            collect_plan_targets(values, &all_masks, reqs)?;
        }
        _ => {}
    }
    Ok(())
}

struct UnreachableSegmentSource;

impl SegmentSource for UnreachableSegmentSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let raw = *id;
        Box::pin(async move {
            vortex_bail!("SegmentSource::request({raw}) called directly instead of IoScheduler")
        })
    }
}

/// Lazy unopened Vortex file node implementing [`LazyNode`] for 1-RTT tail discovery via `IoScheduler`.
#[derive(Debug)]
pub struct VortexLazyFileNode {
    builder: VortexPlanBuilder,
    row_count: u64,
    dtype: DType,
    known_file_size: Option<u64>,
}

impl VortexLazyFileNode {
    /// Creates a new `VortexLazyFileNode`.
    #[must_use]
    pub fn new(
        builder: VortexPlanBuilder,
        row_count: u64,
        dtype: DType,
        known_file_size: Option<u64>,
    ) -> Self {
        Self {
            builder,
            row_count,
            dtype,
            known_file_size,
        }
    }
}

impl LazyNode for VortexLazyFileNode {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand(
        &self,
        _masks: &[scandal::plan::FieldMask],
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
        let builder = self.builder.clone();
        let known_file_size = self.known_file_size;
        let scheduler = Arc::clone(io.scheduler());
        Box::pin(async move {
            let scope = scheduler.scope();
            let mut owned_sess = scheduler.session(&scope);
            let mut sub_io = IoCx::new(&scheduler, &mut owned_sess, Some(&scope));
            let (_footer, plan) = builder.open_sans_io(known_file_size, &mut sub_io).await?;
            Ok(plan)
        })
    }
}

/// Async & in-memory `IoScheduler` I/O pump helpers for Vortex scans.
#[derive(Debug, Default)]
pub struct ObjectStoreIoPump;

impl ObjectStoreIoPump {
    /// Synchronously satisfies all queued [`PhysicalRead`]s in `scheduler` from an in-memory `ByteBuffer`.
    pub fn pump_in_memory(scheduler: &IoScheduler, file_bytes: &ByteBuffer) -> usize {
        let mut reads = Vec::new();
        scheduler.take_reads(usize::MAX, &mut reads);
        let count = reads.len();
        let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);
        for read in reads {
            let res = slice_in_memory_read(file_bytes, total_len, &read.read);
            scheduler.complete(read.id, res);
        }
        count
    }

    /// Drains up to `max_in_flight` pending [`PhysicalRead`]s from `scheduler`,
    /// executes them concurrently against `store` (resolving each read's path from
    /// `read.identity.location`), and completes them back into `scheduler`.
    pub async fn pump_once(
        scheduler: &IoScheduler,
        store: &Arc<dyn ObjectStore>,
        max_in_flight: usize,
    ) -> usize {
        let mut reads = Vec::new();
        scheduler.take_reads(max_in_flight, &mut reads);
        if reads.is_empty() {
            return 0;
        }

        let mut futs = FuturesUnordered::new();
        for read in reads {
            let store = Arc::clone(store);
            futs.push(async move {
                let result = execute_physical_read(&store, &read).await;
                (read.id, result)
            });
        }

        let mut completed = 0usize;
        while let Some((id, result)) = futs.next().await {
            scheduler.complete(id, result);
            completed += 1;
        }
        completed
    }
}

fn slice_in_memory_read(
    file_bytes: &ByteBuffer,
    total_len: u64,
    read: &scandal::io::ByteRead,
) -> Result<ReadResult, Arc<VortexError>> {
    let (start, end, align) = match *read {
        scandal::io::ByteRead::Range {
            offset,
            len,
            alignment,
        } => (offset, offset.saturating_add(u64::from(len)), alignment),
        scandal::io::ByteRead::Suffix { len } => {
            let actual = u64::from(len).min(total_len);
            (total_len - actual, total_len, read.alignment())
        }
    };
    let s = usize::try_from(start).map_err(|e| Arc::new(vortex_err!("{e}")))?;
    let e = usize::try_from(end).map_err(|e| Arc::new(vortex_err!("{e}")))?;
    if e > file_bytes.len() || s > e {
        return Err(Arc::new(vortex_err!(
            "out-of-bounds Vortex read {s}..{e} (len={})",
            file_bytes.len()
        )));
    }
    let sliced = file_bytes.slice(s..e).aligned(align);
    Ok(ReadResult::new(
        BufferHandle::new_host(sliced),
        Some(total_len),
    ))
}

async fn execute_physical_read(
    store: &Arc<dyn ObjectStore>,
    read: &PhysicalRead,
) -> Result<ReadResult, Arc<VortexError>> {
    let path = ObjectPath::from(read.identity.location.as_ref());
    match read.read {
        scandal::io::ByteRead::Range {
            offset,
            len,
            alignment,
        } => {
            let end = offset.saturating_add(u64::from(len));
            match store.get_range(&path, offset..end).await {
                Ok(bytes) => Ok(ReadResult::new(
                    BufferHandle::new_host(ByteBuffer::from(bytes).aligned(alignment)),
                    None,
                )),
                Err(err) => Err(Arc::new(vortex_err!("{err}"))),
            }
        }
        scandal::io::ByteRead::Suffix { len } => {
            let suffix = usize::try_from(len).unwrap_or(0);
            let resp = match store
                .get_opts(
                    &path,
                    object_store::GetOptions {
                        range: Some(object_store::GetRange::Suffix(suffix as u64)),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(r) => r,
                Err(err) => return Err(Arc::new(vortex_err!("{err}"))),
            };
            let total_size = resp.meta.size;
            match resp.bytes().await {
                Ok(bytes) => Ok(ReadResult::new(
                    BufferHandle::new_host(ByteBuffer::from(bytes).aligned(read.read.alignment())),
                    Some(total_size),
                )),
                Err(err) => Err(Arc::new(vortex_err!("{err}"))),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::aggregate_fn::session::AggregateFnSession;
    use vortex_array::arrays::list::ListArrayExt;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::arrays::{List, ListArray, PrimitiveArray, StructArray, VarBinViewArray};
    use vortex_array::dtype::FieldPath;
    use vortex_array::dtype::session::DTypeSession;
    use vortex_array::memory::MemorySession;
    use vortex_array::optimizer::kernels::KernelSession;
    use vortex_array::scalar_fn::session::ScalarFnSession;
    use vortex_array::session::ArraySession;
    use vortex_array::validity::Validity;
    use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
    use vortex_buffer::{ByteBuffer, ByteBufferMut, buffer};
    use vortex_error::VortexResult;
    use vortex_expr::stats::StatsSession;
    use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
    use vortex_io::runtime::single::block_on as vx_block_on;
    use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
    use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
    use vortex_layout::layouts::dict::writer::{DictLayoutOptions, DictStrategy};
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
    use vortex_layout::layouts::list::writer::ListLayoutStrategy;
    use vortex_layout::session::LayoutSession;
    use vortex_layout::{LayoutId, LayoutRef, LayoutStrategy};
    use vortex_session::VortexSession;

    use scandal::compile::Blueprint;
    use scandal::io::{CoalesceConfig, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
    use scandal::plan::{ColMask, FieldId, Plan};
    use scandal::scan::{OrderMode, Progress, Scan};

    use super::{
        ObjectStoreIoPump, VortexLayoutLowerer, VortexLowerCx, VortexLowererRegistry,
        VortexPlanBuilder,
    };

    #[derive(Debug)]
    struct CustomTestLowerer;

    impl VortexLayoutLowerer for CustomTestLowerer {
        fn id(&self) -> LayoutId {
            LayoutId::new("custom.test_layout")
        }

        fn lower(&self, _layout: &LayoutRef, _cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
            vortex_error::vortex_bail!("custom test lowerer invoked")
        }
    }

    fn make_vortex_session() -> VortexSession {
        let session = VortexSession::empty()
            .with::<DTypeSession>()
            .with::<ArraySession>()
            .with::<KernelSession>()
            .with::<LayoutSession>()
            .with::<ScalarFnSession>()
            .with::<StatsSession>()
            .with::<AggregateFnSession>()
            .with::<MemorySession>()
            .with::<RuntimeSession>();
        vortex_expr::initialize(&session);
        vortex_functions::initialize(&session);
        vortex_layout::initialize(&session);
        vortex_scan::initialize(&session);
        vortex_file::register_default_encodings(&session);
        session
    }

    fn drive_scan_in_memory(
        plan: Arc<Plan>,
        proj: ColMask,
        scheduler: Arc<IoScheduler>,
        file_bytes: &ByteBuffer,
    ) -> VortexResult<Vec<ArrayRef>> {
        let bp = Arc::new(Blueprint::compile(plan.dtype(), None, proj)?);
        let scan =
            Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::RowOrdered);
        let mut worker = scan.worker();
        let mut batches = Vec::new();
        for step in 0..4096_u64 {
            match worker.step(step * 1_000)? {
                Progress::Batch(arr) => batches.push(arr),
                Progress::Yield => {}
                Progress::Blocked(_) => {
                    let pumped = ObjectStoreIoPump::pump_in_memory(&scheduler, file_bytes);
                    if pumped == 0 {
                        vortex_error::vortex_bail!("worker blocked with 0 queued PhysicalReads");
                    }
                }
                Progress::Done => return Ok(batches),
            }
        }
        vortex_error::vortex_bail!("Scan did not finish within 4096 steps")
    }

    #[test]
    fn registry_has_builtins_and_accepts_custom_lowerer() {
        let mut reg = VortexLowererRegistry::with_builtins();
        assert!(reg.get(&LayoutId::new("vortex.flat")).is_some());
        assert!(reg.get(&LayoutId::new("vortex.struct")).is_some());
        assert!(reg.get(&LayoutId::new("vortex.chunked")).is_some());
        assert!(reg.get(&LayoutId::new("vortex.dict")).is_some());
        assert!(reg.get(&LayoutId::new("vortex.list")).is_some());
        assert!(reg.get(&LayoutId::new("vortex.listview")).is_some());
        assert!(reg.get(&LayoutId::new("vortex.zoned")).is_some());
        assert!(reg.get(&LayoutId::new("vortex.stats")).is_some());
        assert!(reg.get(&LayoutId::new("vortex.indexed")).is_some());

        reg.register(Arc::new(CustomTestLowerer));
        assert!(reg.get(&LayoutId::new("custom.test_layout")).is_some());
    }

    #[test]
    fn e2e_scan_real_vortex_file_with_lazy_projection() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let a = PrimitiveArray::new(buffer![1i32, 2, 3, 4], Validity::NonNullable).into_array();
            let b =
                PrimitiveArray::new(buffer![10i64, 20, 30, 40], Validity::NonNullable).into_array();
            let c = PrimitiveArray::new(buffer![100u32, 200, 300, 400], Validity::NonNullable)
                .into_array();
            let struct_arr =
                StructArray::from_fields(&[("a", a), ("b", b), ("c", c)])?.into_array();

            let mut out = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(Arc::new(FlatLayoutStrategy::default()))
                .write(&mut out, struct_arr.to_array_stream())
                .await?;
            let file_bytes = out.freeze();

            let vxf = session.open_options().open_buffer(file_bytes.clone())?;
            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::nvme(
                "vx-proj-e2e",
                Some(file_bytes.len() as u64),
            ));

            let layout = Arc::clone(vxf.footer().layout());
            let segment_map = Arc::clone(vxf.footer().segment_map());
            let segments = vxf.segment_source();

            // Write with default TableStrategy too to test StructLayout + ZonedLayout + FlatLayout!
            let mut tbl_out = ByteBufferMut::empty();
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(2)
                .with_data_block_target_bytes(None)
                .build();
            let a2 =
                PrimitiveArray::new(buffer![1i32, 2, 3, 4], Validity::NonNullable).into_array();
            let b2 =
                PrimitiveArray::new(buffer![10i64, 20, 30, 40], Validity::NonNullable).into_array();
            let c2 = PrimitiveArray::new(buffer![100u32, 200, 300, 400], Validity::NonNullable)
                .into_array();
            let struct_arr2 =
                StructArray::from_fields(&[("a", a2), ("b", b2), ("c", c2)])?.into_array();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut tbl_out, struct_arr2.to_array_stream())
                .await?;
            let tbl_bytes = tbl_out.freeze();
            let tbl_vxf = session.open_options().open_buffer(tbl_bytes.clone())?;
            let tbl_obj = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique("vx-table-e2e"),
                16,
                Some(CoalesceConfig::nvme()),
                Some(tbl_bytes.len() as u64),
            ));

            let _flat_plan = VortexPlanBuilder::new(session.clone(), obj_id).build(
                &layout,
                segments,
                segment_map,
            )?;

            let tbl_plan = VortexPlanBuilder::new(session.clone(), tbl_obj).build(
                tbl_vxf.footer().layout(),
                tbl_vxf.segment_source(),
                Arc::clone(tbl_vxf.footer().segment_map()),
            )?;
            assert_eq!(tbl_plan.row_count(), 4);

            // Project ONLY columns 0 ("a") and 2 ("c"), skipping column 1 ("b")!
            let proj = ColMask::from_indices(vec![FieldId(0), FieldId(2)]);
            let batches = drive_scan_in_memory(tbl_plan, proj, Arc::clone(&scheduler), &tbl_bytes)?;
            assert_eq!(batches.len(), 1);
            let mut exec_ctx = session.create_execution_ctx();
            let st = batches[0].clone().execute::<StructArray>(&mut exec_ctx)?;
            assert_eq!(st.len(), 4);
            assert_eq!(st.struct_fields().nfields(), 2);
            let col_a = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            let col_c = st
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            assert_eq!(col_a.as_slice::<i32>(), &[1, 2, 3, 4]);
            assert_eq!(col_c.as_slice::<u32>(), &[100, 200, 300, 400]);

            Ok(())
        })
    }

    #[test]
    fn e2e_scan_vortex_dict_and_list_layouts() -> VortexResult<()> {
        #[derive(Clone, Debug)]
        struct DictProbeCompressor;
        impl vortex_layout::layouts::compressed::CompressorPlugin for DictProbeCompressor {
            fn compress_chunk(
                &self,
                chunk: &ArrayRef,
                ctx: &mut vortex_array::ExecutionCtx,
            ) -> VortexResult<ArrayRef> {
                let encoded =
                    vortex_array::builders::dict::dict_encode_by_frequency_with_constraints(
                        chunk,
                        &vortex_array::builders::dict::DictConstraints {
                            max_bytes: 2 * 1024 * 1024,
                            max_len: 1024,
                        },
                        ctx,
                    )?;
                Ok(encoded.map_or_else(|| chunk.clone(), IntoArray::into_array))
            }
        }
        #[derive(Clone, Debug)]
        struct NoopCompressor;
        impl vortex_layout::layouts::compressed::CompressorPlugin for NoopCompressor {
            fn compress_chunk(
                &self,
                chunk: &ArrayRef,
                _ctx: &mut vortex_array::ExecutionCtx,
            ) -> VortexResult<ArrayRef> {
                Ok(chunk.clone())
            }
        }

        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);

            // 1. Real DictLayout file (`vortex.dict` with slot 0 = values, slot 1 = codes)
            let flat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
            let dict_strat = Arc::new(DictStrategy::new(
                ChunkedLayoutStrategy::new(Arc::clone(&flat)),
                Arc::clone(&flat),
                ChunkedLayoutStrategy::new(Arc::clone(&flat)),
                DictLayoutOptions::default(),
                Arc::new(DictProbeCompressor),
            ));
            let s_arr = VarBinViewArray::from_iter_str([
                "alpha", "beta", "alpha", "gamma", "beta", "alpha", "alpha", "beta",
            ])
            .into_array();
            let dict_struct = StructArray::from_fields(&[("tag", s_arr)])?.into_array();
            let mut dict_buf = ByteBufferMut::empty();
            let strat = WriteStrategyBuilder::from_session(&session)
                .with_compressor(NoopCompressor)
                .with_field_writer(FieldPath::from_name("tag"), dict_strat)
                .with_row_block_size(8)
                .with_data_block_target_bytes(None)
                .build();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strat)
                .write(&mut dict_buf, dict_struct.to_array_stream())
                .await?;
            let dict_bytes = dict_buf.freeze();
            let dict_vxf = session.open_options().open_buffer(dict_bytes.clone())?;

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let dict_obj = scheduler.register(ObjectSpec::nvme(
                "vx-dict-e2e",
                Some(dict_bytes.len() as u64),
            ));
            let dict_plan = VortexPlanBuilder::new(session.clone(), dict_obj).build(
                dict_vxf.footer().layout(),
                dict_vxf.segment_source(),
                Arc::clone(dict_vxf.footer().segment_map()),
            )?;
            let dict_batches = drive_scan_in_memory(
                dict_plan,
                ColMask::from_indices(vec![FieldId(0)]),
                Arc::clone(&scheduler),
                &dict_bytes,
            )?;
            let mut exec_ctx = session.create_execution_ctx();
            let decoded_dict = dict_batches[0]
                .clone()
                .execute::<StructArray>(&mut exec_ctx)?;
            let tag_col = decoded_dict
                .unmasked_field(0)
                .clone()
                .execute::<VarBinViewArray>(&mut exec_ctx)?;
            assert_eq!(tag_col.len(), 8);
            assert_eq!(
                dict_vxf.footer().layout().slot(1)?.map(|l| l.encoding_id()),
                Some(LayoutId::new("vortex.dict")),
                "expected DictStrategy to produce vortex.dict layout"
            );

            // 2. Real ListLayout file (`vortex.list` with elements, offsets, validity)
            let elems = PrimitiveArray::new(buffer![10i32, 20, 30, 40, 50], Validity::NonNullable)
                .into_array();
            let offsets =
                PrimitiveArray::new(buffer![0u32, 2, 2, 5], Validity::NonNullable).into_array();
            let list_arr =
                ListArray::try_new(elems, offsets, Validity::NonNullable, &mut exec_ctx)?
                    .into_array();
            let list_struct = StructArray::from_fields(&[("vals", list_arr)])?.into_array();

            let list_strat = Arc::new(ListLayoutStrategy::default());
            let tbl_list_strat = WriteStrategyBuilder::from_session(&session)
                .with_compressor(NoopCompressor)
                .with_field_writer(FieldPath::from_name("vals"), list_strat)
                .with_row_block_size(8)
                .with_data_block_target_bytes(None)
                .build();
            let mut list_buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(tbl_list_strat)
                .write(&mut list_buf, list_struct.to_array_stream())
                .await?;
            let list_bytes = list_buf.freeze();
            let list_vxf = session.open_options().open_buffer(list_bytes.clone())?;

            let list_obj = scheduler.register(ObjectSpec::nvme(
                "vx-list-e2e",
                Some(list_bytes.len() as u64),
            ));
            let list_plan = VortexPlanBuilder::new(session.clone(), list_obj).build(
                list_vxf.footer().layout(),
                list_vxf.segment_source(),
                Arc::clone(list_vxf.footer().segment_map()),
            )?;
            let list_batches = drive_scan_in_memory(
                list_plan,
                ColMask::from_indices(vec![FieldId(0)]),
                Arc::clone(&scheduler),
                &list_bytes,
            )?;
            let decoded_list_st = list_batches[0]
                .clone()
                .execute::<StructArray>(&mut exec_ctx)?;
            let vals_col = decoded_list_st.unmasked_field(0);
            let list_view = vals_col
                .as_opt::<List>()
                .ok_or_else(|| vortex_error::vortex_err!("expected ListArray"))?;
            assert_eq!(list_view.len(), 3);
            let first = list_view
                .list_elements_at(0, &mut exec_ctx)?
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            let third = list_view
                .list_elements_at(2, &mut exec_ctx)?
                .execute::<PrimitiveArray>(&mut exec_ctx)?;
            assert_eq!(first.as_slice::<i32>(), &[10, 20]);
            assert_eq!(third.as_slice::<i32>(), &[30, 40, 50]);

            Ok(())
        })
    }

    #[test]
    fn open_sans_io_preloads_tail_and_announces_coalesced_reads() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let col_a = PrimitiveArray::from_iter(0..2048_i64).into_array();
            let col_b = PrimitiveArray::from_iter((0..2048_i64).map(|x| x * 3)).into_array();
            let st = StructArray::from_fields(&[("a", col_a), ("b", col_b)])?.into_array();

            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .write(&mut buf, st.to_array_stream())
                .await?;
            let file_bytes = buf.freeze();

            // Small sub-1-MiB cloud object: `Suffix(1 MiB)` covers the entire file in 1 GET,
            // and `Scan` executes in 0 additional physical reads!
            let scheduler = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
            let obj_id =
                scheduler.register(ObjectSpec::object_storage("s3://bucket/small.vx", None));
            let builder =
                VortexPlanBuilder::new(session.clone(), obj_id).with_target_morsel_rows(None);

            let open_scope = scheduler.scope();
            let mut open_sess = scheduler.session(&open_scope);
            let mut open_gets = 0usize;
            let plan = {
                let mut open_fut = Box::pin(async {
                    let mut io_cx =
                        scandal::plan::IoCx::new(&scheduler, &mut open_sess, Some(&open_scope));
                    builder.open_sans_io(None, &mut io_cx).await
                });
                loop {
                    let poll_res = std::future::poll_fn(|cx| match open_fut.as_mut().poll(cx) {
                        std::task::Poll::Ready(r) => std::task::Poll::Ready(Some(r)),
                        std::task::Poll::Pending => std::task::Poll::Ready(None),
                    })
                    .await;
                    if let Some(res) = poll_res {
                        break res?.1;
                    }
                    open_gets += ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
            };
            assert_eq!(
                open_gets, 1,
                "sub-1-MiB cloud file must open in 1 Suffix GET"
            );

            let proj = ColMask::from_indices(vec![FieldId(0), FieldId(1)]);
            let scan_scope = scheduler.scope();
            let mut scan_sess = scheduler.session(&scan_scope);
            let announced = VortexPlanBuilder::announce_plan_reads(
                &plan,
                &proj,
                &scheduler,
                &mut scan_sess,
                &scan_scope,
            )?;
            assert_eq!(
                announced, 0,
                "all segments were already covered by tail Suffix GET"
            );

            let bp = Arc::new(Blueprint::compile(plan.dtype(), None, proj)?);
            let scan =
                Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::Unordered);
            let mut worker = scan.worker();
            let mut scan_gets = 0usize;
            let mut rows = 0usize;
            loop {
                match worker.step(0)? {
                    Progress::Batch(arr) => rows += arr.len(),
                    Progress::Yield => {}
                    Progress::Blocked(_) => {
                        scan_gets += ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                    }
                    Progress::Done => break,
                }
            }
            assert_eq!(rows, 2048);
            assert_eq!(
                scan_gets, 0,
                "tail-preloaded scan must issue 0 additional GETs"
            );
            drop(scan_scope);
            Ok(())
        })
    }

    #[test]
    fn vortex_zero_io_aggregates_and_zoned_pruning() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let n = 32_768_i32;
            let shipdate = PrimitiveArray::from_iter((0..n).map(|i| 8_000 + i)).into_array();
            let discount =
                PrimitiveArray::from_iter((0..n).map(|i| f64::from(i % 10) * 0.01)).into_array();
            let st =
                StructArray::from_fields(&[("l_shipdate", shipdate), ("l_discount", discount)])?
                    .into_array();

            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .write(&mut buf, st.to_array_stream())
                .await?;
            let file_bytes = buf.freeze();

            // 1. 0-I/O Pushdown Aggregates (`COUNT(*)`, `MIN(l_shipdate)`, `MAX(l_shipdate)`):
            // force tiny 4 KiB initial tail so data segments are NOT preloaded, proving 0 data GETs!
            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id =
                scheduler.register(ObjectSpec::nvme("vx-agg", Some(file_bytes.len() as u64)));
            let builder =
                VortexPlanBuilder::new(session.clone(), obj_id).with_initial_read_size(4096);
            let open_scope = scheduler.scope();
            let mut open_sess = scheduler.session(&open_scope);
            let plan = {
                let mut fut = Box::pin(async {
                    let mut io_cx =
                        scandal::plan::IoCx::new(&scheduler, &mut open_sess, Some(&open_scope));
                    builder
                        .open_sans_io(Some(file_bytes.len() as u64), &mut io_cx)
                        .await
                });
                loop {
                    let poll_res = std::future::poll_fn(|cx| match fut.as_mut().poll(cx) {
                        std::task::Poll::Ready(r) => std::task::Poll::Ready(Some(r)),
                        std::task::Poll::Pending => std::task::Poll::Ready(None),
                    })
                    .await;
                    if let Some(res) = poll_res {
                        break res?.1;
                    }
                    let _ = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
            };

            let root_dt = plan.dtype().clone();
            let aggs = vec![
                scandal::plan::AggRequest::row_count(),
                scandal::plan::AggRequest::top_field(
                    &root_dt,
                    FieldId(0),
                    vortex_array::aggregate_fn::AggregateFnVTableExt::bind(
                        &vortex_array::aggregate_fn::fns::min::Min,
                        scandal::plan::NumericalAggregateOpts::default(),
                    ),
                )?,
                scandal::plan::AggRequest::top_field(
                    &root_dt,
                    FieldId(0),
                    vortex_array::aggregate_fn::AggregateFnVTableExt::bind(
                        &vortex_array::aggregate_fn::fns::max::Max,
                        scandal::plan::NumericalAggregateOpts::default(),
                    ),
                )?,
            ];
            let bp = Arc::new(Blueprint::compile_aggregates(None, aggs));
            let scan =
                Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::Unordered);
            let mut worker = scan.worker();
            let mut data_gets = 0usize;
            loop {
                match worker.step(0)? {
                    Progress::Batch(_) | Progress::Yield => {}
                    Progress::Blocked(_) => {
                        data_gets += ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                    }
                    Progress::Done => break,
                }
            }
            assert_eq!(
                data_gets, 0,
                "0-I/O aggregate pushdown must issue 0 data GETs!"
            );
            let scalars = worker.finish_aggregates()?;
            assert_eq!(scalars[0], vortex_array::scalar::Scalar::from(32_768_u64));
            assert_eq!(
                scalars[1],
                vortex_array::scalar::Scalar::from(Some(8_000_i32))
            );
            assert_eq!(
                scalars[2],
                vortex_array::scalar::Scalar::from(Some(40_767_i32))
            );

            // 2. Per-zone `ZonedLayout` pruning (`l_shipdate >= 35_000 AND l_discount < 0.03`):
            // prunes the first 3 of 4 8,192-row zones (`0..24_576`) before lowering!
            let pred = scandal::plan::bound::and(
                scandal::plan::bound::gt_eq(
                    scandal::plan::bound::col("l_shipdate", root_dt.clone()),
                    scandal::plan::bound::lit(35_000_i32),
                ),
                scandal::plan::bound::compare_with_mode(
                    scandal::plan::CompareOperator::Lt,
                    scandal::plan::ScalarCompareMode::new(scandal::plan::FloatOrder::Ieee754),
                    scandal::plan::bound::col("l_discount", root_dt.clone()),
                    scandal::plan::bound::lit(0.03_f64),
                ),
            );
            let bp_flt = Arc::new(Blueprint::compile(
                &root_dt,
                Some(pred),
                ColMask::from_indices(vec![FieldId(0), FieldId(1)]),
            )?);
            let pruned_plan = {
                let mut fut = Box::pin(async {
                    let mut io_cx =
                        scandal::plan::IoCx::new(&scheduler, &mut open_sess, Some(&open_scope));
                    builder
                        .open_pruned_sans_io(
                            Some(file_bytes.len() as u64),
                            &bp_flt.conjuncts,
                            &mut io_cx,
                        )
                        .await
                });
                loop {
                    let poll_res = std::future::poll_fn(|cx| match fut.as_mut().poll(cx) {
                        std::task::Poll::Ready(r) => std::task::Poll::Ready(Some(r)),
                        std::task::Poll::Pending => std::task::Poll::Ready(None),
                    })
                    .await;
                    if let Some(res) = poll_res {
                        break res?.1;
                    }
                    let _ = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
            };
            assert!(
                pruned_plan.row_count() <= 8_192,
                "expected 3 of 4 zones pruned, got row_count={}",
                pruned_plan.row_count()
            );
            let scan_flt = Scan::open_with_scheduler(
                pruned_plan,
                bp_flt,
                Arc::clone(&scheduler),
                OrderMode::Unordered,
            );
            let mut w_flt = scan_flt.worker();
            let mut surv_rows = 0usize;
            loop {
                match w_flt.step(0)? {
                    Progress::Batch(arr) => surv_rows += arr.len(),
                    Progress::Yield => {}
                    Progress::Blocked(_) => {
                        let _ = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                    }
                    Progress::Done => break,
                }
            }
            let expected = (0..n)
                .filter(|&i| (8_000 + i) >= 35_000 && (f64::from(i % 10) * 0.01) < 0.03)
                .count();
            assert_eq!(surv_rows, expected);
            Ok(())
        })
    }

    /// Slice 2 E2E Proof #1: Deep nested `StructLayout` leaf pruning via `&[FieldMask]`!
    ///
    /// Schema: `Struct { user: Struct { address: Struct { zip: i32, street: Utf8, city: Utf8 }, bio: Utf8 }, payload: i64 }`.
    /// Projects `[FieldMask::Exact(FieldPath(["user", "address", "zip"]))]` with `coalesce: None`,
    /// asserting **0 physical I/O reads** overlap `street`, `city`, `bio`, or `payload` data segments,
    /// and verifying exact pruned nested `StructArray` `{ user: { address: { zip } } }` output!
    #[test]
    fn nested_field_mask_prunes_unreferenced_vortex_struct_leaves_with_zero_io() -> VortexResult<()>
    {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let n = 512_i32;

            let zip = PrimitiveArray::from_iter((0..n).map(|i| 90_000 + (i * 7))).into_array();
            let street = VarBinViewArray::from_iter_str(
                (0..n).map(|i| format!("street_padding_block_{i:064}")),
            )
            .into_array();
            let city = VarBinViewArray::from_iter_str(
                (0..n).map(|i| format!("city_padding_block_{i:064}")),
            )
            .into_array();
            let address =
                StructArray::from_fields(&[("zip", zip), ("street", street), ("city", city)])?
                    .into_array();
            let bio = VarBinViewArray::from_iter_str(
                (0..n).map(|i| format!("biography_heavy_column_{i:064}")),
            )
            .into_array();
            let user =
                StructArray::from_fields(&[("address", address), ("bio", bio)])?.into_array();
            let payload =
                PrimitiveArray::from_iter((0..i64::from(n)).map(|i| i * 1_000_000)).into_array();
            let root =
                StructArray::from_fields(&[("user", user), ("payload", payload)])?.into_array();

            let mut out = ByteBufferMut::empty();
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(256)
                .with_data_block_target_bytes(None)
                .build();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut out, root.to_array_stream())
                .await?;
            let file_bytes = out.freeze();

            let vxf = session.open_options().open_buffer(file_bytes.clone())?;
            let layout = Arc::clone(vxf.footer().layout());
            let segment_map = Arc::clone(vxf.footer().segment_map());
            let segments = vxf.segment_source();

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            // Register with `coalesce: None` so every scheduled `PhysicalRead` reflects exact leaf segment ranges!
            let obj_id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique("vx-nested-field-mask"),
                16,
                None,
                Some(file_bytes.len() as u64),
            ));

            let full_plan = VortexPlanBuilder::new(session.clone(), obj_id).build(
                &layout,
                Arc::clone(&segments),
                Arc::clone(&segment_map),
            )?;

            let collect_path_ranges = |path: FieldPath| -> VortexResult<Vec<std::ops::Range<u64>>> {
                let mut reqs = Vec::new();
                super::collect_plan_targets(
                    &full_plan,
                    &[scandal::plan::FieldMask::Exact(path)],
                    &mut reqs,
                )?;
                Ok(reqs
                    .into_iter()
                    .filter_map(|r| match r.target.read {
                        scandal::io::ByteRead::Range { offset, len, .. } => {
                            Some(offset..offset + u64::from(len))
                        }
                        scandal::io::ByteRead::Suffix { .. } => None,
                    })
                    .collect())
            };

            let zip_path = FieldPath::from_name("user").push("address").push("zip");
            let zip_ranges = collect_path_ranges(zip_path.clone())?;
            assert!(!zip_ranges.is_empty());

            let mut forbidden_ranges = Vec::new();
            for forb_path in [
                FieldPath::from_name("user").push("address").push("street"),
                FieldPath::from_name("user").push("address").push("city"),
                FieldPath::from_name("user").push("bio"),
                FieldPath::from_name("payload"),
            ] {
                let r = collect_path_ranges(forb_path.clone())?;
                assert!(
                    !r.is_empty(),
                    "expected non-empty segment ranges for {forb_path:?}"
                );
                forbidden_ranges.extend(r);
            }

            let plan = VortexPlanBuilder::new(session.clone(), obj_id).build(
                &layout,
                segments,
                segment_map,
            )?;

            let masks = vec![scandal::plan::FieldMask::Exact(zip_path.clone())];
            let bp = Arc::new(Blueprint::compile_masks(plan.dtype(), None, &masks)?);
            assert_eq!(bp.slot_for_path(&zip_path), Some(scandal::plan::SlotId(0)));

            let scan =
                Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::RowOrdered);
            let mut worker = scan.worker();
            let mut read_ranges = Vec::new();
            let mut batches = Vec::new();

            for step in 0..1024_u64 {
                match worker.step(step * 100)? {
                    Progress::Batch(arr) => batches.push(arr),
                    Progress::Yield => {}
                    Progress::Blocked(_) => {
                        let mut reads = Vec::new();
                        scheduler.take_reads(64, &mut reads);
                        for rd in reads {
                            if let scandal::io::ByteRead::Range { offset, len, .. } = rd.read {
                                read_ranges.push(offset..offset + u64::from(len));
                            }
                            let res = super::slice_in_memory_read(
                                &file_bytes,
                                file_bytes.len() as u64,
                                &rd.read,
                            );
                            scheduler.complete(rd.id, res);
                        }
                    }
                    Progress::Done => break,
                }
            }

            assert!(
                !read_ranges.is_empty(),
                "expected physical segment read for user.address.zip"
            );
            for rd in &read_ranges {
                for forb in &forbidden_ranges {
                    let overlaps = rd.start < forb.end && forb.start < rd.end;
                    assert!(
                        !overlaps,
                        "Projected user.address.zip MUST issue 0 I/O reads on unreferenced sibling leaves! read={rd:?} overlapped forbidden={forb:?}"
                    );
                }
            }

            // Verify output schema & values: `Struct { user: Struct { address: Struct { zip: i32 } } }`!
            let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
            assert_eq!(total_rows, usize::try_from(n).unwrap_or(0));

            let mut actual_zips = Vec::with_capacity(total_rows);
            let mut exec_ctx = session.create_execution_ctx();
            for batch in &batches {
                let root_sf = batch
                    .dtype()
                    .as_struct_fields_opt()
                    .ok_or_else(|| vortex_error::vortex_err!("expected root Struct"))?;
                assert_eq!(root_sf.nfields(), 1);
                assert_eq!(root_sf.field_name(0).map(AsRef::as_ref), Some("user"));

                let root_st = batch
                    .as_opt::<vortex_array::arrays::Struct>()
                    .ok_or_else(|| vortex_error::vortex_err!("expected StructArray"))?;
                let user_arr = root_st.unmasked_field(0);
                let user_sf = user_arr
                    .dtype()
                    .as_struct_fields_opt()
                    .ok_or_else(|| vortex_error::vortex_err!("expected user Struct"))?;
                assert_eq!(user_sf.nfields(), 1);
                assert_eq!(user_sf.field_name(0).map(AsRef::as_ref), Some("address"));

                let user_st = user_arr
                    .as_opt::<vortex_array::arrays::Struct>()
                    .ok_or_else(|| vortex_error::vortex_err!("expected user StructArray"))?;
                let addr_arr = user_st.unmasked_field(0);
                let addr_sf = addr_arr
                    .dtype()
                    .as_struct_fields_opt()
                    .ok_or_else(|| vortex_error::vortex_err!("expected address Struct"))?;
                assert_eq!(addr_sf.nfields(), 1);
                assert_eq!(addr_sf.field_name(0).map(AsRef::as_ref), Some("zip"));

                let addr_st = addr_arr
                    .as_opt::<vortex_array::arrays::Struct>()
                    .ok_or_else(|| vortex_error::vortex_err!("expected address StructArray"))?;
                let zip_arr = addr_st.unmasked_field(0);
                for r in 0..zip_arr.len() {
                    let s = zip_arr.execute_scalar(r, &mut exec_ctx)?;
                    let v = i32::try_from(&s)?;
                    actual_zips.push(v);
                }
            }
            let expected_zips: Vec<i32> = (0..n).map(|i| 90_000 + (i * 7)).collect();
            assert_eq!(actual_zips, expected_zips);
            Ok(())
        })
    }

    #[test]
    fn uniform_prebuilt_zone_pruner_tracks_per_column_satisfiable_cols() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            // 3 zones of 8,192 rows = 24,576 rows:
            // - c0 ("k"): [0..24576) -> zone 0=[0..8191], zone 1=[8192..16383], zone 2=[16384..24575]
            // - c1 ("v"): alternating 0/100 inside every zone -> min=0, max=100 in all 3 zones!
            let n = 24_576_i32;
            let k_arr = PrimitiveArray::from_iter(0..n).into_array();
            let v_arr =
                PrimitiveArray::from_iter((0..n).map(|i| if i % 2 == 0 { 0_i32 } else { 100_i32 }))
                    .into_array();
            let st = StructArray::try_new(
                vortex_array::dtype::FieldNames::from(["k", "v"]),
                vec![k_arr, v_arr],
                usize::try_from(n).unwrap_or(0),
                Validity::NonNullable,
            )?
            .into_array();

            let strategy = WriteStrategyBuilder::from_session(&session).build();
            let mut buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut buf, st.to_array_stream())
                .await?;
            let bytes = buf.freeze();
            let vxf = session.open_options().open_buffer(bytes.clone())?;

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique("vx-prebuilt-sat-cols"),
                16,
                None,
                Some(bytes.len() as u64),
            ));
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let mut io_cx = scandal::plan::IoCx::new(&scheduler, &mut io_sess, Some(&scope));

            // Filter: `k >= 8192 AND v < 50`:
            // - `k >= 8192` falsifies zone 0 (`[0..8192)`) and SATISFIES zones 1 & 2 -> `FieldId(0)` IS satisfiable!
            // - `v < 50` neither falsifies nor satisfies any zone (`min=0, max=100`) -> `FieldId(1)` is NOT satisfiable!
            let root_dt = vxf.footer().layout().dtype().clone();
            let pred = vortex_expr::and(
                vortex_expr::gt_eq(vortex_expr::col("k"), vortex_expr::lit(8_192_i32)),
                vortex_expr::lt(vortex_expr::col("v"), vortex_expr::lit(50_i32)),
            )
            .bind(&root_dt)?;
            let bp = Blueprint::compile(&root_dt, Some(pred), ColMask::all())?;

            // Preload all segments into map so `prune_windows_with_satisfiable_cols` runs 0-I/O
            // and exercises both cache populate (pass 1) and `PrebuiltZoneStatColumns` hit (pass 2)!
            let mut preloaded = rustc_hash::FxHashMap::default();
            for (idx, spec) in vxf.footer().segment_map().iter().enumerate() {
                let s = usize::try_from(spec.offset).unwrap_or(0);
                let e = s + usize::try_from(spec.length).unwrap_or(0);
                let slice = bytes.slice(s..e).aligned(spec.alignment);
                preloaded.insert(
                    u32::try_from(idx).unwrap_or(0),
                    vortex_array::buffer::BufferHandle::new_host(slice),
                );
            }
            let z_cache = super::DecodedZoneStatsCache::new();
            for _ in 0..2 {
                let (surviving, sat_cols) =
                    super::VortexZonePruner::prune_windows_with_satisfiable_cols(
                        vxf.footer(),
                        &bp.conjuncts,
                        &preloaded,
                        Some(&z_cache),
                        obj_id,
                        &session,
                        &mut io_cx,
                    )
                    .await?;
                assert_eq!(surviving, vec![8_192..24_576]);
                assert!(sat_cols.contains(&FieldId(0)));
                assert!(!sat_cols.contains(&FieldId(1)));
            }
            Ok(())
        })
    }
}
