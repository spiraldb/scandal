//! Sans-IO Vortex footer opener and [`VortexPlanBuilder`] entry point.

#[cfg(test)]
use std::ops::Range;
#[cfg(any(feature = "probe", feature = "merge", test))]
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::{DeserializeStep, EOF_SIZE, Footer, SegmentSpec};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::struct_::Struct;
use vortex_session::VortexSession;

use scandal::budget::{DetachPolicy, SegmentBudget};
#[cfg(any(feature = "probe", feature = "merge", test))]
use scandal::format::ExpansionRequest;
use scandal::format::FooterLayout;
#[cfg(any(feature = "probe", feature = "merge", test))]
use scandal::io::ObjectIdentity;
use scandal::io::{ByteRead, FetchPriority, ObjectId, ReadTarget};
#[cfg(any(feature = "probe", feature = "merge", test))]
use scandal::kernel::morsel::DEFAULT_WORKERS;
#[cfg(test)]
use scandal::plan::ColumnSelection;
use scandal::plan::IoContext;
#[cfg(any(feature = "probe", feature = "merge", test))]
use scandal::plan::Plan;

#[cfg(any(feature = "probe", feature = "merge", test))]
use crate::DEFAULT_VORTEX_MORSEL_ROWS;
#[cfg(any(feature = "probe", feature = "merge", test))]
use crate::query_plan::global_next_share_id;
#[cfg(any(feature = "probe", feature = "merge", test))]
use crate::registry::{VortexLowerCx, VortexLowererRegistry, VortexSharedState};
#[cfg(any(feature = "probe", feature = "merge", test))]
use crate::stats::VortexFileZoneSource;

#[cfg(any(feature = "probe", feature = "merge"))]
pub(crate) mod run;
#[cfg(test)]
mod tests;

/// Opens a Vortex footer sans-IO and, in tests, lowers a `LayoutRef` straight into a
/// `scandal::Plan`. Hosts open files through [`crate::VortexFormat`] instead.
#[cfg(any(feature = "probe", feature = "merge", test))]
#[derive(Debug, Clone)]
pub(crate) struct VortexPlanBuilder {
    registry: VortexLowererRegistry,
    session: VortexSession,
    object_id: ObjectId,
    target_morsel_rows: Option<u64>,
    initial_read_size: Option<u32>,
    object_identity: Option<ObjectIdentity>,
}

#[cfg(any(feature = "probe", feature = "merge", test))]
impl VortexPlanBuilder {
    #[cfg(test)]
    /// Preserves natural `ChunkedLayout` row windows whenever `root` contains `>= 32` natural
    /// chunks or `>= 2` natural chunks on a small table (`full_rows <= 131,072`) with no
    /// high-fanout nested lists (`max_fanout == 1`), so morsel partitioning aligns 1-to-1 with
    /// `FlatLayout` segments without starving 16-partition scans on medium tables.
    pub fn natural_chunk_windows(root: &LayoutRef) -> VortexResult<Option<Vec<Range<u64>>>> {
        Self::natural_chunk_windows_for_cols(root, None)
    }

    /// Preserves natural `ChunkedLayout` row windows like [`Self::natural_chunk_windows`],
    /// inspecting only the active columns selected by `cols` (rather than unconditionally unioning
    /// columns `0..8`, which would mix unprojected variable-width string chunk boundaries into
    /// fixed-width projections).
    #[cfg(test)]
    pub fn natural_chunk_windows_for_cols(
        root: &LayoutRef,
        cols: Option<&ColumnSelection>,
    ) -> VortexResult<Option<Vec<Range<u64>>>> {
        let full_rows = root.row_count();
        if full_rows == 0 || !root.dtype().is_struct() {
            return Ok(None);
        }
        let mut split_cols = None;
        let mut field_masks = None;
        if let Some(mask) = cols.filter(|c| !c.is_all() && !c.is_empty()) {
            if let Some(indices) = mask.indices() {
                split_cols = Some(indices.to_vec());
            } else {
                field_masks = Some(mask.to_field_masks(root.dtype()));
            }
        }
        let shared_state = VortexSharedState::new().with_expected_workers(DEFAULT_WORKERS);
        let windows = crate::splits::compute_split_windows(
            root,
            None,
            split_cols.as_deref(),
            &field_masks.as_deref().into(),
            &shared_state,
        )?;
        Ok((windows.len() > 1).then_some(windows))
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
            object_identity: None,
        }
    }

    #[cfg(test)]
    /// Attaches a physical storage [`ObjectIdentity`] propagated into lowered [`crate::VortexFieldSource`]
    /// and [`crate::VortexFlatLeaf`] nodes for KV caching.
    #[must_use]
    pub fn with_object_identity(mut self, identity: ObjectIdentity) -> Self {
        self.object_identity = Some(identity);
        self
    }

    #[cfg(any(test, any(feature = "probe", feature = "merge")))]
    /// Configures intra-chunk morsel target rows (`None` aligns morsels strictly to natural
    /// `ChunkedLayout` boundaries — ideal for high-latency cloud object storage so zero chunks
    /// are split across separate round-trips!).
    #[must_use]
    pub const fn with_target_morsel_rows(mut self, target_morsel_rows: Option<u64>) -> Self {
        self.target_morsel_rows = target_morsel_rows;
        self
    }

    #[cfg(test)]
    /// Overrides the initial footer tail read size (`None` selects `64 KiB` on local NVMe
    /// and `1 MiB` [`crate::OBJECT_STORE_INITIAL_READ_SIZE`] on high-TTFB cloud object storage).
    #[must_use]
    pub const fn with_initial_read_size(mut self, bytes: u32) -> Self {
        self.initial_read_size = Some(bytes);
        self
    }

    #[cfg(test)]
    /// Lowers `layout` into a `scandal::Plan` using the physical `segment_map`.
    pub fn build(
        &self,
        layout: &LayoutRef,
        segment_map: Arc<[SegmentSpec]>,
    ) -> VortexResult<Arc<Plan>> {
        let next_share_id = global_next_share_id();
        let cx = VortexLowerCx::new(
            &self.registry,
            segment_map,
            &self.session,
            self.object_id,
            next_share_id,
        )
        .with_target_morsel_rows(self.target_morsel_rows)
        .with_object_identity(self.object_identity.clone())
        .with_window_and_state(
            None,
            Arc::new(VortexSharedState::new().with_expected_workers(DEFAULT_WORKERS)),
        );
        self.registry.lower(layout, &cx)
    }

    #[cfg(test)]
    /// Lowers an already-parsed [`Footer`] into a sans-IO `scandal::Plan` (all I/O goes through
    /// `IoScheduler` on `self.object_id`).
    pub fn build_footer(&self, footer: &Footer) -> VortexResult<Arc<Plan>> {
        self.build(footer.layout(), Arc::clone(footer.segment_map()))
    }

    /// Whole-file lowering for sorted runs. Optional query evidence is
    /// requested only by a bound scan through `open_for`.
    #[cfg(test)]
    pub async fn open_sans_io(
        &self,
        known_file_size: Option<u64>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<(Footer, Arc<Plan>)> {
        self.open_for(known_file_size, None, io).await
    }

    #[cfg(test)]
    pub(crate) async fn open_for(
        &self,
        known_file_size: Option<u64>,
        request: Option<&ExpansionRequest>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<(Footer, Arc<Plan>)> {
        let (footer, plan, _) = self
            .open_for_with_state(known_file_size, request, io)
            .await?;
        Ok((footer, plan))
    }

    pub(crate) async fn open_for_with_state(
        &self,
        known_file_size: Option<u64>,
        request: Option<&ExpansionRequest>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<(Footer, Arc<Plan>, Arc<VortexSharedState>)> {
        let (footer, preloaded) = open_footer_sans_io(
            self.object_id,
            known_file_size,
            self.initial_read_size,
            &self.session,
            io,
        )
        .await?;

        let preloaded = Arc::new(preloaded);
        let shared_state = Arc::new(
            VortexSharedState::with_shared_segments(Arc::clone(&preloaded)).with_expected_workers(
                request.map_or(DEFAULT_WORKERS, |r| r.hints().expected_workers),
            ),
        );
        let next_share_id = global_next_share_id();
        let resolved_identity = self.object_identity.clone().or_else(|| {
            io.scheduler()
                .registration(self.object_id)
                .map(|spec| spec.identity)
        });
        let base_cx = VortexLowerCx::with_state(
            &self.registry,
            Arc::clone(footer.segment_map()),
            &self.session,
            self.object_id,
            next_share_id,
            Arc::clone(&shared_state),
        )
        .with_host_io_metered(
            io.scheduler()
                .budget()
                .is_some_and(|b| b.reserves_host_io()),
        )
        .with_target_morsel_rows(self.target_morsel_rows)
        .with_object_identity(resolved_identity);

        if let Some(request) = request {
            let expanded = base_cx
                .plan_file(
                    footer.clone(),
                    &preloaded,
                    request.demand_for(footer.dtype()),
                    request,
                    io,
                )
                .await?;
            return Ok((footer, expanded.into_plan(request), shared_state));
        }
        // Probe and merge need the full physical row domain, before any
        // query exists. They do not participate in opening-time pruning.
        let (footer, plan) = io
            .compute(move |_| {
                let data = base_cx.lower(footer.layout())?;
                let source = VortexFileZoneSource::new(
                    footer.row_count(),
                    footer.statistics().cloned().map(Arc::new),
                    footer.dtype().clone(),
                );
                Ok((footer, Arc::new(Plan::zoned(data, Arc::new(source)))))
            })
            .await?;
        Ok((footer, plan, shared_state))
    }
}

/// Return segments already covered by the footer transfer.
///
/// When host I/O reservations disallow file-lifetime retention
/// (`!budget.allows_file_retention()`), arbitrary data segments are never retained
/// unmetered across the lifetime of an opened file; only covered `ZonedLayout`
/// statistics metadata segments are detached into standalone aligned buffers so the
/// footer transfer grant is released immediately when opening completes without
/// bypassing a host `MemoryPool` cap. When file retention is allowed, covered
/// segments are retained directly via `FooterTail::segment` (with metadata fallback
/// if a covered `ZonedLayout` stats segment exceeds default alignment or transient
/// budget headroom).
pub async fn open_footer_sans_io(
    object_id: ObjectId,
    known_file_size: Option<u64>,
    initial_read_size: Option<u32>,
    session: &VortexSession,
    io: &mut IoContext<'_>,
) -> VortexResult<(Footer, FxHashMap<u32, BufferHandle>)> {
    let (footer, tail) =
        read_footer(object_id, known_file_size, initial_read_size, session, io).await?;
    if !tail.covers_segments(footer.segment_map()) {
        return Ok((footer, FxHashMap::default()));
    }
    // Alignment and detachment can copy covered segments in a small file.
    io.compute(move |_| {
        let mut preloaded = FxHashMap::default();
        let start = footer
            .segment_map()
            .partition_point(|s| s.offset < tail.start);
        let allows_retention = tail
            .budget
            .as_ref()
            .is_none_or(SegmentBudget::allows_file_retention);
        if allows_retention {
            let mut stats_segments: Option<FxHashSet<u32>> = None;
            for (idx, spec) in footer.segment_map().iter().enumerate().skip(start) {
                let Ok(id) = u32::try_from(idx) else {
                    continue;
                };
                if let Some(handle) = tail.segment(spec)? {
                    preloaded.insert(id, handle);
                } else if tail.budget.is_some() {
                    let stats = match &mut stats_segments {
                        Some(set) => set,
                        None => {
                            let mut set = FxHashSet::default();
                            collect_zone_stats_segments(footer.layout(), &mut set)?;
                            stats_segments.insert(set)
                        }
                    };
                    if stats.contains(&id)
                        && let Some(handle) = tail.detach_metadata_segment(spec)?
                    {
                        preloaded.insert(id, handle);
                    }
                }
            }
        } else {
            let mut stats_segments = FxHashSet::default();
            collect_zone_stats_segments(footer.layout(), &mut stats_segments)?;
            for (idx, spec) in footer.segment_map().iter().enumerate().skip(start) {
                if let Ok(id) = u32::try_from(idx)
                    && stats_segments.contains(&id)
                    && let Some(handle) = tail.detach_metadata_segment(spec)?
                {
                    preloaded.insert(id, handle);
                }
            }
        }
        Ok((footer, preloaded))
    })
    .await
}

fn collect_zone_stats_segments(layout: &LayoutRef, out: &mut FxHashSet<u32>) -> VortexResult<()> {
    let id = layout.encoding_id();
    if id == crate::layout_ids::zoned() {
        if let Some(stats) = layout.slot(1)? {
            collect_flat_segments(&stats, out)?;
        }
        // Only struct-typed Zoned layouts can contain nested child ZonedLayouts in slot(0);
        // scalar/non-struct Zoned layouts hold data chunks that never carry nested zone stats.
        if layout.dtype().is_struct()
            && let Some(data) = layout.slot(0)?
        {
            collect_zone_stats_segments(&data, out)?;
        }
    } else if let Some(st) = layout.as_opt::<Struct>() {
        let children = st.children();
        for slot in 0..layout.nslots() {
            if let Some(child_idx) = st.slot_to_child(slot)
                && children.child_is_indivisible(child_idx)
            {
                continue;
            }
            if let Some(child) = layout.slot(slot)? {
                collect_zone_stats_segments(&child, out)?;
            }
        }
    } else if let Some(chunked) = layout.as_opt::<Chunked>() {
        let children = chunked.children();
        for idx in 0..chunked.nchildren() {
            if children.child_is_indivisible(idx) {
                continue;
            }
            if let Some(child) = layout.slot(idx)? {
                collect_zone_stats_segments(&child, out)?;
            }
        }
    }
    Ok(())
}

fn collect_flat_segments(layout: &LayoutRef, out: &mut FxHashSet<u32>) -> VortexResult<()> {
    if let Some(flat) = layout.as_opt::<Flat>() {
        out.insert(*flat.segment_id());
    } else if layout.encoding_id() == crate::layout_ids::chunked() {
        for idx in 0..layout.nslots() {
            if let Some(child) = layout.slot(idx)? {
                collect_flat_segments(&child, out)?;
            }
        }
    }
    Ok(())
}

/// A metered transfer must not become a long-lived segment alias.
pub(crate) struct FooterTail {
    budget: Option<SegmentBudget>,
    start: u64,
    bytes: ByteBuffer,
}

pub(crate) fn footer_layout() -> FooterLayout {
    FooterLayout::Transfer {
        minimum: u32::try_from(EOF_SIZE).unwrap_or(8),
    }
}

pub(crate) async fn read_footer(
    object_id: ObjectId,
    known_file_size: Option<u64>,
    initial_read_size: Option<u32>,
    session: &VortexSession,
    io: &mut IoContext<'_>,
) -> VortexResult<(Footer, FooterTail)> {
    let budget = io
        .scheduler()
        .budget()
        .filter(|b| b.reserves_host_io())
        .cloned();
    let tail_host = io
        .read_footer_tail(
            object_id,
            footer_layout(),
            known_file_size,
            initial_read_size,
        )
        .await?;
    let file_size = known_file_size
        .or_else(|| io.scheduler().object_len(object_id))
        .ok_or_else(|| {
            vortex_err!("IoScheduler did not resolve Vortex object_len on Suffix read")
        })?;

    let mut deserializer = Footer::deserializer(tail_host, session.clone()).with_size(file_size);
    let mut prefix = None;
    let footer = loop {
        // Keep the parser and its backing grant together across turns. Only
        // the driver can request another range after accepting this result.
        let (decoder, step) = io
            .compute(move |_| {
                if let Some(bytes) = prefix {
                    deserializer.prefix_data(bytes);
                }
                let step = deserializer.deserialize()?;
                if let DeserializeStep::Done(footer) = &step {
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
                }
                Ok((deserializer, step))
            })
            .await?;
        deserializer = decoder;
        prefix = None;
        match step {
            DeserializeStep::NeedMoreData { offset, len } => {
                if budget.is_some() {
                    // Vortex concatenates a prefix by allocating a second
                    // complete tail. Release the first grant before asking
                    // for the contiguous metadata extent instead.
                    let bytes = file_size
                        .checked_sub(offset)
                        .filter(|&n| n > deserializer.buffer().len() as u64)
                        .and_then(|n| u32::try_from(n).ok())
                        .ok_or_else(|| vortex_err!("invalid extended footer range"))?;
                    drop(deserializer);
                    let target = ReadTarget::new(object_id, ByteRead::range(offset, bytes));
                    let full = fetch_single_target(io, target).await?;
                    deserializer = Footer::deserializer(full, session.clone()).with_size(file_size);
                } else {
                    let len = u32::try_from(len)
                        .map_err(|e| vortex_err!("footer prefix len overflow: {e}"))?;
                    let target = ReadTarget::new(object_id, ByteRead::range(offset, len));
                    prefix = Some(fetch_single_target(io, target).await?);
                }
                io.check_footer_extent(object_id, file_size)?;
            }
            DeserializeStep::NeedFileSize => {
                vortex_bail!("FooterDeserializer requested file_size after with_size")
            }
            DeserializeStep::Done(footer) => break footer,
        }
    };
    let tail = FooterTail {
        budget,
        start: file_size.saturating_sub(deserializer.buffer().len() as u64),
        bytes: deserializer.buffer().clone(),
    };
    Ok((footer, tail))
}

async fn fetch_single_target(
    io: &mut IoContext<'_>,
    target: ReadTarget,
) -> VortexResult<ByteBuffer> {
    io.submit_fetch([target], FetchPriority::Pioneer)
        .wait()
        .await?
        .into_iter()
        .next()
        .and_then(|handle| handle.as_host_opt().cloned())
        .ok_or_else(|| vortex_err!("expected host buffer for Vortex footer read"))
}

impl FooterTail {
    /// Deserialization validates ascending segment offsets. If the last segment
    /// begins before our read, no complete segment is available in the tail.
    pub(crate) fn covers_segments(&self, segments: &[SegmentSpec]) -> bool {
        segments.last().is_some_and(|s| s.offset >= self.start)
    }

    pub(crate) fn segment(&self, spec: &SegmentSpec) -> VortexResult<Option<BufferHandle>> {
        let Some(offset) = spec.offset.checked_sub(self.start) else {
            return Ok(None);
        };
        let start =
            usize::try_from(offset).map_err(|e| vortex_err!("segment start overflow: {e}"))?;
        let end = start
            .checked_add(spec.length as usize)
            .filter(|&end| end <= self.bytes.len())
            .ok_or_else(|| vortex_err!("covered segment slice out of bounds"))?;
        let bytes = if let Some(budget) = &self.budget {
            if !budget.allows_file_retention()
                || start == end
                || spec.alignment > Alignment::DEFAULT_ALIGNMENT
            {
                return Ok(None);
            }
            let Some(grant) = budget.try_reserve_resident_bytes(end - start) else {
                return Ok(None);
            };
            grant.attach_host(ByteBuffer::copy_from_aligned(
                &self.bytes.as_slice()[start..end],
                spec.alignment,
            ))?
        } else {
            DetachPolicy::slice_host(&self.bytes, start..end, spec.alignment, true)
        };
        Ok(Some(BufferHandle::new_host(bytes)))
    }

    /// Detaches a small metadata segment (such as a `ZonedLayout` statistics table) from the
    /// footer transfer into a standalone aligned buffer so the footer transfer grant drops
    /// immediately on return.
    pub(crate) fn detach_metadata_segment(
        &self,
        spec: &SegmentSpec,
    ) -> VortexResult<Option<BufferHandle>> {
        let Some(offset) = spec.offset.checked_sub(self.start) else {
            return Ok(None);
        };
        let start =
            usize::try_from(offset).map_err(|e| vortex_err!("segment start overflow: {e}"))?;
        let end = start
            .checked_add(spec.length as usize)
            .filter(|&end| end <= self.bytes.len())
            .ok_or_else(|| vortex_err!("covered metadata segment slice out of bounds"))?;
        let bytes = if start == end {
            ByteBuffer::empty_aligned(spec.alignment)
        } else {
            ByteBuffer::copy_from_aligned(&self.bytes.as_slice()[start..end], spec.alignment)
        };
        Ok(Some(BufferHandle::new_host(bytes)))
    }
}
