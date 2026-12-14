//! Sans-IO Vortex footer opener and [`VortexPlanBuilder`] entry point.

use std::ops::Range;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::{DeserializeStep, EOF_SIZE, Footer, SegmentSpec};
use vortex_layout::LayoutRef;
use vortex_layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex_session::VortexSession;

use scandal::budget::{DetachPolicy, SegmentBudget};
use scandal::compile::CompiledConjunct;
use scandal::io::{ByteRead, FetchPriority, ObjectId, ObjectIdentity, ReadTarget};
use scandal::plan::{ColMask, Field, FieldMask, FieldMaskOps, IoCx, Plan};

use crate::DEFAULT_VORTEX_MORSEL_ROWS;
use crate::query_plan::global_next_share_id;
use crate::registry::{
    DecodedZoneStatsCache, VortexLowerCx, VortexLowererRegistry, VortexSharedState,
};
use crate::splits::inspect_field_splits;
use crate::stats::{PrunedWindows, VortexFileZoneSource, VortexZonePruner};

#[cfg(feature = "probe")]
pub(crate) mod run;
#[cfg(test)]
mod tests;

/// Workers a plan's natural chunk windows are split for.
const EXPECTED_WORKERS: usize = 16;

/// Opens a Vortex footer sans-IO and, in tests, lowers a `LayoutRef` straight into a
/// `scandal::Plan`. Hosts open files through [`crate::VortexFormat`] instead.
#[derive(Debug, Clone)]
pub(crate) struct VortexPlanBuilder {
    registry: VortexLowererRegistry,
    session: VortexSession,
    object_id: ObjectId,
    target_morsel_rows: Option<u64>,
    initial_read_size: Option<u32>,
    object_identity: Option<ObjectIdentity>,
}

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
    pub fn natural_chunk_windows_for_cols(
        root: &LayoutRef,
        cols: Option<&ColMask>,
    ) -> VortexResult<Option<Vec<Range<u64>>>> {
        Self::natural_chunk_windows_for_cols_with_workers(root, cols, 16)
    }

    /// Like [`Self::natural_chunk_windows_for_cols`], scaling the minimum window count
    /// threshold by `expected_workers`.
    pub fn natural_chunk_windows_for_cols_with_workers(
        root: &LayoutRef,
        cols: Option<&ColMask>,
        expected_workers: usize,
    ) -> VortexResult<Option<Vec<Range<u64>>>> {
        const MAX_NATURAL_CHUNK_ROWS: u64 = 131_072;

        let full_rows = root.row_count();
        if full_rows == 0 || !root.dtype().is_struct() {
            return Ok(None);
        }
        let num_fields = root.nslots().saturating_sub(1);
        let mut max_fanout = 1_u64;
        let mut has_list_col = false;
        let mut chunk_ends: Vec<u64> = Vec::new();

        match cols.filter(|c| !c.is_all() && !c.is_empty()) {
            Some(mask) => {
                if let Some(indices) = mask.indices() {
                    for &fid in indices.iter().take(16) {
                        if fid.0 < num_fields
                            && let Some(field_layout) = root.slot(fid.0 + 1)?
                        {
                            inspect_field_splits(
                                &field_layout,
                                full_rows,
                                &[FieldMask::All],
                                &mut max_fanout,
                                &mut has_list_col,
                                &mut chunk_ends,
                            )?;
                        }
                    }
                } else {
                    let field_masks = mask.to_field_masks(root.dtype());
                    let top_indices =
                        FieldMaskOps::resolve_struct_indices(root.dtype(), &field_masks);
                    let sf_opt = match root.dtype() {
                        DType::Struct(sf, _) => Some(sf),
                        _ => None,
                    };
                    for idx in top_indices.into_iter().take(16) {
                        if idx < num_fields
                            && let Some(field_layout) = root.slot(idx + 1)?
                        {
                            let sub_masks = sf_opt
                                .and_then(|sf| sf.field_name(idx))
                                .map(|name| {
                                    FieldMaskOps::step(&field_masks, &Field::Name(name.clone()))
                                })
                                .filter(|m| !m.is_empty())
                                .unwrap_or_else(|| vec![FieldMask::All]);
                            inspect_field_splits(
                                &field_layout,
                                full_rows,
                                &sub_masks,
                                &mut max_fanout,
                                &mut has_list_col,
                                &mut chunk_ends,
                            )?;
                        }
                    }
                }
            }
            None => {
                let sample_fields = num_fields.min(8);
                for idx in 0..sample_fields {
                    if let Some(field_layout) = root.slot(idx + 1)? {
                        inspect_field_splits(
                            &field_layout,
                            full_rows,
                            &[FieldMask::All],
                            &mut max_fanout,
                            &mut has_list_col,
                            &mut chunk_ends,
                        )?;
                    }
                }
            }
        }

        if max_fanout != 1 || chunk_ends.is_empty() {
            return Ok(None);
        }
        chunk_ends.sort_unstable();
        chunk_ends.dedup();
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
        let effective_workers = expected_workers
            .min(usize::try_from((full_rows / 65_536).max(1)).unwrap_or(usize::MAX))
            .max(1);
        let min_windows = effective_workers.saturating_mul(2).clamp(16, 64);
        if windows.len() >= min_windows
            || (windows.len() >= 2 && full_rows <= MAX_NATURAL_CHUNK_ROWS)
        {
            return Ok(Some(windows));
        }

        let target_rows = (full_rows / min_windows as u64).max(65_536);
        let mut subdivided = Vec::with_capacity(windows.len().max(min_windows));
        for w in windows {
            let len = w.end - w.start;
            if len <= target_rows {
                subdivided.push(w);
            } else {
                let parts = len.div_ceil(target_rows);
                let step = len.div_ceil(parts);
                let mut pos = w.start;
                while pos < w.end {
                    let next = (pos + step).min(w.end);
                    subdivided.push(pos..next);
                    pos = next;
                }
            }
        }
        Ok(Some(subdivided))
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

    #[cfg(any(test, feature = "probe"))]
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
    /// and `1 MiB` [`OBJECT_STORE_INITIAL_READ_SIZE`] on high-TTFB cloud object storage).
    #[must_use]
    pub const fn with_initial_read_size(mut self, bytes: u32) -> Self {
        self.initial_read_size = Some(bytes);
        self
    }

    #[cfg(test)]
    /// Lowers `layout` into a `scandal::Plan` using `segments` and `segment_map`.
    pub fn build(
        &self,
        layout: &LayoutRef,
        segments: Arc<dyn SegmentSource>,
        segment_map: Arc<[SegmentSpec]>,
    ) -> VortexResult<Arc<Plan>> {
        let next_share_id = global_next_share_id();
        let cx = VortexLowerCx::new(
            &self.registry,
            segments,
            segment_map,
            &self.session,
            self.object_id,
            next_share_id,
        )
        .with_target_morsel_rows(self.target_morsel_rows)
        .with_object_identity(self.object_identity.clone())
        .with_window_and_state(
            None,
            Arc::new(VortexSharedState::new().with_expected_workers(EXPECTED_WORKERS)),
        );
        self.registry.lower(layout, &cx)
    }

    #[cfg(test)]
    /// Lowers an already-parsed [`Footer`] into a sans-IO `scandal::Plan` (all I/O goes through
    /// `IoScheduler` on `self.object_id`).
    pub fn build_footer(&self, footer: &Footer) -> VortexResult<Arc<Plan>> {
        self.build(
            footer.layout(),
            Arc::new(UnreachableSegmentSource),
            Arc::clone(footer.segment_map()),
        )
    }

    /// Sans-IO Vortex footer opener through `IoCx` / `IoScheduler`:
    ///
    /// 1. Issues a single `Suffix` read (`64 KiB` on NVMe or `1 MiB` on cloud object storage,
    ///    or `Range` when `known_file_size` is provided) through `IoScheduler` (`FetchPriority::Pioneer`).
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
        let (footer, preloaded) = open_footer_sans_io(
            self.object_id,
            known_file_size,
            self.initial_read_size,
            &self.session,
            io,
        )
        .await?;

        let full_rows = footer.layout().row_count();
        let zone_stats_cache = Arc::new(DecodedZoneStatsCache::new());
        let pruned = if conjuncts.is_empty() {
            PrunedWindows::all(full_rows)
        } else {
            VortexZonePruner::prune_for_scan(
                &footer,
                conjuncts,
                &preloaded,
                Some(&zone_stats_cache),
                self.object_id,
                &self.session,
                io,
            )
            .await?
        };

        if pruned.windows.is_empty() {
            let empty_plan = Arc::new(Plan::Empty {
                dtype: footer.layout().dtype().clone(),
            });
            return Ok((footer, empty_plan));
        }

        let shared_state = Arc::new(
            VortexSharedState::with_preloaded_segments(preloaded)
                .with_expected_workers(EXPECTED_WORKERS)
                .with_zone_stats_cache(zone_stats_cache),
        );
        let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableSegmentSource);
        let next_share_id = global_next_share_id();
        let resolved_identity = self.object_identity.clone().or_else(|| {
            io.scheduler()
                .registration(self.object_id)
                .map(|spec| spec.identity)
        });
        let base_cx = VortexLowerCx::new(
            &self.registry,
            segments,
            Arc::clone(footer.segment_map()),
            &self.session,
            self.object_id,
            next_share_id,
        )
        .with_target_morsel_rows(self.target_morsel_rows)
        .with_object_identity(resolved_identity)
        .with_window_and_state(None, shared_state);

        let use_footer = conjuncts.is_empty();
        let target_morsel_rows = self.target_morsel_rows;
        io.compute(move |_| {
            if pruned.windows.len() == 1 && pruned.windows[0] == (0..full_rows) {
                let data_plan = base_cx.lower(footer.layout())?;
                let plan = if use_footer {
                    Arc::new(Plan::zoned(
                        data_plan,
                        Arc::new(VortexFileZoneSource::new(
                            full_rows,
                            footer.statistics().cloned().map(Arc::new),
                            footer.layout().dtype().clone(),
                        )),
                    ))
                } else {
                    data_plan
                };
                return Ok((footer, plan));
            }

            // Keep selective tails intact and split larger windows at the configured target.
            let mut morsel_windows = Vec::new();
            for win in pruned.windows {
                if let Some(target) = target_morsel_rows
                    && target > 0
                    && pruned.rows > 65_536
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
            for win in morsel_windows {
                children.push(base_cx.with_row_window(Some(win)).lower(footer.layout())?);
            }
            let plan = if children.len() == 1
                && let Some(only) = children.pop()
            {
                only
            } else {
                Plan::try_from_partitions(footer.layout().dtype().clone(), children)?
            };
            Ok((footer, plan))
        })
        .await
    }
}

/// Open the footer and return optional preloads. With host reservations,
/// the scheduler owns raw reuse. A reusable plan cannot promise those
/// bytes will still be resident when a leaf is eventually evaluated.
pub async fn open_footer_sans_io(
    object_id: ObjectId,
    known_file_size: Option<u64>,
    initial_read_size: Option<u32>,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<(Footer, FxHashMap<u32, BufferHandle>)> {
    let (footer, tail) =
        read_footer(object_id, known_file_size, initial_read_size, session, io).await?;
    if tail.budget.is_some() {
        return Ok((footer, FxHashMap::default()));
    }
    // Alignment and detachment can copy every covered segment in a small file.
    io.compute(move |_| {
        let mut preloaded = FxHashMap::default();
        for (idx, spec) in footer.segment_map().iter().enumerate() {
            if let Ok(id) = u32::try_from(idx)
                && let Some(handle) = tail.segment(spec)?
            {
                preloaded.insert(id, handle);
            }
        }
        Ok((footer, preloaded))
    })
    .await
}

/// The final extent of this open. A metered tail may fund independent
/// zone-map copies, but must never become a long-lived segment alias.
pub(crate) struct FooterTail {
    budget: Option<SegmentBudget>,
    start: u64,
    bytes: ByteBuffer,
}

pub(crate) async fn read_footer(
    object_id: ObjectId,
    known_file_size: Option<u64>,
    initial_read_size: Option<u32>,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<(Footer, FooterTail)> {
    let budget = io
        .scheduler()
        .budget()
        .filter(|b| b.reserves_host_io())
        .cloned();
    let default_tail = if let Some(explicit) = initial_read_size {
        explicit.max(u32::try_from(EOF_SIZE).unwrap_or(8))
    } else {
        io.scheduler()
            .recommended_footer_tail_bytes(object_id, known_file_size)
    };
    let initial_target = match known_file_size {
        Some(sz) => {
            let tail_len = u64::from(default_tail).min(sz);
            let tail_u32 = u32::try_from(tail_len).unwrap_or(default_tail);
            ReadTarget::new(object_id, ByteRead::range(sz - tail_len, tail_u32))
        }
        None => ReadTarget::new(object_id, ByteRead::suffix(default_tail)),
    };

    let tail_host = match io.take_opening_tail(object_id) {
        Some(bytes) => bytes,
        None => fetch_single_target(io, initial_target).await?,
    };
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

async fn fetch_single_target(io: &mut IoCx<'_>, target: ReadTarget) -> VortexResult<ByteBuffer> {
    io.submit_fetch([target], FetchPriority::Pioneer)
        .wait()
        .await?
        .into_iter()
        .next()
        .and_then(|handle| handle.as_host_opt().cloned())
        .ok_or_else(|| vortex_err!("expected host buffer for Vortex footer read"))
}

impl FooterTail {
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
            // A hard accountant may need the remaining credit for a required
            // read. These copies cannot be evicted while the file is open.
            // attach_host imports at most the default alignment. Leave
            // stricter requests to the ordinary aligned read path.
            if budget.accountant().is_some()
                || start == end
                || spec.alignment > Alignment::DEFAULT_ALIGNMENT
            {
                return Ok(None);
            }
            let Some(grant) = budget.try_reserve_resident_bytes(end - start) else {
                return Ok(None);
            };
            let copy =
                ByteBuffer::copy_from_aligned(&self.bytes.as_slice()[start..end], spec.alignment);
            grant.attach_host(copy)?
        } else {
            DetachPolicy::slice_host(&self.bytes, start..end, spec.alignment, true)
        };
        Ok(Some(BufferHandle::new_host(bytes)))
    }
}

pub(crate) struct UnreachableSegmentSource;

impl SegmentSource for UnreachableSegmentSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let raw = *id;
        Box::pin(async move {
            vortex_bail!("SegmentSource::request({raw}) called directly instead of IoScheduler")
        })
    }
}
