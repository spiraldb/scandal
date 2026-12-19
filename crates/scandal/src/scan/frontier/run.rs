//! A cursor claims run ordinals. Only this mapping translates them into
//! physical partition indices and (for reverse output) reflected row ranges.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::Mutex;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::run_source::{RunSource, ZoneRankingSource};
use super::{Morsel, RowPlacement, SatisfactionBySlot, SubtreeContext, subtree};
use crate::format::SubtreeDemand;
use crate::kernel::Cursor;
use crate::kernel::morsel::ChunkSplits;
use crate::plan::{
    LazyNode, PartitionSequence, Plan, RowSet, RowSpan, SeekGranularity, ZoneBounds,
};
use crate::scan::SubtreeRanking;
use crate::scan::planner::traversal::SubtreeStep;

#[derive(Debug)]
struct RunSelection {
    first_delivery_row_start: u64,
    live_rows: RowSet,
    has_opaque_deletes: bool,
}

/// Endpoints for one contiguous group of selected partitions. The difference
/// between these endpoints is the number of skipped physical ordinals.
#[derive(Clone, Copy, Debug)]
struct OrdinalRange {
    ordinal_end: usize,
    physical_end: usize,
    gap: Option<RowSpan>,
}

#[derive(Clone, Debug)]
enum RunOrdinalMap {
    Direct,
    Ranges(Arc<[OrdinalRange]>),
}

impl RunOrdinalMap {
    fn physical_index(&self, ordinal: usize) -> usize {
        match self {
            Self::Direct => ordinal,
            Self::Ranges(groups) => {
                let group = groups[groups.partition_point(|g| g.ordinal_end <= ordinal)];
                group.physical_end - (group.ordinal_end - ordinal)
            }
        }
    }
}

enum WindowStage {
    Initial,
    Successor,
}

/// One immutable permutation shared by peers. The final claim exposes
/// the next window even when discovery visits ready and unopened files in
/// different orders. No ordinal waits for another ordinal to finish.
#[derive(Debug)]
struct RankedWindow {
    first: usize,
    physical_indices: Vec<usize>,
    zone_ranking: Option<Arc<ZoneRankingSource>>,
    tail: Range<usize>,
    remaining: AtomicUsize,
}

/// Shared multi-child run with a bisectable execution cursor.
#[derive(Debug)]
pub struct PartitionRun {
    pub cursor: Cursor,
    pub ordinal_count: usize,
    /// At least one child may need a expansion permit before expansion.
    pub may_need_expansion_permit: bool,
    pub owned: AtomicBool,
    pub(crate) satisfaction_by_slot: SatisfactionBySlot,
    pub(super) source: RunSource,
    /// Physical indices in forward ordinal order. Only priority scans and
    /// sparse masks need a map. Splitting a cursor shares the same map.
    ordinal_map: RunOrdinalMap,
    window: Option<Box<RankedWindow>>,
    selection: Option<Arc<RunSelection>>,
    pub(in crate::scan) subtree_context: SubtreeContext,
    pub(super) shared_resources: Option<Arc<Mutex<subtree::SharedRunResources>>>,
}

impl PartitionRun {
    #[cfg(test)]
    /// Bind traversal order without copying children or rebuilding their offsets.
    #[must_use]
    pub fn from_sequence(
        base_offset: u64,
        sequence: &PartitionSequence,
        reverse: bool,
        seek_granularity: SeekGranularity,
    ) -> Self {
        let subtree_context = SubtreeContext {
            row_placement: RowPlacement::root(base_offset, sequence.row_domain(), reverse),
            ..Default::default()
        };
        Self::new(
            RunSource::Partitions(sequence.clone()),
            subtree_context,
            seek_granularity,
        )
    }

    pub(crate) fn from_subtree(
        sequence: &PartitionSequence,
        subtree_context: SubtreeContext,
    ) -> Self {
        Self::new(
            RunSource::Partitions(sequence.clone()),
            subtree_context,
            SeekGranularity::Row,
        )
    }

    fn new(
        source: RunSource,
        subtree_context: SubtreeContext,
        seek_granularity: SeekGranularity,
    ) -> Self {
        let (count, may_need_expansion_permit) = match &source {
            RunSource::Partitions(seq) => (seq.partition_count(), seq.may_need_expansion_permit()),
            RunSource::ZoneSpans { bounds, .. } => (bounds.len(), false),
        };
        Self {
            cursor: Cursor::new(0, count, seek_granularity),
            ordinal_count: count,
            may_need_expansion_permit,
            owned: AtomicBool::new(false),
            satisfaction_by_slot: SatisfactionBySlot::new(),
            source,

            ordinal_map: RunOrdinalMap::Direct,
            window: None,
            selection: None,
            subtree_context,
            shared_resources: None,
        }
    }

    /// Share a terminal reader without reopening its file, replaying
    /// deletes or translating its fields into new local coordinates.
    pub(in crate::scan) fn projection_spans(
        morsel: &Morsel,
        workers: usize,
    ) -> VortexResult<Option<Self>> {
        let context = &morsel.subtree_context;
        let parallelism = ChunkSplits::projection_parallelism(morsel.live_rows.len(), workers);
        if parallelism < 2 {
            return Ok(None);
        }
        let (Some(rows), Some(live)) = (
            context.row_placement.exact_physical_rows(),
            morsel.live_rows.bounds(),
        ) else {
            return Ok(None);
        };
        let bounds =
            ZoneBounds::Ragged(ChunkSplits::projection_windows(rows, live, parallelism).into());
        Ok(Some(Self::owner_spans(morsel, bounds)?.share_resources()))
    }

    /// Subdivide an oversized single-unit owner into worker-balanced windows
    /// backed by a scoped read-reuse `IoScope` that drops with the last window.
    pub(in crate::scan) fn adaptive_spans(
        morsel: &Morsel,
        windows: Vec<Range<u64>>,
        owner_io_scope: Arc<crate::io::IoScope>,
    ) -> VortexResult<Self> {
        let mut run = Self::owner_spans(morsel, ZoneBounds::Ragged(windows.into()))?;
        run.subtree_context.resources.owner_io_scope = Some(owner_io_scope);
        Ok(run.share_resources())
    }

    fn owner_spans(morsel: &Morsel, bounds: ZoneBounds) -> VortexResult<Self> {
        let source = RunSource::ZoneSpans {
            owner: Arc::clone(&morsel.plan),
            bounds,
        };
        let (run, _) = Self::new(source, morsel.subtree_context.clone(), SeekGranularity::Row)
            .with_selection(morsel.live_rows.clone(), morsel.has_opaque_deletes)?;
        Ok(run)
    }

    /// A terminal owner can yield a subtree at each useful boundary while
    /// retaining a single coordinate system. Without a score, decode once.
    pub(crate) fn ranked_spans(
        morsel: &mut Morsel,
        order: &SubtreeRanking,
    ) -> VortexResult<Option<Self>> {
        if morsel.subtree_context.owner_span_start.is_some() {
            return Ok(None);
        }
        let mut offered = morsel
            .subtree_context
            .zone_ranking
            .take()
            .or_else(|| ZoneRankingSource::for_field(&morsel.plan, &morsel.live_rows, order));
        while let Some(zone_ranking) = offered {
            offered = zone_ranking.outer.clone();
            if !morsel
                .plan
                .row_domain()
                .exact_rows()
                .is_some_and(|rows| zone_ranking.describes(rows))
            {
                continue;
            }
            let run = Self::owner_spans(morsel, zone_ranking.bounds.clone())?;
            let run = run.rank_window(Some(order), Some(zone_ranking), WindowStage::Initial);
            if run.ranked() {
                return Ok(Some(run.share_resources()));
            }
        }
        Ok(None)
    }

    pub(crate) fn bind_subtree(mut self, priority: Option<&SubtreeRanking>) -> Self {
        let zone_ranking = self.subtree_context.zone_ranking.take();
        self.rank_window(priority, zone_ranking, WindowStage::Initial)
            .share_resources()
    }

    fn rank_window(
        mut self,
        priority: Option<&SubtreeRanking>,
        zone_ranking: Option<Arc<ZoneRankingSource>>,
        stage: WindowStage,
    ) -> Self {
        let Some(order) = priority else { return self };
        let (first, end) = self.cursor.snapshot();
        if self.row_placement().reversed() || end - first <= 1 {
            return self;
        }
        let stop = end.min(first.saturating_add(SubtreeRanking::WINDOW));
        let indices: Vec<_> = (first..stop)
            .map(|i| self.ordinal_map.physical_index(i))
            .collect();
        let mut offered = zone_ranking.as_deref();
        let mut projected = None;
        while let Some(h) = offered {
            if self
                .row_placement()
                .exact_physical_rows()
                .is_some_and(|n| h.describes(n))
            {
                projected = h.order(
                    order,
                    &self.source,
                    self.selection.as_ref().map(|s| &s.live_rows),
                    &indices,
                );
            }
            if projected.is_some() || matches!(self.source, RunSource::ZoneSpans { .. }) {
                break;
            }
            offered = h.outer.as_deref();
        }
        let physical_indices = if let Some(ranked) = projected {
            ranked
        } else if let Some(seq) = self.source.children() {
            // The next window may have useful bounds even if this one has none.
            match order.order_partitions(seq, indices.clone()) {
                Some(ranked) => ranked,
                None if zone_ranking.is_some() => indices,
                None => return self,
            }
        } else if matches!(stage, WindowStage::Successor) {
            // This window may lack scores while its successor has them.
            indices
        } else {
            return self;
        };
        self.cursor = Cursor::new(first, stop, self.cursor.granularity());
        self.window = Some(Box::new(RankedWindow {
            first,
            physical_indices,
            zone_ranking,
            tail: stop..end,
            remaining: AtomicUsize::new(stop - first),
        }));
        self
    }

    pub(super) fn ranked(&self) -> bool {
        self.window.is_some()
    }

    pub(super) fn claim_count(&self) -> usize {
        self.cursor.remaining() + self.window.as_ref().map_or(0, |w| w.tail.len())
    }

    /// Called once per successful claim, outside the frontier lock while
    /// discovery is active. Keep masks, proofs and expansion permits across windows.
    pub(crate) fn successor(&self, priority: Option<&SubtreeRanking>) -> Option<Self> {
        let window = self.window.as_ref()?;
        if window.tail.is_empty() || window.remaining.fetch_sub(1, Ordering::Relaxed) != 1 {
            return None;
        }
        let tail = Cursor::new(
            window.tail.start,
            window.tail.end,
            self.cursor.granularity(),
        );
        Some(self.with_cursor(tail).rank_window(
            priority,
            window.zone_ranking.clone(),
            WindowStage::Successor,
        ))
    }

    pub(super) fn with_cursor(&self, cursor: Cursor) -> Self {
        Self {
            window: None,
            cursor,
            owned: AtomicBool::new(true),
            source: self.source.clone(),
            ordinal_map: self.ordinal_map.clone(),
            selection: self.selection.clone(),
            satisfaction_by_slot: self.satisfaction_by_slot.clone(),
            subtree_context: self.subtree_context.clone(),
            shared_resources: self.shared_resources.clone(),
            ..*self
        }
    }

    pub(super) fn physical_index(&self, ordinal: usize) -> usize {
        if let Some(window) = &self.window {
            return window.physical_indices[ordinal - window.first];
        }
        let index = if self.row_placement().reversed() {
            self.ordinal_count - 1 - ordinal
        } else {
            ordinal
        };
        self.ordinal_map.physical_index(index)
    }

    pub(crate) fn row_placement(&self) -> RowPlacement {
        self.subtree_context.row_placement
    }

    /// Resolve endpoints only. Keep the most recent group inline so a
    /// contiguous mask does not allocate a map, even with many partitions.
    fn selected_groups(
        &self,
        rows: &RowSet,
        physical_indices: Range<usize>,
    ) -> VortexResult<Option<Arc<[OrdinalRange]>>> {
        if physical_indices.len() <= 1 || !rows.needs_candidate_spans() {
            return Ok(None);
        }
        let mut groups = Vec::new();
        let mut current = OrdinalRange {
            ordinal_end: 1,
            physical_end: physical_indices.start + 1,
            gap: None,
        };
        let mut row_end = self
            .source
            .partition_span(physical_indices.start)?
            .parent_row_range()
            .end;
        rows.try_visit_candidate_spans(|span| -> VortexResult<()> {
            if span.end <= row_end {
                return Ok(());
            }
            let (last, last_span) = self.source.locate(span.end - 1)?;
            let next = last_span.parent_row_range();
            let (first, start) = if span.start <= row_end {
                (current.physical_end, row_end)
            } else if next.contains(&span.start) {
                (last, next.start)
            } else {
                let (index, span) = self.source.locate(span.start)?;
                (index, span.parent_row_range().start)
            };
            if first < current.physical_end || first > last || start < row_end {
                vortex_bail!("inconsistent partition lookup for {span:?}");
            }
            if first > current.physical_end {
                let gap = self
                    .row_placement()
                    .child(Some(RowSpan::new(row_end..start)))?;
                groups.push(OrdinalRange {
                    gap: Some(RowSpan::new(gap.require_delivery_row_range()?)),
                    ..current
                });
            }
            current.ordinal_end += last + 1 - first;
            current.physical_end = last + 1;
            row_end = next.end;
            Ok(())
        })?;
        if groups.is_empty() {
            return Ok(None);
        }
        groups.push(current);
        Ok(Some(groups.into()))
    }

    /// Restrict before publishing or granting work. Dense masks require only
    /// boundary lookups. Sparse points can straddle billions of empty partitions.
    pub(crate) fn with_selection(
        mut self,
        live_rows: RowSet,
        has_opaque_deletes: bool,
    ) -> VortexResult<(Self, Range<u64>)> {
        let total = self
            .row_placement()
            .exact_physical_rows()
            .ok_or_else(|| vortex_err!("cannot address rows in estimated partitions"))?;
        let bounds = live_rows
            .bounds()
            .ok_or_else(|| vortex_err!("expected a nonempty sequence selection"))?;
        if bounds.end > total {
            vortex_bail!("selection exceeds sequence extent");
        }
        let mut covered = 0..total;
        let mut physical_indices = 0..self.ordinal_count;
        if bounds != covered || live_rows.needs_candidate_spans() {
            let (first, head) = self.source.locate(bounds.start)?;
            let (last, tail) = if head.parent_row_range().contains(&(bounds.end - 1)) {
                (first, head)
            } else {
                self.source.locate(bounds.end - 1)?
            };
            if first > last {
                vortex_bail!("invalid selection boundaries");
            }
            physical_indices = first..last + 1;
            covered = head.parent_row_range().start..tail.parent_row_range().end;
        }
        let covered = self
            .row_placement()
            .child(Some(RowSpan::new(covered)))?
            .require_delivery_row_range()?;
        let range = if let Some(groups) =
            self.selected_groups(&live_rows, physical_indices.clone())?
        {
            self.ordinal_count = groups[groups.len() - 1].ordinal_end;
            self.ordinal_map = RunOrdinalMap::Ranges(groups);
            0..self.ordinal_count
        } else if self.row_placement().reversed() {
            self.ordinal_count - physical_indices.end..self.ordinal_count - physical_indices.start
        } else {
            physical_indices
        };
        self.cursor = Cursor::new(range.start, range.end, self.cursor.granularity());
        self.selection = Some(Arc::new(RunSelection {
            first_delivery_row_start: covered.start,
            live_rows,
            has_opaque_deletes,
        }));
        Ok((self, covered))
    }

    /// Cached outside the frontier lock so prefix admission never calls a format.
    pub(super) fn first_delivery_row_start(&self) -> u64 {
        self.selection.as_ref().map_or(
            self.row_placement()
                .delivery_row_range()
                .map_or(0, |range| range.start),
            |s| s.first_delivery_row_start,
        )
    }

    /// An ordered sparse claim retires the gap before its successor. This
    /// works across steals, since all cursors share the original ordinal map.
    pub(crate) fn gap_after(&self, ordinal: usize) -> Option<Range<u64>> {
        let RunOrdinalMap::Ranges(groups) = &self.ordinal_map else {
            return None;
        };
        let boundary = if self.row_placement().reversed() {
            self.ordinal_count - 1 - ordinal
        } else {
            ordinal + 1
        };
        let i = groups
            .binary_search_by_key(&boundary, |g| g.ordinal_end)
            .ok()?;
        groups[i]
            .gap
            .map(RowSpan::parent_row_range)
            .filter(|rows| !rows.is_empty())
    }

    /// Resolve the ordinal and validate physical seams before inspecting
    /// proofs. Ranked windows retain their owner's physical coordinate system.
    pub(crate) fn child(&self, ordinal: usize) -> VortexResult<RunChild<'_>> {
        let physical_index = self.physical_index(ordinal);
        let (parent_row_span, row_placement) = match &self.source {
            RunSource::Partitions(sequence) => {
                let span = sequence.known_span(physical_index)?;
                (span, self.row_placement().child(span)?)
            }
            RunSource::ZoneSpans { .. } => (
                Some(self.source.partition_span(physical_index)?),
                self.row_placement(),
            ),
        };
        Ok(RunChild {
            run: self,
            physical_index,
            parent_row_span,
            row_placement,
        })
    }

    #[must_use]
    pub(crate) fn with_satisfaction(mut self, satisfaction_by_slot: SatisfactionBySlot) -> Self {
        self.satisfaction_by_slot = satisfaction_by_slot;
        self
    }

    /// Only local traversal can overlap chunks within an opened input.
    /// Keep the prefix head conservative and avoid calling a provider under its lock.
    pub(in crate::scan) fn local_step(&self, ordinal: usize) -> SubtreeStep {
        if !self.may_need_expansion_permit
            && self.subtree_context.zone_rechecks.is_empty()
            && let Some(PartitionSequence::OnDemand(source)) = self.source.children()
            && source.is_chunk_sequence()
        {
            return SubtreeStep::Chunk;
        }
        self.next_step(ordinal)
    }

    pub(in crate::scan) fn next_step(&self, ordinal: usize) -> SubtreeStep {
        match self.source.children() {
            None => SubtreeStep::Recheck,
            Some(PartitionSequence::Stored(children)) => SubtreeStep::for_plan(
                &children[self.physical_index(ordinal)],
                !self.subtree_context.zone_rechecks.is_empty(),
            ),
            Some(PartitionSequence::OnDemand(_)) => SubtreeStep::Expand,
        }
    }

    /// Looking up a descriptor must not materialize a partition.
    /// Selected children carry their mask and scoped proofs through the
    /// metadata queue whenever the sequence exposes a request-independent
    /// descriptor and physical span.
    pub(super) fn descriptor(
        &self,
        ordinal: usize,
    ) -> Option<(usize, RowPlacement, Arc<dyn LazyNode>)> {
        let physical_index = self.physical_index(ordinal);
        let sequence = self.source.children()?;
        let node = match sequence {
            PartitionSequence::Stored(children) => {
                let Plan::Lazy(node) = children[physical_index].execution_data().as_ref() else {
                    return None;
                };
                Arc::clone(node)
            }
            PartitionSequence::OnDemand(source) => {
                let node = source.partition_descriptor(physical_index)?;
                if node.dtype() != source.dtype() {
                    return None;
                }
                node
            }
        };
        node.metadata_source()?;
        // Validate the same seams as demand materialization. Leave an
        // invalid span unclaimed so only a required ordinal reports it.
        let span = sequence.known_span(physical_index).ok()?;
        let row_placement = self.row_placement().child(span).ok()?;
        if row_placement.exact_physical_rows() == Some(0) {
            return None;
        }
        if let Some(rows) = node.row_domain().exact_rows()
            && row_placement
                .exact_physical_rows()
                .is_some_and(|count| count != rows)
        {
            return None;
        }
        Some((physical_index, row_placement, node))
    }

    /// Scheduling coordinates for an ordinal, or `None` if out of bounds.
    /// An unplaced ordinal can have an empty range and still produce rows.
    #[must_use]
    pub fn delivery_range_hint(&self, ordinal: usize) -> Option<Range<u64>> {
        if ordinal >= self.ordinal_count
            || self
                .window
                .as_ref()
                .is_some_and(|w| ordinal < w.first || ordinal >= w.tail.start)
        {
            return None;
        }
        if self.row_placement().exact_physical_rows().is_none() {
            return Some(0..0);
        }
        let range = self
            .source
            .estimated_parent_row_range(self.physical_index(ordinal));
        self.row_placement()
            .child(Some(RowSpan::new(range)))
            .ok()
            .and_then(RowPlacement::delivery_row_range)
    }

    /// Only on-demand materialization needs a request binding.
    #[must_use]
    pub fn sequence_dtype(&self) -> Option<&DType> {
        match self.source.children()? {
            PartitionSequence::Stored(_) => None,
            PartitionSequence::OnDemand(source) => Some(source.dtype()),
        }
    }

    /// Materialize a child without binding execution state.
    /// An in-bounds child can still lack a delivery interval until discovery.
    #[cfg(test)]
    pub(crate) fn materialize_child(
        &self,
        ordinal: usize,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Option<(Option<Range<u64>>, Arc<Plan>)>> {
        if ordinal >= self.ordinal_count
            || self
                .window
                .as_ref()
                .is_some_and(|w| ordinal < w.first || ordinal >= w.tail.start)
        {
            return Ok(None);
        }
        let child = self.child(ordinal)?;
        let (plan, domain) = child.partition_plan(demand)?;
        let mut row_placement = child.row_placement;
        row_placement.resolve(&plan, domain, self.selection.is_some())?;
        Ok(Some((row_placement.delivery_row_range(), plan)))
    }
}

/// Valid for the duration of one claim. No format call under the frontier lock.
pub(crate) struct RunChild<'a> {
    run: &'a PartitionRun,
    pub physical_index: usize,
    pub parent_row_span: Option<RowSpan>,
    pub row_placement: RowPlacement,
}

impl RunChild<'_> {
    pub(crate) fn selection(
        &self,
        subtree_context: &mut SubtreeContext,
        satisfaction_by_slot: &mut SatisfactionBySlot,
    ) -> VortexResult<Option<super::SubtreeSelection>> {
        let Some(selection) = self.run.selection.as_ref() else {
            return Ok(None);
        };
        let span = self
            .parent_row_span
            .ok_or_else(|| vortex_err!("selected partition has no physical boundaries"))?;
        let (rows, origin) = match self.run.source {
            RunSource::ZoneSpans { .. } => {
                subtree_context.owner_span_start = Some(span.parent_row_range().start);
                (
                    selection.live_rows.intersect_range(span.parent_row_range()),
                    0,
                )
            }
            RunSource::Partitions(_) => {
                subtree_context.residual_aggregate_rows.descend(span);
                (
                    span.selection_to_local(&selection.live_rows),
                    span.parent_row_range().start,
                )
            }
        };
        for proof in satisfaction_by_slot {
            *proof = proof.slice_to_window(origin, span.parent_row_range().end, &rows);
        }
        Ok(Some(super::SubtreeSelection {
            live_rows: rows,
            has_opaque_deletes: selection.has_opaque_deletes,
        }))
    }

    pub(crate) fn partition_plan(
        &self,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<(Arc<Plan>, crate::RowDomain)> {
        match &self.run.source {
            RunSource::Partitions(seq) => {
                seq.discover_at(self.physical_index, self.parent_row_span, demand)
            }
            RunSource::ZoneSpans { owner, .. } => Ok((owner.clone(), owner.row_domain())),
        }
    }
}
