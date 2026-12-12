//! A cursor claims visit ordinals. Only this mapping translates them into
//! physical partition indices and (for reverse output) reflected row ranges.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::Mutex;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::visits::{Visits, ZoneHints};
use super::{Lease, Placement, RegionContext, SatisfactionVec, admission};
use crate::kernel::Cursor;
use crate::plan::{
    LazyNode, Plan, RowDomain, RowSequence, RowSet, RowSpan, ScanQuery, SeekGranularity,
};
use crate::scan::PriorityOrder;
use crate::scan::planner::regions::RegionStep;

#[derive(Debug)]
struct Selection {
    first_start: u64,
    live_rows: RowSet,
    has_opaque_deletes: bool,
}

/// Endpoints for one contiguous group of selected partitions. The difference
/// between these endpoints is the number of skipped physical ordinals.
#[derive(Clone, Copy, Debug)]
struct Group {
    visit_end: usize,
    physical_end: usize,
}

#[derive(Clone, Debug)]
enum VisitMap {
    Direct,
    Groups(Arc<[Group]>),
}

impl VisitMap {
    fn physical_index(&self, visit: usize) -> usize {
        match self {
            Self::Direct => visit,
            Self::Groups(groups) => {
                let group = groups[groups.partition_point(|g| g.visit_end <= visit)];
                group.physical_end - (group.visit_end - visit)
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
/// different orders. No visit waits for another visit to finish.
#[derive(Debug)]
struct RankedWindow {
    first: usize,
    physical: Vec<usize>,
    hints: Option<Arc<ZoneHints>>,
    tail: Range<usize>,
    remaining: AtomicUsize,
}

/// Shared multi-child run with a bisectable execution cursor.
#[derive(Debug)]
pub struct PartitionRun {
    pub cursor: Cursor,
    pub visit_count: usize,
    /// At least one child may need a discovery grant before expansion.
    pub is_lazy_parent: bool,
    pub owned: AtomicBool,
    pub(crate) satisfaction: SatisfactionVec,
    pub(super) source: Visits,
    /// Physical indices in forward visit order. Only priority scans and
    /// sparse masks need a map. Splitting a cursor shares the same map.
    visits: VisitMap,
    window: Option<Box<RankedWindow>>,
    selection: Option<Arc<Selection>>,
    pub(super) retained_evidence: RegionContext,
    pub(super) grant: Option<Arc<Mutex<admission::RunGrant>>>,
}

impl PartitionRun {
    pub(crate) fn for_plan(
        start: u64,
        plan: &Plan,
        reverse: bool,
        priority: Option<&PriorityOrder>,
    ) -> Option<Self> {
        let Plan::RowSequence(sequence) = plan else {
            return None;
        };
        (sequence.region_count() > 0).then(|| {
            Self::from_sequence(start, sequence, reverse, SeekGranularity::Row)
                .prioritized(priority)
        })
    }

    /// Bind traversal order without copying children or rebuilding their offsets.
    #[must_use]
    pub fn from_sequence(
        base_offset: u64,
        sequence: &RowSequence,
        reverse: bool,
        seek_granularity: SeekGranularity,
    ) -> Self {
        Self::new(
            base_offset,
            Visits::Children(sequence.clone()),
            reverse,
            seek_granularity,
        )
    }

    fn new(
        base_offset: u64,
        source: Visits,
        reverse: bool,
        seek_granularity: SeekGranularity,
    ) -> Self {
        let (count, domain, is_lazy_parent) = match &source {
            Visits::Children(seq) => {
                // Only children which can themselves require a grant need discovery
                // lanes. Descendant files are admitted when their own run is exposed.
                let directly = match seq {
                    RowSequence::Stored(children) => children.unopened_files() != 0,
                    RowSequence::OnDemand(source) => source.may_open_files(),
                };
                (seq.region_count(), seq.domain(), directly)
            }
            Visits::Spans { owner, bounds } => {
                (bounds.len(), RowDomain::Exact(owner.row_count()), false)
            }
        };
        Self {
            cursor: Cursor::new(0, count, seek_granularity),
            visit_count: count,
            is_lazy_parent,
            owned: AtomicBool::new(false),
            satisfaction: SatisfactionVec::new(),
            source,

            visits: VisitMap::Direct,
            window: None,
            selection: None,
            retained_evidence: RegionContext {
                placement: Placement::root(base_offset, domain, reverse),
                ..Default::default()
            },
            grant: None,
        }
    }

    /// A terminal owner can yield a visit at each useful boundary while
    /// retaining a single coordinate system. Without a score, decode once.
    pub(crate) fn ranked_spans(
        lease: &mut Lease,
        order: &PriorityOrder,
    ) -> VortexResult<Option<Self>> {
        let mut offered = lease.lease_evidence.hints.take();
        while let Some(hints) = offered {
            offered = hints.outer.clone();
            if !hints.describes(lease.plan.row_count()) || !lease.plan.has_exact_row_count() {
                continue;
            }
            let source = Visits::Spans {
                owner: lease.plan.clone(),
                bounds: hints.bounds.clone(),
            };
            let (run, _) = Self::new(0, source, false, SeekGranularity::Row)
                .at(lease.lease_evidence.placement)
                .with_selection(lease.live_rows.clone(), lease.has_opaque_deletes)?;
            let run = run.rank_window(Some(order), Some(hints), WindowStage::Initial);
            if run.ranked() {
                return Ok(Some(run));
            }
        }
        Ok(None)
    }

    pub(crate) fn bind_region(
        self,
        mut context: RegionContext,
        priority: Option<&PriorityOrder>,
    ) -> Self {
        let hints = context.hints.take();
        self.rank_window(priority, hints, WindowStage::Initial)
            .with_retained_evidence(context)
    }

    pub(crate) fn prioritized(self, priority: Option<&PriorityOrder>) -> Self {
        self.rank_window(priority, None, WindowStage::Initial)
    }

    fn rank_window(
        mut self,
        priority: Option<&PriorityOrder>,
        hints: Option<Arc<ZoneHints>>,
        stage: WindowStage,
    ) -> Self {
        let Some(order) = priority else { return self };
        let (first, end) = self.cursor.snapshot();
        if self.placement().reversed() || end - first <= 1 {
            return self;
        }
        let stop = end.min(first.saturating_add(PriorityOrder::WINDOW));
        let indices: Vec<_> = (first..stop)
            .map(|i| self.visits.physical_index(i))
            .collect();
        let mut offered = hints.as_deref();
        let mut projected = None;
        while let Some(h) = offered {
            if self.placement().count().is_some_and(|n| h.describes(n)) {
                projected = h.order(
                    order,
                    &self.source,
                    self.selection.as_ref().map(|s| &s.live_rows),
                    &indices,
                );
            }
            if projected.is_some() || matches!(self.source, Visits::Spans { .. }) {
                break;
            }
            offered = h.outer.as_deref();
        }
        let physical = if let Some(ranked) = projected {
            ranked
        } else if let Some(seq) = self.source.children() {
            // The next window may have useful bounds even if this one has none.
            match order.order_partitions(seq, indices.clone()) {
                Some(ranked) => ranked,
                None if hints.is_some() => indices,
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
            physical,
            hints,
            tail: stop..end,
            remaining: AtomicUsize::new(stop - first),
        }));
        self
    }

    pub(super) fn ranked(&self) -> bool {
        self.window.is_some()
    }

    pub(super) fn grant_count(&self) -> usize {
        self.cursor.remaining() + self.window.as_ref().map_or(0, |w| w.tail.len())
    }

    /// Called once per successful claim, outside the frontier lock while
    /// the scout is active. Keep masks, proofs and file grants across windows.
    pub(crate) fn successor(&self, priority: Option<&PriorityOrder>) -> Option<Self> {
        let window = self.window.as_ref()?;
        if window.tail.is_empty() || window.remaining.fetch_sub(1, Ordering::Relaxed) != 1 {
            return None;
        }
        let tail = Cursor::new(
            window.tail.start,
            window.tail.end,
            self.cursor.granularity(),
        );
        Some(
            self.split(tail)
                .rank_window(priority, window.hints.clone(), WindowStage::Successor),
        )
    }

    pub(super) fn split(&self, cursor: Cursor) -> Self {
        Self {
            window: None,
            cursor,
            owned: AtomicBool::new(true),
            source: self.source.clone(),
            visits: self.visits.clone(),
            selection: self.selection.clone(),
            satisfaction: self.satisfaction.clone(),
            retained_evidence: self.retained_evidence.clone(),
            grant: self.grant.clone(),
            ..*self
        }
    }

    pub(super) fn physical_index(&self, ordinal: usize) -> usize {
        if let Some(window) = &self.window {
            return window.physical[ordinal - window.first];
        }
        let index = if self.placement().reversed() {
            self.visit_count - 1 - ordinal
        } else {
            ordinal
        };
        self.visits.physical_index(index)
    }

    pub(crate) fn placement(&self) -> Placement {
        self.retained_evidence.placement
    }

    pub(crate) fn at(mut self, placement: Placement) -> Self {
        self.retained_evidence.placement = placement;
        self
    }

    /// Resolve endpoints only. Keep the most recent group inline so a
    /// contiguous mask does not allocate a map, even with many partitions.
    fn selected_groups(
        &self,
        rows: &RowSet,
        physical: Range<usize>,
    ) -> VortexResult<Option<Arc<[Group]>>> {
        if physical.len() <= 1 || !rows.needs_candidate_spans() {
            return Ok(None);
        }
        let mut groups = Vec::new();
        let mut current = Group {
            visit_end: 1,
            physical_end: physical.start + 1,
        };
        let mut row_end = self.source.partition_span(physical.start)?.rows().end;
        let locate = |row| {
            self.source
                .child_index_at_row(row)
                .ok_or_else(|| vortex_err!("no sequence child covers row {row}"))
        };
        rows.try_visit_candidate_spans(|span| -> VortexResult<()> {
            if span.end <= row_end {
                return Ok(());
            }
            let last = locate(span.end - 1)?;
            let next = self.source.partition_span(last)?.rows();
            let first = if span.start <= row_end {
                current.physical_end
            } else if next.contains(&span.start) {
                last
            } else {
                locate(span.start)?
            };
            if first < current.physical_end || first > last || !next.contains(&(span.end - 1)) {
                vortex_bail!("inconsistent partition lookup for {span:?}");
            }
            if first > current.physical_end {
                groups.push(current);
            }
            current.visit_end += last + 1 - first;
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
    /// boundary lookups. Sparse points can straddle billions of empty claims.
    pub(crate) fn with_selection(
        mut self,
        live_rows: RowSet,
        has_opaque_deletes: bool,
    ) -> VortexResult<(Self, Range<u64>)> {
        let total = self
            .placement()
            .count()
            .ok_or_else(|| vortex_err!("cannot address rows in estimated partitions"))?;
        let bounds = live_rows
            .bounds()
            .ok_or_else(|| vortex_err!("expected a nonempty sequence selection"))?;
        if bounds.end > total {
            vortex_bail!("selection exceeds sequence extent");
        }
        let locate = |row| {
            self.source
                .child_index_at_row(row)
                .ok_or_else(|| vortex_err!("no sequence child covers row {row}"))
        };
        let mut covered = 0..total;
        let mut physical = 0..self.visit_count;
        if bounds != covered || live_rows.needs_candidate_spans() {
            let first = locate(bounds.start)?;
            let last = if bounds.end - bounds.start == 1 {
                first
            } else {
                locate(bounds.end - 1)?
            };
            physical = first..last + 1;
            covered = self.source.partition_span(first)?.rows().start
                ..self.source.partition_span(last)?.rows().end;
        }
        let covered = self
            .placement()
            .child(Some(RowSpan::new(covered)))?
            .delivery();
        let range = if let Some(groups) = self.selected_groups(&live_rows, physical.clone())? {
            self.visit_count = groups[groups.len() - 1].visit_end;
            self.visits = VisitMap::Groups(groups);
            0..self.visit_count
        } else if self.placement().reversed() {
            self.visit_count - physical.end..self.visit_count - physical.start
        } else {
            physical
        };
        self.cursor = Cursor::new(range.start, range.end, self.cursor.granularity());
        self.selection = Some(Arc::new(Selection {
            first_start: covered.start,
            live_rows,
            has_opaque_deletes,
        }));
        Ok((self, covered))
    }

    /// Cached outside the frontier lock so prefix admission never calls a format.
    pub(super) fn first_start(&self) -> u64 {
        self.selection
            .as_ref()
            .map_or(self.placement().delivery().start, |s| s.first_start)
    }

    /// An ordered sparse claim retires the gap before its successor. This
    /// works across steals, since all cursors share the original visit map.
    pub(crate) fn gap_after(&self, ordinal: usize) -> Option<Range<u64>> {
        let VisitMap::Groups(groups) = &self.visits else {
            return None;
        };
        let boundary = if self.placement().reversed() {
            self.visit_count - 1 - ordinal
        } else {
            ordinal + 1
        };
        groups
            .binary_search_by_key(&boundary, |g| g.visit_end)
            .ok()?;
        let next = self.row_range(ordinal + 1)?;
        let end = self.row_range(ordinal)?.end;
        (end < next.start).then_some(end..next.start)
    }

    /// Resolve the ordinal and validate physical seams before inspecting
    /// proofs. Ranked windows retain their owner's physical coordinate system.
    pub(crate) fn child(&self, ordinal: usize) -> VortexResult<Child<'_>> {
        let physical = self.physical_index(ordinal);
        let (local, placement) = match &self.source {
            Visits::Children(sequence) => {
                let span = sequence.known_span(physical)?;
                (span, self.placement().child(span)?)
            }
            Visits::Spans { .. } => (
                Some(self.source.partition_span(physical)?),
                self.placement(),
            ),
        };
        Ok(Child {
            run: self,
            physical,
            local,
            placement,
        })
    }

    #[must_use]
    pub(crate) fn with_satisfaction(mut self, satisfaction: SatisfactionVec) -> Self {
        self.satisfaction = satisfaction;
        self
    }

    pub(in crate::scan) fn next_step(&self, visit: usize) -> RegionStep {
        match self.source.children() {
            None => RegionStep::Recheck,
            Some(RowSequence::Stored(children)) => RegionStep::for_plan(
                &children[self.physical_index(visit)],
                !self.retained_evidence.evidence.is_empty(),
            ),
            Some(RowSequence::OnDemand(_)) => RegionStep::Expand,
        }
    }

    /// Looking up a descriptor must not materialize a partition.
    /// A selected visit needs a lease, and must keep its selection until demand.
    pub(super) fn descriptor(&self, visit: usize) -> Option<(usize, Placement, Arc<dyn LazyNode>)> {
        if self.selection.is_some() {
            return None;
        }
        let physical = self.physical_index(visit);
        let sequence = self.source.children()?;
        let node = match sequence {
            RowSequence::Stored(children) => {
                let Plan::Lazy(node) = children[physical].as_ref() else {
                    return None;
                };
                Arc::clone(node)
            }
            RowSequence::OnDemand(source) => {
                let node = source.file_descriptor(physical)?;
                if node.dtype() != source.dtype() {
                    return None;
                }
                node
            }
        };
        node.discovery()?;
        // Validate the same seams as demand materialization. Leave an
        // invalid span unclaimed so only a required visit reports it.
        let span = sequence.known_span(physical).ok()?;
        let placement = self.placement().child(span).ok()?;
        Some((physical, placement, node))
    }

    /// Scheduling coordinates for a visit, or `None` if out of bounds.
    /// An unplaced visit can have an empty range and still produce rows.
    #[must_use]
    pub fn row_range(&self, ordinal: usize) -> Option<Range<u64>> {
        if ordinal >= self.visit_count
            || self
                .window
                .as_ref()
                .is_some_and(|w| ordinal < w.first || ordinal >= w.tail.start)
        {
            return None;
        }
        if self.placement().count().is_none() {
            return Some(0..0);
        }
        let range = self.source.scheduling_range(self.physical_index(ordinal));
        self.placement()
            .child(Some(RowSpan::new(range)))
            .ok()
            .map(Placement::delivery)
    }

    /// Only on-demand materialization needs a query binding.
    #[must_use]
    pub fn sequence_dtype(&self) -> Option<&DType> {
        match self.source.children()? {
            RowSequence::Stored(_) => None,
            RowSequence::OnDemand(source) => Some(source.dtype()),
        }
    }

    /// Materialize a child without binding execution state.
    pub fn materialize_child(
        &self,
        ordinal: usize,
        query: Option<&ScanQuery>,
    ) -> VortexResult<Option<(Range<u64>, Arc<Plan>)>> {
        if ordinal >= self.visit_count
            || self
                .window
                .as_ref()
                .is_some_and(|w| ordinal < w.first || ordinal >= w.tail.start)
        {
            return Ok(None);
        }
        let child = self.child(ordinal)?;
        let plan = child.materialize(query)?;
        let mut placement = child.placement;
        placement.resolve(&plan, self.selection.is_some())?;
        Ok(Some((placement.delivery(), plan)))
    }
}

/// Valid for the duration of one claim. No format call under the frontier lock.
pub(crate) struct Child<'a> {
    run: &'a PartitionRun,
    pub physical: usize,
    pub local: Option<RowSpan>,
    pub placement: Placement,
}

impl Child<'_> {
    pub(crate) fn selection(
        &self,
        context: &mut RegionContext,
        satisfaction: &mut SatisfactionVec,
    ) -> VortexResult<Option<super::Selection>> {
        let Some(selection) = self.run.selection.as_ref() else {
            return Ok(None);
        };
        let span = self
            .local
            .ok_or_else(|| vortex_err!("selected partition has no physical boundaries"))?;
        let (rows, origin) = match self.run.source {
            Visits::Spans { .. } => {
                context.visit_offset = span.rows().start;
                (selection.live_rows.intersect_range(span.rows()), 0)
            }
            Visits::Children(_) => {
                context.aggregates.descend(span);
                (
                    span.local_selection(&selection.live_rows),
                    span.rows().start,
                )
            }
        };
        for proof in satisfaction {
            *proof = proof.slice_to_window(origin, span.rows().end, &rows);
        }
        Ok(Some(super::Selection {
            rows,
            opaque: selection.has_opaque_deletes,
        }))
    }

    pub(crate) fn materialize(&self, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        match &self.run.source {
            Visits::Children(seq) => seq.discover_at(self.physical, self.local, query),
            Visits::Spans { owner, .. } => Ok(owner.clone()),
        }
    }
}
