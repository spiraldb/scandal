//! A cursor claims visit ordinals. Only this mapping translates them into
//! physical partition indices and (for reverse output) reflected row ranges.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::Mutex;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{RegionContext, SatisfactionVec, admission};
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

/// One immutable permutation shared by peers. The final claim exposes
/// the next window even when discovery visits ready and unopened files in
/// different orders. No visit waits for another visit to finish.
#[derive(Debug)]
struct RankedWindow {
    first: usize,
    physical: Vec<usize>,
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
    pub(super) sequence: RowSequence,
    domain: RowDomain,
    base_offset: u64,
    reverse: bool,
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
        (sequence.region_count() > 1).then(|| {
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
        let count = sequence.region_count();
        Self {
            cursor: Cursor::new(0, count, seek_granularity),
            visit_count: count,
            is_lazy_parent: sequence.may_open_files(),
            owned: AtomicBool::new(false),
            satisfaction: SatisfactionVec::new(),
            sequence: sequence.clone(),
            domain: sequence.domain(),
            base_offset,
            reverse,
            visits: VisitMap::Direct,
            window: None,
            selection: None,
            retained_evidence: RegionContext::default(),
            grant: None,
        }
    }

    pub(crate) fn prioritized(mut self, priority: Option<&PriorityOrder>) -> Self {
        let Some(order) = priority else { return self };
        let (first, end) = self.cursor.snapshot();
        if self.reverse || end - first <= 1 {
            return self;
        }
        let stop = end.min(first.saturating_add(PriorityOrder::WINDOW));
        let indices = (first..stop)
            .map(|i| self.visits.physical_index(i))
            .collect();
        let Some(physical) = order.order_partitions(&self.sequence, indices) else {
            return self;
        };
        self.cursor = Cursor::new(first, stop, self.cursor.granularity());
        self.window = Some(Box::new(RankedWindow {
            first,
            physical,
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
        Some(self.split(tail).prioritized(priority))
    }

    pub(super) fn split(&self, cursor: Cursor) -> Self {
        Self {
            window: None,
            cursor,
            owned: AtomicBool::new(true),
            sequence: self.sequence.clone(),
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
        let index = if self.reverse {
            self.visit_count - 1 - ordinal
        } else {
            ordinal
        };
        self.visits.physical_index(index)
    }

    fn global_range(&self, mut span: RowSpan) -> Range<u64> {
        if self.reverse {
            span = span.reversed(self.domain.estimate());
        }
        let rows = span.rows();
        self.base_offset.saturating_add(rows.start)..self.base_offset.saturating_add(rows.end)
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
        let mut row_end = self.sequence.partition_span(physical.start)?.rows().end;
        let locate = |row| {
            self.sequence
                .child_index_at_row(row)
                .ok_or_else(|| vortex_err!("no sequence child covers row {row}"))
        };
        rows.try_visit_candidate_spans(|span| -> VortexResult<()> {
            if span.end <= row_end {
                return Ok(());
            }
            let last = locate(span.end - 1)?;
            let next = self.sequence.partition_span(last)?.rows();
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
            .domain
            .exact_count()
            .ok_or_else(|| vortex_err!("cannot address rows in estimated partitions"))?;
        let bounds = live_rows
            .bounds()
            .ok_or_else(|| vortex_err!("expected a nonempty sequence selection"))?;
        if bounds.end > total {
            vortex_bail!("selection exceeds sequence extent");
        }
        let locate = |row| {
            self.sequence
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
            covered = self.sequence.partition_span(first)?.rows().start
                ..self.sequence.partition_span(last)?.rows().end;
        }
        let covered = self.global_range(RowSpan::new(covered));
        let range = if let Some(groups) = self.selected_groups(&live_rows, physical.clone())? {
            self.visit_count = groups[groups.len() - 1].visit_end;
            self.visits = VisitMap::Groups(groups);
            0..self.visit_count
        } else if self.reverse {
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
            .map_or(self.base_offset, |s| s.first_start)
    }

    /// An ordered sparse claim retires the gap before its successor. This
    /// works across steals, since all cursors share the original visit map.
    pub(crate) fn gap_after(&self, ordinal: usize) -> Option<Range<u64>> {
        let VisitMap::Groups(groups) = &self.visits else {
            return None;
        };
        let boundary = if self.reverse {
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

    /// Selection and proofs are always in physical coordinates, even in reverse.
    pub(crate) fn child_selection(
        &self,
        ordinal: usize,
    ) -> VortexResult<Option<(Range<u64>, RowSet, bool)>> {
        let Some(selection) = &self.selection else {
            return Ok(None);
        };
        let span = self.sequence.partition_span(self.physical_index(ordinal))?;
        Ok(Some((
            span.rows(),
            span.local_selection(&selection.live_rows),
            selection.has_opaque_deletes,
        )))
    }

    #[must_use]
    pub(crate) fn with_satisfaction(mut self, satisfaction: SatisfactionVec) -> Self {
        self.satisfaction = satisfaction;
        self
    }

    pub(in crate::scan) fn next_step(&self, visit: usize) -> RegionStep {
        match &self.sequence {
            RowSequence::Stored(children) => RegionStep::for_plan(
                &children[self.physical_index(visit)],
                !self.retained_evidence.evidence.is_empty(),
            ),
            RowSequence::OnDemand(_) => RegionStep::Expand,
        }
    }

    /// Do not call materialize(None): that can already apply a compiled query.
    /// A selected visit needs a lease, and must keep its selection until demand.
    pub(super) fn descriptor(&self, visit: usize) -> Option<(Range<u64>, Arc<dyn LazyNode>)> {
        if self.selection.is_some() {
            return None;
        }
        let physical = self.physical_index(visit);
        let node = match &self.sequence {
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
        let rows = self
            .sequence
            .known_span(physical)
            .ok()?
            .map_or(0..node.row_count(), |span| self.global_range(span));
        Some((rows, node))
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
        if self.domain.exact_count().is_none() {
            return Some(0..0);
        }
        let range = self.sequence.scheduling_range(self.physical_index(ordinal));
        Some(self.global_range(RowSpan::new(range)))
    }

    /// Only on-demand materialization needs a query binding.
    #[must_use]
    pub fn sequence_dtype(&self) -> Option<&DType> {
        match &self.sequence {
            RowSequence::Stored(_) => None,
            RowSequence::OnDemand(source) => Some(source.dtype()),
        }
    }

    /// Materialize a claimed child while preserving the physical query coordinates.
    pub fn materialize_child(
        &self,
        ordinal: usize,
        query: Option<&ScanQuery>,
    ) -> VortexResult<Option<(Range<u64>, Arc<Plan>)>> {
        let Some(range) = self.row_range(ordinal) else {
            return Ok(None);
        };
        let index = self.physical_index(ordinal);
        let child = if self.selection.is_some() {
            self.sequence.materialize(index, query)?
        } else {
            self.sequence.discover(index, query)?
        };
        Ok(Some((self.domain.visit_range(range, &child), child)))
    }
}

impl RowDomain {
    /// A placed visit retains its span even when pruning removes every row.
    /// Without parent positions each child starts a fresh coordinate system.
    /// Lazy children may still have an estimate here, replaced on expansion.
    pub(in crate::scan) fn visit_range(self, scheduled: Range<u64>, child: &Plan) -> Range<u64> {
        if self.exact_count().is_some() {
            scheduled
        } else {
            0..child.row_count()
        }
    }
}
