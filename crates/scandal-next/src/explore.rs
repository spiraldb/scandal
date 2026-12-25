//! Exploring: walks down the plan to the first candidate row and cuts batches there. Everything
//! after it stays in one remainder per level.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use scandal::plan::FieldOrdinal;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use crate::batch::Batch;
use crate::condition::{Condition, ConditionId};
use crate::evidence::{Ask, Deletes, Later, Seen, Visit, Wants, cell_bytes};
use crate::known::{Ahead, Fact, Finding, Known, next_row};
use crate::ledger::Kind;
use crate::plan::{Children, Plan, Shape};
use crate::policy::{BATCH_BYTES, REGION_BATCHES, SPLIT_ROWS};
use crate::reads::{Class, Waiter};
use crate::resolve::{Drive, Slot};
use crate::scan::{Grant, Shared};

pub struct Explore {
    /// Not explored yet.
    pub rows: Range<u64>,
    /// Bytes of the next batch, once it is known not to fit the memory limit.
    pub need: usize,
    node: Node,
    later: Later,
    epoch: u64,
}

enum Node {
    /// Above the struct level. `known` is shared with the remainder.
    Tree { visit: Visit, known: Arc<Known>, refine: Option<Arc<Slot>> },
    Struct(Cursor),
}

/// What one step of exploring produced.
#[derive(Default)]
pub struct Explored {
    pub batches: Vec<Batch>,
    pub bytes: usize,
    /// Not claimed by anyone.
    pub rest: Vec<Explore>,
    pub waiting: Option<(Explore, Arc<Waiter>)>,
}

impl Explore {
    pub fn new(plan: Arc<Plan>) -> Self {
        let rows = 0..plan.rows;
        Self {
            node: Node::Tree { visit: Visit::new(plan, 0), known: Arc::new(Known::all(rows.clone())), refine: None },
            rows,
            need: 0,
            later: Later::default(),
            epoch: 0,
        }
    }

    /// Cuts batches until the goal is met, within the bytes allowed. The first live task may exceed
    /// both for one batch.
    pub fn run(mut self, shared: &Shared, grant: Grant, head: bool, ctx: &mut ExecutionCtx) -> VortexResult<Explored> {
        let mut out = Explored::default();
        self.narrow(shared, ctx)?;
        while let Node::Tree { visit, known, refine } = &mut self.node {
            let Some(row) = next_row(&known.candidates, self.rows.start, self.rows.end) else { return Ok(out) };
            self.rows.start = row;
            let mut seen = Seen::default();
            // The remainder comes here once for every child, so it must not look at all of its rows.
            let open = visit.is_open() || {
                let conditions = shared.open_conditions(known);
                let ask = Ask { conditions: &conditions, row, rows: known.candidates.len(), head, column: None, not_null: &|field| known.lacking(Fact::NotNull(field)).is_empty() };
                visit.look(shared, &ask, &mut seen, ctx)?
            };
            if !seen.findings.is_empty() {
                let known = Arc::make_mut(known);
                seen.findings.iter().for_each(|finding| known.apply(finding));
            }
            self.later.append(&mut seen.later);
            let Some(row) = next_row(&known.candidates, row, self.rows.end) else { return Ok(out) };
            self.rows.start = row;
            if visit.plan.shape.is_none() {
                let Some(cell) = &visit.plan.refine else { vortex_bail!("a plan with neither shape nor refinement") };
                let slot = refine.get_or_insert_with(|| shared.reads.cell(cell.erase()));
                if !slot.is_done() {
                    seen.wants.push((Arc::clone(slot), Class::Required));
                }
            }
            if !seen.wants.is_empty() {
                match shared.drive(&seen.wants, row)? {
                    Drive::Ready => continue,
                    Drive::Wait(waiter) => {
                        out.waiting = Some((self, waiter));
                        return Ok(out);
                    }
                }
            }
            debug_assert!(open);
            if let Some(slot) = refine.take() {
                *visit = Visit::new(finer(&visit.plan, &slot)?, visit.base);
                continue;
            }
            match visit.plan.shape.as_ref().unwrap() {
                Shape::Leaf(_) => vortex_bail!("the root of a plan must be a struct"),
                Shape::Struct { fields } => {
                    let cursor = Cursor::new(fields, visit.rows(), known, self.rows.clone(), shared)?;
                    self.node = Node::Struct(cursor);
                }
                Shape::Concat { .. } => {
                    let (child, start) = visit.plan.child(row - visit.base)?;
                    let base = visit.base + start;
                    let rows = row..(base + child.rows).min(self.rows.end);
                    if let Some(next) = next_row(&known.candidates, rows.end, self.rows.end) {
                        out.rest.push(Explore {
                            rows: next..self.rows.end,
                            need: 0,
                            node: Node::Tree { visit: visit.remainder(), known: Arc::clone(known), refine: None },
                            later: self.later.clone(),
                            epoch: self.epoch,
                        });
                    }
                    let known = Arc::new(known.clip(rows.clone()));
                    self.rows = rows;
                    self.node = Node::Tree { visit: Visit::new(child, base), known, refine: None };
                }
            }
        }
        let Node::Struct(cursor) = &mut self.node else { unreachable!("the loop ends at a struct") };
        // Past the goal, batches that only use leaves which are wanted already are still free.
        while out.batches.is_empty()
            || out.batches.len() < REGION_BATCHES && (out.bytes < grant.goal || cursor.is_free(self.rows.start))
        {
            let first = head && out.batches.is_empty();
            let left = if first { usize::MAX } else { grant.allowed.saturating_sub(out.bytes) };
            let cut = match cursor.cut(self.rows.clone(), left, &mut self.later, shared, head, ctx) {
                // It comes up again after these batches, unless they are all that a limit needs.
                Err(_) if !out.batches.is_empty() => break,
                cut => cut?,
            };
            match cut {
                Cut::End => return Ok(out),
                Cut::Batch(known, rows, columns, bytes) => {
                    self.need = 0;
                    self.rows.start = rows.end;
                    out.bytes += bytes;
                    let later = self.later.clip(&rows);
                    self.later.advance(rows.end);
                    let batch = Batch::new(rows, known, columns, later, self.epoch);
                    out.batches.push(batch);
                    if shared.enough(&out.batches) {
                        break;
                    }
                }
                Cut::TooBig(bytes) => {
                    self.need = bytes;
                    break;
                }
                Cut::Blocked(wants) => {
                    match shared.drive(&wants, self.rows.start)? {
                        Drive::Ready => continue,
                        // Batches were cut from the front, so the rest is a task of its own.
                        Drive::Wait(waiter) => out.waiting = Some((self, waiter)),
                    }
                    return Ok(out);
                }
            }
        }
        // An empty task would share its position with the next one.
        if let Some(next) = cursor.ahead.next_row(self.rows.start) {
            self.rows.start = next;
            out.rest.push(self);
        }
        Ok(out)
    }

    /// Applies what has come in, or changed, since the task last ran.
    fn narrow(&mut self, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let mut findings = vec![];
        let (here, away): (Vec<Deletes>, _) = std::mem::take(&mut self.later.deletes).into_iter().partition(|deletes| deletes.slot.is_done());
        self.later.deletes = away;
        for deletes in here {
            findings.push(Finding { rows: deletes.rows.clone(), excluded: deletes.within(&self.rows)?, proven: None });
        }
        let epoch = shared.epoch();
        if epoch != self.epoch {
            self.epoch = epoch;
            for recheck in &self.later.rechecks {
                findings.push(Finding { rows: recheck.rows.clone(), excluded: recheck.excluded(shared, epoch, ctx)?, proven: None });
            }
        }
        for finding in findings.iter().filter(|finding| !finding.excluded.is_empty()) {
            match &mut self.node {
                Node::Tree { known, .. } => Arc::make_mut(known).apply(finding),
                Node::Struct(cursor) => cursor.ahead.apply(finding),
            }
        }
        Ok(())
    }
}

fn finer(plan: &Plan, slot: &Slot) -> VortexResult<Arc<Plan>> {
    let finer = slot.typed::<Arc<Plan>>()?;
    vortex_ensure!(finer.rows == plan.rows, "refinement changed {} rows to {}", plan.rows, finer.rows);
    Ok(Arc::clone(&finer))
}

/// Walks the demanded columns of one struct side by side.
struct Cursor { ahead: Ahead, conditions: Vec<ConditionId>, columns: Vec<Column> }

struct Column {
    field: usize,
    /// Nodes on the way down to the current leaf.
    path: Vec<(Visit, Option<Refine>)>,
    /// Leaves found and not yet wholly behind the last batch. They keep shared leaves alive.
    leaves: VecDeque<LeafRef>,
    /// The cells that the last leaf to take new ones takes. Their bytes are part of its own.
    counted: Vec<usize>,
}

enum Refine { Wanted(Arc<Slot>), Declined }

#[derive(Clone)]
pub struct LeafRef {
    pub rows: Range<u64>,
    /// With the values it takes, unless an earlier leaf of the column counts them.
    pub input_bytes: usize,
    pub slot: Arc<Slot>,
}

/// Leaves of one column for one batch.
pub struct ColumnLeaves { pub field: usize, pub leaves: Vec<LeafRef> }

enum Cut {
    Batch(Known, Range<u64>, Vec<ColumnLeaves>, usize),
    TooBig(usize),
    Blocked(Wants),
    End,
}

enum Descent {
    Found,
    Blocked,
    /// The row has been ruled out.
    Excluded,
    /// The leaf can be read as it is, but evidence still on its way may favour refining it.
    Undecided,
}

impl Cursor {
    fn new(fields: &Children, span: Range<u64>, known: &Known, rows: Range<u64>, shared: &Shared) -> VortexResult<Self> {
        let conditions = shared.open_conditions(known);
        let filters: Vec<_> = conditions.iter().map(|id| shared.conditions.get(*id)).collect();
        let reads = |condition: &&Condition, field: &FieldOrdinal| condition.fields().contains(field);
        // A column that only a proven condition reads is not needed.
        let needed = |field: &FieldOrdinal| shared.projection.contains(field)
            || filters.iter().any(|condition| shared.must_run(condition.id()) && reads(condition, field));
        let mut demanded: Vec<_> = shared.demanded.iter().copied().filter(needed).collect();
        // Filtered columns first, because their evidence decides what is wanted of the others.
        demanded.sort_by_key(|field| !filters.iter().any(|condition| reads(condition, field)));
        let columns = demanded.iter().map(|field| {
            let plan = fields.get(field.0)?;
            vortex_ensure!(plan.rows == span.end - span.start, "field {} has {} rows, not {}", field.0, plan.rows, span.end - span.start);
            Ok(Column { field: field.0, path: vec![(Visit::new(plan, span.start), None)], leaves: VecDeque::new(), counted: vec![] })
        });
        Ok(Self { columns: columns.collect::<VortexResult<_>>()?, conditions, ahead: Ahead::new(known.clone(), rows) })
    }

    /// Whether a batch at `from` needs no leaf that is not wanted already.
    fn is_free(&self, from: u64) -> bool {
        self.ahead.next_row(from).is_some_and(|row| self.columns.iter().all(|column| {
            column.leaves.back().is_some_and(|leaf| leaf.rows.end > row) && column.leaf_at(row).slot.is_reserved()
        }))
    }

    /// Cuts at a leaf boundary, preferring one where all columns agree. Mutates nothing that a
    /// second call would miss, so `TooBig` and `Blocked` may be tried again.
    fn cut(
        &mut self,
        rows: Range<u64>,
        left: usize,
        later: &mut Later,
        shared: &Shared,
        head: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Cut> {
        let Some(mut row) = self.ahead.next_row(rows.start) else { return Ok(Cut::End) };
        let mut start = row;
        // Candidates and bytes covered so far, and what the leaves at the first row weigh. One leaf of
        // each column always fits, or columns whose leaves are out of step would leave slivers.
        let (mut taken, mut covered, mut least) = (0, 0.0, 0);
        // Bytes that no batch had wanted, and how far all of these have been counted.
        let (mut added, mut counted) = (0, None);
        // End, and whether every column has a boundary there.
        let mut best: Option<(u64, bool)> = None;
        let target_rows = shared.batch_rows();
        loop {
            let mut wants = vec![];
            let (mut blocked, mut excluded, mut undecided) = (false, false, false);
            for decide in [false, true] {
                for column in &mut self.columns {
                    if column.leaves.back().is_some_and(|leaf| leaf.rows.end > row) {
                        continue;
                    }
                    match column.descend(row, &mut self.ahead, &self.conditions, head, decide, later, &mut wants, shared, ctx)? {
                        Descent::Found => {}
                        Descent::Undecided => undecided = true,
                        Descent::Blocked => blocked = true,
                        Descent::Excluded => { excluded = true; break }
                    }
                }
                if excluded || blocked || !undecided {
                    break;
                }
            }
            if excluded {
                let Some(next) = self.ahead.next_row(row) else {
                    match best {
                        // Only excluded rows follow.
                        Some(_) => { best = Some((row, true)); break }
                        None => return Ok(Cut::End),
                    }
                };
                row = next;
                if best.is_none() {
                    start = row;
                }
                continue;
            }
            if blocked {
                match best {
                    Some(_) => break,
                    None => return Ok(Cut::Blocked(wants)),
                }
            }
            let leaves = || self.columns.iter().map(|column| column.leaf_at(row));
            let end = leaves().map(|leaf| leaf.rows.end).min().unwrap_or(rows.end).min(rows.end);
            let agreed = leaves().all(|leaf| leaf.rows.end == end);
            let from = counted.unwrap_or(start);
            taken += self.ahead.clip(from..end).candidates.len();
            for leaf in leaves() {
                if counted.is_none_or(|counted| leaf.rows.start >= counted) {
                    added += leaf.new_bytes();
                }
                let part = (end - leaf.rows.start.max(from)) as f64 / (leaf.rows.end - leaf.rows.start) as f64;
                covered += part * leaf.input_bytes as f64;
            }
            if counted.is_none() {
                least = leaves().map(|leaf| leaf.input_bytes).sum();
            }
            counted = Some(end);
            let over = taken > target_rows && !shared.is_limited()
                || covered > shared.batch_bytes.load(Relaxed).max(least) as f64
                || added > left;
            if over && best.is_some() {
                break;
            }
            let pieces = (taken / SPLIT_ROWS).max(covered as u64 / BATCH_BYTES as u64).min(taken);
            if best.is_none() && pieces > 1 {
                // The next cuts divide the rest alike. What the leaves need is read and opened once.
                best = Some((self.ahead.clip(start..end).split_at(taken.div_ceil(pieces), start..end), false));
                break;
            }
            if agreed || !best.is_some_and(|(_, agreed)| agreed) {
                best = Some((end, agreed));
            }
            // Under a limit the target is what is still missing, so stop once it is met.
            if over || shared.is_limited() && taken >= target_rows {
                break;
            }
            match self.ahead.next_row(end) {
                Some(next) => row = next,
                None => { best = Some((end, true)); break }
            }
        }
        let Some((end, _)) = best else { unreachable!("the loop ends with a cut") };
        let known = self.ahead.clip(start..end);
        if known.candidates.is_empty() {
            // Evidence found further on emptied it.
            return self.cut(end..rows.end, left, later, shared, head, ctx);
        }
        let columns: Vec<_> = self.columns.iter().map(|column| ColumnLeaves {
            field: column.field,
            leaves: column.leaves.iter().filter(|leaf| leaf.rows.start < end && known.candidates.overlaps_range(leaf.rows.clone())).cloned().collect(),
        }).collect();
        let bytes = columns.iter().flat_map(|column| &column.leaves).map(LeafRef::new_bytes).sum();
        if bytes > left {
            return Ok(Cut::TooBig(bytes));
        }
        columns.iter().flat_map(|column| &column.leaves).for_each(|leaf| leaf.slot.reserve());
        for column in &mut self.columns {
            while column.leaves.front().is_some_and(|leaf| leaf.rows.end <= end) {
                column.leaves.pop_front();
            }
        }
        self.ahead.advance(end);
        Ok(Cut::Batch(known, start..end, columns, bytes))
    }
}

impl LeafRef {
    fn new_bytes(&self) -> usize { if self.slot.is_reserved() { 0 } else { self.input_bytes } }
}

impl Column {
    fn leaf_at(&self, row: u64) -> &LeafRef {
        &self.leaves[self.leaves.partition_point(|leaf| leaf.rows.end <= row)]
    }

    #[allow(clippy::too_many_arguments)]
    fn descend(
        &mut self,
        row: u64,
        ahead: &mut Ahead,
        conditions: &[ConditionId],
        head: bool,
        decide: bool,
        later: &mut Later,
        wants: &mut Wants,
        shared: &Shared,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Descent> {
        while self.path.len() > 1 && self.path.last().is_some_and(|(visit, _)| visit.end() <= row) {
            self.path.pop();
        }
        loop {
            let (visit, refine) = self.path.last_mut().unwrap();
            let rows = visit.end() - row;
            let mut seen = Seen::default();
            let span = visit.rows();
            let not_null = |field| ahead.clip(span.clone()).lacking(Fact::NotNull(field)).is_empty();
            let ask = Ask { conditions, row, rows, head, column: Some(FieldOrdinal(self.field)), not_null: &not_null };
            let open = visit.look(shared, &ask, &mut seen, ctx)?;
            seen.findings.iter().for_each(|finding| ahead.apply(finding));
            later.append(&mut seen.later);
            if ahead.next_row(row) != Some(row) {
                return Ok(Descent::Excluded);
            }
            let coarse = match &visit.plan.shape { Some(Shape::Leaf(leaf)) => Some(leaf), _ => None };
            if refine.is_none() && let Some(cell) = &visit.plan.refine && (coarse.is_some() || visit.plan.shape.is_none()) {
                // Evidence inside a leaf is only of use once the leaf is refined, so both are
                // read in one wave.
                let wanted = coarse.is_none() || !open || {
                    let span = row.max(visit.base)..visit.end();
                    let mut kept = shared.expect_rows(ahead.clip(span).candidates.len()) as f64;
                    if !wants.is_empty() {
                        kept *= conditions.iter().map(|id| 1.0 - shared.ledger.expected(*id, Kind::ColumnZones)).product::<f64>();
                    }
                    let bytes = Slot::leaf(&shared.reads, coarse.unwrap()).weight();
                    let saved = bytes as f64 * (1.0 - kept / visit.plan.rows as f64);
                    let mut cost = cell_bytes(&*cell.erase(), &[]);
                    if cost > 0 && head {
                        cost += shared.round_trip_bytes();
                    }
                    saved > cost as f64 || cost == 0 && bytes > BATCH_BYTES
                };
                if !wanted && !decide {
                    return Ok(Descent::Undecided);
                }
                *refine = Some(if wanted { Refine::Wanted(shared.reads.cell(cell.erase())) } else { Refine::Declined });
            }
            if let Some(Refine::Wanted(slot)) = refine {
                if !slot.is_done() {
                    let class = if coarse.is_some() { Class::Evidence } else { Class::Required };
                    seen.wants.push((Arc::clone(slot), class));
                } else if open {
                    match finer(&visit.plan, slot) {
                        Ok(plan) => {
                            (*visit, *refine) = (Visit::new(plan, visit.base), None);
                            continue;
                        }
                        // The leaf can be read as it is.
                        Err(_) if coarse.is_some() => *refine = Some(Refine::Declined),
                        Err(error) => return Err(error),
                    }
                }
            }
            if !seen.wants.is_empty() || !open {
                wants.append(&mut seen.wants);
                return Ok(Descent::Blocked);
            }
            match &visit.plan.shape {
                Some(Shape::Leaf(leaf)) => {
                    let slot = Slot::leaf(&shared.reads, leaf);
                    let before = self.counted.len();
                    let input_bytes = slot.weight() + slot.value_bytes(&mut self.counted);
                    if self.counted.len() > before {
                        self.counted.drain(..before);
                    }
                    shared.ledger.leaf(self.field, input_bytes, visit.plan.rows);
                    self.leaves.push_back(LeafRef { rows: visit.rows(), input_bytes, slot });
                    return Ok(Descent::Found);
                }
                Some(Shape::Concat { .. }) => {
                    let (child, start) = visit.plan.child(row - visit.base)?;
                    let child = Visit::new(child, visit.base + start);
                    self.path.push((child, None));
                }
                Some(Shape::Struct { .. }) => vortex_bail!("nested columns are not supported yet"),
                None => vortex_bail!("a plan with neither shape nor refinement"),
            }
        }
    }
}
