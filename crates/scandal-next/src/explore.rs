//! Exploring: walks down the plan to the first candidate row and cuts batches there. Everything
//! after it stays in one remainder per level.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use crate::batch::Batch;
use crate::condition::ConditionId;
use crate::evidence::{Ask, Recheck, Seen, Visit, Wants};
use crate::known::{Ahead, Known, next_row};
use crate::ledger::Kind;
use crate::plan::{Children, Plan, Shape};
use crate::policy::{BATCH_BYTES, REGION_BATCHES};
use crate::reads::{Class, Waiter};
use crate::resolve::{Drive, Slot, cell_bytes};
use crate::scan::{Grant, Shared};

pub struct Explore {
    /// Not explored yet.
    pub rows: Range<u64>,
    /// Bytes of the next batch, once it is known not to fit the memory limit.
    pub need: usize,
    node: Node,
    rechecks: Vec<Arc<Recheck>>,
    deletes: Vec<(u64, Arc<Slot>)>,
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
            rechecks: vec![],
            deletes: vec![],
            epoch: 0,
        }
    }

    /// Cuts batches until the goal is met, within the bytes allowed. The first live task may exceed
    /// both for one batch.
    pub fn run(mut self, shared: &Shared, grant: Grant, head: bool, ctx: &mut ExecutionCtx) -> VortexResult<Explored> {
        let mut out = Explored::default();
        self.recheck(shared, ctx)?;
        while let Node::Tree { visit, known, refine } = &mut self.node {
            let Some(row) = next_row(&known.candidates, self.rows.start, self.rows.end) else { return Ok(out) };
            self.rows.start = row;
            let conditions = shared.open_conditions(known);
            let mut seen = Seen::default();
            let ask = Ask { conditions: &conditions, rows: known.candidates.len(), head, column: false };
            let open = visit.look(shared, &ask, &mut seen, ctx)?;
            if !seen.findings.is_empty() {
                let known = Arc::make_mut(known);
                seen.findings.iter().for_each(|finding| known.apply(finding));
            }
            self.rechecks.append(&mut seen.rechecks);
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
            if let Some(deletes) = &visit.plan.deletes {
                // A remainder visits its node again and already has them.
                let slot = shared.reads.cell(deletes.erase());
                if !self.deletes.iter().any(|(_, other)| Arc::ptr_eq(other, &slot)) {
                    self.deletes.push((visit.base, slot));
                }
            }
            if let Some(slot) = refine.take() {
                *visit = Visit::new(finer(&visit.plan, &slot)?, visit.base);
                continue;
            }
            match visit.plan.shape.as_ref().unwrap() {
                Shape::Leaf(_) => vortex_bail!("the root of a plan must be a struct"),
                Shape::Struct { fields } => {
                    let cursor = Cursor::new(fields, visit.base, known, self.rows.clone(), shared)?;
                    self.node = Node::Struct(cursor);
                }
                Shape::Concat { row_ends, children } => {
                    let (child, base) = child(&visit.plan, row_ends, children, visit.base, row)?;
                    let rows = row..(base + child.rows).min(self.rows.end);
                    if let Some(next) = next_row(&known.candidates, rows.end, self.rows.end) {
                        out.rest.push(Explore {
                            rows: next..self.rows.end,
                            need: 0,
                            node: Node::Tree { visit: visit.remainder(), known: Arc::clone(known), refine: None },
                            rechecks: self.rechecks.clone(),
                            deletes: self.deletes.clone(),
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
        while out.batches.is_empty() || out.batches.len() < REGION_BATCHES && out.bytes < grant.goal {
            let first = head && out.batches.is_empty();
            let left = if first { usize::MAX } else { grant.allowed.saturating_sub(out.bytes) };
            let cut = match cursor.cut(self.rows.clone(), left, &mut self.rechecks, shared, head, ctx) {
                // It comes up again after these batches, unless they are all that a limit needs.
                Err(_) if !out.batches.is_empty() => break,
                cut => cut?,
            };
            match cut {
                Cut::End => return Ok(out),
                Cut::Batch(known, rows, columns, bytes) => {
                    self.need = 0;
                    self.rows.start = rows.end;
                    self.rechecks.retain(|recheck| recheck.rows.end > rows.start);
                    let rechecks = self.rechecks.iter().filter(|recheck| recheck.rows.start < rows.end).cloned().collect();
                    out.bytes += bytes;
                    let batch = Batch::new(rows, known, columns, self.deletes.clone(), rechecks, self.epoch);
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

    fn recheck(&mut self, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let epoch = shared.epoch();
        if epoch == self.epoch {
            return Ok(());
        }
        self.epoch = epoch;
        for recheck in &self.rechecks {
            let excluded = recheck.excluded(shared, epoch, ctx)?;
            if excluded.is_empty() {
                continue;
            }
            match &mut self.node {
                Node::Tree { known, .. } => {
                    let known = Arc::make_mut(known);
                    known.candidates = known.candidates.difference(&excluded);
                }
                Node::Struct(cursor) => cursor.ahead.exclude(recheck.rows.clone(), &excluded),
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

/// The child that holds a root row, and where it starts.
fn child(plan: &Plan, row_ends: &[u64], children: &Children, base: u64, row: u64) -> VortexResult<(Arc<Plan>, u64)> {
    vortex_ensure!(row_ends.last().copied().unwrap_or(0) == plan.rows, "children do not cover their parent");
    let index = row_ends.partition_point(|&end| end <= row - base);
    let start = index.checked_sub(1).map_or(0, |prev| row_ends[prev]);
    let child = children.get(index)?;
    vortex_ensure!(child.rows == row_ends[index] - start, "child {index} has {} rows, not {}", child.rows, row_ends[index] - start);
    Ok((child, base + start))
}

/// Walks the demanded columns of one struct side by side.
struct Cursor { ahead: Ahead, conditions: Vec<ConditionId>, columns: Vec<Column> }

struct Column {
    field: usize,
    /// Nodes on the way down to the current leaf.
    path: Vec<(Visit, Option<Refine>)>,
    /// Leaves found and not yet wholly behind the last batch. They keep shared leaves alive.
    leaves: VecDeque<LeafRef>,
}

enum Refine { Wanted(Arc<Slot>), Declined }

#[derive(Clone)]
pub struct LeafRef { pub rows: Range<u64>, pub input_bytes: usize, pub slot: Arc<Slot> }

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
    fn new(fields: &Children, base: u64, known: &Known, rows: Range<u64>, shared: &Shared) -> VortexResult<Self> {
        // Filtered columns first, because their evidence decides what is wanted of the others.
        let filtered = |field: &FieldOrdinal| shared.conditions.iter().any(|condition| condition.fields().contains(field));
        let mut fields_in_order = shared.demanded.clone();
        fields_in_order.sort_by_key(|field| !filtered(field));
        let columns = fields_in_order.iter().map(|field| {
            let path = vec![(Visit::new(fields.get(field.0)?, base), None)];
            Ok(Column { field: field.0, path, leaves: VecDeque::new() })
        });
        Ok(Self {
            conditions: shared.open_conditions(known),
            columns: columns.collect::<VortexResult<_>>()?,
            ahead: Ahead::new(known.clone(), rows),
        })
    }

    /// Cuts at a leaf boundary, preferring one where all columns agree. Mutates nothing that a
    /// second call would miss, so `TooBig` and `Blocked` may be tried again.
    fn cut(
        &mut self,
        rows: Range<u64>,
        left: usize,
        rechecks: &mut Vec<Arc<Recheck>>,
        shared: &Shared,
        head: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Cut> {
        let Some(mut row) = self.ahead.next_row(rows.start) else { return Ok(Cut::End) };
        let mut start = row;
        let (mut taken, mut counted) = (0, row);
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
                    let ask = Ask { conditions: &self.conditions, rows: 0, head, column: true };
                    match column.descend(row, &mut self.ahead, ask, decide, rechecks, &mut wants, shared, ctx)? {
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
                    (start, counted) = (row, row);
                }
                continue;
            }
            if blocked {
                match best {
                    Some(_) => break,
                    None => return Ok(Cut::Blocked(wants)),
                }
            }
            let ends = || self.columns.iter().map(|column| column.end_at(row));
            let end = ends().min().unwrap_or(rows.end).min(rows.end);
            let agreed = ends().all(|other| other == end);
            taken += self.ahead.clip(counted..end).candidates.len();
            counted = end;
            let bytes: usize = self.columns.iter().flat_map(|column| &column.leaves).map(LeafRef::new_bytes).sum();
            let over = taken > target_rows && !shared.is_limited() || bytes > shared.batch_bytes.load(Relaxed).min(left);
            if over && best.is_some() {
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
            return self.cut(end..rows.end, left, rechecks, shared, head, ctx);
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
    fn new_bytes(&self) -> usize { if self.slot.is_reserved() { 0 } else { self.slot.weight() } }
}

impl Column {
    fn end_at(&self, row: u64) -> u64 {
        let index = self.leaves.partition_point(|leaf| leaf.rows.end <= row);
        self.leaves[index].rows.end
    }

    #[allow(clippy::too_many_arguments)]
    fn descend(
        &mut self,
        row: u64,
        ahead: &mut Ahead,
        ask: Ask,
        decide: bool,
        rechecks: &mut Vec<Arc<Recheck>>,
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
            let open = visit.look(shared, &Ask { rows, ..ask }, &mut seen, ctx)?;
            seen.findings.iter().for_each(|finding| ahead.apply(finding));
            rechecks.append(&mut seen.rechecks);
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
                        kept *= ask.conditions.iter().map(|id| 1.0 - shared.ledger.expected(*id, Kind::ColumnZones)).product::<f64>();
                    }
                    let bytes = Slot::leaf(&shared.reads, coarse.unwrap()).weight();
                    let saved = bytes as f64 * (1.0 - kept / visit.plan.rows as f64);
                    let mut cost = cell_bytes(&*cell.erase());
                    if cost > 0 && ask.head {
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
                    shared.ledger.leaf(self.field, slot.weight(), visit.plan.rows);
                    self.leaves.push_back(LeafRef { rows: visit.rows(), input_bytes: slot.weight(), slot });
                    return Ok(Descent::Found);
                }
                Some(Shape::Concat { row_ends, children }) => {
                    let (child, base) = child(&visit.plan, row_ends, children, visit.base, row)?;
                    self.path.push((Visit::new(child, base), None));
                }
                Some(Shape::Struct { .. }) => vortex_bail!("nested columns are not supported yet"),
                None => vortex_bail!("a plan with neither shape nor refinement"),
            }
        }
    }
}

impl Ahead {
    fn exclude(&mut self, rows: Range<u64>, excluded: &RowSet) {
        self.apply(&crate::known::Finding { rows, condition: ConditionId(u32::MAX), proven_false: excluded.clone(), proven_true: RowSet::default() });
    }
}
