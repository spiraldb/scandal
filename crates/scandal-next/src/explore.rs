//! Exploring: walks down the plan to the first candidate row and cuts batches there. Everything
//! after it stays in one remainder per level.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::{Arc, OnceLock};
use std::sync::atomic::Ordering::Relaxed;

use scandal::kernel::RowSet;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail};

use crate::batch::Batch;
use crate::condition::{Condition, ConditionId};
use crate::evidence::{Ask, Deletes, Later, Place, Seen, Visit, Wants};
use crate::fields::Path;
use crate::known::{Ahead, Finding, Known, next_row};
use crate::ledger::Kind;
use crate::plan::{ColumnPlan, Plan, Shape};
use crate::policy::{BATCH_BYTES, REGION_BATCHES, SPLIT_ROWS, STEP_REGIONS};
use crate::reads::{Class, Waiter};
use crate::resolve::{Drive, Request, Slot, Until, Holds};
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
    Tree { visit: Visit, known: Arc<Known>, refine: Option<Request> },
    Struct(Cursor),
}

/// What batches add to what others need already.
#[derive(Clone, Copy, Default)]
struct Size {
    rows: u64,
    /// These need memory.
    bytes: usize,
    /// The part of the bytes that has to be read.
    away: usize,
    /// The part of the bytes that the first stage needs. The others are only read for rows that survive it.
    first: usize,
}

impl Size {
    fn add(&mut self, other: Self) { *self = Self { rows: self.rows + other.rows, bytes: self.bytes + other.bytes, away: self.away + other.away, first: self.first + other.first } }
}

/// What one step of exploring produced.
#[derive(Default)]
pub struct Explored {
    pub batches: Vec<Batch>,
    all: Size,
    last: Size,
    found: Vec<(usize, (usize, u64))>,
    /// Not claimed by anyone.
    pub rest: Vec<Explore>,
    pub waiting: Option<(Explore, Arc<Waiter>)>,
}

impl Explore {
    pub fn unopened(&self) -> bool {
        matches!(self.node, Node::Tree { refine: Some(_), .. })
    }

    pub fn new(plan: Arc<Plan>) -> Self {
        let rows = 0..plan.rows();
        Self {
            node: Node::Tree { visit: Visit::new(plan, 0, 0, &None), known: Arc::new(Known::all(rows.clone())), refine: None },
            rows,
            need: 0,
            later: Later::default(),
            epoch: 0,
        }
    }

    /// The same rows once more, if they are what is left of a node that has been opened.
    fn again(&self, rows: Range<u64>) -> Option<Self> {
        match &self.node {
            Node::Tree { visit, known, refine: None } if visit.is_open() => Some(Self {
                rows,
                need: 0,
                node: Node::Tree { visit: visit.remainder(), known: Arc::clone(known), refine: None },
                later: self.later.clone(),
                epoch: self.epoch,
            }),
            _ => None,
        }
    }

    /// Keeps the first children with this many rows, and leaves the others to whoever explores next.
    /// Cheap enough for the scan lock.
    pub fn split(&mut self, rows: u64) -> Option<Self> {
        let Node::Tree { visit, known, .. } = &self.node else { return None };
        let Shape::Concat { row_ends, .. } = visit.plan.shape() else { return None };
        let enough = (self.rows.start - visit.base).saturating_add(rows);
        let end = visit.base + row_ends.get(row_ends.partition_point(|&end| end < enough))?;
        let next = next_row(&known.candidates, end, self.rows.end)?;
        let rest = self.again(next..self.rows.end)?;
        self.rows.end = end;
        Some(rest)
    }

    /// Cuts the batches of one region, or one batch from several small ones.
    pub fn run(self, shared: &Shared, grant: Grant, head: bool, ctx: &mut ExecutionCtx) -> VortexResult<Explored> {
        let mut out = Explored::default();
        let mut used_up = self.region(shared, grant, head, ctx, &mut out)?;
        for _ in 1..STEP_REGIONS {
            let full = out.all.away >= grant.goal || !shared.joins(out.all.rows + 1, out.all.bytes, 0) || shared.enough(&out.batches);
            if !used_up || full {
                break;
            }
            // Keep the opened parent in place until its child succeeds. A failed child
            // can be retried at the same position after delivering earlier batches.
            let (rows, rests) = (out.all.rows, out.rest.len());
            let Some(parent) = out.rest.last_mut() else { break };
            let child = match parent.narrow(shared, ctx).and_then(|_| parent.child()) {
                Err(_) if rows > 0 => break,
                result => result?,
            };
            let Some(child) = child else {
                out.rest.pop();
                continue;
            };
            let end = child.rows.end;
            used_up = match child.region(shared, grant, head && out.batches.is_empty(), ctx, &mut out) {
                Err(_) if rows > 0 && out.all.rows == rows => {
                    out.rest.truncate(rests);
                    break;
                }
                result => result?,
            };
            // A parked child owns only its own rows. Publish the following siblings
            // separately, even if this child did not make a batch.
            let parent = &mut out.rest[rests - 1];
            if !parent.advance(end) {
                out.rest.remove(rests - 1);
            }
        }
        out.flush(shared);
        Ok(out)
    }

    /// Next surviving child of an opened concat.
    fn child(&self) -> VortexResult<Option<Self>> {
        let Node::Tree { visit, known, .. } = &self.node else { unreachable!("opened concat") };
        let Some(row) = next_row(&known.candidates, self.rows.start, self.rows.end) else { return Ok(None) };
        let child = visit.child(row)?;
        let rows = row..child.end().min(self.rows.end);
        let known = Arc::new(known.clip(rows.clone()));
        let node = Node::Tree { visit: child, known, refine: None };
        Ok(Some(Self { rows, need: 0, node, later: self.later.clone(), epoch: self.epoch }))
    }

    fn advance(&mut self, end: u64) -> bool {
        let Node::Tree { known, .. } = &self.node else { unreachable!("opened concat") };
        let Some(next) = next_row(&known.candidates, end, self.rows.end) else { return false };
        self.rows.start = next;
        true
    }

    /// Cuts batches until the goal is met, within the bytes allowed. The first live task may exceed
    /// both for one batch. Returns whether nothing is left of its rows, apart from what went to
    /// `out.rest` on the way down.
    fn region(mut self, shared: &Shared, grant: Grant, head: bool, ctx: &mut ExecutionCtx, out: &mut Explored) -> VortexResult<bool> {
        self.narrow(shared, ctx)?;
        while let Node::Tree { visit, known, refine } = &mut self.node {
            let Some(row) = next_row(&known.candidates, self.rows.start, self.rows.end) else { return Ok(true) };
            self.rows.start = row;
            let mut seen = Seen::default();
            // The remainder comes here once for every child, so it must not look at all of its rows.
            let open = visit.is_open() || {
                let conditions = shared.open_conditions(known);
                let ask = Ask { conditions: &conditions, rows: known.candidates.len(), head, column: None, lacking: &|fact| known.lacking(&fact) };
                visit.look(shared, &ask, &mut seen, ctx)?
            };
            if !seen.findings.is_empty() {
                let known = Arc::make_mut(known);
                seen.findings.iter().for_each(|finding| known.apply(finding));
            }
            self.later.append(&mut seen.later);
            let Some(row) = next_row(&known.candidates, row, self.rows.end) else { return Ok(true) };
            self.rows.start = row;
            if let Shape::Unopened(cell) = visit.plan.shape() {
                let slot = refine.get_or_insert_with(|| visit.slot(&cell.erase(), shared));
                if slot.is_done() {
                    slot.value()?;
                } else {
                    seen.wants.slots.push((Arc::clone(slot), Class::Required));
                }
            }
            if !seen.wants.slots.is_empty() {
                match drive(&seen.wants, row, shared)? {
                    Drive::Ready => continue,
                    Drive::Wait(waiter) => {
                        out.waiting = Some((self, waiter));
                        return Ok(false);
                    }
                }
            }
            debug_assert!(open);
            if let Some(slot) = refine.take() {
                let finer = visit.refined(&slot)?;
                if shared.is_limited() && !matches!(finer.plan.shape(), Shape::Unopened(_)) {
                    shared.ledger.opened(finer.plan.rows());
                }
                if finer.plan.rows() < visit.plan.rows() {
                    // The other addresses hold no rows.
                    self.rows.end = self.rows.end.min(finer.end());
                    *known = Arc::new(known.clip(finer.rows()));
                }
                *visit = finer;
                continue;
            }
            match visit.plan.shape() {
                Shape::Unopened(_) => unreachable!("refined above"),
                Shape::Packed(_) | Shape::Dict { .. } | Shape::Leaf(..) => vortex_bail!("the root of a plan must be a struct"),
                Shape::Struct { .. } => {
                    if !shared.query.measures.is_empty() && self.later.deletes.is_empty() {
                        visit.answers(Arc::make_mut(known), shared);
                    }
                    let cursor = Cursor::new(visit, known, self.rows.clone(), shared)?;
                    self.node = Node::Struct(cursor);
                }
                Shape::Concat { .. } => {
                    let Some(child) = self.child()? else { return Ok(true) };
                    if self.advance(child.rows.end) {
                        out.rest.push(self);
                    }
                    self = child;
                }
            }
        }
        let Node::Struct(cursor) = &mut self.node else { unreachable!("the loop ends at a struct") };
        // The first may join the last one of the region before.
        let mut joins = !out.batches.is_empty();
        // Past the goal, batches that only use leaves which are wanted already are still free.
        while out.batches.is_empty()
            || out.batches.len() < REGION_BATCHES && (out.all.away < grant.goal || cursor.is_free(self.rows.start))
        {
            let first = head && out.batches.is_empty();
            let left = if first { usize::MAX } else { grant.allowed.saturating_sub(out.all.first) };
            let cut = match cursor.cut(self.rows.clone(), left, &mut self.later, shared, head, ctx) {
                // It comes up again after these batches, unless they are all that a limit needs.
                Err(_) if !out.batches.is_empty() => break,
                cut => cut?,
            };
            match cut {
                Cut::End => return Ok(true),
                Cut::Batch(known, rows, size) => {
                    self.need = 0;
                    self.rows.start = rows.end;
                    let later = self.later.clip(&rows);
                    self.later.advance(rows.end);
                    let mut both = out.last;
                    both.add(size);
                    let join = joins && shared.joins(both.rows, both.bytes, both.away);
                    let before = out.batches.len();
                    let fields = cursor.columns.iter().filter(|column| !column.leaves.is_empty()).map(|column| column.field);
                    if !out.found.iter().map(|entry| entry.0).eq(fields.clone()) {
                        out.flush(shared);
                        out.found.extend(fields.clone().map(|field| (field, (0, 0))));
                    }
                    let (columns, candidates) = Batch::build(&mut out.batches, join, rows, known, later, self.epoch, fields);
                    for ((column, dest), (_, sum)) in cursor.columns.iter_mut().filter(|column| !column.leaves.is_empty()).zip(columns).zip(&mut out.found) {
                        column.take(self.rows.start, candidates, &mut dest.leaves);
                        let found = std::mem::take(&mut column.found);
                        sum.0 += found.0;
                        sum.1 += found.1;
                    }
                    out.last = if before == out.batches.len() { both } else { size };
                    out.all.add(size);
                    if !shared.query.conditions.is_empty() { out.flush(shared) }
                    joins = false;
                    if shared.enough(&out.batches) {
                        break;
                    }
                }
                Cut::TooBig(bytes) => {
                    self.need = bytes;
                    break;
                }
                Cut::Blocked(wants) => {
                    match drive(&wants, self.rows.start, shared)? {
                        Drive::Ready => continue,
                        // Batches were cut from the front, so the rest is a task of its own.
                        Drive::Wait(waiter) => out.waiting = Some((self, waiter)),
                    }
                    return Ok(false);
                }
            }
        }
        // An empty task would share its position with the next one.
        let Some(next) = cursor.ahead.next_row(self.rows.start) else { return Ok(true) };
        self.rows.start = next;
        // Parts for others to explore meanwhile. Not under the scan lock, because it looks at the plan.
        out.flush(shared);
        for _ in 0..shared.divides() {
            let Some(rest) = self.divide(shared.region_rows(grant.goal), shared) else { break };
            out.rest.push(std::mem::replace(&mut self, rest));
        }
        out.rest.push(self);
        Ok(false)
    }

    /// Keeps about this many rows of a struct and returns the others.
    fn divide(&mut self, rows: u64, shared: &Shared) -> Option<Self> {
        let Node::Struct(cursor) = &mut self.node else { return None };
        let (cut, rest) = cursor.divide(&self.rows, rows, shared)?;
        let rows = cut..std::mem::replace(&mut self.rows.end, cut);
        let mut later = self.later.clone();
        later.advance(cut);
        self.later = self.later.clip(&self.rows);
        Some(Self { rows, need: 0, node: Node::Struct(rest), later, epoch: self.epoch })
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

impl Explored {
    pub fn bytes(&self) -> (usize, usize) { (self.all.bytes, self.all.away) }

    fn flush(&mut self, shared: &Shared) {
        if !self.found.is_empty() { shared.ledger.leaves(self.found.drain(..)) }
    }
}

fn drive(wants: &Wants, at: u64, shared: &Shared) -> VortexResult<Drive> {
    let until = if wants.evidence { Until::First } else { Until::Done };
    shared.drive(wants.slots.iter().map(|(slot, class)| (slot, *class)), at, until)
}

/// Walks the demanded columns of one struct side by side.
struct Cursor { ahead: Ahead, conditions: Vec<ConditionId>, columns: Vec<Column> }

struct Column {
    /// Its position in `Shared::columns`.
    field: usize,
    /// Nodes on the way down to the current leaf.
    path: Vec<(Visit<false>, Option<Refine>)>,
    /// Children that the search for a cut has built ahead of the walk, and their parents.
    early: Vec<(Place, Visit<false>)>,
    /// Leaves found and not yet wholly behind the last batch. They keep shared leaves alive.
    leaves: VecDeque<LeafRef>,
    /// The leaf that goes on past the end of the cursor, if whoever explores there uses it too.
    last: Option<LeafRef>,
    /// The cells that the last leaf to take new ones takes. Their bytes are part of its own.
    counted: Vec<usize>,
    /// Bytes and rows of the leaves that the ledger has not been told of.
    found: (usize, u64),
}

#[derive(Clone)]
enum Refine { Wanted(Request), Declined }

#[derive(Clone)]
pub struct LeafRef {
    pub rows: Range<u64>,
    /// With the values it takes, unless an earlier leaf of the column counts them.
    pub input_bytes: usize,
    /// The part of these that the host does not have in memory.
    pub away: usize,
    pub slot: Request,
    pub dictionaries: Vec<Request>,
    pub packed: Option<Arc<Packed>>,
}

/// Cuts share the page slots, including the charge for the original bytes.
pub struct Packed {
    plan: Arc<ColumnPlan>,
    above: Option<Arc<Holds>>,
    pages: OnceLock<VortexResult<Vec<LeafRef>>>,
}

impl Packed {
    pub fn pages(&self, leaf: &LeafRef, shared: &Shared) -> VortexResult<&[LeafRef]> {
        self.pages.get_or_init(|| {
            let plan = self.plan.refined(leaf.slot.typed::<Arc<ColumnPlan>>()?.as_ref().clone())?;
            let holds = Arc::new(Holds::nested(self.above.clone()));
            holds.hold(&leaf.slot);
            let mut out = vec![];
            Self::collect(plan, leaf.rows.start, &holds, leaf.dictionaries.clone(), shared, &mut out)?;
            Ok(out)
        }).as_deref().map_err(Clone::clone)
    }

    fn collect(plan: Arc<ColumnPlan>, base: u64, holds: &Arc<Holds>, dictionaries: Vec<Request>, shared: &Shared, out: &mut Vec<LeafRef>) -> VortexResult<()> {
        match plan.shape() {
            Shape::Concat { row_ends, .. } => {
                for (i, end) in row_ends.iter().enumerate() {
                    let child = plan.get(i)?;
                    let at = base + end - child.rows();
                    Self::collect(child, at, holds, dictionaries.clone(), shared, out)?;
                }
            }
            Shape::Dict { codes, values } => {
                let mut dictionaries = dictionaries;
                dictionaries.insert(0, shared.reads.cell(&values.entries().erase()));
                Self::collect(codes.clone(), base, holds, dictionaries, shared, out)?;
            }
            Shape::Leaf(..) => {
                let (slot, away) = Slot::leaf(&shared.reads, &plan, Some(holds.clone()), shared.memory);
                out.push(LeafRef { rows: base..base + plan.rows(), input_bytes: 0, away, slot, dictionaries, packed: None });
            }
            _ => vortex_bail!("expected pages inside a packed column"),
        }
        Ok(())
    }
}

/// Leaves of one column for one batch.
pub struct ColumnLeaves { pub field: usize, pub leaves: Vec<LeafRef> }

enum Cut {
    Batch(Known, Range<u64>, Size),
    TooBig(usize),
    Blocked(Wants),
    End,
}

enum Descent {
    Found,
    Blocked,
    /// Reconsider every wait with the new knowledge.
    Revisit,
    /// No surviving row here needs this column.
    Skip(u64),
    /// The leaf can be read as it is, but evidence still on its way may favour refining it.
    Undecided,
}

impl Cursor {
    fn new(visit: &mut Visit, known: &Arc<Known>, rows: Range<u64>, shared: &Shared) -> VortexResult<Self> {
        let conditions = shared.open_conditions(known);
        let filters: Vec<_> = conditions.iter().map(|id| shared.query.conditions.get(*id)).collect();
        let reads = |condition: &&Condition, field: &usize| shared.takes(condition.id()).contains(field);
        // A column that only a proven condition reads is not needed.
        let needed = |field: &usize| *field < shared.query.projected
            && (shared.query.measures.is_empty() || !shared.residual(known, *field).is_empty())
            || filters.iter().any(|condition| !condition.is_advice() && reads(condition, field));
        let mut demanded: Vec<_> = (0..shared.query.demanded).filter(needed).collect();
        // Filtered columns first, because their evidence decides what is wanted of the others.
        demanded.sort_by_key(|field| !filters.iter().any(|condition| reads(condition, field)));
        let columns = demanded.into_iter().map(|field| {
            let visit = visit.field(&shared.query.columns[field], shared)?.remainder();
            Ok(Column { field, path: vec![(visit, None)], early: vec![], leaves: VecDeque::new(), last: None, counted: vec![], found: (0, 0) })
        });
        Ok(Self { columns: columns.collect::<VortexResult<_>>()?, conditions, ahead: Ahead::new(Arc::clone(known), rows) })
    }

    /// Split the task and its knowledge at the same physical row, even across gaps in candidates.
    fn divide(&mut self, rows: &Range<u64>, keep: u64, shared: &Shared) -> Option<(u64, Self)> {
        if keep >= (rows.end - rows.start).div_ceil(2) || self.columns.is_empty() {
            return None;
        }
        let (least, most) = (rows.start + keep, rows.start + 2 * keep);
        // Prefer a boundary of the largest leaf.
        let ends = self.columns.iter().filter_map(|column| column.around(least)).filter(|part| part.end <= most);
        let cut = ends.max_by_key(|part| part.end - part.start).map_or(least, |part| part.end);
        let next = self.ahead.next_row(cut)?;
        if self.columns.iter().any(|column| column.is_blocked(cut)) {
            return None;
        }
        let crossing = self.columns.iter_mut().map(|column| column.crossing(cut, next)).collect::<Option<Vec<_>>>()?;
        let columns = self.columns.iter_mut().zip(crossing).map(|(column, cross)| column.divide(cut, cross, shared)).collect();
        Some((cut, Self { ahead: self.ahead.split(cut), conditions: self.conditions.clone(), columns }))
    }

    /// Whether a batch at `from` needs no leaf that is not wanted already.
    fn is_free(&self, from: u64) -> bool {
        self.ahead.next_row(from).is_some_and(|row| self.columns.iter().all(|column| {
            column.leaves.back().is_some_and(|leaf| leaf.rows.end > row) && column.leaf_at(row).slot.is_claimed()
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
        debug_assert_eq!(rows.end, self.ahead.end);
        let Some(mut row) = self.ahead.next_row(rows.start) else { return Ok(Cut::End) };
        let mut start = row;
        // Candidates and bytes covered so far, and what the leaves at the first row weigh. One leaf of
        // each column always fits, or columns whose leaves are out of step would leave slivers.
        let (mut taken, mut covered, mut least) = (0, 0.0, 0);
        // The same of what has to be read.
        let (mut away, mut least_away) = (0.0, 0);
        // Bytes that no batch had wanted, and how far all of these have been counted.
        let (mut added, mut counted) = (0, None);
        // End, and whether every column has a boundary there.
        let mut best: Option<(u64, bool)> = None;
        let target_rows = shared.batch_rows();
        loop {
            let mut wants = Wants::default();
            let mut skip = None;
            let (mut blocked, mut revisit, mut undecided) = (false, false, false);
            for decide in [false, true] {
                for i in 0..self.columns.len() {
                    let (before, others) = self.columns.split_at_mut(i);
                    let Some((column, after)) = others.split_first_mut() else { break };
                    if column.leaves.back().is_some_and(|leaf| leaf.rows.end > row) {
                        continue;
                    }
                    match column.descend(row, before.iter().chain(&*after), &mut self.ahead, &self.conditions, head, decide, later, &mut wants, shared, ctx)? {
                        Descent::Found => {}
                        Descent::Undecided => undecided = true,
                        Descent::Blocked => blocked = true,
                        Descent::Revisit => { revisit = true; break }
                        Descent::Skip(end) => skip = Some(skip.unwrap_or(rows.end).min(end)),
                    }
                }
                if revisit || blocked || !undecided {
                    break;
                }
            }
            if revisit {
                let next = self.ahead.next_row(row);
                // End a surviving prefix before walking a long excluded run.
                // A new proof that leaves this row alive only changes its waits.
                if best.is_some() && next != Some(row) { break }
                let Some(next) = next else { return Ok(Cut::End) };
                row = next;
                if best.is_none() {
                    start = row;
                    self.skip(start);
                }
                continue;
            }
            if blocked {
                match best {
                    Some(_) => break,
                    None => return Ok(Cut::Blocked(wants)),
                }
            }
            // Keep a batch uniform even if the column is needed again beyond this node.
            if skip.is_some() && best.is_some() { break }
            let present = || self.columns.iter().filter(|column| column.leaves.back().is_some_and(|leaf| leaf.rows.end > row));
            let leaves = || present().map(|column| column.leaf_at(row));
            let end = leaves().map(|leaf| leaf.rows.end).min().unwrap_or(rows.end).min(skip.unwrap_or(rows.end));
            // An estimate: the conditions open here may not be those of the batch.
            let first = |column: &Column| self.conditions.iter().any(|id| shared.first_reads(*id, column.field));
            let any_first = self.columns.iter().any(first);
            let agreed = leaves().all(|leaf| leaf.rows.end == end);
            let from = counted.unwrap_or(start);
            taken += self.ahead.clip(from..end).candidates.len();
            for (column, leaf) in present().zip(leaves()) {
                if (!any_first || first(column)) && counted.is_none_or(|counted| leaf.rows.start >= counted) {
                    added += leaf.new_bytes();
                }
                let part = (end - leaf.rows.start.max(from)) as f64 / (leaf.rows.end - leaf.rows.start) as f64;
                covered += part * leaf.input_bytes as f64;
                away += part * leaf.away as f64;
            }
            if counted.is_none() {
                least = leaves().map(|leaf| leaf.input_bytes).sum();
                least_away = leaves().map(|leaf| leaf.away).sum();
            }
            counted = Some(end);
            let over = taken > target_rows && !shared.is_limited()
                || covered > BATCH_BYTES.max(least) as f64
                || away > shared.batch_bytes.load(Relaxed).max(least_away) as f64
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
            if skip.is_some() || over || shared.is_limited() && taken >= target_rows {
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
        let is_used = |leaf: &&LeafRef| leaf.rows.start < end && known.candidates.overlaps_range(leaf.rows.clone());
        let open: Vec<_> = self.conditions.iter().filter(|id| !known.open(**id).is_empty()).collect();
        let (mut bytes, mut away, mut first) = (0, 0, None);
        for column in &self.columns {
            let new = || column.leaves.iter().filter(is_used).filter(|leaf| !leaf.slot.is_claimed());
            let own: usize = new().map(|leaf| leaf.input_bytes).sum();
            bytes += own;
            away += new().map(|leaf| leaf.away).sum::<usize>();
            if open.iter().any(|id| shared.first_reads(**id, column.field)) {
                *first.get_or_insert(0) += own;
            }
        }
        let first = first.unwrap_or(bytes);
        if first > left {
            return Ok(Cut::TooBig(first));
        }
        self.columns.iter().flat_map(|column| &column.leaves).filter(is_used).for_each(|leaf| leaf.slot.claim());
        self.ahead.advance(end);
        let size = Size { rows: known.candidates.len(), bytes, away, first };
        Ok(Cut::Batch(known, start..end, size))
    }

    /// Lets go of what is before `end`.
    fn skip(&mut self, end: u64) {
        for column in &mut self.columns {
            while column.leaves.front().is_some_and(|leaf| leaf.rows.end <= end) {
                column.leaves.pop_front();
            }
        }
        self.ahead.advance(end);
    }
}

impl LeafRef {
    fn new_bytes(&self) -> usize { if self.slot.is_claimed() { 0 } else { self.input_bytes } }
}

/// What a cut goes through in one column.
enum Cross {
    /// A boundary.
    Nothing,
    Leaf(LeafRef),
    /// A leaf that nobody has looked at, the last of the early children.
    Early,
}

impl Column {
    /// Only a crossing leaf needs another reference in the remainder.
    fn take(&mut self, end: u64, candidates: &RowSet, dest: &mut Vec<LeafRef>) {
        while let Some(leaf) = self.leaves.front().filter(|leaf| leaf.rows.start < end) {
            let keep = candidates.overlaps_range(leaf.rows.clone());
            if leaf.rows.end > end {
                if keep { dest.push(leaf.clone()) }
                break;
            }
            let leaf = self.leaves.pop_front().unwrap();
            if keep { dest.push(leaf) }
        }
    }

    /// The nodes on the way to a row that need no second look.
    fn open_at(&self, row: u64) -> impl Iterator<Item = &(Visit<false>, Option<Refine>)> {
        self.path.iter().take_while(move |(visit, refine)| {
            visit.is_open() && visit.rows().contains(&row) && !matches!(refine, Some(Refine::Wanted(_)))
        })
    }

    /// Whether the walk waits at a node that goes on past `row`.
    fn is_blocked(&self, row: u64) -> bool {
        self.path.get(self.open_at(row).count()).is_some_and(|(visit, _)| visit.base < row && row < visit.end())
    }

    /// Rows of what ends at `row` or goes on past it, as far as that is known.
    fn around(&self, row: u64) -> Option<Range<u64>> {
        if let Some(leaf) = self.leaves.iter().find(|leaf| leaf.rows.contains(&(row - 1))) {
            return Some(leaf.rows.clone());
        }
        let (visit, _) = self.open_at(row - 1).last()?;
        let Shape::Concat { row_ends, .. } = visit.plan.shape() else { return Some(visit.rows()) };
        let index = row_ends.partition_point(|&end| end < row - visit.base);
        let start = index.checked_sub(1).map_or(0, |before| row_ends[before]);
        Some(visit.base + start..visit.base + row_ends.get(index)?)
    }

    /// An optional cut must leave failures to ordinary descent on required rows.
    fn crossing(&mut self, cut: u64, next: u64) -> Option<Cross> {
        let through = |rows: &Range<u64>| rows.start < cut && cut < rows.end;
        if let Some(leaf) = self.leaves.iter().chain(&self.last).find(|leaf| through(&leaf.rows)) {
            return Some(Cross::Leaf(leaf.clone()));
        }
        let (visit, _) = self.open_at(cut).last()?;
        if visit.base == cut {
            return Some(Cross::Nothing);
        }
        let Shape::Concat { row_ends, .. } = visit.plan.shape() else { return None };
        let at = cut - visit.base;
        let end = *row_ends.get(row_ends.partition_point(|&end| end < at))?;
        if end == at || visit.base + end <= next {
            return Some(Cross::Nothing);
        }
        let place = visit.place();
        let known = self.early.iter().position(|(parent, child)| *parent == place && through(&child.rows()));
        let built = if known.is_some() { None } else {
            Some((place, visit.child(cut).ok()?))
        };
        let early = known.map(|known| self.early.remove(known)).or(built)?;
        let child = &early.1.plan;
        let is_plain = matches!(child.shape(), Shape::Leaf(_, None))
            && child.evidence().is_empty() && child.held().is_empty();
        // Whoever gets there finds it, even if nothing is cut after all.
        self.early.push(early);
        is_plain.then_some(Cross::Early)
    }

    /// Leaves what follows the cut to another cursor. Both use the leaf that the cut goes through.
    fn divide(&mut self, cut: u64, cross: Cross, shared: &Shared) -> Self {
        let through = match cross {
            Cross::Leaf(leaf) => Some(leaf),
            Cross::Early => self.early.pop().map(|(_, visit)| self.leaf(&visit, shared)),
            Cross::Nothing => None,
        };
        let mut leaves: VecDeque<_> = through.iter().cloned().collect();
        leaves.extend(self.leaves.iter().filter(|leaf| leaf.rows.start >= cut).cloned());
        self.leaves.retain(|leaf| leaf.rows.start < cut);
        let path = self.open_at(cut).map(|(visit, refine)| (visit.remainder(), refine.clone())).collect();
        let last = std::mem::replace(&mut self.last, through);
        let (early, before) = std::mem::take(&mut self.early).into_iter().partition(|(_, visit)| visit.base >= cut);
        self.early = before;
        Self { field: self.field, path, early, leaves, last, counted: self.counted.clone(), found: (0, 0) }
    }

    fn leaf(&mut self, visit: &Visit<false>, shared: &Shared) -> LeafRef {
        let (slot, away, packed) = if let Shape::Packed(cell) = visit.plan.shape() {
            let bytes = shared.reads.cell_bytes(&cell.erase(), &[]);
            let packed = Packed { plan: visit.plan.clone(), above: visit.holds.clone(), pages: OnceLock::new() };
            (shared.reads.cell(&cell.erase()), bytes, Some(Arc::new(packed)))
        } else {
            let (slot, away) = Slot::leaf(&shared.reads, &visit.plan, visit.holds.clone(), shared.memory);
            (slot, away, None)
        };
        let before = self.counted.len();
        let dictionaries: Vec<_> = self.path.iter().rev().filter_map(|(v, _)| match v.plan.shape() {
            Shape::Dict { values, .. } if v.rows().contains(&visit.base) => Some(shared.reads.cell(&values.entries().erase())),
            _ => None,
        }).collect();
        let mut values = dictionaries.iter().map(|slot| slot.value_bytes(&mut self.counted)).sum::<usize>();
        if packed.is_none() { values += slot.value_bytes(&mut self.counted) }
        if self.counted.len() > before {
            self.counted.drain(..before);
        }
        let input_bytes = if packed.is_some() { away } else { slot.weight() } + values;
        // A host that lends the leaf is taken to have its values too.
        let away = if away == 0 && slot.weight() > 0 { 0 } else { away + values };
        self.found = (self.found.0 + input_bytes, self.found.1 + visit.plan.rows());
        LeafRef { rows: visit.rows(), input_bytes, away, slot, dictionaries, packed }
    }

    fn leaf_at(&self, row: u64) -> &LeafRef {
        &self.leaves[self.leaves.partition_point(|leaf| leaf.rows.end <= row)]
    }

    /// The child on the way to a row that another column has gone or looked to from the same struct, or from a
    /// concat of its chunks.
    fn visited(&self, parent: &Visit<false>, row: u64, path: &Path, shared: &Shared) -> Option<Visit<false>> {
        let place = parent.place();
        let steps = self.path.iter().zip(self.path.iter().skip(1)).map(|((from, _), (to, _))| (from.place(), to));
        let mut steps = steps.chain(self.early.iter().map(|(from, to)| (*from, to)));
        let (_, child) = steps.find(|(from, child)| *from == place && child.rows().contains(&row))?;
        let is_there = child.depth == parent.depth || shared.query.columns[self.field].path.get(parent.depth) == path.get(parent.depth);
        is_there.then(|| Visit::new(Arc::clone(&child.plan), child.base, child.depth, &child.holds))
    }

    #[allow(clippy::too_many_arguments)]
    fn descend<'a>(
        &mut self,
        row: u64,
        others: impl Iterator<Item = &'a Self> + Clone,
        ahead: &mut Ahead,
        conditions: &[ConditionId],
        head: bool,
        decide: bool,
        later: &mut Later,
        wants: &mut Wants,
        shared: &Shared,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Descent> {
        // The next cursor starts with it.
        if let Some(leaf) = self.last.take_if(|leaf| leaf.rows.contains(&row)) {
            self.leaves.push_back(leaf);
            return Ok(Descent::Found);
        }
        while self.path.len() > 1 && self.path.last().is_some_and(|(visit, _)| visit.end() <= row) {
            self.path.pop();
        }
        let column = &shared.query.columns[self.field];
        // While the codes wait on a refinement, a sibling can rule out
        // the last possible null and make the values decisive.
        if let Some((parent, _)) = self.path.iter_mut().rev().skip(1).find(|(v, _)| v.depth == column.path.len())
            && !parent.is_open() && matches!(parent.plan.shape(), Shape::Dict { .. })
        {
            let end = parent.end();
            let lacking = |fact| ahead.clip(row..end).lacking(&fact);
            let ask = Ask { conditions, rows: end - row, head, column: Some(&column.path), lacking: &lacking };
            let mut seen = Seen::default();
            parent.look(shared, &ask, &mut seen, ctx)?;
            if !seen.findings.is_empty() {
                seen.findings.iter().for_each(|finding| ahead.apply(finding));
                return Ok(Descent::Revisit);
            }
        }
        loop {
            let (visit, refine) = self.path.last_mut().unwrap();
            let rows = visit.end() - row;
            let mut seen = Seen::default();
            let end = visit.end();
            let lacking = |fact| ahead.clip(row..end).lacking(&fact);
            // Conditions read the struct, not the booleans that say where it is null.
            let ask_conditions = conditions;
            let conditions = if visit.depth > column.path.len() { &[] } else { conditions };
            let ask = Ask { conditions, rows, head, column: Some(&column.path), lacking: &lacking };
            let open = visit.look(shared, &ask, &mut seen, ctx)?;
            seen.findings.iter().for_each(|finding| ahead.apply(finding));
            later.append(&mut seen.later);
            if !seen.findings.is_empty() {
                return Ok(Descent::Revisit);
            }
            if (!open || visit.plan.refinement().is_some()) && self.field >= shared.query.projected {
                let known = ahead.clip(row..end);
                if !ask_conditions.iter().any(|id| shared.first_reads(*id, self.field) && !known.open(*id).is_empty()) {
                    *visit = visit.remainder();
                    *refine = None;
                    return Ok(Descent::Skip(end));
                }
            }
            let coarse = visit.plan.coarse_bytes();
            if refine.is_none() && let Some(cell) = visit.plan.refinement() {
                // Evidence inside a leaf is only of use once the leaf is refined, so both are
                // read in one wave.
                let wanted = coarse.is_none() || !open || {
                    let span = row.max(visit.base)..visit.end();
                    let mut kept = shared.expect_rows(ahead.clip(span).candidates.len()) as f64;
                    if !wants.slots.is_empty() {
                        kept *= conditions.iter().map(|id| 1.0 - shared.ledger.expected(*id, Kind::ColumnZones)).product::<f64>();
                    }
                    let bytes = coarse.unwrap();
                    let saved = bytes as f64 * (1.0 - kept / visit.plan.rows() as f64);
                    let mut cost = shared.reads.cell_bytes(&cell.erase(), &[]);
                    if cost > 0 && head {
                        cost += shared.round_trip_bytes();
                    }
                    saved > cost as f64 || cost == 0 && bytes > BATCH_BYTES
                };
                if !wanted && !decide {
                    return Ok(Descent::Undecided);
                }
                *refine = Some(if wanted { Refine::Wanted(visit.slot(&cell.erase(), shared)) } else { Refine::Declined });
            }
            if let Some(Refine::Wanted(slot)) = refine {
                if !slot.is_done() {
                    let class = if coarse.is_some() { Class::Evidence } else { Class::Required };
                    seen.wants.slots.push((Arc::clone(slot), class));
                } else if open || coarse.is_none() && slot.value().is_err() {
                    match visit.refined(slot) {
                        Ok(finer) => {
                            (*visit, *refine) = (finer, None);
                            continue;
                        }
                        // The leaf can be read as it is.
                        Err(_) if coarse.is_some() => *refine = Some(Refine::Declined),
                        Err(error) => return Err(error),
                    }
                }
            }
            if !seen.wants.slots.is_empty() || !open {
                wants.evidence |= seen.wants.evidence;
                wants.slots.append(&mut seen.wants.slots);
                return Ok(Descent::Blocked);
            }
            if visit.plan.dtype().is_struct() && let Some(child) = others.clone().find_map(|other| other.visited(visit, row, &column.path, shared)) {
                self.path.push((child, None));
                continue;
            }
            match visit.plan.shape() {
                Shape::Dict { codes, .. } => {
                    // The codes have their own statistics, unrelated to the logical field.
                    let child = Visit::new(codes.clone(), visit.base, visit.depth + 1, &visit.holds);
                    self.path.push((child, None));
                }
                Shape::Packed(_) | Shape::Leaf(..) => {
                    let visit = visit.remainder();
                    let leaf = self.leaf(&visit, shared);
                    self.leaves.push_back(leaf);
                    return Ok(Descent::Found);
                }
                Shape::Concat { .. } => {
                    let place = visit.place();
                    self.early.retain(|(_, child)| child.end() > row);
                    let child = match self.early.iter().position(|(parent, child)| *parent == place && child.base <= row) {
                        Some(early) => self.early.swap_remove(early).1,
                        None => visit.child(row)?,
                    };
                    self.path.push((child, None));
                }
                Shape::Struct { validity, .. } => {
                    let child = match column.path.get(visit.depth) {
                        Some(index) => visit.plan.field(index.0)?,
                        None => validity.clone().unwrap_or_else(|| crate::fields::all_valid(visit.plan.rows())),
                    };
                    let child = Visit::new(child, visit.base, visit.depth + 1, &visit.holds);
                    self.path.push((child, None));
                }
                Shape::Unopened(_) => unreachable!("refined above"),
            }
        }
    }
}
