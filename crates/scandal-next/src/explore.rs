//! Exploring: walks down the plan to the first candidate row and cuts batches there. Everything
//! after it stays in one remainder per level.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use parking_lot::Mutex;
use scandal::kernel::RowSet;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail};

use crate::batch::Batch;
use crate::condition::ConditionId;
use crate::evidence::{Ask, Place, Trial, Visit, Wants};
use crate::fields::Path;
use crate::ledger::{Action, Kind, Offer};
use crate::plan::{ColumnPlan, Plan, Shape};
use crate::policy::{BATCH_BYTES, REGION_BATCHES, SPLIT_ROWS, STEP_REGIONS};
use crate::reads::{Class, Waiter};
use crate::region::{Column, LeafRef, Region, Rows};
use crate::resolve::{Counted, Drive, Holds, Request, Slot, Until};
use crate::scan::{Grant, Shared};

pub struct Explore {
    /// Not explored yet.
    region: Region<Walk>,
    /// Bytes of the next batch, once it is known not to fit the memory limit.
    pub need: usize,
    node: Node,
    epoch: u64,
}

enum Node {
    /// Above the struct level.
    Tree {
        visit: Visit,
        refine: Option<Request>,
    },
    Struct(Vec<ConditionId>),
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
    fn add(&mut self, other: Self) {
        *self = Self {
            rows: self.rows + other.rows,
            bytes: self.bytes + other.bytes,
            away: self.away + other.away,
            first: self.first + other.first,
        }
    }
}

/// What one step of exploring produced.
#[derive(Default)]
pub struct Explored {
    pub batches: Vec<Batch>,
    all: Size,
    last: Size,
    /// Not claimed by anyone.
    pub rest: Vec<Explore>,
    pub waiting: Option<(Explore, Arc<Waiter>)>,
}

impl Explore {
    pub fn unopened(&self) -> bool {
        matches!(
            self.node,
            Node::Tree {
                refine: Some(_),
                ..
            }
        )
    }

    pub fn unread(&self) -> Rows {
        self.region.rows().clone()
    }

    pub fn rows(&self) -> &Range<u64> {
        self.region.span()
    }

    pub fn new(plan: Arc<Plan>, selection: Option<&RowSet>) -> Self {
        let mut region = Region::new(0..plan.rows());
        if let Some(rows) = selection {
            region.walks().0.keep(rows)
        }
        Self {
            region,
            node: Node::Tree {
                visit: Visit::new(plan, 0, 0, &None),
                refine: None,
            },
            need: 0,
            epoch: 0,
        }
    }

    pub fn split(&mut self, rows: u64) -> Option<Self> {
        let Node::Tree {
            visit,
            refine: None,
        } = &self.node
        else {
            return None;
        };
        let Shape::Concat { row_ends, .. } = visit.plan.shape() else {
            return None;
        };
        if !visit.is_open() {
            return None;
        }
        let enough = (self.rows().start - visit.base).saturating_add(rows);
        let end = visit.base + row_ends.get(row_ends.partition_point(|&end| end < enough))?;
        self.region.rows().next_row(end)?;
        let node = Node::Tree {
            visit: visit.remainder(),
            refine: None,
        };
        let prefix = self.region.split(end, std::iter::empty());
        Some(Self {
            node,
            region: std::mem::replace(&mut self.region, prefix),
            need: 0,
            epoch: self.epoch,
        })
    }

    /// Cuts the batches of one region, or one batch from several small ones.
    pub fn run(
        self,
        shared: &Shared,
        grant: Grant,
        head: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Explored> {
        let mut out = Explored::default();
        let mut used_up = self.region(shared, grant, head, ctx, &mut out)?;
        for _ in 1..STEP_REGIONS {
            let full = out.all.away >= grant.goal
                || !shared.joins(out.all.rows + 1, out.all.bytes, 0)
                || shared.enough(&out.batches);
            if !used_up || full {
                break;
            }
            // Keep the opened parent in place until its child succeeds. A failed child
            // can be retried at the same position after delivering earlier batches.
            let (rows, rests) = (out.all.rows, out.rest.len());
            let Some(parent) = out.rest.last_mut() else {
                break;
            };
            let child = match parent.narrow(shared, ctx).and_then(|_| parent.child()) {
                Err(_) if rows > 0 => break,
                result => result?,
            };
            let Some(child) = child else {
                out.rest.pop();
                continue;
            };
            let end = child.rows().end;
            used_up =
                match child.region(shared, grant, head && out.batches.is_empty(), ctx, &mut out) {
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
        Ok(out)
    }

    /// Next surviving child of an opened concat.
    fn child(&self) -> VortexResult<Option<Self>> {
        let Node::Tree { visit, .. } = &self.node else {
            unreachable!("opened concat")
        };
        let Some(row) = self.region.rows().next_row(self.rows().start) else {
            return Ok(None);
        };
        let child = visit.child(row)?;
        let region = self.region.child(row..child.end().min(self.rows().end));
        Ok(Some(Self {
            region,
            need: 0,
            node: Node::Tree {
                visit: child,
                refine: None,
            },
            epoch: self.epoch,
        }))
    }

    fn advance(&mut self, end: u64) -> bool {
        let Some(next) = self.region.rows().next_row(end) else {
            return false;
        };
        self.region.skip_to(next);
        true
    }

    /// Cuts batches until the goal is met, within the bytes allowed. The first live task may exceed
    /// both for one batch. Returns whether nothing is left of its rows, apart from what went to
    /// `out.rest` on the way down.
    fn region(
        mut self,
        shared: &Shared,
        grant: Grant,
        head: bool,
        ctx: &mut ExecutionCtx,
        out: &mut Explored,
    ) -> VortexResult<bool> {
        self.narrow(shared, ctx)?;
        while let Node::Tree { visit, refine } = &mut self.node {
            let Some(row) = self.region.rows().next_row(self.region.span().start) else {
                return Ok(true);
            };
            self.region.skip_to(row);
            let mut local = Wants::default();
            // The remainder comes here once for every child, so it must not look at all of its rows.
            if !visit.is_open() {
                let known = self.region.rows();
                let conditions = shared.open_conditions(known);
                let ask = Ask {
                    conditions: &conditions,
                    head,
                    column: None,
                };
                visit.look(shared, &ask, self.region.walks().0, &mut local, ctx)?;
            }
            let Some(row) = self.region.rows().next_row(row) else {
                return Ok(true);
            };
            self.region.skip_to(row);
            if let Shape::Unopened(cell) = visit.plan.shape() {
                let slot = refine.get_or_insert_with(|| visit.slot(&cell.erase(), shared));
                if slot.is_done() {
                    slot.value()?;
                } else {
                    local.slots.push((Arc::clone(slot), Class::Required));
                }
            }
            if !local.slots.is_empty() {
                match drive(&local, row, shared)? {
                    Drive::Ready => continue,
                    Drive::Wait(waiter) => {
                        out.waiting = Some((self, waiter));
                        return Ok(false);
                    }
                }
            }
            debug_assert!(visit.is_open());
            if let Some(slot) = refine.take() {
                let finer = visit.refined(&slot)?;
                if shared.is_limited() && !matches!(finer.plan.shape(), Shape::Unopened(_)) {
                    shared.ledger.opened(finer.plan.rows());
                }
                if finer.plan.rows() < visit.plan.rows() {
                    // The other addresses hold no rows.
                    self.region.refine(finer.end());
                }
                *visit = finer;
                continue;
            }
            match visit.plan.shape() {
                Shape::Unopened(_) => unreachable!("refined above"),
                Shape::Packed(_)
                | Shape::Dict { .. }
                | Shape::Leaf(..)
                | Shape::Validity { .. }
                | Shape::List { .. } => vortex_bail!("the root of a plan must be a struct"),
                Shape::Struct { .. } => {
                    self.node = Node::Struct(self.region.enter(visit, shared)?);
                }
                // The look above has taken the deleted rows out of the region.
                Shape::Deletes { .. } => *visit = visit.kept()?,
                Shape::Concat { .. } => {
                    let Some(child) = self.child()? else {
                        return Ok(true);
                    };
                    if self.advance(child.rows().end) {
                        out.rest.push(self);
                    }
                    self = child;
                }
            }
        }
        let Node::Struct(conditions) = &self.node else {
            unreachable!("the loop ends at a struct")
        };
        // The first may join the last one of the region before.
        let mut joins = !out.batches.is_empty();
        // Past the goal, batches that only use leaves which are wanted already are still free.
        while out.batches.is_empty()
            || out.batches.len() < REGION_BATCHES
                && (out.all.away < grant.goal || self.region.is_free())
        {
            let first = head && out.batches.is_empty();
            let left = if first {
                usize::MAX
            } else {
                grant.allowed.saturating_sub(out.all.first)
            };
            let cut = match self.region.cut(conditions, left, shared, head, ctx) {
                // It comes up again after these batches, unless they are all that a limit needs.
                Err(_) if !out.batches.is_empty() => break,
                cut => cut?,
            };
            match cut {
                Cut::End => {
                    for c in &mut self.region.columns {
                        c.report(u64::MAX, shared)
                    }
                    return Ok(true);
                }
                Cut::Batch(region, size, late) => {
                    self.need = 0;
                    let mut both = out.last;
                    both.add(size);
                    let join = joins && shared.joins(both.rows, both.bytes, both.away);
                    let before = out.batches.len();
                    shared.ledger.leaves(
                        self.region
                            .columns
                            .iter_mut()
                            .filter(|c| c.walk.found.1 > 0)
                            .map(|c| (c.field, std::mem::take(&mut c.walk.found))),
                    );
                    Batch::build(&mut out.batches, join, region, self.epoch, late);
                    out.last = if before == out.batches.len() {
                        both
                    } else {
                        size
                    };
                    out.all.add(size);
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
                    match drive(&wants, self.rows().start, shared)? {
                        Drive::Ready => continue,
                        // Batches were cut from the front, so the rest is a task of its own.
                        Drive::Wait(waiter) => out.waiting = Some((self, waiter)),
                    }
                    return Ok(false);
                }
            }
        }
        // An empty task would share its position with the next one.
        let Some(next) = self.region.rows().next_row(self.rows().start) else {
            return Ok(true);
        };
        self.region.skip_to(next);
        // Parts for others to explore meanwhile. Not under the scan lock, because it looks at the plan.
        for _ in 0..shared.divides() {
            let Some(region) = self.region.divide(shared.region_rows(grant.goal), shared) else {
                break;
            };
            out.rest.push(Self {
                node: Node::Struct(conditions.clone()),
                region,
                need: 0,
                epoch: self.epoch,
            });
        }
        out.rest.push(self);
        Ok(false)
    }

    fn narrow(&mut self, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        self.region.rows.resolve()?;
        let epoch = shared.epoch();
        if epoch != self.epoch {
            self.epoch = epoch;
            self.region.rows.tighten(&shared.query.conditions, ctx);
        }
        Ok(())
    }
}

impl Explored {
    pub fn bytes(&self) -> (usize, usize) {
        (self.all.bytes, self.all.away)
    }
}

fn drive(wants: &Wants, at: u64, shared: &Shared) -> VortexResult<Drive> {
    let until = if wants.evidence {
        Until::First
    } else {
        Until::Done
    };
    shared.drive(
        wants.slots.iter().map(|(slot, class)| (slot, *class)),
        at,
        until,
    )
}

#[derive(Default)]
pub struct Walk {
    /// Output nodes whose structure requires a read. An unfinished
    /// descent travels with the batch covering the entire segment.
    late: VecDeque<Visit<false>>,
    /// Nodes on the way down to the current leaf.
    path: Vec<(Visit<false>, Option<Refine>)>,
    /// Children that the search for a cut has built ahead of the walk, and their parents.
    early: Vec<(Place, Visit<false>)>,
    /// The leaf that goes on past the end of the cursor, if whoever explores there uses it too.
    last: Option<LeafRef>,
    /// The cells that the last leaf to take new ones takes. Their bytes are part of its own.
    counted: Counted,
    /// Bytes and rows of the leaves that the ledger has not been told of.
    found: (usize, u64),
    // Coarse input less the bytes of finer leaves actually requested.
    refinements: Vec<(u64, Trial)>,
}

#[derive(Clone)]
enum Refine {
    Wanted(Request),
    Declined,
}

/// Cuts share the page slots, including the charge for the original bytes.
pub struct Packed {
    plan: Arc<ColumnPlan>,
    holds: Arc<Holds>,
    // Only pages straddling a cut, keyed by start, with rows still outside
    // the batches that have taken them. Batches may arrive out of order.
    crossing: Mutex<BTreeMap<u64, (LeafRef, u64)>>,
}

impl Packed {
    pub fn expand(
        &self,
        leaf: &LeafRef,
        rows: &Rows,
        span: &Range<u64>,
        shared: &Shared,
        out: &mut VecDeque<LeafRef>,
    ) -> VortexResult<()> {
        let root = self
            .plan
            .refined(leaf.slot.typed::<Arc<ColumnPlan>>()?.as_ref().clone())?;
        let end = leaf.rows.end.min(span.end);
        let mut at = leaf.rows.start.max(span.start);
        while let Some(row) = rows.next_row(at).filter(|r| *r < end) {
            let mut crossing = self.crossing.lock();
            let cached = crossing
                .range(..=row)
                .next_back()
                .map(|(_, (p, _))| p)
                .filter(|p| p.rows.contains(&row));
            let page = if let Some(page) = cached {
                page.clone()
            } else {
                let (mut plan, mut base) = (root.clone(), leaf.rows.start);
                let mut dictionaries = leaf.dictionaries.clone();
                loop {
                    match plan.shape() {
                        Shape::Concat { .. } => {
                            let (child, offset) = plan.child(row - base)?;
                            base += offset;
                            plan = child;
                        }
                        Shape::Dict { codes, values } => {
                            dictionaries.insert(0, shared.reads.cell(&values.entries().erase()));
                            plan = codes.clone();
                        }
                        Shape::Leaf(..) => break,
                        _ => vortex_bail!("expected pages inside a packed column"),
                    }
                }
                let (slot, away) = Slot::leaf(
                    &shared.reads,
                    &plan,
                    Some(self.holds.clone()),
                    shared.memory,
                );
                LeafRef {
                    rows: base..base + plan.rows(),
                    input_bytes: 0,
                    away,
                    slot,
                    dictionaries,
                    packed: None,
                }
            };
            let start = page.rows.start;
            let len = page.rows.end - start;
            let taken = page.rows.end.min(end) - start.max(at);
            if taken < len {
                let (_, left) = crossing.entry(start).or_insert_with(|| (page.clone(), len));
                *left -= taken;
                if *left == 0 {
                    crossing.remove(&start);
                }
            }
            at = page.rows.end;
            out.push_back(page);
        }
        Ok(())
    }
}

enum Cut {
    Batch(Region, Size, Vec<Column<Walk>>),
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
}

impl Region<Walk> {
    fn enter(&mut self, visit: &mut Visit, shared: &Shared) -> VortexResult<Vec<ConditionId>> {
        let conditions = shared.open_conditions(self.rows());
        let needed = |field: &usize| {
            *field < shared.query.projected
                && (shared.query.measures.is_empty()
                    || !shared.residual(self.rows(), *field).is_empty())
                || conditions.iter().any(|id| shared.first_reads(*id, *field))
        };
        let mut demanded: Vec<_> = (0..shared.query.demanded).filter(needed).collect();
        demanded.sort_by_key(|field| {
            !conditions
                .iter()
                .any(|id| shared.takes(*id).contains(field))
        });
        for field in demanded {
            let visit = visit.projection(field, shared)?;
            let walk = Walk {
                path: vec![(visit, None)],
                ..Default::default()
            };
            self.walks().1.push(Column::new(field, walk));
        }
        Ok(conditions)
    }

    fn divide(&mut self, keep: u64, shared: &Shared) -> Option<Self> {
        let rows = self.span();
        if keep >= (rows.end - rows.start).div_ceil(2) || self.columns().is_empty() {
            return None;
        }
        let (least, most) = (rows.start + keep, rows.start + 2 * keep);
        // Prefer a boundary of the largest leaf.
        let ends = self
            .columns()
            .iter()
            .filter_map(|column| column.around(least))
            .filter(|part| part.end <= most);
        let cut = ends
            .max_by_key(|part| part.end - part.start)
            .map_or(least, |part| part.end);
        let next = self.rows().next_row(cut)?;
        // Never publish independent filters on the two halves of an
        // output segment. Either half might otherwise start the read.
        if !self.rows().covered(rows.clone(), shared)
            && self.columns().iter().any(|c| {
                c.field < shared.query.projected && c.around(cut).is_none_or(|r| r.end > cut)
            })
        {
            return None;
        }
        if self.columns().iter().any(|column| {
            !column.walk.late.is_empty()
                || !column.walk.refinements.is_empty()
                || column.is_blocked(cut)
        }) {
            return None;
        }
        let crosses = self
            .walks()
            .1
            .iter_mut()
            .map(|c| c.crossing(cut, next))
            .collect::<Option<Vec<_>>>()?;
        let crossing: Vec<_> = self
            .walks()
            .1
            .iter_mut()
            .zip(crosses)
            .map(|(c, cross)| match cross {
                Cross::Leaf(leaf) => Some(leaf),
                Cross::Early => c.walk.early.pop().map(|(_, visit)| c.leaf(&visit, shared)),
                Cross::Nothing => None,
            })
            .collect();
        Some(self.split(cut, crossing.into_iter()))
    }

    /// Whether all leaves of the next row have already been claimed.
    fn is_free(&self) -> bool {
        self.rows().next_row(self.span().start).is_some_and(|row| {
            self.columns().iter().all(|column| {
                column.leaves.back().is_some_and(|leaf| leaf.rows.end > row)
                    && column.leaf_at(row).slot.is_claimed()
            })
        })
    }

    /// Cuts at a leaf boundary, preferring one where all columns agree. Mutates nothing that a
    /// second call would miss, so `TooBig` and `Blocked` may be tried again.
    fn cut(
        &mut self,
        conditions: &[ConditionId],
        left: usize,
        shared: &Shared,
        head: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Cut> {
        let rows = self.span().clone();
        let Some(mut row) = self.rows().next_row(rows.start) else {
            return Ok(Cut::End);
        };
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
        let gated = !self.rows().visible(rows.clone())
            || conditions
                .iter()
                .any(|id| !shared.query.conditions.get(*id).is_advice());
        loop {
            let mut wants = Wants::default();
            let mut skip = None;
            let (mut blocked, mut revisit) = (false, false);
            {
                let (ahead, columns) = self.walks();
                for i in 0..columns.len() {
                    let (before, others) = columns.split_at_mut(i);
                    let Some((column, after)) = others.split_first_mut() else {
                        break;
                    };
                    // A crossing output segment can force the walk past
                    // a proved filter prefix before parking. On retry the
                    // cached leaf or the suspended visit may start later.
                    if let Some(from) = column.resume_at(row) {
                        if from > row {
                            skip = Some(skip.unwrap_or(rows.end).min(from))
                        }
                        continue;
                    }
                    match column.descend(
                        row,
                        before.iter().chain(&*after),
                        ahead,
                        conditions,
                        head,
                        gated,
                        &mut wants,
                        shared,
                        ctx,
                    )? {
                        Descent::Found => {}
                        Descent::Blocked => blocked = true,
                        Descent::Revisit => {
                            revisit = true;
                            break;
                        }
                        Descent::Skip(end) => skip = Some(skip.unwrap_or(rows.end).min(end)),
                    }
                }
            }
            if revisit {
                let next = self.rows().next_row(row);
                // End a surviving prefix before walking a long excluded run.
                // A new proof that leaves this row alive only changes its waits.
                if best.is_some() && next != Some(row) {
                    break;
                }
                let Some(next) = next else {
                    if let Some(end) = counted {
                        best = Some((end, false));
                        break;
                    }
                    return Ok(Cut::End);
                };
                row = next;
                if counted.is_none() {
                    start = row;
                    self.skip_to(start);
                }
                continue;
            }
            if blocked && best.is_none() {
                return Ok(Cut::Blocked(wants));
            }
            // Keep a batch uniform even if the column is needed again beyond this node.
            if blocked || skip.is_some() && best.is_some() {
                break;
            }
            let present = || {
                self.columns().iter().filter(|column| {
                    column.leaves.back().is_some_and(|l| l.rows.end > row)
                        && column.leaf_at(row).rows.start <= row
                })
            };
            let leaves = || present().map(|column| column.leaf_at(row));
            let late = || {
                self.columns()
                    .iter()
                    .filter_map(|c| c.deferred(row))
                    .filter(|v| v.base <= row)
            };
            let end = leaves()
                .map(|leaf| leaf.rows.end)
                .chain(late().map(Visit::end))
                .min()
                .unwrap_or(rows.end)
                .min(skip.unwrap_or(rows.end))
                .min(rows.end);
            let crossing = gated
                && self.columns().iter().any(|c| {
                    c.field < shared.query.projected
                        && (c.leaves.back().is_some_and(|l| l.rows.end > end)
                            || c.walk.late.back().is_some_and(|v| v.end() > end))
                });
            // An estimate: the conditions open here may not be those of the batch.
            let first = |column: &Column<Walk>| {
                conditions
                    .iter()
                    .any(|id| shared.first_reads(*id, column.field))
            };
            let any_first = self.columns().iter().any(first);
            let agreed = leaves().all(|leaf| leaf.rows.end == end);
            let from = counted.unwrap_or(start);
            taken += self.rows().count(from..end);
            for (column, leaf) in present().zip(leaves()) {
                if (!any_first || first(column))
                    && counted.is_none_or(|counted| leaf.rows.start >= counted)
                {
                    added += leaf.new_bytes();
                }
                let part = leaf.fraction(from, end);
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
            let pieces = (taken / SPLIT_ROWS)
                .max(covered as u64 / BATCH_BYTES as u64)
                .min(taken);
            if crossing && let Some(next) = self.rows().next_row(end) {
                row = next;
                continue;
            }
            if best.is_none() && pieces > 1 && !(gated && shared.query.projected > 0) {
                // The next cuts divide the rest alike. What the leaves need is read and opened once.
                best = Some((
                    self.rows().split_at(taken.div_ceil(pieces), start..end),
                    false,
                ));
                break;
            }
            if agreed || !best.is_some_and(|(_, agreed)| agreed) {
                best = Some((end, agreed));
            }
            // Under a limit the target is what is still missing, so stop once it is met.
            if skip.is_some() || over || shared.is_limited() && taken >= target_rows {
                break;
            }
            match self.rows().next_row(end) {
                Some(next) => row = next,
                None => {
                    best = Some((end, true));
                    break;
                }
            }
        }
        let Some((end, _)) = best else {
            unreachable!("the loop ends with a cut")
        };
        let count = self.rows().count(start..end);
        if count == 0 {
            // Evidence found further on emptied it.
            self.skip_to(end);
            return self.cut(conditions, left, shared, head, ctx);
        }
        let is_used = |leaf: &&LeafRef| {
            self.rows()
                .next_row(start.max(leaf.rows.start))
                .is_some_and(|r| r < end.min(leaf.rows.end))
        };
        let open: Vec<_> = conditions
            .iter()
            .filter(|id| self.rows().lacks(start..end, id))
            .collect();
        let (mut bytes, mut away, mut first) = (0usize, 0usize, None);
        for column in self.columns() {
            let new = || {
                column
                    .leaves
                    .iter()
                    .filter(is_used)
                    .filter(|leaf| !leaf.slot.is_claimed())
            };
            let own: usize = new().map(|leaf| leaf.input_bytes).sum();
            for deferred in column.walk.late.iter().take_while(|v| v.base < end) {
                let weight = deferred
                    .plan
                    .coarse_bytes()
                    .unwrap_or_else(|| (deferred.plan.rows() as usize).saturating_mul(8));
                bytes = bytes.saturating_add(weight);
                away = away.saturating_add(weight);
            }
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
        self.columns()
            .iter()
            .flat_map(|column| &column.leaves)
            .filter(is_used)
            .for_each(|leaf| leaf.slot.claim());
        let size = Size {
            rows: count,
            bytes,
            away,
            first,
        };
        self.skip_to(start);
        let mut late = vec![];
        for c in self.walks().1 {
            c.report(end, shared);
            while let Some(visit) = c.walk.late.pop_front_if(|v| v.base < end) {
                late.push(Column::new(
                    c.field,
                    Walk {
                        path: vec![(visit, None)],
                        ..Default::default()
                    },
                ));
            }
        }
        let mut batch = self.batch(end);
        batch.rows.finish_evidence(&shared.query.conditions);
        Ok(Cut::Batch(batch, size, late))
    }
}

impl LeafRef {
    fn new_bytes(&self) -> usize {
        if self.slot.is_claimed() {
            0
        } else {
            self.input_bytes
        }
    }
}

/// What a cut goes through in one column.
enum Cross {
    /// A boundary.
    Nothing,
    Leaf(LeafRef),
    /// A leaf that nobody has looked at, the last of the early children.
    Early,
}

impl Column<Walk> {
    fn report(&mut self, through: u64, shared: &Shared) {
        for (_, trial) in self
            .walk
            .refinements
            .extract_if(.., |(end, _)| *end <= through)
        {
            trial.report(shared)
        }
    }

    /// The nodes on the way to a row that need no second look.
    fn open_at(&self, row: u64) -> impl Iterator<Item = &(Visit<false>, Option<Refine>)> {
        self.walk.path.iter().take_while(move |(visit, refine)| {
            visit.is_open()
                && visit.rows().contains(&row)
                && !matches!(refine, Some(Refine::Wanted(_)))
        })
    }

    /// Whether the walk waits at a node that goes on past `row`.
    fn is_blocked(&self, row: u64) -> bool {
        self.walk
            .path
            .get(self.open_at(row).count())
            .is_some_and(|(visit, _)| visit.base < row && row < visit.end())
    }

    /// Rows of what ends at `row` or goes on past it, as far as that is known.
    fn around(&self, row: u64) -> Option<Range<u64>> {
        if let Some(leaf) = self
            .leaves
            .iter()
            .find(|leaf| leaf.rows.contains(&(row - 1)))
        {
            return Some(leaf.rows.clone());
        }
        let (visit, _) = self.open_at(row - 1).last()?;
        let Shape::Concat { row_ends, .. } = visit.plan.shape() else {
            return Some(visit.rows());
        };
        let index = row_ends.partition_point(|&end| end < row - visit.base);
        let start = index.checked_sub(1).map_or(0, |before| row_ends[before]);
        Some(visit.base + start..visit.base + row_ends.get(index)?)
    }

    /// An optional cut must leave failures to ordinary descent on required rows.
    fn crossing(&mut self, cut: u64, next: u64) -> Option<Cross> {
        let through = |rows: &Range<u64>| rows.start < cut && cut < rows.end;
        if self.leaves.iter().any(|l| through(&l.rows)) {
            return Some(Cross::Nothing);
        }
        if let Some(leaf) = self.walk.last.as_ref().filter(|leaf| through(&leaf.rows)) {
            return Some(Cross::Leaf(leaf.clone()));
        }
        let (visit, _) = self.open_at(cut).last()?;
        if visit.base == cut {
            return Some(Cross::Nothing);
        }
        let Shape::Concat { row_ends, .. } = visit.plan.shape() else {
            return None;
        };
        let at = cut - visit.base;
        let end = *row_ends.get(row_ends.partition_point(|&end| end < at))?;
        if end == at || visit.base + end <= next {
            return Some(Cross::Nothing);
        }
        let place = visit.place();
        let known = self
            .walk
            .early
            .iter()
            .position(|(parent, child)| *parent == place && through(&child.rows()));
        let early = match known {
            Some(i) => self.walk.early.remove(i),
            None => (place, visit.child(cut).ok()?),
        };
        let child = &early.1.plan;
        let is_plain = matches!(child.shape(), Shape::Leaf(_))
            && child.refinement().is_none()
            && child.evidence().is_empty()
            && child.held().is_empty();
        // Whoever gets there finds it, even if nothing is cut after all.
        self.walk.early.push(early);
        is_plain.then_some(Cross::Early)
    }

    /// Leaves what follows the cut to another cursor. Both use the leaf that the cut goes through.
    pub fn divide(&mut self, cut: u64, through: Option<LeafRef>) -> Walk {
        if let Some(leaf) = &through {
            self.leaves.push_front(leaf.clone())
        }
        let path = self
            .open_at(cut)
            .map(|(visit, refine)| (visit.remainder(), refine.clone()))
            .collect();
        let (early, before) = std::mem::take(&mut self.walk.early)
            .into_iter()
            .partition(|(_, visit)| visit.base >= cut);
        let rest = Walk {
            path,
            early,
            last: self.walk.last.take(),
            counted: self.walk.counted.clone(),
            ..Default::default()
        };
        self.walk.early = before;
        self.walk.last = through;
        std::mem::replace(&mut self.walk, rest)
    }

    fn leaf(&mut self, visit: &Visit<false>, shared: &Shared) -> LeafRef {
        let (slot, away, packed) = if let Shape::Packed(cell) = visit.plan.shape() {
            let bytes = shared.reads.unread(&cell.erase(), &mut Default::default());
            let slot = shared.reads.cell(&cell.erase());
            let holds = Arc::new(Holds::nested(visit.holds.clone()));
            holds.hold(&slot);
            let packed = Packed {
                plan: visit.plan.clone(),
                holds,
                crossing: Mutex::default(),
            };
            (slot, bytes, Some(Arc::new(packed)))
        } else {
            let (slot, away) = Slot::leaf(
                &shared.reads,
                &visit.plan,
                visit.holds.clone(),
                shared.memory,
            );
            (slot, away, None)
        };
        let before = self.walk.counted.len();
        let dictionaries: Vec<_> = self
            .walk
            .path
            .iter()
            .rev()
            .filter_map(|(v, _)| match v.plan.shape() {
                Shape::Dict { values, .. } if v.rows().contains(&visit.base) => {
                    Some(shared.reads.cell(&values.entries().erase()))
                }
                _ => None,
            })
            .collect();
        let mut values = dictionaries
            .iter()
            .map(|slot| slot.value_bytes(&mut self.walk.counted))
            .sum::<usize>();
        if packed.is_none() {
            values += slot.value_bytes(&mut self.walk.counted)
        }
        if before > 0 && self.walk.counted.len() > before {
            self.walk.counted.retain(|_, index| {
                if *index < before {
                    return false;
                }
                *index -= before;
                true
            });
        }
        let input_bytes = if packed.is_some() {
            away
        } else {
            slot.weight()
        } + values;
        // A host that lends the leaf is taken to have its values too.
        let away = if away == 0 && slot.weight() > 0 {
            0
        } else {
            away + values
        };
        for (_, trial) in self
            .walk
            .refinements
            .iter_mut()
            .filter(|(end, _)| visit.base < *end)
        {
            trial.decided = trial.decided.saturating_sub(away as u64);
        }
        self.walk.found = (
            self.walk.found.0 + input_bytes,
            self.walk.found.1 + visit.plan.rows(),
        );
        LeafRef {
            rows: visit.rows(),
            input_bytes,
            away,
            slot,
            dictionaries,
            packed,
        }
    }

    fn deferred(&self, row: u64) -> Option<&Visit<false>> {
        let late = &self.walk.late;
        late.get(late.partition_point(|v| v.end() <= row))
    }

    /// The next cached range, or a gap already skipped by this walk.
    /// None means the walk needs to advance at this row.
    fn resume_at(&self, row: u64) -> Option<u64> {
        let leaf = self
            .leaves
            .back()
            .filter(|l| l.rows.end > row)
            .map(|_| self.leaf_at(row).rows.start);
        let late = self.deferred(row).map(|v| v.base);
        leaf.into_iter().chain(late).min().or_else(|| {
            self.walk
                .path
                .last()
                .map(|(v, _)| v.base)
                .filter(|&base| base > row)
        })
    }

    fn leaf_at(&self, row: u64) -> &LeafRef {
        &self.leaves[self.leaves.partition_point(|leaf| leaf.rows.end <= row)]
    }

    /// The child on the way to a row that another column has gone or looked to from the same struct, or from a
    /// concat of its chunks.
    fn visited(
        &self,
        parent: &Visit<false>,
        row: u64,
        path: &Path,
        shared: &Shared,
    ) -> Option<Visit<false>> {
        let place = parent.place();
        let steps = self
            .walk
            .path
            .iter()
            .zip(self.walk.path.iter().skip(1))
            .map(|((from, _), (to, _))| (from.place(), to));
        let mut steps = steps.chain(self.walk.early.iter().map(|(from, to)| (*from, to)));
        let (_, child) =
            steps.find(|(from, child)| *from == place && child.rows().contains(&row))?;
        let is_there = child.depth == parent.depth
            || shared.query.columns[self.field].path.get(parent.depth) == path.get(parent.depth);
        is_there.then(|| {
            Visit::new(
                Arc::clone(&child.plan),
                child.base,
                child.depth,
                &child.holds,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn descend<'a>(
        &mut self,
        row: u64,
        others: impl Iterator<Item = &'a Self> + Clone,
        ahead: &mut Rows,
        conditions: &[ConditionId],
        head: bool,
        gated: bool,
        wants: &mut Wants,
        shared: &Shared,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Descent> {
        // The next cursor starts with it.
        if let Some(leaf) = self.walk.last.take_if(|leaf| leaf.rows.contains(&row)) {
            self.leaves.push_back(leaf);
            return Ok(Descent::Found);
        }
        while self.walk.path.len() > 1
            && self
                .walk
                .path
                .last()
                .is_some_and(|(visit, _)| visit.end() <= row)
        {
            self.walk.path.pop();
        }
        let column = &shared.query.columns[self.field];
        loop {
            let (visit, refine) = self.walk.path.last_mut().unwrap();
            let mut local = Wants::default();
            let end = visit.end();
            // Conditions read the struct, not the booleans that say where it is null.
            let ids = if visit.depth > column.path.len() {
                &[]
            } else {
                conditions
            };
            let ask = Ask {
                conditions: ids,
                head,
                column: Some(&column.path),
            };
            if !visit.is_open() && visit.look(shared, &ask, ahead, &mut local, ctx)? {
                return Ok(Descent::Revisit);
            }
            let open = visit.is_open();
            let filter = conditions
                .iter()
                .find(|id| shared.first_reads(**id, self.field) && ahead.lacks(row..end, id));
            let output = self.field < shared.query.projected;
            let required = matches!(visit.plan.shape(), Shape::Unopened(_));
            let coarse = visit.plan.coarse_bytes();
            if filter.is_none() && !output && (!open || visit.plan.refinement().is_some()) {
                *visit = visit.remainder();
                *refine = None;
                return Ok(Descent::Skip(end));
            }
            // Resume at the dictionary, never at a code leaf without its values.
            let defer = gated
                && filter.is_none()
                && output
                && (matches!(visit.plan.shape(), Shape::Dict { .. })
                    || visit.plan.refinement().is_some()
                    || shared.reads.lend.is_some() && coarse.is_some());
            if defer && open {
                // Evidence may settle the filter after descent into codes.
                // Preserve each gather around this deferred range alone.
                let mut late = visit.remainder();
                if late.depth > column.path.len() {
                    for (parent, _) in self.walk.path.iter().rev().skip(1) {
                        if let Shape::Dict { values, .. } = parent.plan.shape() {
                            late.plan = Arc::new(ColumnPlan::dict(late.plan, Arc::clone(values))?);
                            late.depth = parent.depth;
                        }
                    }
                }
                self.walk.late.push_back(late);
                return Ok(Descent::Found);
            }
            if !defer
                && (open || coarse.is_none())
                && refine.is_none()
                && let Some(cell) = visit.plan.refinement()
            {
                // Required structure can progress alongside evidence.
                // An optional refinement competes with the remaining exact work.
                let wanted = required
                    || shared.query.rows.as_ref().is_some_and(|r| {
                        r.intersect(&RowSet::from_range(visit.rows())).len() < visit.plan.rows()
                    })
                    || coarse.is_none()
                    || {
                        let bytes = coarse.unwrap();
                        let cost = shared.reads.unread(&cell.erase(), &mut Default::default());
                        let link = shared.link();
                        let price = link.time(cost, cost as f64 / 8., head && shared.has_spare(0));
                        let live =
                            shared.expect_rows(ahead.count(row.max(visit.base)..visit.end()));
                        // Estimate avoided transfer in whole pages. A few
                        // rows spread across every page save no transfer.
                        let saving = if live == visit.plan.rows() {
                            Some(0.)
                        } else {
                            shared.ledger.page_width(self.field).map(|width| {
                                let mut at = visit.base;
                                let mut touched = 0;
                                while let Some(r) = ahead.next_row(at).filter(|&r| r < end) {
                                    let from = r - (r - visit.base) % width;
                                    at = from.saturating_add(width).min(end);
                                    touched += at - from;
                                }
                                1. - touched as f64 / visit.plan.rows() as f64
                            })
                        };
                        if let Some(&id) = filter {
                            let c = shared.query.conditions.get(id);
                            let exact = shared.ledger.exact(c, live, bytes, link, head);
                            let mut finer =
                                shared
                                    .ledger
                                    .optional(0, c, &column.path, Kind::Refinement, price);
                            finer.saved = finer.saved.max(saving.unwrap_or(0.));
                            matches!(Offer::choose(&[exact, finer]), Some(Action::Refine(_)))
                        } else {
                            // Output refinement competes with reading one whole
                            // leaf only once the selection is known.
                            price
                                < saving.unwrap_or(0.25)
                                    * link.time(bytes, bytes as f64 * 0.5, false)
                        }
                    };
                *refine = Some(if wanted {
                    Refine::Wanted(visit.slot(&cell.erase(), shared))
                } else {
                    Refine::Declined
                });
            }
            if let Some(Refine::Wanted(slot)) = refine {
                if !slot.is_done() {
                    let class = if required {
                        Class::Required
                    } else {
                        Class::Evidence
                    };
                    local.slots.push((Arc::clone(slot), class));
                } else if open || required && slot.value().is_err() {
                    match visit.refined(slot) {
                        Ok(finer) => {
                            if let Some(bytes) = coarse {
                                if let Shape::Concat { row_ends, .. } = finer.plan.shape()
                                    && let Some(&width) = row_ends.first()
                                {
                                    shared.ledger.refined(self.field, width);
                                }
                                if let Some(&id) = filter {
                                    let c = shared.query.conditions.get(id);
                                    let bytes = bytes as u64;
                                    self.walk.refinements.push((
                                        end,
                                        Trial::new(c, &column.path, Kind::Refinement, bytes),
                                    ));
                                }
                            }
                            (*visit, *refine) = (finer, None);
                            continue;
                        }
                        // The leaf can be read as it is.
                        Err(_) if !required => *refine = Some(Refine::Declined),
                        Err(error) => return Err(error),
                    }
                }
            }
            if !local.slots.is_empty() || !open {
                wants.evidence |= local.evidence;
                wants.slots.append(&mut local.slots);
                return Ok(Descent::Blocked);
            }
            // Below a validity the step depends on the column, so it is not taken from another.
            if visit.plan.dtype().is_struct()
                && !matches!(visit.plan.shape(), Shape::Validity { .. })
                && let Some(child) = others
                    .clone()
                    .find_map(|other| other.visited(visit, row, &column.path, shared))
            {
                self.walk.path.push((child, None));
                continue;
            }
            match visit.plan.shape() {
                Shape::Dict { codes, .. } => {
                    // The codes have their own statistics, unrelated to the logical field.
                    let child =
                        Visit::new(codes.clone(), visit.base, visit.depth + 1, &visit.holds);
                    self.walk.path.push((child, None));
                }
                Shape::Packed(_) | Shape::Leaf(..) => {
                    let visit = visit.remainder();
                    let leaf = self.leaf(&visit, shared);
                    self.leaves.push_back(leaf);
                    return Ok(Descent::Found);
                }
                Shape::Concat { .. } => {
                    let place = visit.place();
                    self.walk.early.retain(|(_, child)| child.end() > row);
                    let child = match self
                        .walk
                        .early
                        .iter()
                        .position(|(parent, child)| *parent == place && child.base <= row)
                    {
                        Some(early) => self.walk.early.swap_remove(early).1,
                        None => visit.child(row)?,
                    };
                    self.walk.path.push((child, None));
                }
                Shape::Struct { .. } => {
                    let child = match column.path.get(visit.depth) {
                        Some(index) => visit.plan.field(index.0)?,
                        None => crate::fields::all_valid(visit.plan.rows()),
                    };
                    let child = Visit::new(child, visit.base, visit.depth + 1, &visit.holds);
                    self.walk.path.push((child, None));
                }
                Shape::Validity { child, valid } => {
                    let (below, depth) = if !visit.plan.dtype().is_struct() {
                        // Scan consumes one leaf sequence. Use the same whole
                        // column recipe as a dictionary entry domain.
                        let plan = &visit.plan;
                        let array = Plan::array(
                            plan.rows(),
                            plan.dtype().clone(),
                            plan.materialize()?,
                            |d| Ok(d.array.as_ref().clone()),
                        );
                        (Arc::new(array), visit.depth)
                    } else if column.path.get(visit.depth).is_some() {
                        (Arc::clone(child), visit.depth)
                    } else {
                        (Arc::clone(valid), visit.depth + 1)
                    };
                    let child = Visit::new(below, visit.base, depth, &visit.holds);
                    self.walk.path.push((child, None));
                }
                Shape::Deletes { .. } => vortex_bail!("deletes below a field"),
                Shape::List { .. } => {
                    vortex_bail!("lists stored as offsets and elements are read on the seam only")
                }
                Shape::Unopened(_) => unreachable!("refined above"),
            }
        }
    }
}

impl Region {
    /// Resume output-only descents using the same walker. It can now
    /// skip whole children and price refinement with exact survivors.
    pub fn project(
        &mut self,
        late: &mut Vec<Column<Walk>>,
        shared: &Shared,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Drive> {
        loop {
            let mut wants = Wants::default();
            for column in late.iter_mut() {
                let span = column.walk.path[0].0.rows();
                let mut at = column.leaves.back().map_or(span.start, |l| l.rows.end);
                while let Some(row) = self.rows.next_row(at).filter(|&r| r < span.end) {
                    match column.descend(
                        row,
                        std::iter::empty(),
                        &mut self.rows,
                        &[],
                        true,
                        false,
                        &mut wants,
                        shared,
                        ctx,
                    )? {
                        Descent::Blocked => break,
                        Descent::Found => at = column.leaves.back().unwrap().rows.end,
                        _ => unreachable!("output has no remaining conditions"),
                    }
                }
            }
            if wants.slots.is_empty() {
                break;
            }
            if let wait @ Drive::Wait(_) = drive(&wants, self.span().start, shared)? {
                return Ok(wait);
            }
        }
        for mut column in late.drain(..) {
            if column.leaves.is_empty() {
                continue;
            }
            let i = self
                .columns
                .iter()
                .position(|c| c.field == column.field)
                .unwrap_or_else(|| {
                    self.columns.push(Column::new(column.field, ()));
                    self.columns.len() - 1
                });
            self.columns[i].leaves.append(&mut column.leaves);
        }
        for c in &mut self.columns {
            c.leaves
                .make_contiguous()
                .sort_unstable_by_key(|l| l.rows.start)
        }
        Ok(Drive::Ready)
    }
}
