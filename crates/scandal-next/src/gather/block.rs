//! A block has exactly one owner while runnable. Each live batch holds it
//! across waits. Slots and the ready queue point back weakly.
use super::*;
use crate::decode::prepare::compact;
use crate::decode::{Arrived, Shared, scope::Args};
use crate::execution::evaluation::scheduler::Price;
use crate::plan::{ColumnPlan, Cuts, Need};
use rustc_hash::FxHashSet;
use std::cell::Cell;
use std::sync::atomic::AtomicUsize;
use vortex_array::ArrayRef;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::dtype::FieldMask;

#[derive(Clone, Copy)]
pub(super) struct Hit {
    pub batch: u32,
    pub ordinal: u32,
    pub lane: u64,
}

fn layout(
    g: &Gather,
    at: &Arrived<'_, User>,
    plan: &Arc<ColumnPlan>,
    rows: &RowSet,
    width: &AtomicU64,
) -> bool {
    let mut spans = vec![];
    if crate::decode::page_inputs(plan, rows, at.scope, &mut spans, &mut vec![], &mut vec![])
        .is_err()
    {
        return true;
    }
    let price = Price::of(&g.io, g.workers, g.open_blocks());
    price.refine(
        &at.scope.keyed(spans).0,
        &at.scope.keyed(at.missing.borrow().clone()).0,
        0..plan.rows(),
        rows,
        (width.load(Relaxed), 0.),
        (at.scope.clock)(),
    )
}

pub struct Block {
    owner: Weak<Gather>,
    left: AtomicUsize,
    work: Mutex<Option<Work>>,
}

#[derive(Clone)]
enum Target {
    Field(usize, Arc<ColumnPlan>, Option<(Arc<ColumnPlan>, u64)>),
    Open(Arc<Plan>),
    Deletes(Arc<Plan>, Arc<dyn crate::plan::AnyCell>),
}

struct Work {
    _live: Arc<()>,
    users: Arc<[Weak<Batch>]>,
    scope: Arc<Scope<User>>,
    target: Target,
    hits: Vec<Hit>,
    args: Args<User>,
    cells: Vec<Arc<Shared>>,
}

fn live(user: &Weak<Batch>) -> bool {
    user.upgrade().is_some_and(|b| !b.cancelled.load(Acquire))
}

impl Block {
    // Only surviving subscribers reach fields, in child coordinates.
    pub(super) fn route(
        g: &Arc<Gather>,
        users: &Arc<[Weak<Batch>]>,
        parent: &Arc<Scope<User>>,
        plan: Arc<Plan>,
        hits: Vec<Hit>,
    ) -> VortexResult<()> {
        if hits.is_empty() {
            return Ok(());
        }
        let scope = if (plan.held().is_empty() && plan.objects().is_empty())
            || Arc::ptr_eq(&plan, &g.plan)
        {
            parent.clone()
        } else {
            let mut scope = Scope::below(parent);
            scope.list(plan.objects());
            scope.hold(plan.held().to_vec());
            Arc::new(scope)
        };
        match plan.shape() {
            Shape::Concat { row_ends, .. } => {
                let mut groups = FxHashMap::<usize, Vec<Hit>>::default();
                for hit in hits {
                    let (index, lane) = locate(row_ends, hit.lane);
                    groups.entry(index).or_default().push(Hit { lane, ..hit });
                }
                for (index, hits) in groups {
                    Self::route(g, users, &scope, plan.get(index)?, hits)?;
                }
            }
            Shape::Unopened(_) => Self::schedule(g, users, &scope, Target::Open(plan), hits),
            Shape::Deletes { child, deleted } => {
                // A decoded block can include speculative deleted lanes.
                g.deletes.store(true, Release);
                let rows = RowSet::from_indices(hits.iter().map(|h| h.lane).collect())?;
                let flags = deleted.for_selection(&rows);
                let target = Target::Deletes(
                    child.clone(),
                    flags.as_ref().unwrap_or(deleted).delete_set()?.erase(),
                );
                Self::schedule(g, users, &scope, target, hits);
            }
            Shape::Struct { .. } => {
                if g.columns.is_empty() {
                    for hits in hits.chunk_by(|a, b| a.batch == b.batch) {
                        if let Some(batch) = users[hits[0].batch as usize].upgrade() {
                            batch.complete(g, hits.len());
                        }
                    }
                }
                for (col, &field) in g.columns.iter().enumerate() {
                    if Work::reuse(g, users, &hits, col, plan.rows())? {
                        continue;
                    }
                    let local = Arc::new(Scope::below(&scope));
                    let target = Target::Field(col, plan.field(field)?, None);
                    Self::schedule(g, users, &local, target, hits.clone());
                }
            }
            _ => return Err(VortexError::external("expected a row group")),
        }
        Ok(())
    }

    fn schedule(
        g: &Arc<Gather>,
        users: &Arc<[Weak<Batch>]>,
        scope: &Arc<Scope<User>>,
        target: Target,
        hits: Vec<Hit>,
    ) {
        let block = Arc::new(Self {
            owner: Arc::downgrade(g),
            left: 0.into(),
            work: Mutex::default(),
        });
        for same in hits.chunk_by(|a, b| a.batch == b.batch) {
            if let Some(user) = users[same[0].batch as usize].upgrade() {
                user.blocks.lock().push(Arc::clone(&block));
            }
        }
        *block.work.lock() = Some(Work {
            _live: g.blocks.clone(),
            users: Arc::clone(users),
            scope: scope.clone(),
            target,
            hits,
            args: vec![],
            cells: vec![],
        });
        g.ready.push(Ready::Block(Arc::downgrade(&block)));
    }

    // A block can be waiting for several independent addresses. Retire
    // its old wait list as a unit and derive needs again for survivors.
    // Late arrivals still name the old block and cannot complete the new one.
    pub(super) fn withdraw(&self, gone: *const Batch) {
        let work = {
            let mut slot = self.work.lock();
            let Some(w) = slot.as_ref() else { return };
            // A single indivisible leaf input remains shared by every surviving lane.
            if w.args.len() == 1
                && matches!(&w.target, Target::Field(_, p, None)
                if matches!(p.shape(), Shape::Leaf(_)) && p.refinement().is_none())
            {
                return;
            }
            if !w
                .hits
                .iter()
                .any(|h| w.users[h.batch as usize].as_ptr() == gone)
            {
                return;
            }
            slot.take().unwrap()
        };
        let Some(g) = self.owner.upgrade() else {
            return;
        };
        let hits = work
            .hits
            .into_iter()
            .filter(|h| work.users[h.batch as usize].as_ptr() != gone)
            .collect::<Vec<_>>();
        if !hits.is_empty() {
            Self::schedule(&g, &work.users, &work.scope, work.target, hits);
        }
    }

    pub(super) fn landed(user: User) {
        if let Some(block) = user.0.upgrade()
            && block.left.fetch_sub(1, AcqRel) == 1
            && let Some(g) = block.owner.upgrade()
        {
            g.ready.push(Ready::Block(user.0.clone()));
            (g.notify)();
        }
    }

    pub(super) fn run(self: Arc<Self>, g: &Arc<Gather>) -> VortexResult<()> {
        let Some(mut work) = self.work.lock().take() else {
            return Ok(());
        };
        work.retain_live();
        if work.hits.is_empty() {
            return Ok(());
        }
        let epoch = g.epoch.load(Acquire);
        let job = Ready::Block(Arc::downgrade(&self));
        let short = Cell::new(false);
        let bill = |n| {
            g.storage(n, &job).ok_or_else(|| {
                short.set(true);
                VortexError::external("waiting for head credit")
            })
        };
        g.make_room(g.headroom());
        let result = work.attempt(g, &bill, &short);
        if short.get() {
            *self.work.lock() = Some(work);
            g.park(job, epoch);
            return Ok(());
        }
        let Some(inputs) = result? else { return Ok(()) };
        // The wave already owns the weak references. Record only the
        // batch indices interested in this particular block.
        let waiter = Arc::new((
            Arc::downgrade(&self),
            work.users.clone(),
            work.hits
                .chunk_by(|a, b| a.batch == b.batch)
                .map(|same| same[0].batch)
                .collect::<Box<[_]>>(),
        ));
        *self.work.lock() = Some(work);
        self.left.store(inputs.len(), Release);
        let mut makers = vec![];
        for input in &inputs {
            input
                .1
                .require(Arc::clone(&waiter), &mut makers, input, Self::landed);
        }
        // Cancellation may have crossed this worker turn.
        for &i in &waiter.2 {
            let user = &waiter.1[i as usize];
            if !live(user) {
                self.withdraw(user.as_ptr());
            }
        }
        if !makers.is_empty() {
            g.subscribe(makers)
        }
        Ok(())
    }
}

type Bill<'a> = dyn Fn(usize) -> VortexResult<Charge> + 'a;

impl Work {
    fn retain_live(&mut self) -> bool {
        let before = self.hits.len();
        let mut last = None;
        self.hits.retain(|h| {
            if let Some((batch, alive)) = last
                && batch == h.batch
            {
                return alive;
            }
            let alive = live(&self.users[h.batch as usize]);
            last = Some((h.batch, alive));
            alive
        });
        before != self.hits.len()
    }

    fn start(users: &[Weak<Batch>], hits: &[Hit]) -> Option<u64> {
        hits.iter().find_map(|h| {
            let b = users[h.batch as usize].upgrade()?;
            Some(b.positions[h.ordinal as usize] - h.lane)
        })
    }

    // The field and physical coordinates already identify the decoded
    // result. A hit needs neither a lazy child nor a scheduled worker.
    fn reuse(
        g: &Gather,
        users: &[Weak<Batch>],
        hits: &[Hit],
        col: usize,
        rows: u64,
    ) -> VortexResult<bool> {
        if g.cached.load(Relaxed) == 0 {
            return Ok(false);
        }
        let Some(start) = Self::start(users, hits) else {
            return Ok(false);
        };
        let key = (g.columns[col], start, start + rows);
        let (value, lanes) = {
            let recent = g.recent.lock();
            let Some(((Held::Column(a, lanes), _), _)) = recent.get(&key) else {
                return Ok(false);
            };
            (a.clone(), lanes.clone())
        };
        if lanes.len() != rows && hits.iter().any(|h| !lanes.contains(h.lane)) {
            return Ok(false);
        }
        Self::distribute(users, hits, g, col, &value, &lanes, rows)?;
        Ok(true)
    }

    fn attempt(
        &mut self,
        g: &Arc<Gather>,
        bill: &Bill<'_>,
        short: &Cell<bool>,
    ) -> VortexResult<Option<Args<User>>> {
        // A fixed record can be a legal leaf. Resolve a sparse run by
        // address, without a linear search in its inputs for each record.
        let read = crate::reads::indexed(&self.args);
        let opened = |n| {
            g.expansion.fetch_max(n as u64, Relaxed);
            bill(n)
        };
        let mut at = Arrived::new(&read, &g.ctx, &self.scope);
        at.storage = Some(&opened);
        // Only an uncommitted decode can retry. Routing consumes the
        // entire input before it can publish even one child or exclusion.
        let mut hits = std::mem::take(&mut self.hits);
        let result = self.decode(g, &at, short, &mut hits);
        self.hits = hits;
        let missing = at.missing.take();
        self.cells.extend(at.cells.take());
        drop(at);
        drop(read);
        match result {
            Ok(Some((array, selected))) => return self.scatter(g, array, &selected).map(|()| None),
            Err(e) => {
                // Cancellation can cross the codec itself. Re-evaluate
                // only the surviving lanes before attributing the error.
                if short.get() || !self.retain_live() {
                    return Err(e);
                }
                if !self.hits.is_empty() {
                    Block::schedule(
                        g,
                        &self.users,
                        &self.scope,
                        self.target.clone(),
                        std::mem::take(&mut self.hits),
                    );
                    (g.notify)();
                }
                return Ok(None);
            }
            Ok(None) if missing.is_empty() => return Ok(None), // split among children
            Ok(None) => {}
        }
        vortex_ensure!(
            missing
                .iter()
                .all(|a| !matches!(a.source, crate::decode::scope::Source::Missing(_))),
            "unbound object in gather"
        );
        let inputs = self.scope.keyed(missing).0;
        self.args.extend(inputs.iter().cloned());
        Ok(Some(inputs))
    }

    fn decode(
        &self,
        g: &Arc<Gather>,
        at: &Arrived<'_, User>,
        short: &Cell<bool>,
        hits: &mut Vec<Hit>,
    ) -> VortexResult<Option<(ArrayRef, RowSet)>> {
        let (column, mut plan, mut validity) = match self.target.clone() {
            Target::Field(column, plan, validity) => (column, plan, validity),
            Target::Open(plan) => {
                let Shape::Unopened(cell) = plan.shape() else {
                    unreachable!()
                };
                let Some(value) = at.value(&cell.erase())? else {
                    return Ok(None);
                };
                let file = plan.refined(value.downcast_ref::<Arc<Plan>>().unwrap().clone())?;
                // A directory reserves more addresses than a file contains.
                let mut hits = std::mem::take(hits);
                hits.retain(|hit| {
                    if hit.lane < file.rows() {
                        return true;
                    }
                    if let Some(batch) = self.users[hit.batch as usize].upgrade() {
                        batch.exclude(g, hit.ordinal);
                    }
                    false
                });
                // Descendants retain the footer through their last turn.
                let scope = Scope::below(&self.scope);
                scope.keep(self.cells.clone());
                scope.keep(at.cells.take());
                Block::route(g, &self.users, &Arc::new(scope), file, hits)?;
                (g.notify)();
                return Ok(None);
            }
            Target::Deletes(child, cell) => {
                let Some(value) = at.value(&cell)? else {
                    return Ok(None);
                };
                let deleted = value.downcast_ref::<RowSet>().expect("delete set");
                vortex_ensure!(
                    deleted.bounds().is_none_or(|b| b.end <= child.rows()),
                    "delete outside group"
                );
                let (gone, live): (Vec<_>, Vec<_>) = std::mem::take(hits)
                    .into_iter()
                    .partition(|hit| deleted.contains(hit.lane));
                Block::route(g, &self.users, &self.scope, child, live)?;
                for hit in gone {
                    if let Some(batch) = self.users[hit.batch as usize].upgrade() {
                        batch.exclude(g, hit.ordinal);
                    }
                }
                (g.notify)();
                return Ok(None);
            }
        };
        let selection = || RowSet::from_indices(hits.iter().map(|h| h.lane).collect());
        let mut selected = None;
        let mut whole = false;
        let mut account = None;
        loop {
            at.hold(&plan);
            if let Shape::Validity { child, valid } = plan.shape() {
                // The list decoder applies validity before accessing offsets.
                if matches!(child.shape(), Shape::List { .. }) {
                    break;
                }
                validity = Some((valid.clone(), 0));
                plan = child.clone();
                continue;
            }
            if let Shape::Unopened(cell) | Shape::Packed(cell) = plan.shape()
                && (matches!(plan.shape(), Shape::Unopened(_)) || plan.refinement().is_none())
            {
                let Some(open) = at.plan(cell)? else {
                    return Ok(None);
                };
                plan = plan.refined(open)?;
                continue;
            }
            let Some(cell) = plan.refinement() else { break };
            let width = &g.widths[column];
            plan = match at.plan(cell) {
                Ok(Some(fine)) => {
                    let fine = plan.refined(fine)?;
                    if let Shape::Concat { row_ends, .. } = fine.shape()
                        && row_ends.len() > 1
                    {
                        width.store(fine.rows().div_ceil(row_ends.len() as u64), Relaxed);
                        if matches!(plan.shape(), Shape::Leaf(_))
                            && let Some((key, visits)) =
                                self.visits(g, &plan, row_ends, hits, column)
                        {
                            if Price::keep_leaf(plan.rows(), visits) {
                                whole = true;
                                break;
                            }
                            account = Some((key, 0u64));
                        }
                        if row_ends.len() as u64 == plan.rows()
                            && !layout(g, at, &plan, selected.insert(selection()?), width)
                        {
                            break;
                        }
                    }
                    fine
                }
                Err(e) if short.get() => return Err(e),
                Ok(None) if layout(g, at, &plan, selected.insert(selection()?), width) => {
                    return Ok(None);
                }
                _ => {
                    at.missing.take();
                    break;
                }
            };
        }
        if let Shape::Concat { row_ends, .. } = plan.shape()
            && row_ends.len() as u64 != plan.rows()
        {
            let mut parts = FxHashMap::<usize, Vec<Hit>>::default();
            for hit in std::mem::take(hits) {
                let (i, lane) = locate(row_ends, hit.lane);
                parts.entry(i).or_default().push(Hit { lane, ..hit });
            }
            let held = at.held.take();
            let scope = if held.is_empty() && at.cells.borrow().is_empty() && self.cells.is_empty()
            {
                self.scope.clone()
            } else {
                let mut scope = Scope::below(&self.scope);
                scope.keep(self.cells.clone());
                scope.keep(at.cells.take());
                scope.hold(held);
                Arc::new(scope)
            };
            for (i, hits) in parts {
                let start = i.checked_sub(1).map_or(0, |j| row_ends[j]);
                if Work::reuse(g, &self.users, &hits, column, row_ends[i] - start)? {
                    continue;
                }
                if let Some((_, paid)) = &mut account
                    && hits.iter().any(|h| live(&self.users[h.batch as usize]))
                {
                    *paid = paid.saturating_add(row_ends[i] - start);
                }
                let flags = validity
                    .as_ref()
                    .map(|(valid, base)| (valid.clone(), base + start));
                Block::schedule(
                    g,
                    &self.users,
                    &scope,
                    Target::Field(column, plan.get(i)?, flags),
                    hits,
                );
            }
            if let Some((key, paid)) = account
                && paid != 0
            {
                g.retain(Held::Visits(paid), Some(key));
            }
            (g.notify)();
            return Ok(None);
        }

        let selected = selected.map_or_else(selection, Ok)?;
        let wanted = vec![FieldMask::All].into();
        let mut ctx = g.ctx.clone();
        let pack = |a: ArrayRef, ctx: &mut ExecutionCtx| {
            g.decoded.fetch_add(a.nbytes(), Relaxed);
            g.expansion.fetch_max(a.nbytes(), Relaxed);
            compact(a, ctx)
        };
        let mut decode = |rows: &RowSet| -> VortexResult<Option<ArrayRef>> {
            let mut array = at.chunk(&plan, 0, rows, &wanted, &mut ctx)?;
            if let Some((valid, base)) = &validity {
                let lanes = rows.shifted_forward(*base)?;
                array = array
                    .zip(at.chunk(valid, 0, &lanes, &wanted, &mut ctx)?)
                    .map(|(a, flags)| ColumnPlan::mask(a, flags, &mut ctx))
                    .transpose()?;
            }
            array.map(|a| pack(a, &mut ctx)).transpose()
        };
        let cover = if whole {
            Some(RowSet::from_range(0..plan.rows()))
        } else {
            self.cover(g, &plan, &selected, hits)
        };
        if let Some(all) = cover {
            // Apply validity to the same lanes. A failure on a speculative
            // lane says nothing about the subscribers. Retry just their lanes.
            match decode(&all) {
                Ok(array) => return Ok(array.map(|a| (a, all))),
                Err(e) if short.get() => return Err(e),
                Err(_) => {
                    at.missing.take();
                }
            }
        }
        Ok(decode(&selected)?.map(|a| (a, selected)))
    }

    fn shared(g: &Gather, hits: &[Hit]) -> bool {
        !g.ended.load(Acquire) && hits.first().map(|h| h.batch) != hits.last().map(|h| h.batch)
    }

    // Union in units the codec can skip. Neither distant endpoints
    // nor repeated visits justify decoding the blocks in a hole.
    fn cover(
        &self,
        g: &Gather,
        plan: &ColumnPlan,
        selected: &RowSet,
        hits: &[Hit],
    ) -> Option<RowSet> {
        let Shape::Leaf(leaf) = plan.shape() else {
            return None;
        };
        let future = g.future.load();
        let rows = plan.rows();
        if selected.len() == rows || future.is_empty() && !Self::shared(g, hits) {
            return None;
        }
        let start = Self::start(&self.users, hits)?;
        let range = start..start + rows;
        if !Self::shared(g, hits)
            && !future
                .iter()
                .filter_map(Weak::upgrade)
                .any(|b| !b.cancelled.load(Acquire) && b.touches(range.clone()))
        {
            return None;
        }
        // Make one union before walking the unit boundaries. Before the
        // index lands there may be one boundary per row.
        let demand = || {
            let mut lanes = vec![];
            for b in future.iter().filter_map(Weak::upgrade) {
                if !b.cancelled.load(Acquire) {
                    lanes.extend(
                        b.positions
                            .iter()
                            .filter(|r| range.contains(r))
                            .map(|r| r - start),
                    );
                }
            }
            Some(selected.union(&RowSet::from_indices(lanes).ok()?))
        };
        let cover = if leaf.codec().block_end(leaf.part, 0).is_some() {
            let demand = demand()?;
            let mut ranges = vec![];
            let mut from = 0;
            while from < rows {
                let end = leaf.codec().block_end(leaf.part, from)?;
                if end <= from || end > rows {
                    return None;
                }
                if demand.overlaps_range(from..end) {
                    ranges.push(from..end);
                }
                from = end;
            }
            RowSet::from_ranges(ranges)
        } else if leaf.cuts(None) == Cuts::Whole {
            RowSet::from_range(0..rows)
        } else {
            let union = demand()?;
            if union.len() != rows {
                return None;
            }
            union
        };
        (cover.len() > selected.len() && self.fits(g, plan, cover.len())).then_some(cover)
    }

    // Fine addresses are still optional. Count each demanded unit once,
    // including later batches outside this wave. Only actual misses add
    // to the running cost when we split, never a retry or a cache hit.
    fn visits(
        &self,
        g: &Gather,
        plan: &ColumnPlan,
        ends: &[u64],
        hits: &[Hit],
        column: usize,
    ) -> Option<(Key, u64)> {
        let future = g.future.load();
        if (future.is_empty() && !Self::shared(g, hits)) || !self.fits(g, plan, plan.rows()) {
            return None;
        }
        let start = Self::start(&self.users, hits)?;
        let key = (g.columns[column], start, start + plan.rows());
        let past = match g.recent.lock().get(&key) {
            Some(((Held::Visits(rows), _), _)) => *rows,
            _ => 0,
        };
        let mut seen = FxHashSet::default();
        let mut visits = 0u64;
        let mut visit = |lane| {
            let (i, offset) = locate(ends, lane);
            if seen.insert(i) {
                visits = visits.saturating_add(ends[i] - (lane - offset));
            }
        };
        for h in hits {
            visit(h.lane);
        }
        let mut later = Self::shared(g, hits);
        for b in future.iter().filter_map(Weak::upgrade) {
            if !b.cancelled.load(Acquire) {
                for &r in b.positions.iter() {
                    if (start..key.2).contains(&r) {
                        later = true;
                        visit(r - start);
                    }
                }
            }
        }
        later.then_some((key, past.saturating_add(visits)))
    }

    fn fits(&self, g: &Gather, plan: &ColumnPlan, rows: u64) -> bool {
        let estimate = if let Some(width) = plan.dtype().element_size() {
            rows.saturating_mul(width as u64)
        } else {
            // Before observing expansion, allow for the payload and its views.
            let bytes = self
                .args
                .iter()
                .map(|(a, _)| u64::from(a.span.len))
                .sum::<u64>();
            let bytes = match plan.shape() {
                Shape::Leaf(leaf) => bytes.max(
                    leaf.inputs()
                        .iter()
                        .map(|n| match n {
                            Need::Bytes(s) => u64::from(s.len),
                            Need::Value(_) => 0,
                        })
                        .sum(),
                ),
                _ => bytes,
            };
            let views = rows.saturating_mul(size_of::<BinaryView>() as u64);
            g.expansion.load(Relaxed).max(bytes.saturating_add(views))
        };
        estimate <= g.io.memory.available() as u64
    }

    fn scatter(&mut self, g: &Gather, array: ArrayRef, selected: &RowSet) -> VortexResult<()> {
        let Target::Field(column, plan, _) = &self.target else {
            unreachable!()
        };
        vortex_ensure!(
            array.len() as u64 == selected.len(),
            "wrong gather result length"
        );
        g.pages.fetch_add(1, Relaxed);
        g.make_room(g.headroom());
        if let Some(start) = Self::start(&self.users, &self.hits) {
            let range = start..start + plan.rows();
            let future = g.future.load();
            let touches = |b: &Weak<Batch>| {
                b.upgrade()
                    .is_some_and(|b| !b.cancelled.load(Acquire) && b.touches(range.clone()))
            };
            if Self::shared(g, &self.hits) || future.iter().any(touches) {
                let key = (g.columns[*column], start, range.end);
                g.covered.fetch_add(plan.rows(), Relaxed);
                let decoded = Held::Column(array.clone(), selected.clone());
                if Self::shared(g, &self.hits)
                    || future
                        .iter()
                        .filter_map(Weak::upgrade)
                        .any(|b| !b.cancelled.load(Acquire) && decoded.wanted(&b, key))
                {
                    g.retain(decoded, Some(key));
                } else if g.ended.load(Acquire) && self.args.len() == 1 {
                    let (addr, slot) = &self.args[0];
                    if addr.source == g.scope.bind(addr.span).source
                        && let Some(Ok(bytes)) = slot.get()
                    {
                        g.retain(Held::Input(bytes.0.clone()), Some(key));
                    }
                }
            }
        }
        self.args.clear();
        self.cells.clear();
        g.packed.fetch_add(array.nbytes(), Relaxed);
        Self::distribute(
            &self.users,
            &self.hits,
            g,
            *column,
            &array,
            selected,
            plan.rows(),
        )
    }

    fn distribute(
        users: &[Weak<Batch>],
        hits: &[Hit],
        g: &Gather,
        column: usize,
        value: &ArrayRef,
        lanes: &RowSet,
        rows: u64,
    ) -> VortexResult<()> {
        let ranks = (lanes.len() != rows).then(|| lanes.ranks());
        for hits in hits.chunk_by(|a, b| a.batch == b.batch) {
            if let Some(batch) = users[hits[0].batch as usize].upgrade() {
                batch.put(column, value, hits, |lane| {
                    ranks.as_ref().map_or(lane, |r| r.before(lane))
                });
                if batch.left.fetch_sub(hits.len(), AcqRel) == hits.len() {
                    if users.len() == 1 {
                        batch.publish(g)?;
                    } else {
                        g.ready.push(Ready::Batch(Arc::downgrade(&batch)));
                        (g.notify)();
                    }
                }
            }
        }
        Ok(())
    }
}
