//! A block has exactly one owner while runnable. Each live batch holds it
//! across waits. Slots and the ready queue point back weakly.
use super::*;
use crate::decode::{Arrived, Shared, backing, scope::{Address, Args}};
use crate::plan::{ColumnPlan, Piece};
use crate::seam::Bytes;
use scandal_next_core::work::Slot;
use scandal::kernel::RowSet;
use std::sync::atomic::AtomicUsize;
use vortex_array::dtype::FieldMask;
use vortex_array::{ArrayRef, IntoArray, arrays::{PrimitiveArray, VarBinViewArray}};

type Input = Slot<VortexResult<Bytes>, User>;
// Slot, waiter and entries in the scope, arguments and pending queue.
pub(super) const PER_INPUT: usize = size_of::<Input>() + size_of::<User>()
    + size_of::<[(Address, Weak<Input>); 3]>();

#[derive(Clone, Copy)]
pub(super) struct Hit {
    pub batch: u32,
    pub ordinal: u32,
    pub lane: u64,
}

pub struct Block {
    owner: Weak<Gather>,
    left: AtomicUsize,
    work: Mutex<Option<Work>>,
}

struct Work {
    users: Arc<[Weak<Batch>]>,
    scope: Arc<Scope<User>>,
    column: usize,
    plan: Arc<ColumnPlan>,
    hits: Vec<Hit>,
    args: Args<User>,
    cells: Vec<Arc<Shared>>,
    storage: Vec<Charge>,
}

impl Block {
    pub(super) fn schedule(
        g: &Arc<Gather>,
        users: &Arc<[Weak<Batch>]>,
        scope: &Arc<Scope<User>>,
        column: usize,
        plan: Arc<ColumnPlan>,
        hits: Vec<Hit>,
    ) {
        let storage = vec![g.storage(size_of::<Self>() + hits.capacity() * size_of::<Hit>())];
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
            users: Arc::clone(users), scope: scope.clone(), column, plan, hits,
            args: vec![], cells: vec![], storage,
        });
        g.ready.push(Ready::Block(Arc::downgrade(&block)));
    }

    pub(super) fn landed(user: User) {
        if let Some(block) = user.upgrade()
            && block.left.fetch_sub(1, AcqRel) == 1
            && let Some(g) = block.owner.upgrade()
        {
            g.ready.push(Ready::Block(user));
            (g.notify)();
        }
    }

    pub(super) fn run(self: Arc<Self>, g: &Arc<Gather>) -> VortexResult<()> {
        let mut work = self.work.lock().take().expect("a single last arrival");
        work.hits.retain(|h| work.users[h.batch as usize].strong_count() != 0);
        if work.hits.is_empty() { return Ok(()) }
        // A fixed record can be a legal leaf. Resolve a sparse run by
        // address, without a linear search in its inputs for each record.
        let _lookup = g.storage(work.args.len() * size_of::<(&Address, &Arc<Input>)>());
        let args: FxHashMap<_, _> = work.args.iter().map(|(a, s)| (a, s)).collect();
        let read = |a: &_| args.get(a)?.get().cloned().map(|result| result.map(|b| b.0));
        let bill = |n| {
            g.expansion.fetch_max(n as u64, Relaxed);
            g.storage(n)
        };
        let mut at = Arrived::new(&read, &g.ctx, &work.scope);
        at.storage = Some(&bill);
        let result = work.decode(g, &at);
        let missing = at.missing.take();
        work.cells.extend(at.cells.take());
        drop(at);
        match result {
            Ok(Some((array, selected))) => return work.scatter(g, array, &selected),
            Err(e) => {
                // The last interested batch can depart during a turn.
                if work.hits.iter().any(|h| work.users[h.batch as usize].strong_count() > 0) {
                    return Err(e);
                }
                return Ok(());
            }
            Ok(None) if missing.is_empty() => return Ok(()), // split among children
            Ok(None) => {}
        }
        vortex_ensure!(
            missing.iter().all(|a| !matches!(a.source, crate::decode::scope::Source::Missing(_))),
            "unbound object in gather"
        );
        let _registration = g.storage(missing.len() * size_of::<[(Address, Arc<Input>); 2]>());
        g.inputs.fetch_add(missing.len() as u64, Relaxed);
        work.storage.push(g.storage(missing.len() * PER_INPUT));
        let inputs = work.scope.keyed(missing).0;
        work.args.extend(inputs.iter().cloned());
        *self.work.lock() = Some(work);
        self.left.store(inputs.len(), Release);
        let mut makers = vec![];
        for input in &inputs {
            input.1.require(Arc::downgrade(&self), &mut makers, input, Self::landed);
        }
        if !makers.is_empty() { g.subscribe(makers) }
        Ok(())
    }
}

impl Work {
    fn decode(
        &self,
        g: &Arc<Gather>,
        at: &Arrived<'_, User>,
    ) -> VortexResult<Option<(ArrayRef, RowSet)>> {
        let mut plan = self.plan.clone();
        let selection = || RowSet::from_indices(self.hits.iter().map(|h| h.lane).collect());
        let mut selected = None;
        loop {
            at.hold(&plan);
            if let Shape::Unopened(cell) = plan.shape() {
                let Some(open) = at.plan(cell)? else { return Ok(None) };
                plan = plan.refined(open)?;
                continue;
            }
            if let Some(cell) = plan.refinement() {
                match at.plan(cell) {
                    Ok(Some(fine)) => {
                        let fine = plan.refined(fine)?;
                        if let Shape::Concat { row_ends, .. } = fine.shape()
                            && row_ends.len() as u64 == plan.rows()
                        {
                            let rows = selection()?;
                            let whole = g.io.whole(&plan, 0, &rows, g.depth);
                            selected = Some(rows);
                            if whole { break }
                        }
                        plan = fine;
                        continue;
                    }
                    Ok(None) => return Ok(None),
                    Err(_) => { at.missing.take(); }
                }
            }
            break;
        }
        if let Shape::Concat { row_ends, .. } = plan.shape()
            && row_ends.len() as u64 != plan.rows()
        {
            let _split = g.storage(self.hits.len() * size_of::<Hit>());
            let mut parts = FxHashMap::<usize, Vec<Hit>>::default();
            for &hit in &self.hits {
                let (i, lane) = locate(row_ends, hit.lane);
                parts.entry(i).or_default().push(Hit { lane, ..hit });
            }
            let held = at.held.take();
            let scope = if held.is_empty() {
                self.scope.clone()
            } else {
                let mut scope = Scope::below(&self.scope);
                scope.keep(at.cells.take());
                scope.hold(held);
                Arc::new(scope)
            };
            for (i, hits) in parts {
                Block::schedule(g, &self.users, &scope, self.column, plan.get(i)?, hits);
            }
            (g.notify)();
            return Ok(None);
        }

        let selected = selected.map_or_else(selection, Ok)?;
        let pieces = if matches!(plan.shape(), Shape::Concat { .. }) { selected.len() as usize } else { 1 };
        let _pieces = g.storage(pieces * size_of::<(u64, Arc<ColumnPlan>, Piece, Address)>());
        let array = at.chunk(&plan, 0, &selected, &vec![FieldMask::All].into(), &mut g.ctx.clone())?;
        Ok(array.map(|a| (a, selected)))
    }

    fn scatter(mut self, g: &Gather, array: ArrayRef, selected: &RowSet) -> VortexResult<()> {
        g.decoded.fetch_add(array.nbytes() as u64, Relaxed);
        // A sparse take can still reference the entire page.
        g.expansion.fetch_max(array.nbytes() as u64, Relaxed);
        g.make_room(g.headroom());
        let memory = &g.io.memory;
        let (_, backing) = backing::retain(memory.empty(), &array, &[], &self.args);
        // Resolve dictionary references before keeping even one lane.
        // Normal string compaction can still slice a contiguous value
        // and keep its entire page alive through the last batch.
        let mut ctx = g.ctx.clone();
        let array = match array.dtype() {
            DType::Utf8(_) | DType::Binary(_) => array.execute::<VarBinViewArray>(&mut ctx)?
                .compact_with_threshold(f64::INFINITY, &mut ctx)?.into_array(),
            DType::Primitive(..) => array.execute::<PrimitiveArray>(&mut ctx)?.into_array(),
            _ => array,
        };
        let (_, backing) = backing::retain(memory.empty(), &array, &backing, &self.args);
        g.packed.fetch_add(array.nbytes() as u64, Relaxed);
        let value = (array, Arc::new(backing));
        vortex_ensure!(value.0.len() as u64 == selected.len(), "wrong gather result length");
        // Keep the subscribers in announcement order. The selection
        // already gives the packed offset of every duplicate lane.
        let ranks = selected.ranks();
        for hit in &mut self.hits {
            hit.lane = ranks.before(hit.lane);
        }
        for hits in self.hits.chunk_by(|a, b| a.batch == b.batch) {
            if let Some(batch) = self.users[hits[0].batch as usize].upgrade() {
                batch.put(self.column, &value, hits);
                if batch.left.fetch_sub(hits.len(), AcqRel) == hits.len() {
                    if self.users.len() == 1 {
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
