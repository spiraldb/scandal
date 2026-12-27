//! A block has exactly one owner while runnable. Each live batch holds it
//! across waits. Slots and the ready queue point back weakly.
use super::*;
use crate::decode::{Arrived, Shared, backing, scope::Args};
use crate::plan::ColumnPlan;
use scandal::kernel::RowSet;
use std::sync::atomic::AtomicUsize;
use vortex_array::dtype::FieldMask;
use vortex_array::{ArrayRef, IntoArray, arrays::VarBinViewArray};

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
            args: vec![], cells: vec![],
        });
        g.ready.push(Arc::downgrade(&block));
    }

    pub(super) fn landed(user: User) {
        if let Some(block) = user.upgrade()
            && block.left.fetch_sub(1, AcqRel) == 1
            && let Some(g) = block.owner.upgrade()
        {
            g.ready.push(user);
            (g.notify)();
        }
    }

    pub(super) fn run(self: Arc<Self>, g: &Arc<Gather>) -> VortexResult<()> {
        let mut work = self.work.lock().take().expect("a single last arrival");
        work.hits.retain(|h| work.users[h.batch as usize].strong_count() != 0);
        if work.hits.is_empty() { return Ok(()) }
        // A fixed record can be a legal leaf. Resolve a sparse run by
        // address, without a linear search in its inputs for each record.
        let args: FxHashMap<_, _> = work.args.iter().map(|(a, s)| (a, s)).collect();
        let read = |a: &_| args.get(a)?.get().cloned().map(|result| result.map(|b| b.0));
        let at = Arrived::new(&read, &g.ctx, &work.scope);
        let result = work.decode(g, &at);
        let missing = at.missing.take();
        work.cells.extend(at.cells.take());
        match result {
            Ok(Some(array)) => return work.scatter(g, array),
            Err(e) => return Err(e),
            Ok(None) if missing.is_empty() => return Ok(()), // split among children
            Ok(None) => {}
        }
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
    ) -> VortexResult<Option<ArrayRef>> {
        let mut plan = self.plan.clone();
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
                        plan = plan.refined(fine)?;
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

        let selected = RowSet::from_indices(self.hits.iter().map(|h| h.lane).collect())?;
        at.chunk(&plan, 0, &selected, &vec![FieldMask::All].into(), &mut g.ctx.clone())
    }

    fn scatter(mut self, g: &Gather, array: ArrayRef) -> VortexResult<()> {
        g.decoded.fetch_add(array.nbytes() as u64, Relaxed);
        let array = if matches!(array.dtype(), DType::Utf8(_) | DType::Binary(_)) {
            let mut ctx = g.ctx.clone();
            array.execute::<VarBinViewArray>(&mut ctx)?.compact_buffers(&mut ctx)?.into_array()
        } else {
            array
        };
        let (_, backing) = backing::retain(g.io.memory.empty(), &array, &[], &self.args);
        let value = (array, Arc::new(backing));
        // Translate physical lanes to offsets in the distinct result.
        self.hits.sort_unstable_by_key(|h| h.lane);
        let mut last = None;
        let mut idx = 0;
        for hit in &mut self.hits {
            if last.is_some_and(|prev| prev != hit.lane) { idx += 1 }
            last = Some(hit.lane);
            hit.lane = idx;
        }
        vortex_ensure!(value.0.len() == idx as usize + 1, "wrong gather result length");
        self.hits.sort_unstable_by_key(|h| h.batch);
        for hits in self.hits.chunk_by(|a, b| a.batch == b.batch) {
            if let Some(batch) = self.users[hits[0].batch as usize].upgrade() {
                batch.put(self.column, &value, hits);
                if batch.left.fetch_sub(hits.len(), AcqRel) == hits.len() {
                    (g.notify)();
                }
            }
        }
        Ok(())
    }
}
