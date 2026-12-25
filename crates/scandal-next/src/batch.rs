//! Filtering and projecting one batch.

use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_array::arrays::StructArray;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_err};

use crate::condition::{Condition, ConditionId};
use crate::evidence::Recheck;
use crate::ledger::Form;
use crate::policy::speculate;
use crate::reads::{Class, Urgency, Waiter};
use crate::region::Region;
use crate::resolve::{Drive, Slot, Until, Wave};
use crate::scan::{Clock, Shared};

pub struct Batch {
    region: Region,
    advice: Vec<ConditionId>,
    epoch: u64,
    /// Open conditions when the batch was cut, and the bytes that only their survivors need.
    waiting: Vec<ConditionId>,
    waiting_bytes: usize,
}

pub enum Outcome {
    Wait(Batch, Arc<Waiter>),
    /// The next stage needs this much memory.
    Starved(Batch, usize),
    Rows(Option<ArrayRef>),
}

impl Batch {
    pub fn rows(&self) -> &Range<u64> { self.region.span() }
    #[cfg(test)]
    pub fn assert_compact(&self) { self.region.assert_compact() }

    pub fn build(batches: &mut Vec<Self>, join: bool, region: Region, epoch: u64) {
        if join && let Some(last) = batches.last_mut() && last.epoch == epoch && last.region.compatible(&region) {
            last.region.append(region);
        } else {
            batches.push(Self { region, advice: vec![], epoch, waiting: vec![], waiting_bytes: 0 });
        }
    }

    /// Rows that will be output whatever is still read, unless it fails.
    pub fn certain(&self, shared: &Shared) -> u64 {
        let certain = self.region.visible() && self.next_condition(shared).is_none();
        if certain { self.region.live().len() } else { 0 }
    }

    /// Candidates, and what may exclude some of them before anything else has been read.
    pub fn unread(&self) -> Option<(RowSet, Vec<Arc<Recheck>>)> { self.region.rechecks().then(|| self.region.unread()) }

    pub fn candidates(&self) -> u64 { self.region.live().len() }

    /// What to register for the first wave, and what is worth reading along with it.
    pub fn register(&mut self, shared: &Shared, waiter: &Arc<Waiter>, wave: &mut Wave) {
        let at = self.rows().start;
        let next = self.next_condition(shared);
        let required = Urgency { class: Class::Required, at };
        wave.push(&self.wave(shared, next), required, Some(waiter));
        let Some(next) = next else { return };
        self.waiting = shared.conditions.iter().map(Condition::id).filter(|id| !self.is_settled(shared, *id)).collect();
        let fields: Vec<_> = shared.demanded.iter().copied().filter(|field| !shared.takes(next).contains(field)
            && (shared.projected.contains(field) || self.waiting.iter().any(|id| shared.takes(*id).contains(field)))).collect();
        self.waiting_bytes = self.projected_bytes(shared);
        let slots = self.slots(&fields, &self.region.live());
        let mut counted = vec![];
        let bytes = slots.iter().map(|slot| slot.weight() + slot.value_bytes(&mut counted)).sum();
        let fits = shared.reads.reserved() + wave.bytes() + bytes <= shared.memory;
        if fits && shared.has_spare(wave.bytes()) && speculate(shared.ledger.useful(&self.waiting), shared.round_trip_bytes(), bytes) {
            wave.push(&slots, Urgency { class: Class::Speculative, at }, None);
        }
    }

    /// `allowed` is the memory it may add to what is reserved, for the stage that asked for it.
    pub fn run(mut self, shared: &Shared, mut allowed: usize, now_ns: Clock, ctx: &mut ExecutionCtx) -> VortexResult<Outcome> {
        loop {
            let epoch = shared.epoch();
            if epoch != self.epoch {
                self.region.recheck(|r| r.excluded(shared, epoch, ctx))?;
                self.epoch = epoch;
            }
            if self.region.live().is_empty() { self.settled(shared); return Ok(Outcome::Rows(None)) }
            let next = self.next_condition(shared);
            let wave = self.wave(shared, next);
            let more = wave.iter().map(|slot| slot.unreserved()).sum::<usize>();
            if more > allowed {
                self.park(shared, ctx)?;
                return Ok(Outcome::Starved(self, more));
            }
            allowed -= more;
            // All of it is here before anything is opened.
            if let Drive::Wait(waiter) = self.drive(&wave, Until::Here, shared)? {
                return self.wait(waiter, shared, ctx);
            }
            if !self.region.visible() {
                // Before any condition, because a deleted row must not make one fail.
                self.region.resolve()?;
                continue;
            }
            let Some(id) = next else { break };
            let condition = shared.conditions.get(id);
            if let Drive::Wait(waiter) = self.drive(&self.slots(shared.takes(condition.id()), &self.region.open(id)), Until::Done, shared)? {
                return self.wait(waiter, shared, ctx);
            }
            self.evaluate(condition, shared, now_ns, ctx)?;
        }
        self.settled(shared);
        // Advice is only a chance to decode less, so it uses what is already here.
        for condition in shared.conditions.iter().filter(|condition| condition.is_advice() && condition.is_usable()) {
            let takes = shared.takes(condition.id());
            let here = takes.iter().all(|field| self.region.columns().iter().any(|column| column.field == *field))
                && self.slots(takes, &self.region.live()).iter().all(|slot| slot.is_here())
                && !self.advice.contains(&condition.id());
            if here && shared.ledger.pays(condition) {
                if let Drive::Wait(waiter) = self.drive(&self.slots(takes, &self.region.live()), Until::Done, shared)? {
                    return self.wait(waiter, shared, ctx);
                }
                self.evaluate(condition, shared, now_ns, ctx)?;
                self.advice.push(condition.id());
                if self.region.live().is_empty() { return Ok(Outcome::Rows(None)) }
            }
        }
        let rows = self.region.live();
        let len = rows.len() as usize;
        let mut arrays = Vec::with_capacity(shared.projection.len());
        for field in &shared.projection {
            // One column at a time, so that what was opened is decoded while it is in cache.
            if let Drive::Wait(waiter) = self.drive(&self.slots(&field.columns, &rows), Until::Done, shared)? {
                return self.wait(waiter, shared, ctx);
            }
            let columns = self.region.values(&field.columns, &rows, ctx)?;
            arrays.push(field.build(len, &|column| pick(&columns, column))?);
        }
        let array = StructArray::try_new(shared.output_names.clone(), arrays, len, Validity::NonNullable)?.into_array();
        Ok(Outcome::Rows(Some(array)))
    }

    fn drive(&self, slots: &[&Arc<Slot>], until: Until, shared: &Shared) -> VortexResult<Drive> {
        shared.drive(slots.iter().map(|slot| (*slot, Class::Required)), self.rows().start, until)
    }

    /// Bytes of projected leaves that hold a candidate.
    fn projected_bytes(&self, shared: &Shared) -> usize {
        let live = self.region.live();
        self.region.columns().iter()
            .filter(|column| shared.projected.contains(&column.field) && !self.waiting.iter().any(|id| shared.takes(*id).contains(&column.field)))
            .flat_map(|column| &column.leaves)
            .filter(|leaf| live.overlaps_range(leaf.rows.clone()))
            .map(|leaf| leaf.input_bytes)
            .sum()
    }

    /// Every required condition has been applied.
    fn settled(&mut self, shared: &Shared) {
        if self.waiting_bytes > 0 {
            shared.ledger.waited(&self.waiting, self.waiting_bytes, self.projected_bytes(shared));
            self.waiting_bytes = 0;
        }
    }

    fn is_settled(&self, shared: &Shared, id: ConditionId) -> bool {
        shared.conditions.get(id).is_advice() || self.region.open(id).is_empty()
    }

    /// The cheapest condition per rejected row among those that may run now.
    fn next_condition(&self, shared: &Shared) -> Option<ConditionId> {
        let open: Vec<_> = shared.conditions.iter().filter(|condition| !self.is_settled(shared, condition.id())).collect();
        let first = open.first()?.id();
        let ready = open.iter().filter(|condition| !condition.must_follow().contains(&first.0));
        ready.map(|condition| (shared.ledger.rank(condition, shared.takes(condition.id())), condition.id())).min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1))).map(|(_, id)| id)
    }

    /// What must be here before the next stage.
    fn wave(&self, shared: &Shared, next: Option<ConditionId>) -> Vec<&Arc<Slot>> {
        let mut slots = match next {
            Some(id) => self.slots(shared.takes(id), &self.region.open(id)),
            None => self.slots(&shared.projected, &self.region.live()),
        };
        slots.extend(self.region.deletes().iter().map(|deletes| &*deletes.slot));
        slots
    }

    fn slots(&self, fields: &[usize], rows: &RowSet) -> Vec<&Arc<Slot>> {
        self.region.columns().iter()
            .filter(|column| fields.contains(&column.field))
            .flat_map(|column| &column.leaves)
            .filter(|leaf| rows.overlaps_range(leaf.rows.clone()))
            .map(|leaf| &*leaf.slot)
            .collect()
    }

    fn evaluate(&mut self, condition: &Condition, shared: &Shared, now_ns: Clock, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let generation = condition.generation();
        let started = now_ns();
        let open = self.region.open(condition.id());
        let takes = shared.takes(condition.id());
        let whole = (!condition.can_fail()).then(|| self.region.whole(takes, &open));
        let (form, rows) = match &whole {
            Some(all) if matches!(shared.ledger.form(condition.id(), open.len(), all.len()), Form::Whole) => (Form::Whole, all),
            _ => (Form::Survivors, &open),
        };
        let columns = self.region.values(takes, rows, ctx)?;
        let input = shared.input(condition.id()).build(rows.len() as usize, &|column| pick(&columns, column))?;
        let required = (!condition.is_advice()).then_some(condition.id());
        let rejected = self.region.decide(required, rows, &condition.filter(&input, ctx)?)?;
        shared.ledger.filtered((condition.id(), generation), form, rows.len(), open.len(), rejected, now_ns().saturating_sub(started));
        Ok(())
    }

    fn park(&mut self, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        self.region.park(|field, known| shared.projected.contains(&field) || shared.conditions.iter().any(|c|
            shared.takes(c.id()).contains(&field) && (c.is_advice() || !known.open(c.id()).is_empty())), ctx)
    }

    fn wait(mut self, waiter: Arc<Waiter>, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<Outcome> {
        self.park(shared, ctx)?;
        Ok(Outcome::Wait(self, waiter))
    }
}

fn pick(columns: &[(usize, ArrayRef)], column: usize) -> VortexResult<ArrayRef> {
    let array = columns.iter().find(|(other, _)| *other == column).map(|(_, array)| array.clone());
    array.ok_or_else(|| vortex_err!("internal: column {column} was not decoded"))
}
