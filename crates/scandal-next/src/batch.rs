//! Filtering and projecting one batch.

use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_array::arrays::StructArray;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use crate::condition::{Condition, ConditionId};
use crate::ledger::{Action, Form, Offer};
use crate::evidence::Demand;
use crate::explore::Walk;
use crate::reads::{Class, Urgency, Waiter};
use crate::region::{Column, Region, Rows};
use crate::resolve::{Drive, Slot, Until, Wave};
use crate::scan::{Clock, Shared};

pub struct Batch {
    region: Region,
    advice: Vec<ConditionId>,
    epoch: u64,
    late: Vec<Column<Walk>>,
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

    pub fn build(batches: &mut Vec<Self>, join: bool, region: Region, epoch: u64, mut late: Vec<Column<Walk>>) {
        if join && let Some(last) = batches.last_mut() && last.epoch == epoch && last.region.compatible(&region) {
            last.region.append(region);
            last.late.append(&mut late);
        } else {
            batches.push(Self { region, advice: vec![], epoch, late });
        }
    }

    /// Rows that will be output whatever is still read, unless it fails.
    pub fn certain(&self, shared: &Shared) -> u64 {
        let certain = self.region.rows().covered(self.rows().clone(), shared);
        if certain { self.candidates() } else { 0 }
    }

    /// Candidates, and what may exclude some of them before anything else has been read.
    pub fn unread(&self) -> Rows { self.region.rows().clone() }

    pub fn candidates(&self) -> u64 { self.region.rows().count(self.rows().clone()) }

    /// What to register for the first wave, and what is worth reading along with it.
    pub fn register(&mut self, shared: &Shared, waiter: &Arc<Waiter>, wave: &mut Wave) {
        let at = self.rows().start;
        let next = self.next_condition(shared);
        let required = Urgency { class: Class::Required, at };
        let open = self.region.selected(next);
        wave.push(&self.wave(shared, next, &open), required, Some(waiter));
        if next.is_some() && shared.query.measures.is_empty() {
            // Some segments may be covered already, even when a sibling
            // needs an exact evaluation. Never subscribe the filter to output.
            for column in self.region.columns().iter().filter(|c| c.field < shared.query.projected) {
                for leaf in &column.leaves {
                    if self.region.rows().overlaps(&leaf.rows) && self.region.rows().covered(leaf.rows.clone(), shared) {
                        wave.push(&[&leaf.slot], required, None);
                    }
                }
            }
        }
    }

    /// `allowed` is the memory it may add to what is reserved, for the stage that asked for it.
    pub fn run(mut self, shared: &Shared, mut allowed: usize, now_ns: Clock, ctx: &mut ExecutionCtx) -> VortexResult<Outcome> {
        let mut rows = loop {
            let epoch = shared.epoch();
            if epoch != self.epoch {
                self.region.recheck(shared, ctx);
                self.epoch = epoch;
            }
            if self.region.rows().next_row(0).is_none() { return Ok(Outcome::Rows(None)) }
            let next = self.next_condition(shared);
            let open = self.region.selected(next);
            if next.is_none() && self.region.visible() && !self.late.is_empty() {
                if let Drive::Wait(waiter) = self.region.project(&mut self.late, shared, ctx)? {
                    return self.wait(waiter, shared, ctx);
                }
            }
            let wave = self.wave(shared, next, &open);
            let more = wave.iter().map(|slot| slot.unreserved()).sum::<usize>();
            if more > allowed {
                self.park(shared, ctx)?;
                return Ok(Outcome::Starved(self, more));
            }
            allowed -= more;
            let reduce = next.is_none() && !shared.query.measures.is_empty() && self.region.visible();
            if let Drive::Wait(waiter) = self.drive(&wave, if reduce { Until::Done } else { Until::Here }, shared)? {
                return self.wait(waiter, shared, ctx);
            }
            if !self.region.visible() {
                // Before any condition, because a deleted row must not make one fail.
                self.region.resolve()?;
                continue;
            }
            let Some(id) = next else { break open };
            let condition = shared.query.conditions.get(id);
            if let Drive::Wait(waiter) = self.drive(&wave, Until::Done, shared)? {
                return self.wait(waiter, shared, ctx);
            }
            self.evaluate(condition, &open, shared, now_ns, ctx)?;
        };
        // Advice is only a chance to decode less, so it uses what is already here.
        for condition in shared.query.conditions.iter().filter(|condition| condition.is_advice() && condition.is_usable()) {
            let takes = shared.takes(condition.id());
            let slots = self.slots(|i| takes.contains(&i), &rows);
            let here = takes.iter().all(|field| self.region.columns().iter().any(|column| column.field == *field))
                && slots.iter().all(|slot| slot.is_here())
                && !self.advice.contains(&condition.id());
            if here {
                if let Drive::Wait(waiter) = self.drive(&slots, Until::Done, shared)? {
                    return self.wait(waiter, shared, ctx);
                }
                self.evaluate(condition, &rows, shared, now_ns, ctx)?;
                rows = self.region.live();
                self.advice.push(condition.id());
                if rows.is_empty() { return Ok(Outcome::Rows(None)) }
            }
        }
        if !shared.query.measures.is_empty() {
            let arrays = shared.reduce(&mut self.region, rows.len(), ctx)?;
            let array = StructArray::try_new(shared.query.output_names.clone(), arrays, 1, Validity::NonNullable)?;
            return Ok(Outcome::Rows(Some(array.into_array())));
        }
        let len = rows.len() as usize;
        let mut arrays = Vec::with_capacity(shared.query.projection.len());
        for field in &shared.query.projection {
            // One column at a time, so that what was opened is decoded while it is in cache.
            if let Drive::Wait(waiter) = self.drive(&self.slots(|i| field.columns.contains(&i), &rows), Until::Done, shared)? {
                return self.wait(waiter, shared, ctx);
            }
            arrays.push(field.build(len, |column| self.region.value(column, &rows, true, ctx))?);
        }
        let array = StructArray::try_new(shared.query.output_names.clone(), arrays, len, Validity::NonNullable)?.into_array();
        Ok(Outcome::Rows(Some(array)))
    }

    fn drive(&self, slots: &[&Arc<Slot>], until: Until, shared: &Shared) -> VortexResult<Drive> {
        shared.drive(slots.iter().map(|slot| (*slot, Class::Required)), self.rows().start, until)
    }

    fn is_settled(&self, shared: &Shared, id: ConditionId) -> bool {
        shared.query.conditions.get(id).is_advice() || !self.region.rows().lacks(self.rows().clone(), &id)
    }

    fn next_condition(&self, shared: &Shared) -> Option<ConditionId> {
        let open: Vec<_> = shared.query.conditions.iter().filter(|c| !self.is_settled(shared, c.id())).collect();
        if open.len() < 2 { return open.first().map(|c| c.id()) }
        let link = shared.link();
        let offers: Vec<_> = open.iter().map(|c| {
            let takes = shared.takes(c.id());
            let mut demand = Demand::default();
            for col in self.region.columns().iter().filter(|col| takes.contains(&col.field)) {
                for leaf in &col.leaves {
                    if self.region.rows().lacks(leaf.rows.clone(), &c.id()) { demand.include(leaf, shared) }
                }
            }
            let rows = self.region.rows().undecided(self.rows().clone(), c.id());
            shared.ledger.exact(c, rows, demand.bytes(link), link, shared.has_spare(0))
        }).collect();
        match Offer::choose(&offers) {
            Some(Action::Exact(id)) => Some(id),
            _ => unreachable!("first written conjunct is legal"),
        }
    }

    /// What must be here before the next stage.
    fn wave(&self, shared: &Shared, next: Option<ConditionId>, open: &RowSet) -> Vec<&Arc<Slot>> {
        let mut slots = match next {
            Some(id) => self.slots(|i| shared.takes(id).contains(&i), open),
            None if !self.region.visible() => vec![],
            None if !shared.query.measures.is_empty() => (0..shared.query.projected).flat_map(|field|
                self.slots(|i| i == field, &shared.residual(self.region.rows(), field))).collect(),
            None => self.slots(|i| i < shared.query.projected, open),
        };
        slots.extend(self.region.deletes().map(|deletes| &*deletes.slot));
        slots
    }

    fn slots(&self, include: impl Fn(usize) -> bool, rows: &RowSet) -> Vec<&Arc<Slot>> {
        self.region.columns().iter()
            .filter(|column| include(column.field))
            .flat_map(|column| &column.leaves)
            .filter(|leaf| rows.overlaps_range(leaf.rows.clone()))
            .map(|leaf| &*leaf.slot)
            .collect()
    }

    fn evaluate(&mut self, condition: &Condition, open: &RowSet, shared: &Shared, now_ns: Clock, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let generation = condition.generation();
        let started = now_ns();
        let takes = shared.takes(condition.id());
        let whole = (!condition.can_fail()).then(|| self.region.whole(takes, open));
        let (form, rows) = match &whole {
            Some(all) if matches!(shared.ledger.form(condition.id(), open.len(), all.len()), Form::Whole) => (Form::Whole, all),
            _ => (Form::Survivors, open),
        };
        let all = open.len() == self.candidates() || self.region.live().difference(rows).is_empty();
        let input = condition.input.build(rows.len() as usize, |column| self.region.value(column, rows, all, ctx))?;
        let required = (!condition.is_advice()).then_some(condition.id());
        let rejected = self.region.decide(required, open, rows, &condition.filter(&input, ctx)?)?;
        shared.ledger.filtered((condition.id(), generation), form, rows.len(), open.len(), rejected, now_ns().saturating_sub(started));
        Ok(())
    }

    fn park(&mut self, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        self.region.park(|field, known| field < shared.query.projected || shared.query.conditions.iter().any(|c|
            shared.takes(c.id()).contains(&field) && (c.is_advice() || known.lacks(0..u64::MAX, &c.id()))), ctx)
    }

    fn wait(mut self, waiter: Arc<Waiter>, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<Outcome> {
        self.park(shared, ctx)?;
        Ok(Outcome::Wait(self, waiter))
    }
}
