//! Filtering and projecting one batch.

use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::{AccumulatorSet, RowSet};
use scandal::kernel::group_by::{GroupScratch, eval_grouped_partials, group_by_field_names};
use scandal::kernel::project::execute_projected_array;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;

use crate::condition::{Condition, ConditionId};
use crate::ledger::Form;
use crate::policy::speculate;
use crate::query::Output;
use crate::reads::{Class, Urgency, Waiter};
use crate::region::{Fact, Region, Rows};
use crate::resolve::{Drive, Slot, Until, Wave};
use crate::scan::{Clock, Shared};

pub struct Batch {
    region: Region,
    advice: Vec<ConditionId>,
    epoch: u64,
    /// Settled survivors, retained across waits for output columns.
    output: Option<RowSet>,
    /// Open conditions when the batch was cut, and the bytes that only their survivors need.
    waiting: Vec<ConditionId>,
    waiting_bytes: usize,
}

pub enum Outcome {
    Wait(Batch, Arc<Waiter>),
    /// The next stage needs this much memory.
    Starved(Batch, usize),
    Rows(Option<(ArrayRef, RowSet)>),
}

impl Batch {
    pub fn rows(&self) -> &Range<u64> { self.region.span() }
    #[cfg(test)]
    pub fn assert_compact(&self) { self.region.assert_compact() }

    pub fn build(batches: &mut Vec<Self>, join: bool, region: Region, epoch: u64) {
        if join && let Some(last) = batches.last_mut() && last.epoch == epoch && last.region.compatible(&region) {
            last.region.append(region);
        } else {
            batches.push(Self { region, advice: vec![], epoch, output: None, waiting: vec![], waiting_bytes: 0 });
        }
    }

    /// Rows that will be output whatever is still read, unless it fails.
    pub fn certain(&self, shared: &Shared) -> u64 {
        let certain = !shared.query.expands() && self.region.visible() && self.next_condition(shared).is_none();
        if certain { self.candidates() } else { 0 }
    }

    /// Candidates, and what may exclude some of them before anything else has been read.
    pub fn unread(&self) -> Option<Rows> { self.region.unread() }

    pub fn candidates(&self) -> u64 { self.region.rows().count(self.rows().clone()) }

    /// What to register for the first wave, and what is worth reading along with it.
    pub fn register(&mut self, shared: &Shared, waiter: &Arc<Waiter>, wave: &mut Wave) {
        let at = self.rows().start;
        let next = self.next_condition(shared);
        let required = Urgency { class: Class::Required, at };
        let open = self.region.selected(next);
        wave.push(&self.wave(shared, next, &open), required, Some(waiter));
        let Some(next) = next else { return };
        if !shared.query.measures.is_empty() { return }
        self.waiting = shared.query.conditions.iter().map(Condition::id).filter(|id| !self.is_settled(shared, *id)).collect();
        self.waiting_bytes = self.projected_bytes(shared);
        // Only other required predicates can justify an early read (D57).
        let slots = self.slots(|i| !shared.takes(next).contains(&i)
            && self.waiting.iter().any(|id| shared.takes(*id).contains(&i)), &self.region.live());
        let mut counted = Default::default();
        let bytes = slots.iter().map(|slot| slot.weight() + slot.value_bytes(&mut counted)).sum();
        let fits = shared.reads.reserved() + wave.bytes() + bytes <= shared.memory;
        if fits && shared.has_spare(wave.bytes()) && speculate(shared.ledger.useful(&self.waiting), shared.round_trip_bytes(), bytes) {
            wave.push(&slots, Urgency { class: Class::Speculative, at }, None);
        }
    }

    /// `allowed` is the memory it may add to what is reserved, for the stage that asked for it.
    pub fn run(mut self, shared: &Shared, mut allowed: usize, now_ns: Clock, ctx: &mut ExecutionCtx, groups: &mut GroupScratch) -> VortexResult<Outcome> {
        let mut rows = loop {
            let epoch = shared.epoch();
            if epoch != self.epoch {
                self.output = None;
                self.region.recheck(shared, ctx);
                self.epoch = epoch;
            }
            if self.region.rows().next_row(0).is_none() { self.settled(shared); return Ok(Outcome::Rows(None)) }
            let next = self.next_condition(shared);
            let open = if next.is_none() && self.region.visible() {
                self.output.get_or_insert_with(|| self.region.live()).clone()
            } else {
                self.region.selected(next)
            };
            let wave = self.wave(shared, next, &open);
            let more = wave.iter().map(|slot| slot.unreserved()).sum::<usize>();
            if more > allowed {
                self.park(shared, ctx)?;
                return Ok(Outcome::Starved(self, more));
            }
            allowed -= more;
            let decode = self.region.visible() && (next.is_some() || !shared.query.measures.is_empty());
            if let Drive::Wait(waiter) = self.drive(&wave, if decode { Until::Done } else { Until::Here }, shared)? {
                return self.wait(waiter, shared, ctx);
            }
            if !self.region.visible() {
                // Before any condition, because a deleted row must not make one fail.
                self.region.resolve()?;
                continue;
            }
            if self.region.expand(next, &open, shared)? { continue }
            let Some(id) = next else { break open };
            let condition = shared.query.conditions.get(id);
            self.evaluate(condition, &open, shared, now_ns, ctx)?;
        };
        self.settled(shared);
        // Advice is only a chance to decode less, so it uses what is already here.
        for condition in shared.query.conditions.iter().filter(|condition| condition.is_advice() && condition.is_usable()) {
            let takes = shared.takes(condition.id());
            let slots = self.slots(|i| takes.contains(&i), &rows);
            let here = takes.iter().all(|field| self.region.columns().iter().any(|column| column.field == *field))
                && slots.iter().all(|slot| slot.is_here())
                && !self.advice.contains(&condition.id());
            if here && !self.region.columns().iter().any(|c| takes.contains(&c.field) && c.leaves.iter().any(|l| l.packed.is_some()))
                && shared.ledger.pays(condition) {
                if let Drive::Wait(waiter) = self.drive(&slots, Until::Done, shared)? {
                    return self.wait(waiter, shared, ctx);
                }
                self.evaluate(condition, &rows, shared, now_ns, ctx)?;
                rows = self.region.live();
                self.output = Some(rows.clone());
                self.advice.push(condition.id());
                if rows.is_empty() { return Ok(Outcome::Rows(None)) }
            }
        }
        let (input, output) = shared.query.projection.as_ref().expect("a scan has output");
        if let Output::Aggregate { requests, .. } = output
            && self.region.rows().has_answers()
        {
            let array = shared.reduce(&mut self.region, requests, ctx)?;
            return Ok(Outcome::Rows(Some((array, RowSet::empty()))));
        }
        for &column in &input.columns {
            if let Drive::Wait(waiter) = self.drive(&self.slots(|i| i == column, &rows), Until::Done, shared)? {
                return self.wait(waiter, shared, ctx);
            }
        }
        let root = input.build(rows.len() as usize, |column| {
            let array = self.region.value(column, shared.query.columns[column].column_dtype(), &rows, true, ctx)?;
            if matches!(output, Output::Aggregate { keys, .. } if !keys.is_empty()) {
                self.region.rows().key_stats(column, &array);
            }
            Ok(array)
        })?;
        // Lists are read whole, so a bound element lambda keeps its input type.
        Ok(Outcome::Rows(match output {
            Output::Aggregate { keys, requests } => Some((if keys.is_empty() {
                let mut state = AccumulatorSet::try_new(requests)?;
                state.accumulate_batch(&root, ctx)?;
                state.flush_partials(group_by_field_names(0, requests.len()))?
            } else {
                eval_grouped_partials(&root, keys, requests, groups, ctx)?
            }, RowSet::empty())),
            Output::Project(expr) => Some((execute_projected_array(root.apply_bound(expr)?, ctx)?, rows)),
            Output::Unnest(program) => program.unnest_decoded(root, &rows, ctx)?.map(|array| (array, RowSet::empty())),
        }))
    }

    fn drive(&self, slots: &[&Arc<Slot>], until: Until, shared: &Shared) -> VortexResult<Drive> {
        shared.drive(slots.iter().map(|slot| (*slot, Class::Required)), self.rows().start, until)
    }

    /// Bytes of projected leaves that hold a candidate.
    fn projected_bytes(&self, shared: &Shared) -> usize {
        self.region.columns().iter()
            .filter(|column| column.field < shared.query.projected && !self.waiting.iter().any(|id| shared.takes(*id).contains(&column.field)))
            .flat_map(|column| &column.leaves)
            .filter(|leaf| self.region.rows().overlaps(&leaf.rows))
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
        shared.query.conditions.get(id).is_advice() || !self.region.rows().lacks(self.rows().clone(), &Fact::Holds(id))
    }

    /// The cheapest condition per rejected row among those that may run now.
    fn next_condition(&self, shared: &Shared) -> Option<ConditionId> {
        let open: Vec<_> = shared.query.conditions.iter().filter(|condition| !self.is_settled(shared, condition.id())).collect();
        let first = open.first()?.id();
        let ready = open.iter().filter(|condition| !condition.must_follow().contains(&first.0));
        ready.map(|condition| (shared.ledger.rank(condition, shared.takes(condition.id())), condition.id())).min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1))).map(|(_, id)| id)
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
            .flat_map(|leaf| std::iter::once(&*leaf.slot).chain(leaf.dictionaries.iter().map(|slot| &**slot)))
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
        let mask = self.region.filter(shared, condition, rows, all, ctx)?;
        let required = (!condition.is_advice()).then_some(condition.id());
        let rejected = self.region.decide(required, open, rows, &mask)?;
        shared.ledger.filtered((condition.id(), generation), form, rows.len(), open.len(), rejected, now_ns().saturating_sub(started));
        Ok(())
    }

    fn park(&mut self, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        self.region.park(self.output.as_ref(), |field, known| field < shared.query.projected || shared.query.conditions.iter().any(|c|
            shared.takes(c.id()).contains(&field) && (c.is_advice() || known.lacks(0..u64::MAX, &Fact::Holds(c.id())))), ctx)
    }

    fn wait(mut self, waiter: Arc<Waiter>, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<Outcome> {
        self.park(shared, ctx)?;
        Ok(Outcome::Wait(self, waiter))
    }
}
