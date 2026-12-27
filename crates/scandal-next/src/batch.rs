//! Filtering and projecting one batch.

use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::kernel::group_by::{GroupScratch, eval_grouped_partials};
use scandal::kernel::project::execute_projected_array;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;

use crate::condition::{Condition, ConditionId};
use crate::evidence::Demand;
use crate::explore::Walk;
use crate::ledger::{Action, Offer};
use crate::query::Output;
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
    Rows(Option<(ArrayRef, RowSet)>),
}

impl Batch {
    pub fn rows(&self) -> &Range<u64> {
        self.region.span()
    }
    #[cfg(test)]
    pub fn assert_compact(&self) {
        self.region.assert_compact()
    }

    pub fn build(
        batches: &mut Vec<Self>,
        join: bool,
        region: Region,
        epoch: u64,
        mut late: Vec<Column<Walk>>,
    ) {
        if join
            && let Some(last) = batches.last_mut()
            && last.epoch == epoch
            && last.region.compatible(&region)
        {
            last.region.append(region);
            last.late.append(&mut late);
        } else {
            batches.push(Self {
                region,
                advice: vec![],
                epoch,
                late,
            });
        }
    }

    /// Rows that will be output whatever is still read, unless it fails.
    pub fn certain(&self, shared: &Shared) -> u64 {
        let certain =
            !shared.query.expands() && self.region.rows().covered(self.rows().clone(), shared);
        if certain { self.candidates() } else { 0 }
    }

    /// Candidates, and what may exclude some of them before anything else has been read.
    pub fn unread(&self) -> Rows {
        self.region.rows().clone()
    }

    pub fn candidates(&self) -> u64 {
        self.region.rows().count(self.rows().clone())
    }

    /// What to register for the first wave, and what is worth reading along with it.
    pub fn register(&mut self, shared: &Shared, waiter: &Arc<Waiter>, wave: &mut Wave) {
        let at = self.rows().start;
        let next = self.next_condition(shared);
        let required = Urgency {
            class: Class::Required,
            at,
        };
        let open = self.region.selected(next);
        wave.push(&self.wave(shared, next, &open), required, Some(waiter));
        if next.is_some() && shared.query.measures.is_empty() {
            // Some segments may be covered already, even when a sibling
            // needs an exact evaluation. Never subscribe the filter to output.
            for column in self
                .region
                .columns()
                .iter()
                .filter(|c| c.field < shared.query.projected)
            {
                for leaf in &column.leaves {
                    if self.region.rows().overlaps(&leaf.rows)
                        && self.region.rows().covered(leaf.rows.clone(), shared)
                    {
                        for slot in leaf.slots() {
                            wave.push(&[slot], required, None)
                        }
                    }
                }
            }
        }
    }

    /// `allowed` is the memory it may add to what is reserved, for the stage that asked for it.
    pub fn run(
        mut self,
        shared: &Shared,
        mut allowed: usize,
        now_ns: Clock,
        ctx: &mut ExecutionCtx,
        groups: &mut GroupScratch,
    ) -> VortexResult<Outcome> {
        let mut rows = loop {
            let epoch = shared.epoch();
            if epoch != self.epoch {
                self.region.rows.tighten(&shared.query.conditions, ctx);
                self.epoch = epoch;
            }
            if self.region.rows().next_row(0).is_none() {
                return Ok(Outcome::Rows(None));
            }
            let next = self.next_condition(shared);
            let open = self.region.selected(next);
            if next.is_none()
                && self.region.visible()
                && !self.late.is_empty()
                && let Drive::Wait(waiter) = self.region.project(&mut self.late, shared, ctx)?
            {
                return self.wait(waiter, shared, ctx);
            }
            let wave = self.wave(shared, next, &open);
            let more = wave.iter().map(|slot| slot.unreserved()).sum::<usize>();
            if more > allowed {
                self.park(shared, ctx)?;
                return Ok(Outcome::Starved(self, more));
            }
            allowed -= more;
            let decode =
                self.region.visible() && (next.is_some() || !shared.query.measures.is_empty());
            if let Drive::Wait(waiter) = self.drive(
                &wave,
                if decode { Until::Done } else { Until::Here },
                shared,
            )? {
                return self.wait(waiter, shared, ctx);
            }
            if !self.region.visible() {
                // Before any condition, because a deleted row must not make one fail.
                self.region.rows.resolve()?;
                continue;
            }
            if self.region.expand(next, &open, shared)? {
                continue;
            }
            let Some(id) = next else { break open };
            let condition = shared.query.conditions.get(id);
            self.evaluate(condition, &open, shared, now_ns, ctx)?;
        };
        // Advice is only a chance to decode less, so it uses what is already here.
        for condition in shared
            .query
            .conditions
            .iter()
            .filter(|condition| condition.is_advice() && condition.is_usable())
        {
            let takes = shared.takes(condition.id());
            let slots = self.slots(|i| takes.contains(&i), &rows);
            let here = takes.iter().all(|field| {
                self.region
                    .columns()
                    .iter()
                    .any(|column| column.field == *field)
            }) && slots.iter().all(|slot| slot.is_here())
                && !self.advice.contains(&condition.id());
            if here
                && !self.region.columns().iter().any(|c| {
                    takes.contains(&c.field) && c.leaves.iter().any(|l| l.packed.is_some())
                })
            {
                if let Drive::Wait(waiter) = self.drive(&slots, Until::Done, shared)? {
                    return self.wait(waiter, shared, ctx);
                }
                self.evaluate(condition, &rows, shared, now_ns, ctx)?;
                rows = self.region.live();
                self.advice.push(condition.id());
                if rows.is_empty() {
                    return Ok(Outcome::Rows(None));
                }
            }
        }
        let (input, output) = shared.query.projection.as_ref().expect("a scan has output");
        if let Output::Aggregate { requests, .. } = output
            && self.region.rows().has_answers()
        {
            let array = shared.reduce(&mut self.region, requests, ctx)?;
            return Ok(Outcome::Rows(Some((array, RowSet::empty()))));
        }
        if shared.is_limited() && matches!(output, Output::Aggregate { .. }) {
            rows = shared.admitted(rows);
        }
        for &column in &input.columns {
            if let Drive::Wait(waiter) =
                self.drive(&self.slots(|i| i == column, &rows), Until::Done, shared)?
            {
                return self.wait(waiter, shared, ctx);
            }
        }
        let root = input.build(rows.len() as usize, |column| {
            let array = self.region.value(
                column,
                shared.query.columns[column].column_dtype(),
                &rows,
                true,
                ctx,
            )?;
            if matches!(output, Output::Aggregate { keys, .. } if !keys.is_empty()) {
                self.region.rows().key_stats(column, &array);
            }
            Ok(array)
        })?;
        #[cfg(feature = "counters")]
        crate::counters::recipe();
        #[cfg(feature = "counters")]
        let _sample = crate::counters::sample(crate::counters::Phase::Emit);
        // Lists are read whole, so a bound element lambda keeps its input type.
        Ok(Outcome::Rows(match output {
            Output::Aggregate { keys, requests, .. } => Some((
                if keys.is_empty() {
                    groups.scalar_partials(&root, requests, ctx)?
                } else {
                    eval_grouped_partials(&root, keys, requests, groups, ctx)?
                },
                rows,
            )),
            Output::Project(expr) => {
                Some((execute_projected_array(root.apply_bound(expr)?, ctx)?, rows))
            }
            Output::Unnest(program) => program
                .unnest_decoded(root, &rows, ctx)?
                .map(|array| (array, RowSet::empty())),
        }))
    }

    fn drive(&self, slots: &[&Arc<Slot>], until: Until, shared: &Shared) -> VortexResult<Drive> {
        shared.drive(
            slots.iter().map(|slot| (*slot, Class::Required)),
            self.rows().start,
            until,
        )
    }

    fn next_condition(&self, shared: &Shared) -> Option<ConditionId> {
        let open: Vec<_> = shared
            .query
            .conditions
            .iter()
            .filter(|c| !c.is_advice() && self.region.rows.lacks(self.rows().clone(), &c.id()))
            .collect();
        if open.len() < 2 {
            return open.first().map(|c| c.id());
        }
        let link = shared.link();
        let offers: Vec<_> = open
            .iter()
            .map(|c| {
                let takes = shared.takes(c.id());
                let mut demand = Demand::default();
                for col in self
                    .region
                    .columns()
                    .iter()
                    .filter(|col| takes.contains(&col.field))
                {
                    for leaf in &col.leaves {
                        if self.region.rows().lacks(leaf.rows.clone(), &c.id()) {
                            demand.include(leaf, shared)
                        }
                    }
                }
                let rows = self.region.rows().undecided(self.rows().clone(), c.id());
                shared
                    .ledger
                    .exact(c, rows, demand.bytes(link), link, shared.has_spare(0))
            })
            .collect();
        let Some(Action::Exact(id)) = Offer::choose(&offers) else {
            unreachable!("first conjunct is legal")
        };
        Some(id)
    }

    /// What must be here before the next stage.
    fn wave(&self, shared: &Shared, next: Option<ConditionId>, open: &RowSet) -> Vec<&Arc<Slot>> {
        let mut slots = match next {
            Some(id) => self.slots(|i| shared.takes(id).contains(&i), open),
            None if !self.region.visible() => vec![],
            None if !shared.query.measures.is_empty() => (0..shared.query.projected)
                .flat_map(|field| {
                    self.slots(|i| i == field, &shared.residual(self.region.rows(), field))
                })
                .collect(),
            None => self.slots(|i| i < shared.query.projected, open),
        };
        slots.extend(self.region.deletes().map(|deletes| &*deletes.slot));
        slots
    }

    fn slots(&self, include: impl Fn(usize) -> bool, rows: &RowSet) -> Vec<&Arc<Slot>> {
        self.region
            .columns()
            .iter()
            .filter(|column| include(column.field))
            .flat_map(|column| &column.leaves)
            .filter(|leaf| rows.overlaps_range(leaf.rows.clone()))
            .flat_map(|leaf| leaf.slots())
            .collect()
    }

    fn evaluate(
        &mut self,
        condition: &Condition,
        open: &RowSet,
        shared: &Shared,
        now_ns: Clock,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        #[cfg(feature = "counters")]
        crate::counters::recipe();
        #[cfg(feature = "counters")]
        let _sample = crate::counters::sample(crate::counters::Phase::Filter);
        let generation = condition.generation();
        let all = open.len() == self.candidates();
        let started = now_ns();
        let mask = self.region.filter(shared, condition, open, all, ctx)?;
        let elapsed = now_ns().saturating_sub(started);
        let required = (!condition.is_advice()).then_some(condition.id());
        let rejected = self.region.decide(required, open, &mask)?;
        shared
            .ledger
            .filtered((condition.id(), generation), open.len(), rejected, elapsed);
        Ok(())
    }

    fn park(&mut self, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        self.region.park(
            |field, known| {
                field < shared.query.projected
                    || shared.query.conditions.iter().any(|c| {
                        shared.takes(c.id()).contains(&field)
                            && (c.is_advice() || known.lacks(0..u64::MAX, &c.id()))
                    })
            },
            ctx,
        )
    }

    fn wait(
        mut self,
        waiter: Arc<Waiter>,
        shared: &Shared,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Outcome> {
        self.park(shared, ctx)?;
        Ok(Outcome::Wait(self, waiter))
    }
}
