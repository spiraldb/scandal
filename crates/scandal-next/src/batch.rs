//! Filtering and projecting one batch.

use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{ChunkedArray, Dict, DictArray, StructArray};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::condition::{Condition, ConditionId};
use crate::evidence::{Later, Recheck};
use crate::explore::{ColumnLeaves, LeafRef};
use crate::known::Known;
use crate::ledger::Form;
use crate::plan::{Dictionary, ErasedCodec, Opened, Piece};
use crate::policy::speculate;
use crate::reads::{Class, Urgency, Waiter};
use crate::resolve::{Drive, Request, Slot, Until, Wave};
use crate::scan::{Clock, Shared};

pub struct Batch {
    pub rows: Range<u64>,
    known: Known,
    /// Required conditions that have been evaluated.
    evaluated: Vec<ConditionId>,
    columns: Vec<ColumnLeaves>,
    decoded: Vec<Decoded>,
    /// Deletes that have not been subtracted yet, and rechecks.
    pub later: Later,
    epoch: u64,
    /// Open conditions when the batch was cut, and the bytes that only their survivors need.
    waiting: Vec<ConditionId>,
    waiting_bytes: usize,
}

/// A column with a value for each of `rows`, which hold all candidates.
struct Decoded { field: usize, rows: RowSet, array: ArrayRef }

pub enum Outcome {
    Wait(Batch, Arc<Waiter>),
    /// The next stage needs this much memory.
    Starved(Batch, usize),
    Rows(Option<ArrayRef>),
}

impl Batch {
    #[cfg(test)]
    pub fn assert_compact(&self) {
        for decoded in &self.decoded { assert_eq!(decoded.array.len() as u64, self.known.candidates.len()); }
    }

    /// Extend a compatible batch in place. The cursor fills its columns directly.
    pub fn build(
        batches: &mut Vec<Self>, join: bool, rows: Range<u64>, known: Known,
        mut later: Later, epoch: u64, fields: impl Iterator<Item = usize> + Clone,
    ) -> (&mut [ColumnLeaves], &RowSet) {
        if join && let Some(last) = batches.last_mut()
            && last.epoch == epoch && last.columns.iter().map(|column| column.field).eq(fields.clone())
        {
            last.rows.end = rows.end;
            last.known.extend(&known);
            last.later.append(&mut later);
        } else {
            let columns = fields.map(|field| ColumnLeaves { field, leaves: vec![] }).collect();
            batches.push(Self { rows, known, evaluated: vec![], columns, decoded: vec![], later, epoch, waiting: vec![], waiting_bytes: 0 });
        }
        let last = batches.last_mut().unwrap();
        (&mut last.columns, &last.known.candidates)
    }

    /// Rows that will be output whatever is still read, unless it fails.
    pub fn certain(&self, shared: &Shared) -> u64 {
        let certain = self.later.deletes.is_empty() && self.next_condition(shared).is_none();
        if certain { self.known.candidates.len() } else { 0 }
    }

    /// Candidates, and what may exclude some of them before anything else has been read.
    pub fn unread(&self) -> (RowSet, Vec<Arc<Recheck>>) { (self.known.candidates.clone(), self.later.rechecks.clone()) }

    pub fn candidates(&self) -> u64 { self.known.candidates.len() }

    /// What to register for the first wave, and what is worth reading along with it.
    pub fn register(&mut self, shared: &Shared, waiter: &Arc<Waiter>, wave: &mut Wave) {
        let at = self.rows.start;
        let next = self.next_condition(shared);
        let required = Urgency { class: Class::Required, at };
        wave.push(&self.wave(shared, next), required, Some(waiter));
        let Some(next) = next else { return };
        if !shared.query.measures.is_empty() { return }
        self.waiting = shared.query.conditions.iter().map(Condition::id).filter(|id| !self.is_settled(shared, *id)).collect();
        self.waiting_bytes = self.projected_bytes(shared);
        let slots = self.slots(|i| !shared.takes(next).contains(&i) &&
            self.waiting.iter().any(|id| shared.takes(*id).contains(&i)), &self.known.candidates);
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
            self.recheck(shared, ctx)?;
            if self.known.candidates.is_empty() {
                self.settled(shared);
                return Ok(Outcome::Rows(None));
            }
            let next = self.next_condition(shared);
            let wave = self.wave(shared, next);
            let more = wave.iter().map(|slot| slot.unreserved()).sum::<usize>();
            if more > allowed {
                return Ok(Outcome::Starved(self, more));
            }
            allowed -= more;
            // The aggregate wave already contains only residual leaves.
            let reduce = next.is_none() && !shared.query.measures.is_empty() && self.later.deletes.is_empty();
            let here = self.drive(&wave, if reduce { Until::Done } else { Until::Here }, shared)?;
            if let Drive::Wait(waiter) = here {
                return self.wait(waiter, ctx);
            }
            let mut expanded = false;
            for column in &mut self.columns {
                if !column.leaves.iter().any(|l| l.packed.is_some() && l.slot.is_done()) { continue }
                let mut pages = vec![];
                for leaf in std::mem::take(&mut column.leaves) {
                    if let Some(packed) = &leaf.packed && leaf.slot.is_done() {
                        let children = packed.pages(&leaf, shared)?;
                        pages.extend(children.iter().filter(|p| self.known.candidates.overlaps_range(p.rows.clone())).cloned());
                        expanded = true;
                    } else {
                        pages.push(leaf);
                    }
                }
                column.leaves = pages;
            }
            if expanded { continue }
            if !self.later.deletes.is_empty() {
                // Before any condition, because a deleted row must not make one fail.
                let before = self.known.candidates.clone();
                for deletes in std::mem::take(&mut self.later.deletes) {
                    self.known.exclude(&deletes.within(&self.rows)?);
                }
                self.narrowed(&before, shared);
                continue;
            }
            let Some(id) = next else { break };
            let condition = shared.query.conditions.get(id);
            let opened = self.drive(&self.slots(|i| shared.takes(condition.id()).contains(&i), &self.known.open(id)), Until::Done, shared)?;
            if let Drive::Wait(waiter) = opened {
                return self.wait(waiter, ctx);
            }
            self.evaluate(condition, shared, now_ns, ctx)?;
            self.evaluated.push(id);
        }
        self.settled(shared);
        // Advice is only a chance to decode less, so it uses what is already here.
        for condition in shared.query.conditions.iter().filter(|condition| condition.is_advice() && condition.is_usable()) {
            let takes = shared.takes(condition.id());
            let here = takes.iter().all(|field| self.columns.iter().any(|column| column.field == *field))
                && self.slots(|i| takes.contains(&i), &self.known.candidates).iter().all(|slot| slot.is_here())
                && !self.evaluated.contains(&condition.id());
            if here && !self.columns.iter().any(|c| takes.contains(&c.field) && c.leaves.iter().any(|l| l.packed.is_some()))
                && shared.ledger.pays(condition) {
                let opened = self.drive(&self.slots(|i| takes.contains(&i), &self.known.candidates), Until::Done, shared)?;
                if let Drive::Wait(waiter) = opened {
                    return self.wait(waiter, ctx);
                }
                self.evaluate(condition, shared, now_ns, ctx)?;
                self.evaluated.push(condition.id());
                if self.known.candidates.is_empty() {
                    return Ok(Outcome::Rows(None));
                }
            }
        }
        if !shared.query.measures.is_empty() {
            let known = self.known.clone();
            let arrays = shared.reduce(&known, |field, rows, ctx| self.column(field, rows, ctx), ctx)?;
            let array = StructArray::try_new(shared.query.output_names.clone(), arrays, 1, Validity::NonNullable)?;
            return Ok(Outcome::Rows(Some(array.into_array())));
        }
        let len = self.known.candidates.len() as usize;
        let rows = self.known.candidates.clone();
        let mut arrays = Vec::with_capacity(shared.query.projection.len());
        for field in &shared.query.projection {
            // One column at a time, so that what was opened is decoded while it is in cache.
            let opened = self.drive(&self.slots(|i| field.columns.contains(&i), &rows), Until::Done, shared)?;
            if let Drive::Wait(waiter) = opened {
                return self.wait(waiter, ctx);
            }
            let columns = self.columns(&field.columns, &rows, ctx)?;
            arrays.push(field.build(len, &|column| pick(&columns, column))?);
        }
        let array = StructArray::try_new(shared.query.output_names.clone(), arrays, len, Validity::NonNullable)?.into_array();
        Ok(Outcome::Rows(Some(array)))
    }

    fn drive(&self, slots: &[&Arc<Slot>], until: Until, shared: &Shared) -> VortexResult<Drive> {
        shared.drive(slots.iter().map(|slot| (*slot, Class::Required)), self.rows.start, until)
    }

    /// Bytes of projected leaves that hold a candidate.
    fn projected_bytes(&self, shared: &Shared) -> usize {
        self.columns.iter()
            .filter(|column| column.field < shared.query.projected && !self.waiting.iter().any(|id| shared.takes(*id).contains(&column.field)))
            .flat_map(|column| &column.leaves)
            .filter(|leaf| self.known.candidates.overlaps_range(leaf.rows.clone()))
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

    fn recheck(&mut self, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let epoch = shared.epoch();
        if epoch == self.epoch {
            return Ok(());
        }
        self.epoch = epoch;
        let before = self.known.candidates.clone();
        for recheck in &self.later.rechecks {
            self.known.exclude(&recheck.excluded(shared, epoch, ctx)?);
        }
        self.narrowed(&before, shared);
        Ok(())
    }

    fn is_settled(&self, shared: &Shared, id: ConditionId) -> bool {
        shared.query.conditions.get(id).is_advice() || self.evaluated.contains(&id) || self.known.open(id).is_empty()
    }

    /// The cheapest condition per rejected row among those that may run now.
    fn next_condition(&self, shared: &Shared) -> Option<ConditionId> {
        let open: Vec<_> = shared.query.conditions.iter().filter(|condition| !self.is_settled(shared, condition.id())).collect();
        let first = open.first()?.id();
        let ready = open.iter().filter(|condition| !condition.must_follow().contains(&first.0));
        ready.map(|condition| (shared.ledger.rank(condition, shared.takes(condition.id())), condition.id())).min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1))).map(|(_, id)| id)
    }

    /// What must be here before the next stage.
    fn wave(&self, shared: &Shared, next: Option<ConditionId>) -> Vec<&Arc<Slot>> {
        let mut slots = match next {
            Some(id) => self.slots(|i| shared.takes(id).contains(&i), &self.known.open(id)),
            None if !shared.query.measures.is_empty() => (0..shared.query.projected).flat_map(|field| {
                self.slots(|i| i == field, &shared.residual(&self.known, field))
            }).collect(),
            None => self.slots(|i| i < shared.query.projected, &self.known.candidates),
        };
        slots.extend(self.later.deletes.iter().map(|deletes| &*deletes.slot));
        slots
    }

    fn slots(&self, include: impl Fn(usize) -> bool, rows: &RowSet) -> Vec<&Arc<Slot>> {
        self.columns.iter()
            .filter(|column| include(column.field) && !self.decoded.iter().any(|decoded| decoded.field == column.field))
            .flat_map(|column| &column.leaves)
            .filter(|leaf| rows.overlaps_range(leaf.rows.clone()))
            .flat_map(|leaf| std::iter::once(&*leaf.slot).chain(leaf.dictionaries.iter().map(|slot| &**slot)))
            .collect()
    }

    fn evaluate(&mut self, condition: &Condition, shared: &Shared, now_ns: Clock, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let generation = condition.generation();
        let started = now_ns();
        let before = self.known.candidates.clone();
        let open = if condition.is_advice() { before.clone() } else { self.known.open(condition.id()) };
        let takes = shared.takes(condition.id());
        let (form, rows) = if condition.can_fail() {
            (Form::Survivors, open.clone())
        } else {
            let whole = self.whole(takes, &open);
            match shared.ledger.form(condition.id(), open.len(), whole.len()) {
                Form::Whole => (Form::Whole, whole),
                Form::Survivors => (Form::Survivors, open.clone()),
            }
        };
        let mask = if let [field] = takes && condition.decided_by().is_some() && !condition.bindings()[0].dtype.is_struct()
            && self.columns.iter().any(|c| c.field == *field && c.leaves.iter().any(|l| !l.dictionaries.is_empty()))
        {
            self.read_column(*field, &rows, Some(condition), ctx)?.1.unwrap()
        } else {
            let columns = self.columns(takes, &rows, ctx)?;
            let input = condition.input.build(rows.len() as usize, &|column| pick(&columns, column))?;
            condition.filter(&input, ctx)?
        };
        let passing = rows.try_intersect_by_rank(&mask)?;
        let kept = if rows.len() == open.len() { passing } else { open.intersect(&passing) };
        let rejected = open.len() - kept.len();
        if rejected > 0 {
            self.known.candidates = if open.len() == before.len() { kept } else { before.difference(&open.difference(&kept)) };
            self.narrowed(&before, shared);
        }
        shared.ledger.filtered((condition.id(), generation), form, rows.len(), open.len(), rejected, now_ns().saturating_sub(started));
        Ok(())
    }

    /// The rows that all of these columns have been decoded for, or are in leaves that hold `open` ones.
    fn whole(&self, fields: &[usize], open: &RowSet) -> RowSet {
        let of = |field: &usize| match self.decoded.iter().find(|decoded| decoded.field == *field) {
            Some(decoded) => decoded.rows.clone(),
            None => RowSet::from_ranges(self.columns.iter().filter(|column| column.field == *field).flat_map(|column| &column.leaves)
                .filter(|leaf| open.overlaps_range(leaf.rows.clone()))
                .map(|leaf| leaf.rows.start.max(self.rows.start)..leaf.rows.end.min(self.rows.end))),
        };
        fields.iter().map(of).reduce(|a, b| a.intersect(&b)).unwrap_or_else(|| open.clone())
    }

    /// Follows a change of the candidates: unneeded columns and leaves are let go.
    fn narrowed(&mut self, before: &RowSet, shared: &Shared) {
        let rows = self.known.candidates.clone();
        if rows.len() == before.len() {
            return;
        }
        if rows.is_empty() {
            self.decoded.clear();
            self.columns.clear();
            return;
        }
        let used = |field: usize, batch: &Self| field < shared.query.projected
            || shared.query.conditions.iter().any(|condition| shared.takes(condition.id()).contains(&field)
                && (condition.is_advice() || !batch.is_settled(shared, condition.id())));
        let mut decoded = std::mem::take(&mut self.decoded);
        decoded.retain(|decoded| used(decoded.field, self));
        self.decoded = decoded;
        for column in &mut self.columns {
            column.leaves.retain(|leaf| rows.overlaps_range(leaf.rows.clone()));
        }
    }

    /// Decoded columns have no reservation while parked. Keep only candidates.
    fn wait(mut self, waiter: Arc<Waiter>, ctx: &mut ExecutionCtx) -> VortexResult<Outcome> {
        self.decoded.iter_mut().try_for_each(|decoded| decoded.keep(&self.known.candidates, ctx))?;
        Ok(Outcome::Wait(self, waiter))
    }

    fn columns(&mut self, columns: &[usize], rows: &RowSet, ctx: &mut ExecutionCtx) -> VortexResult<Vec<(usize, ArrayRef)>> {
        columns.iter().map(|column| Ok((*column, self.column(*column, rows, ctx)?))).collect()
    }

    /// One column for `rows`. Kept if they hold all of the candidates.
    fn column(&mut self, field: usize, rows: &RowSet, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let candidates = &self.known.candidates;
        let all = rows.len() >= candidates.len() && candidates.difference(rows).is_empty();
        if let Some(decoded) = self.decoded.iter_mut().find(|decoded| decoded.field == field) {
            if all {
                decoded.keep(rows, ctx)?;
                return Ok(decoded.array.clone());
            }
            return decoded.array.filter(decoded.rows.subset_positional_mask(rows));
        }
        self.read_column(field, rows, None, ctx).map(|pair| pair.0)
    }

    fn read_column(&mut self, field: usize, rows: &RowSet, filter: Option<&Condition>, ctx: &mut ExecutionCtx) -> VortexResult<(ArrayRef, Option<Mask>)> {
        let candidates = &self.known.candidates;
        let all = rows.len() >= candidates.len() && candidates.difference(rows).is_empty();
        let column = self.columns.iter_mut().find(|column| column.field == field).ok_or_else(|| vortex_err!("internal: column {field} was not demanded"))?;
        let (array, mask) = decode(&column.leaves, &self.rows, rows, filter, ctx)?;
        if all {
            self.decoded.push(Decoded { field: field, rows: rows.clone(), array: array.clone() });
            Slot::release(column.leaves.drain(..).map(|leaf| leaf.slot));
        }
        Ok((array, mask))
    }
}

impl Decoded {
    fn keep(&mut self, rows: &RowSet, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        if rows.len() < self.rows.len() {
            let mask = self.rows.subset_positional_mask(rows);
            self.array = if let Some(dict) = self.array.as_opt::<Dict>() {
                let codes = dict.codes().filter(mask)?.execute::<Canonical>(ctx)?.into_array();
                DictArray::try_new(codes, dict.values().clone())?.into_array()
            } else {
                self.array.filter(mask)?.execute::<Canonical>(ctx)?.into_array()
            };
            self.rows = rows.clone();
        }
        Ok(())
    }
}

fn pick(columns: &[(usize, ArrayRef)], column: usize) -> VortexResult<ArrayRef> {
    let array = columns.iter().find(|(other, _)| *other == column).map(|(_, array)| array.clone());
    array.ok_or_else(|| vortex_err!("internal: column {column} was not decoded"))
}

/// Selected rows of consecutive leaves, one codec call for each run that shares a codec.
fn decode(leaves: &[LeafRef], batch: &Range<u64>, rows: &RowSet, filter: Option<&Condition>, ctx: &mut ExecutionCtx)
    -> VortexResult<(ArrayRef, Option<Mask>)>
{
    let mut arrays = vec![];
    let mut masks = vec![];
    let mut run = vec![];
    let mut current: Option<(&Arc<dyn ErasedCodec>, &[Request])> = None;
    let mut flush = |codec: &Arc<dyn ErasedCodec>, dictionaries: &[Request], run: &mut Vec<Piece>| -> VortexResult<()> {
        let len: usize = run.iter().map(|piece| piece.mask.true_count()).sum();
        let mut array = codec.decode_erased(run, ctx)?;
        vortex_ensure!(array.len() == len, "a codec returned {} rows for {len}", array.len());
        let mut residual = filter;
        for (i, slot) in dictionaries.iter().enumerate() {
            let dict = slot.typed::<Dictionary>()?;
            let codes = dict.checked(array, ctx)?;
            if i + 1 == dictionaries.len() && let Some(condition) = filter
                && let Some(test) = dict.test(condition, len as u64, ctx)?
            {
                masks.push(test.apply(&codes, ctx)?);
                residual = None;
            }
            array = dict.select(codes)?;
        }
        if let Some(condition) = residual {
            let input = condition.input.build(len, &|_| Ok(array.clone()))?;
            masks.push(condition.filter(&input, ctx)?);
        }
        arrays.push(array);
        run.clear();
        Ok(())
    };
    for leaf in leaves {
        let span = leaf.rows.start.max(batch.start)..leaf.rows.end.min(batch.end);
        let Some(mask) = rows.slice_to_mask(span.clone()).filter(|mask: &Mask| !mask.all_false()) else { continue };
        let Some(source) = leaf.slot.source.leaf() else { unreachable!("columns hold leaves") };
        let dict = &leaf.dictionaries;
        if let Some((codec, prev)) = current
            && (!Arc::ptr_eq(codec, &source.codec) || !prev.iter().map(|s| Arc::as_ptr(s)).eq(dict.iter().map(|s| Arc::as_ptr(s))))
        {
            flush(codec, prev, &mut run)?;
        }
        current = Some((&source.codec, dict));
        let opened: Opened = Arc::clone(leaf.slot.value()?);
        run.push(Piece { opened, rows: span.start - leaf.rows.start..span.end - leaf.rows.start, mask });
    }
    let (codec, dict) = current.ok_or_else(|| vortex_err!("internal: no leaf holds the selected rows"))?;
    flush(codec, dict, &mut run)?;
    let mask = match masks.len() {
        0 => None,
        1 => masks.pop(),
        _ => Some(Mask::concat(masks.iter())?),
    };
    let array = if arrays.len() == 1 { arrays.pop().unwrap() } else {
        let dtype = arrays[0].dtype().clone();
        ChunkedArray::try_new(arrays, dtype)?.into_array()
    };
    Ok((array, mask))
}
