//! Filtering and projecting one batch.

use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_array::arrays::{ChunkedArray, StructArray};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::condition::{Condition, ConditionId};
use crate::evidence::Later;
use crate::explore::{ColumnLeaves, LeafRef};
use crate::known::Known;
use crate::ledger::Form;
use crate::plan::{Codec, Opened, Piece};
use crate::policy::speculate;
use crate::reads::{Class, Urgency, Waiter};
use crate::resolve::{Drive, Slot, Until, Wave};
use crate::scan::Shared;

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

    pub fn new(rows: Range<u64>, known: Known, columns: Vec<ColumnLeaves>, later: Later, epoch: u64) -> Self {
        Self { rows, known, evaluated: vec![], columns, decoded: vec![], later, epoch, waiting: vec![], waiting_bytes: 0 }
    }

    /// Takes in the next batch, unless they need different columns.
    pub fn append(&mut self, mut other: Self) -> Option<Self> {
        let fields = |batch: &Self| batch.columns.iter().map(|column| column.field).collect::<SmallVec<[usize; 8]>>();
        if self.epoch != other.epoch || fields(self) != fields(&other) {
            return Some(other);
        }
        self.rows.end = other.rows.end;
        self.known.extend(&other.known);
        self.later.append(&mut other.later);
        for (column, mut other) in self.columns.iter_mut().zip(other.columns) {
            column.leaves.append(&mut other.leaves);
        }
        None
    }

    /// Rows that will be output whatever is still read, unless it fails.
    pub fn certain(&self, shared: &Shared) -> u64 {
        let certain = self.later.deletes.is_empty() && !shared.has_dynamic && self.next_condition(shared).is_none();
        if certain { self.known.candidates.len() } else { 0 }
    }

    /// Whether every candidate is excluded. Cheap enough for the scan lock.
    pub fn is_excluded_by(&self, excluded: &RowSet) -> bool {
        self.known.candidates.bounds().is_none_or(|rows| {
            excluded.intersect(&RowSet::from_range(rows.clone())).len() == rows.end - rows.start
        })
    }

    pub fn candidates(&self) -> u64 { self.known.candidates.len() }

    /// What to register for the first wave, and what is worth reading along with it.
    pub fn register(&mut self, shared: &Shared, waiter: &Arc<Waiter>, wave: &mut Wave) {
        let at = self.rows.start;
        let next = self.next_condition(shared);
        let required = Urgency { class: Class::Required, at };
        wave.push(&self.wave(shared, next), required, Some(waiter));
        if next.is_none() || !shared.measures.is_empty() {
            return;
        }
        let mut fields: Vec<_> = shared.demanded.iter().filter(|field| {
            shared.projected.contains(field) || shared.conditions.iter().any(|condition| {
                shared.takes(condition.id()).contains(field) && !self.is_settled(shared, condition.id())
            })
        }).copied().collect();
        fields.retain(|field| next.is_none_or(|id| !shared.takes(id).contains(field)));
        self.waiting = shared.conditions.iter().map(Condition::id).filter(|id| !self.is_settled(shared, *id)).collect();
        self.waiting_bytes = self.projected_bytes(shared);
        let slots = self.slots(&fields, &self.known.candidates);
        let mut counted = vec![];
        let bytes = slots.iter().map(|slot| slot.weight() + slot.value_bytes(&mut counted)).sum();
        let fits = shared.reads.reserved() + wave.bytes() + bytes <= shared.memory;
        if fits && shared.has_spare(wave.bytes()) && speculate(shared.ledger.useful(&self.waiting), shared.round_trip_bytes(), bytes) {
            wave.push(&slots, Urgency { class: Class::Speculative, at }, None);
        }
    }

    /// `allowed` is the memory it may add to what is reserved, for the stage that asked for it.
    pub fn run(mut self, shared: &Shared, mut allowed: usize, ctx: &mut ExecutionCtx) -> VortexResult<Outcome> {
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
            let reduce = next.is_none() && !shared.measures.is_empty() && self.later.deletes.is_empty();
            let here = self.drive(&wave, if reduce { Until::Done } else { Until::Here }, shared)?;
            if let Drive::Wait(waiter) = here {
                return self.wait(waiter, ctx);
            }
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
            let condition = shared.conditions.get(id);
            let opened = self.drive(&self.slots(shared.takes(condition.id()), &self.known.open(id)), Until::Done, shared)?;
            if let Drive::Wait(waiter) = opened {
                return self.wait(waiter, ctx);
            }
            self.evaluate(condition, shared, ctx)?;
            self.evaluated.push(id);
        }
        self.settled(shared);
        // Dynamic conditions are only a chance to decode less, so they use what is already here.
        for condition in shared.conditions.iter().filter(|condition| !shared.must_run(condition.id()) && condition.is_lasting()) {
            let takes = shared.takes(condition.id());
            let here = takes.iter().all(|field| self.columns.iter().any(|column| column.field == *field))
                && self.slots(takes, &self.known.candidates).iter().all(|slot| slot.is_here())
                && !self.evaluated.contains(&condition.id())
                && condition.must_follow().all(|id| shared.must_run(ConditionId(id)) || !shared.conditions.get(ConditionId(id)).is_dynamic());
            if here && shared.ledger.pays(condition) {
                let opened = self.drive(&self.slots(takes, &self.known.candidates), Until::Done, shared)?;
                if let Drive::Wait(waiter) = opened {
                    return self.wait(waiter, ctx);
                }
                self.evaluate(condition, shared, ctx)?;
                self.evaluated.push(condition.id());
                if self.known.candidates.is_empty() {
                    return Ok(Outcome::Rows(None));
                }
            }
        }
        if !shared.measures.is_empty() {
            let known = self.known.clone();
            let arrays = shared.reduce(&known, |field, rows, ctx| self.column(field, rows, ctx), ctx)?;
            let array = StructArray::try_new(shared.output_names.clone(), arrays, 1, Validity::NonNullable)?;
            return Ok(Outcome::Rows(Some(array.into_array())));
        }
        let len = self.known.candidates.len() as usize;
        let rows = self.known.candidates.clone();
        let mut arrays = Vec::with_capacity(shared.projection.len());
        for field in &shared.projection {
            // One column at a time, so that what was opened is decoded while it is in cache.
            let opened = self.drive(&self.slots(&field.columns, &rows), Until::Done, shared)?;
            if let Drive::Wait(waiter) = opened {
                return self.wait(waiter, ctx);
            }
            let columns = self.columns(&field.columns, &rows, ctx)?;
            arrays.push(field.build(len, &|column| pick(&columns, column))?);
        }
        let array = StructArray::try_new(shared.output_names.clone(), arrays, len, Validity::NonNullable)?.into_array();
        Ok(Outcome::Rows(Some(array)))
    }

    fn drive(&self, slots: &[&Arc<Slot>], until: Until, shared: &Shared) -> VortexResult<Drive> {
        shared.drive(slots.iter().map(|slot| (*slot, Class::Required)), self.rows.start, until)
    }

    /// Bytes of projected leaves that hold a candidate.
    fn projected_bytes(&self, shared: &Shared) -> usize {
        self.columns.iter()
            .filter(|column| shared.projected.contains(&column.field) && !self.waiting.iter().any(|id| shared.takes(*id).contains(&column.field)))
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
        !shared.must_run(id) || self.evaluated.contains(&id) || self.known.open(id).is_empty()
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
            Some(id) => self.slots(shared.takes(id), &self.known.open(id)),
            None if !shared.measures.is_empty() => shared.projected.iter().flat_map(|&field| {
                self.slots(&[field], &shared.residual(&self.known, field))
            }).collect(),
            None => self.slots(&shared.projected, &self.known.candidates),
        };
        slots.extend(self.later.deletes.iter().map(|deletes| &deletes.slot));
        slots
    }

    fn slots(&self, fields: &[usize], rows: &RowSet) -> Vec<&Arc<Slot>> {
        self.columns.iter()
            .filter(|column| fields.contains(&column.field) && !self.decoded.iter().any(|decoded| decoded.field == column.field))
            .flat_map(|column| &column.leaves)
            .filter(|leaf| rows.overlaps_range(leaf.rows.clone()))
            .map(|leaf| &leaf.slot)
            .collect()
    }

    fn evaluate(&mut self, condition: &Condition, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let generation = condition.generation();
        let started = (shared.clock)();
        let before = self.known.candidates.clone();
        let open = if condition.is_dynamic() { before.clone() } else { self.known.open(condition.id()) };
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
        let columns = self.columns(takes, &rows, ctx)?;
        let input = shared.input(condition.id()).build(rows.len() as usize, &|column| pick(&columns, column))?;
        let passing = rows.try_intersect_by_rank(&condition.filter(&input, ctx)?)?;
        let kept = if rows.len() == open.len() { passing } else { open.intersect(&passing) };
        let rejected = open.len() - kept.len();
        if rejected > 0 {
            self.known.candidates = if open.len() == before.len() { kept } else { before.difference(&open.difference(&kept)) };
            self.narrowed(&before, shared);
        }
        shared.ledger.filtered((condition.id(), generation), form, rows.len(), open.len(), rejected, (shared.clock)().saturating_sub(started));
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
        let used = |field: usize, batch: &Self| shared.projected.contains(&field)
            || shared.conditions.iter().any(|condition| shared.takes(condition.id()).contains(&field)
                && (condition.is_dynamic() || !batch.is_settled(shared, condition.id())));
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
        let column = self.columns.iter_mut().find(|column| column.field == field).ok_or_else(|| vortex_err!("internal: column {field} was not demanded"))?;
        let array = decode(&column.leaves, &self.rows, rows, ctx)?;
        if all {
            self.decoded.push(Decoded { field: field, rows: rows.clone(), array: array.clone() });
            Slot::release(column.leaves.drain(..).map(|leaf| leaf.slot));
        }
        Ok(array)
    }
}

impl Decoded {
    fn keep(&mut self, rows: &RowSet, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        if rows.len() < self.rows.len() {
            self.array = self.array.filter(self.rows.subset_positional_mask(rows))?.execute::<Canonical>(ctx)?.into_array();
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
fn decode(leaves: &[LeafRef], batch: &Range<u64>, rows: &RowSet, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    let mut arrays = vec![];
    let mut run: Vec<Piece> = vec![];
    let mut codec: Option<&Arc<dyn Codec>> = None;
    let mut flush = |codec: Option<&Arc<dyn Codec>>, run: &mut Vec<Piece>| -> VortexResult<()> {
        if let Some(codec) = codec && !run.is_empty() {
            let len: usize = run.iter().map(|piece| piece.mask.true_count()).sum();
            let array = codec.decode(run, ctx)?;
            vortex_ensure!(array.len() == len, "a codec returned {} rows for {len}", array.len());
            arrays.push(array);
            run.clear();
        }
        Ok(())
    };
    for leaf in leaves {
        let span = leaf.rows.start.max(batch.start)..leaf.rows.end.min(batch.end);
        let Some(mask) = rows.slice_to_mask(span.clone()).filter(|mask: &Mask| !mask.all_false()) else { continue };
        let Some(source) = leaf.slot.source.leaf() else { unreachable!("columns hold leaves") };
        if codec.is_some_and(|codec| !Arc::ptr_eq(codec, &source.codec)) {
            flush(codec, &mut run)?;
        }
        codec = Some(&source.codec);
        let opened: Opened = Arc::clone(leaf.slot.value()?);
        run.push(Piece { opened, rows: span.start - leaf.rows.start..span.end - leaf.rows.start, mask });
    }
    flush(codec, &mut run)?;
    match arrays.len() {
        0 => Err(vortex_err!("internal: no leaf holds the selected rows")),
        1 => Ok(arrays.pop().unwrap()),
        _ => {
            let dtype = arrays[0].dtype().clone();
            Ok(ChunkedArray::try_new(arrays, dtype)?.into_array())
        }
    }
}
