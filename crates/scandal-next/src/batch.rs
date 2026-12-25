//! Filtering and projecting one batch.

use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use vortex_array::arrays::{ChunkedArray, StructArray};
use vortex_array::dtype::FieldNames;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::condition::{Condition, ConditionId};
use crate::evidence::Recheck;
use crate::explore::{ColumnLeaves, LeafRef};
use crate::known::Known;
use crate::plan::{Codec, Opened, Piece};
use crate::policy::speculate;
use crate::reads::{Class, Urgency, Waiter};
use crate::resolve::{Drive, Slot, Source};
use crate::scan::Shared;

pub struct Batch {
    pub rows: Range<u64>,
    known: Known,
    /// Required conditions that have been evaluated.
    evaluated: Vec<ConditionId>,
    columns: Vec<ColumnLeaves>,
    /// Decoded columns, one value per candidate.
    decoded: Vec<(usize, ArrayRef)>,
    /// Not subtracted yet, with the root row they start at.
    deletes: Vec<(u64, Arc<Slot>)>,
    pub rechecks: Vec<Arc<Recheck>>,
    epoch: u64,
    /// Open conditions when the batch was cut, and the bytes that only their survivors need.
    waiting: Vec<ConditionId>,
    waiting_bytes: usize,
}

pub enum Outcome { Wait(Batch, Arc<Waiter>), Rows(Option<ArrayRef>) }

impl Batch {
    pub fn new(
        rows: Range<u64>,
        known: Known,
        columns: Vec<ColumnLeaves>,
        deletes: Vec<(u64, Arc<Slot>)>,
        rechecks: Vec<Arc<Recheck>>,
        epoch: u64,
    ) -> Self {
        Self { rows, known, evaluated: vec![], columns, decoded: vec![], deletes, rechecks, epoch, waiting: vec![], waiting_bytes: 0 }
    }

    /// Rows that will be output whatever is still read, unless it fails.
    pub fn certain(&self, shared: &Shared) -> u64 {
        let certain = self.deletes.is_empty() && !shared.has_dynamic && self.next_condition(shared).is_none();
        if certain { self.known.candidates.len() } else { 0 }
    }

    /// Whether every candidate is excluded. Cheap enough for the scan lock.
    pub fn is_excluded_by(&self, excluded: &RowSet) -> bool {
        self.known.candidates.bounds().is_none_or(|rows| {
            excluded.intersect(&RowSet::from_range(rows.clone())).len() == rows.end - rows.start
        })
    }

    pub fn candidates(&self) -> u64 { self.known.candidates.len() }

    /// Registers the first wave, and what is worth reading along with it.
    pub fn register(&mut self, shared: &Shared, waiter: &Arc<Waiter>) {
        let at = self.rows.start;
        let next = self.next_condition(shared);
        let required = Urgency { class: Class::Required, at };
        shared.reads.register(&self.wave(shared, next), required, Some(waiter));
        if next.is_none() {
            return;
        }
        let mut fields: Vec<_> = shared.demanded.iter().filter(|field| {
            shared.projection.contains(field) || shared.conditions.iter().any(|condition| {
                condition.fields().contains(field) && !self.is_settled(shared, condition.id())
            })
        }).copied().collect();
        fields.retain(|field| next.is_none_or(|id| !shared.conditions.get(id).fields().contains(field)));
        let slots = self.slots(&fields, &self.known.candidates);
        let bytes = slots.iter().map(|slot| slot.weight()).sum();
        self.waiting = shared.conditions.iter().map(Condition::id).filter(|id| !self.is_settled(shared, *id)).collect();
        self.waiting_bytes = self.projected_bytes(shared);
        if shared.has_spare() && speculate(shared.ledger.useful(&self.waiting), shared.round_trip_bytes(), bytes) {
            shared.reads.register(&slots, Urgency { class: Class::Speculative, at }, None);
        }
    }

    pub fn run(mut self, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<Outcome> {
        loop {
            self.recheck(shared, ctx)?;
            if self.known.candidates.is_empty() {
                self.settled(shared);
                return Ok(Outcome::Rows(None));
            }
            let next = self.next_condition(shared);
            let wave: Vec<_> = self.wave(shared, next).into_iter().map(|slot| (slot, Class::Required)).collect();
            if let Drive::Wait(waiter) = shared.drive(&wave, self.rows.start)? {
                return Ok(Outcome::Wait(self, waiter));
            }
            if !self.deletes.is_empty() {
                // Before any condition, because a deleted row must not make one fail.
                let before = self.known.candidates.clone();
                for (base, slot) in std::mem::take(&mut self.deletes) {
                    let deleted = slot.typed::<RowSet>()?.shifted_forward(base)?;
                    self.known.candidates = self.known.candidates.difference(&deleted);
                }
                self.narrowed(&before, shared, ctx)?;
                continue;
            }
            let Some(id) = next else { break };
            self.evaluate(shared.conditions.get(id), shared, ctx)?;
            self.evaluated.push(id);
        }
        self.settled(shared);
        // Dynamic conditions are only a chance to decode less, so they use what is already here.
        for condition in shared.conditions.iter().filter(|condition| !shared.must_run(condition.id())) {
            let here = condition.fields().iter().all(|field| shared.demanded.contains(field))
                && self.slots(condition.fields(), &self.known.candidates).iter().all(|slot| slot.is_done())
                && condition.must_follow().all(|id| shared.must_run(ConditionId(id)) || !shared.conditions.get(ConditionId(id)).is_dynamic());
            if here && shared.ledger.pays(condition.id()) {
                self.evaluate(condition, shared, ctx)?;
                if self.known.candidates.is_empty() {
                    return Ok(Outcome::Rows(None));
                }
            }
        }
        let len = self.known.candidates.len() as usize;
        let rows = self.known.candidates.clone();
        let mut arrays = Vec::with_capacity(shared.projection.len());
        for field in &shared.projection {
            arrays.push(self.column(*field, &rows, ctx)?);
        }
        let array = StructArray::try_new(shared.output_names.clone(), arrays, len, Validity::NonNullable)?.into_array();
        Ok(Outcome::Rows(Some(array)))
    }

    /// Bytes of projected leaves that hold a candidate.
    fn projected_bytes(&self, shared: &Shared) -> usize {
        self.columns.iter()
            .filter(|column| shared.projection.contains(&FieldOrdinal(column.field)) && !self.waiting.iter().any(|id| shared.conditions.get(*id).fields().contains(&FieldOrdinal(column.field))))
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
        for recheck in &self.rechecks {
            self.known.candidates = self.known.candidates.difference(&recheck.excluded(shared, epoch, ctx)?);
        }
        self.narrowed(&before, shared, ctx)
    }

    fn is_settled(&self, shared: &Shared, id: ConditionId) -> bool {
        !shared.must_run(id) || self.evaluated.contains(&id) || self.known.open(id).is_empty()
    }

    /// The cheapest condition per rejected row among those that may run now.
    fn next_condition(&self, shared: &Shared) -> Option<ConditionId> {
        let open: Vec<_> = shared.conditions.iter().filter(|condition| !self.is_settled(shared, condition.id())).collect();
        let first = open.first()?.id();
        let ready = open.iter().filter(|condition| !condition.must_follow().contains(&first.0));
        ready.map(|condition| (shared.ledger.rank(condition), condition.id())).min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1))).map(|(_, id)| id)
    }

    /// What must be here before the next stage.
    fn wave(&self, shared: &Shared, next: Option<ConditionId>) -> Vec<Arc<Slot>> {
        let mut slots = match next {
            Some(id) => self.slots(shared.conditions.get(id).fields(), &self.known.open(id)),
            None => self.slots(&shared.projection, &self.known.candidates),
        };
        slots.extend(self.deletes.iter().map(|(_, slot)| Arc::clone(slot)));
        slots
    }

    fn slots(&self, fields: &[FieldOrdinal], rows: &RowSet) -> Vec<Arc<Slot>> {
        self.columns.iter()
            .filter(|column| fields.iter().any(|field| field.0 == column.field) && !self.decoded.iter().any(|(field, _)| *field == column.field))
            .flat_map(|column| &column.leaves)
            .filter(|leaf| rows.overlaps_range(leaf.rows.clone()))
            .map(|leaf| Arc::clone(&leaf.slot))
            .collect()
    }

    fn evaluate(&mut self, condition: &Condition, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let started = (shared.clock)();
        let before = self.known.candidates.clone();
        let rows = if condition.is_dynamic() { before.clone() } else { self.known.open(condition.id()) };
        let mut arrays = vec![];
        for field in condition.fields() {
            arrays.push(self.column(*field, &rows, ctx)?);
        }
        let names: FieldNames = condition.fields().iter().map(|field| shared.names[field.0].clone()).collect();
        let input = StructArray::try_new(names, arrays, rows.len() as usize, Validity::NonNullable)?.into_array();
        let mask = condition.filter(&input, ctx)?;
        let rejected = (mask.len() - mask.true_count()) as u64;
        if rejected > 0 {
            let kept = rows.try_intersect_by_rank(&mask)?;
            self.known.candidates = if rows.len() == before.len() { kept } else { before.difference(&rows.difference(&kept)) };
            self.narrowed(&before, shared, ctx)?;
        }
        shared.ledger.filtered(condition.id(), rows.len(), rejected, (shared.clock)().saturating_sub(started));
        Ok(())
    }

    /// Follows a change of the candidates: decoded columns shrink and unneeded leaves are let go.
    fn narrowed(&mut self, before: &RowSet, shared: &Shared, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let rows = self.known.candidates.clone();
        if rows.len() == before.len() {
            return Ok(());
        }
        let used = |field: usize, batch: &Self| shared.projection.iter().any(|other| other.0 == field)
            || shared.conditions.iter().any(|condition| condition.fields().contains(&FieldOrdinal(field))
                && (condition.is_dynamic() || !batch.is_settled(shared, condition.id())));
        if rows.is_empty() {
            self.decoded.clear();
            self.columns.clear();
            return Ok(());
        }
        let mut decoded = std::mem::take(&mut self.decoded);
        decoded.retain(|(field, _)| used(*field, self));
        if !decoded.is_empty() {
            let mask = before.subset_positional_mask(&rows);
            for (_, array) in &mut decoded {
                *array = array.filter(mask.clone())?.execute::<Canonical>(ctx)?.into_array();
            }
        }
        self.decoded = decoded;
        for column in &mut self.columns {
            column.leaves.retain(|leaf| rows.overlaps_range(leaf.rows.clone()));
        }
        Ok(())
    }

    /// One column for `rows`, which are candidates. Kept if they are all of the candidates.
    fn column(&mut self, field: FieldOrdinal, rows: &RowSet, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let all = rows.len() == self.known.candidates.len();
        if let Some((_, array)) = self.decoded.iter().find(|(other, _)| *other == field.0) {
            return if all { Ok(array.clone()) } else { array.filter(self.known.candidates.subset_positional_mask(rows)) };
        }
        let column = self.columns.iter().find(|column| column.field == field.0).ok_or_else(|| vortex_err!("internal: field {} was not demanded", field.0))?;
        let array = decode(&column.leaves, &self.rows, rows, ctx)?;
        if all {
            self.decoded.push((field.0, array.clone()));
        }
        Ok(array)
    }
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
        let Source::Leaf(source) = &leaf.slot.source else { unreachable!("columns hold leaves") };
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
