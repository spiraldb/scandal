//! Visiting one plan node: which evidence to ask, what it says, and what to ask again later.

use std::ops::Range;
use std::sync::Arc;

use parking_lot::Mutex;
use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use smallvec::SmallVec;
use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;

use crate::condition::{ConditionId, Proof, ZoneTable};
use crate::known::{Finding, root_rows};
use crate::ledger::Kind;
use crate::plan::{AnyCell, Evidence, Leaf, Need, Plan, Shape};
use crate::reads::Class;
use crate::resolve::Slot;
use crate::scan::Shared;

pub type Wants = Vec<(Arc<Slot>, Class)>;

/// Zone tables that a dynamic condition can be checked against again.
pub struct Recheck {
    pub rows: Range<u64>,
    conditions: Vec<ConditionId>,
    tables: Vec<(FieldOrdinal, Arc<ZoneTable>)>,
    /// Excluded root rows at an epoch.
    memo: Mutex<(u64, RowSet)>,
}

impl Recheck {
    /// Rows excluded at `epoch` or later. Exclusions are permanent, so a stale answer is only loose.
    pub fn excluded(&self, shared: &Shared, epoch: u64, ctx: &mut ExecutionCtx) -> VortexResult<RowSet> {
        let (at, mut rows) = self.memo.lock().clone();
        if at >= epoch {
            return Ok(rows);
        }
        let tables: Vec<_> = self.tables.iter().map(|(field, table)| (*field, &**table)).collect();
        for &id in &self.conditions {
            let proof = shared.conditions.get(id).prove(&tables, ctx)?;
            rows = rows.union(&root_rows(&proof.proven_false, self.rows.start, &self.rows)?);
        }
        let mut memo = self.memo.lock();
        if memo.0 < epoch {
            *memo = (epoch, rows.clone());
        }
        Ok(rows)
    }
}

/// Stored deletes of a node that were not here when it was visited.
#[derive(Clone)]
pub struct Deletes { pub rows: Range<u64>, pub slot: Arc<Slot> }

impl Deletes {
    /// Deleted root rows in `span`.
    pub fn within(&self, span: &Range<u64>) -> VortexResult<RowSet> {
        let span = span.start.max(self.rows.start)..span.end.min(self.rows.end);
        root_rows(&*self.slot.typed::<RowSet>()?, self.rows.start, &span)
    }
    pub fn finding(&self) -> VortexResult<Finding> {
        Ok(Finding { rows: self.rows.clone(), excluded: self.within(&self.rows)?, proven: None })
    }
}

/// What may exclude more rows after they have been cut.
#[derive(Clone, Default)]
pub struct Later { pub deletes: Vec<Deletes>, pub rechecks: Vec<Arc<Recheck>> }

impl Later {
    pub fn append(&mut self, other: &mut Self) {
        self.deletes.append(&mut other.deletes);
        self.rechecks.append(&mut other.rechecks);
    }
    pub fn clip(&self, rows: &Range<u64>) -> Self {
        let overlaps = |other: &Range<u64>| other.start < rows.end && other.end > rows.start;
        Self {
            deletes: self.deletes.iter().filter(|deletes| overlaps(&deletes.rows)).cloned().collect(),
            rechecks: self.rechecks.iter().filter(|recheck| overlaps(&recheck.rows)).cloned().collect(),
        }
    }
    /// Drops what says nothing about rows from `start` on.
    pub fn advance(&mut self, start: u64) {
        self.deletes.retain(|deletes| deletes.rows.end > start);
        self.rechecks.retain(|recheck| recheck.rows.end > start);
    }
}

pub struct Visit {
    pub plan: Arc<Plan>,
    pub base: u64,
    stage: Stage,
}

enum Stage { Fresh, Loading(Vec<Offer>), Open }

/// Evidence for some conditions. All of an offer is here before it is applied.
struct Offer { kind: Kind, conditions: Vec<ConditionId>, sources: Vec<Source> }

/// A zone table of a field, or an index, which has none.
#[derive(Clone)]
struct Source { field: Option<FieldOrdinal>, slot: Arc<Slot> }

/// Why the node is visited.
pub struct Ask<'a> {
    pub conditions: &'a [ConditionId],
    /// The root row it is visited for.
    pub row: u64,
    /// Candidate rows below the node.
    pub rows: u64,
    /// The first live task, which nothing hides a round trip for.
    pub head: bool,
    pub column: bool,
}

/// What a visit found out.
#[derive(Default)]
pub struct Seen { pub findings: Vec<Finding>, pub later: Later, pub wants: Wants }

impl Visit {
    pub fn new(plan: Arc<Plan>, base: u64) -> Self { Self { plan, base, stage: Stage::Fresh } }
    /// The same node, with its evidence already applied.
    pub fn remainder(&self) -> Self { Self { plan: Arc::clone(&self.plan), base: self.base, stage: Stage::Open } }
    pub fn is_open(&self) -> bool { matches!(self.stage, Stage::Open) }
    pub fn end(&self) -> u64 { self.base + self.plan.rows }
    pub fn rows(&self) -> Range<u64> { self.base..self.end() }

    /// Applies what is resident at once. Evidence worth reading ends up in `wants`, and the next call
    /// applies it. Returns whether all of it has been applied.
    pub fn look(&mut self, shared: &Shared, ask: &Ask, seen: &mut Seen, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
        if matches!(self.stage, Stage::Fresh) {
            shared.visited();
            if let Some(cell) = &self.plan.deletes {
                let deletes = Deletes { rows: self.rows(), slot: shared.reads.cell(cell.erase()) };
                if deletes.slot.is_done() { seen.findings.push(deletes.finding()?) } else { seen.later.deletes.push(deletes) }
            }
            let mut loading = vec![];
            for evidence in &self.plan.evidence {
                for Offer { kind, conditions, sources } in offers(evidence, shared, ask) {
                    let (mut here, away): (Vec<_>, Vec<_>) = sources.into_iter().partition(|source| source.slot.is_done());
                    let wanted: Vec<_> = away.into_iter().filter(|source| self.admit(source, kind, &conditions, shared, ask)).collect();
                    let informs = |sources: &[Source], id: &ConditionId| sources.iter().any(|source| source.informs(shared, *id));
                    let (later, now): (Vec<_>, Vec<_>) = conditions.into_iter().partition(|id| informs(&wanted, id));
                    let now: Vec<_> = now.into_iter().filter(|id| informs(&here, id)).collect();
                    if !now.is_empty() {
                        self.apply(&Offer { kind, conditions: now, sources: here.clone() }, shared, ask, seen, ctx)?;
                    }
                    if !later.is_empty() {
                        here.extend(wanted);
                        loading.push(Offer { kind, conditions: later, sources: here });
                    }
                }
            }
            self.stage = Stage::Loading(loading);
        }
        let Stage::Loading(loading) = &self.stage else { return Ok(true) };
        let slots = || loading.iter().flat_map(|offer| &offer.sources).map(|source| &source.slot);
        if slots().all(|slot| slot.is_done()) {
            for offer in loading {
                self.apply(offer, shared, ask, seen, ctx)?;
            }
            self.stage = Stage::Open;
            return Ok(true);
        }
        seen.wants.extend(slots().map(|slot| (Arc::clone(slot), Class::Evidence)));
        Ok(false)
    }

    /// Worth reading if the bytes it should save exceed those it adds, plus the round trip if nothing
    /// hides that.
    fn admit(&self, source: &Source, kind: Kind, conditions: &[ConditionId], shared: &Shared, ask: &Ask) -> bool {
        let Some(row_bytes) = shared.ledger.bytes_per_row(shared.demanded.iter().map(|field| field.0)) else { return true };
        let served = || conditions.iter().filter(|id| source.informs(shared, **id));
        let keep: f64 = served().map(|id| 1.0 - shared.ledger.expected(*id, kind)).product();
        let guarded: Vec<_> = served().flat_map(|id| shared.conditions.get(*id).fields()).filter_map(|field| self.leaf(*field, ask.row)).collect();
        let round_trip = if ask.head { shared.round_trip_bytes() } else { 0 };
        (1.0 - keep) * row_bytes * ask.rows as f64 > (source.slot.cell_bytes(&guarded) + round_trip) as f64
    }

    /// The leaf that holds a root row, as far as the plan can tell without reading.
    fn leaf(&self, field: FieldOrdinal, row: u64) -> Option<Leaf> {
        let (mut plan, mut row) = (Arc::clone(&self.plan), row.checked_sub(self.base)?);
        loop {
            let child = match plan.shape.as_ref()? {
                Shape::Leaf(leaf) => return Some(leaf.clone()),
                Shape::Struct { fields } => fields.get(field.0).ok()?,
                Shape::Concat { .. } => { let (child, start) = plan.child(row).ok()?; row -= start; child }
            };
            plan = child;
        }
    }

    fn apply(&self, offer: &Offer, shared: &Shared, ask: &Ask, seen: &mut Seen, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let mut found = |condition: ConditionId, proof: &Proof| -> VortexResult<()> {
            let root = |set: &RowSet| root_rows(set, self.base, &self.rows());
            let excluded = root(&proof.proven_false)?;
            // A dynamic condition may tighten again.
            let proven = if shared.conditions.get(condition).is_dynamic() { RowSet::default() } else { root(&proof.proven_true)? };
            shared.ledger.consulted(condition, offer.kind, ask.rows, excluded.len(), proven.len());
            if !excluded.is_empty() || !proven.is_empty() {
                seen.findings.push(Finding { rows: self.rows(), excluded, proven: Some((condition, proven)) });
            }
            Ok(())
        };
        if offer.kind == Kind::Index {
            // Evidence is optional, so one that failed to load decides nothing.
            if let Ok(proof) = offer.sources[0].slot.typed::<Proof>() {
                found(offer.conditions[0], &proof)?;
            }
            return Ok(());
        }
        let tables: Vec<_> = offer.sources.iter().filter_map(|source| Some((source.field?, source.slot.typed::<ZoneTable>().ok()?))).collect();
        let bound: Vec<_> = tables.iter().map(|(field, table)| (*field, &**table)).collect();
        for &id in &offer.conditions {
            found(id, &shared.conditions.get(id).prove(&bound, ctx)?)?;
        }
        let conditions: Vec<_> = ask.conditions.iter().copied().filter(|id| {
            let condition = shared.conditions.get(*id);
            condition.is_dynamic() && condition.fields().iter().any(|field| tables.iter().any(|(other, _)| other == field))
        }).collect();
        if !conditions.is_empty() {
            seen.later.rechecks.push(Arc::new(Recheck { rows: self.rows(), conditions, tables, memo: Mutex::default() }));
        }
        Ok(())
    }
}

impl Source {
    fn informs(&self, shared: &Shared, id: ConditionId) -> bool {
        self.field.is_none_or(|field| shared.conditions.get(id).fields().contains(&field))
    }
}

fn offers(evidence: &Evidence, shared: &Shared, ask: &Ask) -> Vec<Offer> {
    let source = |field, cell: Arc<dyn AnyCell>| Source { field, slot: shared.reads.cell(cell) };
    match evidence {
        Evidence::Zones(table) => {
            let kind = if ask.column { Kind::ColumnZones } else { Kind::TreeZones };
            // Conditions share tables, so one condition that wants a table serves the others.
            let conditions: Vec<_> = ask.conditions.iter().copied().filter(|id| shared.ledger.consult(shared.conditions.get(*id), kind)).collect();
            let mut fields: SmallVec<[_; 4]> = conditions.iter().flat_map(|id| shared.conditions.get(*id).fields()).copied().collect();
            fields.sort_unstable();
            fields.dedup();
            let sources = fields.into_iter().filter_map(|field| Some(source(Some(field), table(field)?.erase()))).collect();
            vec![Offer { kind, conditions, sources }]
        }
        Evidence::Index(index) => ask.conditions.iter().filter_map(|&id| {
            let condition = shared.conditions.get(id);
            let cell = shared.ledger.consult(condition, Kind::Index).then(|| index.probe(condition))??;
            Some(Offer { kind: Kind::Index, conditions: vec![id], sources: vec![source(None, cell.erase())] })
        }).collect(),
    }
}

impl Slot {
    /// Bytes still to be read for a cell, as far as its declared inputs tell, beyond what the leaves
    /// need anyway.
    fn cell_bytes(&self, leaves: &[Leaf]) -> usize {
        match &self.source {
            crate::resolve::Source::Cell(cell) if !self.is_done() => cell_bytes(&**cell, leaves),
            _ => 0,
        }
    }
}

impl Need {
    /// Bytes still to be read, as far as the declared inputs of cells tell, beyond what the leaves need
    /// anyway.
    pub fn bytes(&self, leaves: &[Leaf]) -> usize {
        let is_same = |other: &Need| match (self, other) {
            (Need::Bytes(a), Need::Bytes(b)) => a == b,
            (Need::Value(a), Need::Value(b)) => a.id() == b.id(),
            _ => false,
        };
        match self {
            _ if leaves.iter().flat_map(|leaf| &leaf.inputs).any(is_same) => 0,
            Need::Bytes(span) => span.len as usize,
            Need::Value(cell) => cell_bytes(&**cell, leaves),
        }
    }
}

pub fn cell_bytes(cell: &dyn AnyCell, leaves: &[Leaf]) -> usize {
    if cell.resident().is_some() { 0 } else { cell.inputs().iter().map(|need| need.bytes(leaves)).sum() }
}
