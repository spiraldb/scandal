//! Visiting one plan node: which evidence to ask, what it says, and what to ask again later.

use std::ops::Range;
use std::sync::Arc;

use parking_lot::Mutex;
use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;

use crate::condition::{ConditionId, Proof, ZoneTable};
use crate::known::Finding;
use crate::ledger::Kind;
use crate::plan::{Evidence, Plan};
use crate::reads::Class;
use crate::resolve::{Slot, cell_bytes};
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
            rows = rows.union(&proof.proven_false.shifted_forward(self.rows.start)?);
        }
        let mut memo = self.memo.lock();
        if memo.0 < epoch {
            *memo = (epoch, rows.clone());
        }
        Ok(rows)
    }
}

pub struct Visit {
    pub plan: Arc<Plan>,
    pub base: u64,
    stage: Stage,
}

enum Stage { Fresh, Loading(Vec<Offer>), Open }

struct Offer { kind: Kind, conditions: Vec<ConditionId>, slots: Vec<(FieldOrdinal, Arc<Slot>)> }

/// Why the node is visited.
pub struct Ask<'a> {
    pub conditions: &'a [ConditionId],
    /// Candidate rows below the node.
    pub rows: u64,
    /// The first live task, which nothing hides a round trip for.
    pub head: bool,
    pub column: bool,
}

/// What a visit found out.
#[derive(Default)]
pub struct Seen { pub findings: Vec<Finding>, pub rechecks: Vec<Arc<Recheck>>, pub wants: Wants }

impl Visit {
    pub fn new(plan: Arc<Plan>, base: u64) -> Self { Self { plan, base, stage: Stage::Fresh } }
    /// The same node, with its evidence already applied.
    pub fn remainder(&self) -> Self { Self { plan: Arc::clone(&self.plan), base: self.base, stage: Stage::Open } }
    pub fn end(&self) -> u64 { self.base + self.plan.rows }
    pub fn rows(&self) -> Range<u64> { self.base..self.end() }

    /// Applies resident evidence at once. Evidence worth reading ends up in `wants`, and the next
    /// call applies it. Returns whether all of it has been applied.
    pub fn look(&mut self, shared: &Shared, ask: &Ask, seen: &mut Seen, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
        if matches!(self.stage, Stage::Fresh) {
            shared.visited();
            let mut loading = vec![];
            for evidence in &self.plan.evidence {
                for offer in offers(evidence, shared, ask) {
                    if offer.is_done() {
                        self.apply(&offer, shared, ask, seen, ctx)?;
                    } else if self.admit(&offer, shared, ask) {
                        loading.push(offer);
                    }
                }
            }
            self.stage = Stage::Loading(loading);
        }
        let Stage::Loading(loading) = &self.stage else { return Ok(true) };
        if loading.iter().all(Offer::is_done) {
            for offer in loading {
                self.apply(offer, shared, ask, seen, ctx)?;
            }
            self.stage = Stage::Open;
            return Ok(true);
        }
        seen.wants.extend(loading.iter().flat_map(|offer| &offer.slots).map(|(_, slot)| (Arc::clone(slot), Class::Evidence)));
        Ok(false)
    }

    /// Worth reading if the bytes it should save exceed its own, plus the round trip if nothing
    /// hides that.
    fn admit(&self, offer: &Offer, shared: &Shared, ask: &Ask) -> bool {
        let Some(row_bytes) = shared.ledger.bytes_per_row(shared.demanded.iter().map(|field| field.0)) else { return true };
        let keep: f64 = offer.conditions.iter().map(|id| 1.0 - shared.ledger.expected(*id, offer.kind)).product();
        let cost: usize = offer.slots.iter().map(|(_, slot)| slot.cell_bytes()).sum();
        let cost = cost + if ask.head { shared.round_trip_bytes() } else { 0 };
        (1.0 - keep) * row_bytes * ask.rows as f64 > cost as f64
    }

    fn apply(&self, offer: &Offer, shared: &Shared, ask: &Ask, seen: &mut Seen, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let mut found = |condition: ConditionId, proof: Proof| -> VortexResult<()> {
            let rows = RowSet::from_range(self.rows());
            let root = |set: RowSet| VortexResult::Ok(set.shifted_forward(self.base)?.intersect(&rows));
            let dynamic = shared.conditions.get(condition).is_dynamic();
            let proven_false = root(proof.proven_false)?;
            let proven_true = if dynamic { RowSet::default() } else { root(proof.proven_true)? };
            shared.ledger.consulted(condition, offer.kind, ask.rows, proven_false.len() + proven_true.len());
            if !proven_false.is_empty() || !proven_true.is_empty() {
                seen.findings.push(Finding { rows: self.rows(), condition, proven_false, proven_true });
            }
            Ok(())
        };
        if offer.kind == Kind::Index {
            // Evidence is optional, so one that failed to load decides nothing.
            if let Ok(proof) = offer.slots[0].1.typed::<Proof>() {
                found(offer.conditions[0], (*proof).clone())?;
            }
            return Ok(());
        }
        let tables: Vec<_> = offer.slots.iter().filter_map(|(field, slot)| Some((*field, slot.typed::<ZoneTable>().ok()?))).collect();
        let bound: Vec<_> = tables.iter().map(|(field, table)| (*field, &**table)).collect();
        for &id in &offer.conditions {
            found(id, shared.conditions.get(id).prove(&bound, ctx)?)?;
        }
        let conditions: Vec<_> = ask.conditions.iter().copied().filter(|id| {
            let condition = shared.conditions.get(*id);
            condition.is_dynamic() && condition.fields().iter().any(|field| tables.iter().any(|(other, _)| other == field))
        }).collect();
        if !conditions.is_empty() {
            seen.rechecks.push(Arc::new(Recheck { rows: self.rows(), conditions, tables, memo: Mutex::default() }));
        }
        Ok(())
    }
}

impl Offer {
    fn is_done(&self) -> bool { self.slots.iter().all(|(_, slot)| slot.is_done()) }
}

fn offers(evidence: &Evidence, shared: &Shared, ask: &Ask) -> Vec<Offer> {
    let mut out = vec![];
    match evidence {
        Evidence::Zones(table) => {
            let kind = if ask.column { Kind::ColumnZones } else { Kind::TreeZones };
            // Conditions share tables, so one condition that wants a table serves the others.
            let conditions: Vec<_> = ask.conditions.iter().copied().filter(|id| shared.ledger.consult(shared.conditions.get(*id), kind)).collect();
            let mut fields: Vec<_> = conditions.iter().flat_map(|id| shared.conditions.get(*id).fields()).copied().collect();
            fields.sort_unstable();
            fields.dedup();
            let slots: Vec<_> = fields.into_iter().filter_map(|field| Some((field, shared.reads.cell(table(field)?.erase())))).collect();
            let known = |id: &ConditionId| shared.conditions.get(*id).fields().iter().any(|field| slots.iter().any(|(other, _)| other == field));
            let conditions: Vec<_> = conditions.into_iter().filter(known).collect();
            if !conditions.is_empty() {
                out.push(Offer { kind, conditions, slots });
            }
        }
        Evidence::Index(index) => for &id in ask.conditions {
            let condition = shared.conditions.get(id);
            if shared.ledger.consult(condition, Kind::Index) && let Some(cell) = index.probe(condition) {
                let slots = vec![(FieldOrdinal(usize::MAX), shared.reads.cell(cell.erase()))];
                out.push(Offer { kind: Kind::Index, conditions: vec![id], slots });
            }
        },
    }
    out
}

impl Slot {
    pub fn cell_bytes(&self) -> usize {
        match &self.source {
            crate::resolve::Source::Cell(cell) if !self.is_done() => cell_bytes(&**cell),
            _ => 0,
        }
    }
}
