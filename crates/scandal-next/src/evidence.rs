//! Visiting one plan node: which evidence to ask, what it says, and what to ask again later.

use std::ops::Range;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_ensure};

use crate::condition::{ConditionId, Generation, Proof, ZoneTable};
use crate::fields::Path;
use crate::known::{Fact, Finding, root_rows};
use crate::ledger::Kind;
use crate::plan::{AnyCell, Cell, Evidence, FieldPath, Need, Plan, Shape};
use crate::reads::Class;
use crate::resolve::{self, Holds, Slot};
use crate::scan::Shared;

pub type Wants = Vec<(Arc<Slot>, Class)>;

/// Zone tables that a dynamic condition can be checked against again.
pub struct Recheck {
    pub rows: Range<u64>,
    conditions: Vec<ConditionId>,
    tables: Vec<(Path, Arc<ZoneTable>)>,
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
        let tables: Vec<_> = self.tables.iter().map(|(field, table)| (field, &**table)).collect();
        for &id in &self.conditions {
            let proof = shared.conditions.get(id).prove(&tables, ctx).unwrap_or_default();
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

/// Which node is visited, by its allocation, and where. One node may stand in several places, so this is
/// only ever compared as a whole.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Place { node: usize, base: u64, depth: usize }

pub struct Visit {
    pub plan: Arc<Plan>,
    pub base: u64,
    pub holds: Option<Arc<Holds>>,
    /// Steps from the root down to it: one for each field, and one for the validity of a struct.
    pub depth: usize,
    // Only steps preserving the whole range and field can return to this plan.
    // Weak references reserve allocation identities without keeping payloads alive.
    ancestors: Vec<Weak<Plan>>,
    stage: Stage,
    /// Of a struct that holds whole rows, the fields visited so far, whose evidence is asked for with its own.
    fields: Vec<(usize, Visit)>,
}

enum Stage { Fresh, Loading(Vec<Offer>), Open }

/// Evidence for some conditions. All of an offer is here before it is applied.
struct Offer { kind: Kind, conditions: Vec<ConditionId>, sources: Vec<Source> }

/// Zones or values of a field.
#[derive(Clone)]
struct Source { field: Path, slot: Arc<Slot> }

/// Why the node is visited.
pub struct Ask<'a> {
    pub conditions: &'a [ConditionId],
    /// Candidates still lacking a fact, in root rows.
    pub lacking: &'a dyn Fn(Fact) -> RowSet,
    /// Estimated candidate count for admission.
    pub rows: u64,
    /// The first live task, which nothing hides a round trip for.
    pub head: bool,
    /// The column that the node is visited for, once below the root struct. Of the evidence on the way
    /// to it, only that of its own field is asked for, so nothing is asked twice.
    pub column: Option<&'a Path>,
}

impl Ask<'_> {
    fn eligible(&self, shared: &Shared) -> impl Iterator<Item = ConditionId> {
        self.conditions.iter().copied().filter(|id| shared.conditions.get(*id).can_use_evidence())
    }
}

/// What a visit found out.
#[derive(Default)]
pub struct Seen { pub findings: Vec<Finding>, pub later: Later, pub wants: Wants }

impl Visit {
    /// `above` is what the nodes above hold.
    pub fn new(plan: Arc<Plan>, base: u64, depth: usize, above: &Option<Arc<Holds>>) -> Self {
        Self { holds: Holds::below(above, &plan), plan, base, depth, ancestors: vec![], stage: Stage::Fresh, fields: vec![] }
    }
    /// The refinement of the node. One without a shape may turn out to have fewer rows, unless it
    /// shares them with other columns. It stays charged, because the visit holds the slot.
    pub fn refined(&self, slot: &Arc<Slot>, may_shrink: bool) -> VortexResult<Self> {
        let plan = Arc::clone(&*slot.typed::<Arc<Plan>>()?);
        let fits = plan.rows == self.plan.rows || may_shrink && self.plan.shape.is_none() && plan.rows < self.plan.rows;
        vortex_ensure!(fits, "refinement changed {} rows to {}", self.plan.rows, plan.rows);
        vortex_ensure!(plan.dtype == self.plan.dtype, "refinement changed the type from {} to {}", self.plan.dtype, plan.dtype);
        self.descend(plan, self.base)
    }
    pub fn child(&self, row: u64) -> VortexResult<Self> {
        let (child, start) = self.plan.child(row - self.base)?;
        self.descend(child, self.base + start)
    }
    fn descend(&self, plan: Arc<Plan>, base: u64) -> VortexResult<Self> {
        let mut next = Self::new(plan, base, self.depth, &self.holds);
        if next.plan.rows == self.plan.rows && !matches!(next.plan.shape, Some(Shape::Struct { .. } | Shape::Leaf(_))) {
            next.ancestors.clone_from(&self.ancestors);
            next.ancestors.push(Arc::downgrade(&self.plan));
            vortex_ensure!(!next.ancestors.iter().any(|p| p.as_ptr() == Arc::as_ptr(&next.plan)), "cycle in plan at row {base}");
        }
        Ok(next)
    }
    /// The same node, with its evidence already applied.
    pub fn remainder(&self) -> Self {
        let fields = self.fields.iter().map(|(field, visit)| (*field, visit.remainder())).collect();
        Self { plan: Arc::clone(&self.plan), base: self.base, depth: self.depth, holds: self.holds.clone(), ancestors: self.ancestors.clone(), stage: Stage::Open, fields }
    }
    fn enter(&self, shared: &Shared) -> VortexResult<()> {
        vortex_ensure!(self.depth == 0 || !matches!(self.plan.shape, Some(Shape::Struct { deletes: Some(_), .. })), "deletes below a struct field");
        shared.visited();
        self.plan.held.iter().for_each(|cell| { self.slot(cell, shared); });
        Ok(())
    }
    /// A field of a struct that holds whole rows. Its evidence and its columns share the visit, so that
    /// what the field declares is there for both.
    pub fn field(&mut self, field: usize, shared: &Shared) -> VortexResult<&Self> {
        let at = match self.fields.iter().position(|(other, _)| *other == field) {
            Some(at) => at,
            None => {
                let plan = self.plan.field(field)?;
                let visit = Self { stage: Stage::Open, ..Self::new(plan, self.base, self.depth + 1, &self.holds) };
                visit.enter(shared)?;
                self.fields.push((field, visit));
                self.fields.len() - 1
            }
        };
        Ok(&self.fields[at].1)
    }
    /// The slot of a cell that the node declares or names.
    pub fn slot(&self, cell: &Arc<dyn AnyCell>, shared: &Shared) -> Arc<Slot> {
        let slot = shared.reads.cell(cell);
        self.holds.iter().for_each(|holds| holds.hold(&slot));
        slot
    }
    /// Where the node keeps a field. None if it is not there or another column asks for it.
    fn path<'a>(&self, ask: &Ask, field: &'a Path) -> Option<&'a FieldPath> {
        ask.column.is_none_or(|column| column == field).then(|| field.get(self.depth..))?
    }
    pub fn is_open(&self) -> bool { matches!(self.stage, Stage::Open) }
    pub fn place(&self) -> Place { Place { node: Arc::as_ptr(&self.plan) as usize, base: self.base, depth: self.depth } }
    pub fn end(&self) -> u64 { self.base + self.plan.rows }
    pub fn rows(&self) -> Range<u64> { self.base..self.end() }

    /// Applies what is resident at once. Evidence worth reading ends up in `wants`, and the next call
    /// applies it. Returns whether all of it has been applied.
    pub fn look(&mut self, shared: &Shared, ask: &Ask, seen: &mut Seen, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
        if matches!(self.stage, Stage::Fresh) {
            self.enter(shared)?;
            if let Some(Shape::Struct { deletes: Some(cell), .. }) = &self.plan.shape {
                let deletes = Deletes { rows: self.rows(), slot: self.slot(&cell.erase(), shared) };
                if deletes.slot.is_done() { seen.findings.push(deletes.finding()?) } else { seen.later.deletes.push(deletes) }
            }
            if ask.column.is_none() && matches!(self.plan.shape, Some(Shape::Struct { .. })) {
                for field in ask.eligible(shared).flat_map(|id| shared.conditions.get(id).fields()).filter_map(|path| path.first()) {
                    // One that is not supported fails when it is read.
                    let _ = self.field(field.0, shared);
                }
            }
            let mut loading = vec![];
            for Offer { kind, conditions, sources } in self.offers(shared, ask) {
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
        let Some(row_bytes) = shared.ledger.bytes_per_row(shared.demanded.iter().copied()) else { return true };
        let served = || conditions.iter().filter(|id| source.informs(shared, **id));
        let keep: f64 = served().map(|id| 1.0 - shared.ledger.expected(*id, kind)).product();
        let guarded: Vec<_> = served().flat_map(|id| shared.conditions.get(*id).fields()).flat_map(|field| self.needs(ask, field)).collect();
        let round_trip = if ask.head { shared.round_trip_bytes() } else { 0 };
        (1.0 - keep) * row_bytes * ask.rows as f64 > (source.slot.cell_bytes(&guarded) + round_trip) as f64
    }

    /// What reading a field may take in any case, as far as the node, or the field of a struct, says.
    fn needs(&self, ask: &Ask, field: &Path) -> impl Iterator<Item = Need> {
        let nodes = self.path(ask, field).map(|path| [Some(self), path.first().and_then(|field| self.visited(field.0))]);
        nodes.into_iter().flatten().flatten().flat_map(|visit| {
            let leaf = if let Some(Shape::Leaf(leaf)) = &visit.plan.shape { Some(leaf) } else { None };
            let shared = visit.plan.refine.iter().map(Cell::erase).chain(visit.plan.held.iter().cloned()).map(Need::Value);
            shared.chain(leaf.into_iter().flat_map(|leaf| leaf.inputs.iter().chain(&leaf.likely).cloned()))
        })
    }

    fn visited(&self, field: usize) -> Option<&Self> { self.fields.iter().find(|(other, _)| *other == field).map(|(_, visit)| visit) }

    /// The one place where a proof about rows of the node becomes knowledge about root rows.
    fn found(&self, (condition, generation): (ConditionId, Generation), proof: &Proof, kind: Kind, shared: &Shared, ask: &Ask, seen: &mut Seen) -> VortexResult<()> {
        let root = |set: &RowSet| root_rows(set, self.base, &self.rows());
        let excluded = root(&proof.proven_false)?;
        // A dynamic condition may tighten again.
        let proven = if shared.conditions.get(condition).is_dynamic() { RowSet::default() } else { root(&proof.proven_true)? };
        // Rows that something else has ruled out were not tested.
        let tested = seen.findings.iter().fold((ask.lacking)(Fact::Holds(condition)), |rows, finding| rows.difference(&finding.excluded));
        if !tested.is_empty() {
            // Above a struct, unopened nodes and concats may include empty addresses.
            let is_exact = ask.column.is_some() || matches!(self.plan.shape, Some(Shape::Struct { .. }));
            let rows = is_exact.then(|| tested.len());
            shared.ledger.consulted((condition, generation), kind, rows, tested.intersect(&excluded).len(), tested.intersect(&proven).len());
        }
        if !excluded.is_empty() || !proven.is_empty() {
            seen.findings.push(Finding { rows: self.rows(), excluded, proven: Some((Fact::Holds(condition), proven)) });
        }
        Ok(())
    }

    fn apply(&self, offer: &Offer, shared: &Shared, ask: &Ask, seen: &mut Seen, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        // Evidence is optional, so what fails to load or to evaluate decides nothing. The ledger counts it
        // as futile.
        if offer.kind == Kind::Values {
            let Source { field, slot } = &offer.sources[0];
            let Ok(values) = slot.typed::<ArrayRef>() else { return Ok(()) };
            // It costs as much as filtering the rows.
            if values.len() as u64 > ask.rows {
                return Ok(());
            }
            let not_null = (ask.lacking)(Fact::NotNull(field.clone())).is_empty() || seen.findings.iter().any(|finding| {
                matches!(&finding.proven, Some((Fact::NotNull(other), rows)) if other == field && rows.len() == self.plan.rows)
            });
            for &id in &offer.conditions {
                let condition = shared.conditions.get(id);
                let generation = condition.generation();
                let proof = condition.prove_values(&values, not_null, self.plan.rows, ctx).unwrap_or_default();
                self.found((id, generation), &proof, offer.kind, shared, ask, seen)?;
            }
            return Ok(());
        }
        let tables: Vec<_> = offer.sources.iter().filter_map(|source| Some((source.field.clone(), source.slot.typed::<ZoneTable>().ok()?))).collect();
        let bound: Vec<_> = tables.iter().map(|(field, table)| (field, &**table)).collect();
        for &id in &offer.conditions {
            let condition = shared.conditions.get(id);
            let generation = condition.generation();
            // Nothing in a table that failed is to be believed, its null counts included.
            let (proof, failed) = condition.prove(&bound, ctx).map_or_else(|_| (Proof::default(), true), |proof| (proof, false));
            self.found((id, generation), &proof, offer.kind, shared, ask, seen)?;
            if failed {
                continue;
            }
            if let Some(field) = condition.minds_nulls_of() && let Some((_, table)) = tables.iter().find(|(other, _)| other == field) {
                let rows = root_rows(&table.without_nulls(), self.base, &self.rows())?;
                seen.findings.push(Finding { rows: self.rows(), excluded: RowSet::default(), proven: Some((Fact::NotNull(field.clone()), rows)) });
            }
        }
        let conditions: Vec<_> = ask.eligible(shared).filter(|id| {
            let condition = shared.conditions.get(*id);
            condition.is_dynamic() && condition.fields().iter().any(|field| tables.iter().any(|(other, _)| other == field))
        }).collect();
        if !conditions.is_empty() {
            seen.later.rechecks.push(Arc::new(Recheck { rows: self.rows(), conditions, tables, memo: Mutex::default() }));
        }
        Ok(())
    }

    /// The evidence of the node, and then that of its fields, of which a condition may take several.
    fn offers(&self, shared: &Shared, ask: &Ask) -> Vec<Offer> {
        let kind = if ask.column.is_some() { Kind::ColumnZones } else { Kind::TreeZones };
        let mut offers = vec![];
        for evidence in &self.plan.evidence {
            offers.extend(offers_of(evidence.is_zones(), kind, &|field| self.path(ask, field).map(|_| (self, evidence)), shared, ask));
        }
        for is_zones in [true, false] {
            for nth in (0..).take_while(|nth| self.fields.iter().any(|(_, visit)| visit.plan.evidence_of(is_zones, *nth).is_some())) {
                let find = |field: &Path| {
                    let visit = self.visited(field.first()?.0)?;
                    Some((visit, visit.plan.evidence_of(is_zones, nth)?))
                };
                offers.extend(offers_of(is_zones, Kind::ColumnZones, &find, shared, ask));
            }
        }
        offers
    }
}

/// Finds what has evidence on a field.
type Find<'a> = &'a dyn Fn(&Path) -> Option<(&'a Visit, &'a Evidence)>;

fn offers_of(is_zones: bool, kind: Kind, find: Find, shared: &Shared, ask: &Ask) -> Vec<Offer> {
    let source = |field: &Path| {
        let (visit, evidence) = find(field)?;
        let path = field.get(visit.depth..)?;
        let cell = match evidence { Evidence::Zones(table) => table(path)?.erase(), Evidence::Values(values) => values(path)?.erase() };
        Some(Source { field: field.clone(), slot: visit.slot(&cell, shared) })
    };
    if is_zones {
        // Conditions share tables, so one condition that wants a table serves the others.
        let fields_of = |id: ConditionId| shared.conditions.get(id).fields();
        let conditions: Vec<_> = ask.eligible(shared).filter(|id| fields_of(*id).iter().any(|field| find(field).is_some()) && shared.ledger.consult(shared.conditions.get(*id), kind)).collect();
        let mut fields: SmallVec<[_; 4]> = conditions.iter().flat_map(|id| fields_of(*id)).collect();
        fields.sort_unstable();
        fields.dedup();
        return vec![Offer { kind, conditions, sources: fields.into_iter().filter_map(source).collect() }];
    }
    let mut offers: Vec<Offer> = vec![];
    for id in ask.eligible(shared) {
        let condition = shared.conditions.get(id);
        let Some(field) = condition.decided_by() else { continue };
        if find(field).is_none() || !shared.ledger.consult(condition, Kind::Values) {
            continue;
        }
        match offers.iter_mut().find(|offer| offer.sources[0].field == *field) {
            Some(offer) => offer.conditions.push(id),
            None => offers.extend(source(field).map(|source| Offer { kind: Kind::Values, conditions: vec![id], sources: vec![source] })),
        }
    }
    offers
}

impl Source {
    fn informs(&self, shared: &Shared, id: ConditionId) -> bool {
        shared.conditions.get(id).fields().contains(&self.field)
    }
}

impl Slot {
    /// Bytes still to be read for a cell, as far as its declared inputs tell, beyond `others`.
    fn cell_bytes(&self, others: &[Need]) -> usize {
        match &self.source {
            resolve::Source::Cell(cell) if !self.is_done() => self.reads.cell_bytes(cell, others),
            _ => 0,
        }
    }

    /// Bytes to read for the values that a leaf takes, beyond the cells in `counted`. They are work
    /// like its own bytes, though its weight leaves them out because leaves share them.
    pub fn value_bytes(&self, counted: &mut Vec<usize>) -> usize {
        let Some(leaf) = self.source.leaf() else { return 0 };
        leaf.inputs.iter().filter_map(|need| {
            let Need::Value(cell) = need else { return None };
            Some(self.reads.unread(cell, counted, &[]))
        }).sum()
    }
}
