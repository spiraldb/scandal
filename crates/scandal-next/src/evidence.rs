//! Visiting one plan node: which evidence to ask, what it says, and what to ask again later.

use std::ops::Range;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_ensure};

use crate::condition::{ConditionId, Generation, Proof, ZoneTable};
use crate::fields::{Field, Path};
use crate::known::{Fact, Finding, root_rows};
use crate::ledger::Kind;
use crate::plan::{AnyCell, Cell, Dictionary, Evidence, FieldPath, Need, Plan, Shape};
use crate::reads::Class;
use crate::resolve::{self, Holds, Request, Slot};
use crate::scan::Shared;

/// Refinements may have evidence priority too. Only an actual offer can prune the other reads.
#[derive(Default)]
pub struct Wants {
    pub slots: Vec<(Arc<Slot>, Class)>,
    pub evidence: bool,
}

/// Zone tables that advice can be checked against again.
pub struct Recheck {
    pub rows: Range<u64>,
    condition: ConditionId,
    tables: Vec<Source>,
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
        let tables: Vec<_> = self.tables.iter().filter_map(Source::table).collect();
        let proof = shared.query.conditions.get(self.condition).prove(&tables, ctx).unwrap_or_default();
        rows = rows.union(&root_rows(&proof.proven_false, self.rows.start, &self.rows)?);
        let mut memo = self.memo.lock();
        if memo.0 < epoch {
            *memo = (epoch, rows.clone());
        }
        Ok(rows)
    }
}

/// Stored deletes of a node that were not here when it was visited.
#[derive(Clone)]
pub struct Deletes { pub rows: Range<u64>, pub slot: Request }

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
        for next in other.rechecks.drain(..) {
            // A joint proof replaces the earlier subset from the same tables.
            self.rechecks.retain(|old| old.condition != next.condition || old.rows != next.rows
                || !old.tables.iter().all(|a| next.tables.iter().any(|b| a.field == b.field && Arc::ptr_eq(&a.slot, &b.slot))));
            self.rechecks.push(next);
        }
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

pub struct Visit<const R: bool = true> {
    pub plan: Arc<Plan<R>>,
    pub base: u64,
    pub holds: Option<Arc<Holds>>,
    /// Steps from the root down to it: one for each field, and one for the validity of a struct.
    pub depth: usize,
    // Only steps preserving the whole range and field can return to this plan.
    // Weak references reserve allocation identities without keeping payloads alive.
    ancestors: Vec<Weak<Plan<R>>>,
    stage: Stage,
    /// Of a struct that holds whole rows, the fields visited so far, whose evidence is asked for with its own.
    fields: Vec<(usize, Visit<false>)>,
}

enum Stage { Fresh, Loading(Vec<Offer>), Open }

/// Keep earlier answers for conditions that need more than one field.
struct Offer { kind: Kind, conditions: Vec<ConditionId>, pending: Vec<Source>, ready: Vec<Source> }

/// Zones or values of a field.
#[derive(Clone)]
struct Source { field: Path, slot: Request }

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

/// What a visit found out.
#[derive(Default)]
pub struct Seen { pub findings: Vec<Finding>, pub later: Later, pub wants: Wants }

impl Seen {
    fn lacking(&self, ask: &Ask, fact: Fact) -> RowSet {
        let mut rows = (ask.lacking)(fact.clone());
        for finding in &self.findings {
            rows = rows.difference(&finding.excluded);
            if let Some((known, proven)) = &finding.proven && *known == fact {
                rows = rows.difference(proven);
            }
        }
        rows
    }
}

impl<const R: bool> Visit<R> {
    /// `above` is what the nodes above hold.
    pub fn new(plan: Arc<Plan<R>>, base: u64, depth: usize, above: &Option<Arc<Holds>>) -> Self {
        Self { holds: Holds::below(above, &plan), plan, base, depth, ancestors: vec![], stage: Stage::Fresh, fields: vec![] }
    }
    /// The refinement of the node. One without a shape may turn out to have fewer rows, unless it
    /// shares them with other columns. It stays charged, because the visit holds the slot.
    pub fn refined(&self, slot: &Arc<Slot>) -> VortexResult<Self> {
        let plan = Arc::clone(&*slot.typed::<Arc<Plan<R>>>()?);
        self.descend(self.plan.refined(plan)?, self.base)
    }
    pub fn child(&self, row: u64) -> VortexResult<Self> {
        let (child, start) = self.plan.child(row - self.base)?;
        self.descend(child, self.base + start)
    }
    fn descend(&self, plan: Arc<Plan<R>>, base: u64) -> VortexResult<Self> {
        let mut next = Self::new(plan, base, self.depth, &self.holds);
        if next.plan.rows() == self.plan.rows() && !matches!(next.plan.shape(), Shape::Struct { .. } | Shape::Leaf(..)) {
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
    fn enter(&self, shared: &Shared) {
        shared.visited();
        self.plan.held().iter().for_each(|cell| { self.slot(cell, shared); });
    }
    /// A field of a struct that holds whole rows. Its evidence and its columns share the visit, so that
    /// what the field declares is there for both.
    pub fn field(&mut self, binding: &Field, shared: &Shared) -> VortexResult<&Visit<false>> {
        let field = binding.path[0].0;
        let at = match self.fields.iter().position(|(other, _)| *other == field) {
            Some(at) => at,
            None => {
                let plan = self.plan.field(field)?;
                let visit = Visit { stage: Stage::Open, ..Visit::new(plan, self.base, self.depth + 1, &self.holds) };
                visit.enter(shared);
                self.fields.push((field, visit));
                self.fields.len() - 1
            }
        };
        Ok(&self.fields[at].1)
    }
    /// The slot of a cell that the node declares or names.
    pub fn slot(&self, cell: &Arc<dyn AnyCell>, shared: &Shared) -> Request {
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
    pub fn end(&self) -> u64 { self.base + self.plan.rows() }
    pub fn rows(&self) -> Range<u64> { self.base..self.end() }

    /// Applies what is resident at once. Evidence worth reading ends up in `wants`, and the next call
    /// applies it. Returns whether all of it has been applied.
    pub fn look(&mut self, shared: &Shared, ask: &Ask, seen: &mut Seen, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
        if matches!(self.stage, Stage::Fresh) {
            self.enter(shared);
            if let Shape::Struct { deletes: Some(cell), .. } = self.plan.shape() {
                let deletes = Deletes { rows: self.rows(), slot: self.slot(&cell.erase(), shared) };
                if deletes.slot.is_done() { seen.findings.push(deletes.finding()?) } else { seen.later.deletes.push(deletes) }
            }
            if ask.column.is_none() && matches!(self.plan.shape(), Shape::Struct { .. }) {
                for field in ask.conditions.iter().flat_map(|id| shared.query.conditions.get(*id).bindings()) {
                    // One that is not supported fails when it is read.
                    let _ = self.field(field, shared);
                }
            }
            let mut offers = self.offers(shared, ask);
            for offer in &mut offers {
                offer.pending.retain(|source| source.slot.is_done() || self.admit(source, offer.kind, &offer.conditions, shared, ask));
            }
            self.stage = Stage::Loading(offers);
        }
        let Stage::Loading(mut offers) = std::mem::replace(&mut self.stage, Stage::Open) else { return Ok(true) };
        // A source arrives once. A values proof may also become stronger once, when
        // every remaining candidate is non-null, however that came to be known.
        loop {
            let before = seen.findings.len();
            for offer in &mut offers {
                let start = offer.ready.len();
                let arrived = offer.pending.extract_if(.., |source| source.slot.is_done());
                // A table with the wrong extent cannot inform this visit or a later advice update.
                offer.ready.extend(arrived.filter(|source| offer.kind == Kind::Values
                    || source.table().is_none_or(|(_, table)| table.covers(self.plan.rows()))));
                let not_null = offer.kind == Kind::Values && offer.ready.first().is_some_and(|source|
                    seen.lacking(ask, Fact::NotNull(source.field.clone())).is_empty());
                if start < offer.ready.len() || not_null {
                    self.apply(offer, start, not_null, shared, ask, seen, ctx)?;
                    if not_null { offer.ready.clear() }
                }
            }
            if seen.findings.len() == before { break }
        }
        for offer in &mut offers {
            if offer.pending.is_empty() { continue }
            offer.conditions.retain(|id| !seen.lacking(ask, Fact::Holds(*id)).is_empty());
            offer.pending.retain(|source| offer.conditions.iter().any(|id| source.informs(shared, *id)));
            seen.wants.slots.extend(offer.pending.iter().map(|source| (Arc::clone(&source.slot), Class::Evidence)));
        }
        seen.wants.evidence = !seen.wants.slots.is_empty();
        if !seen.wants.evidence {
            // A column may still wait for its refinement. A sibling can make
            // a values proof stronger even when all our own tables are here.
            offers.retain(|offer| offer.kind == Kind::Values && !offer.ready.is_empty());
        }
        let refining = self.plan.refinement().is_some()
            || matches!(self.plan.shape(), Shape::Dict { codes, .. } if codes.refinement().is_some());
        if !offers.is_empty() && (seen.wants.evidence || ask.column.is_some() && refining) {
            self.stage = Stage::Loading(offers);
        }
        Ok(!seen.wants.evidence)
    }

    /// Worth reading if the bytes it should save exceed those it adds, plus the round trip if nothing
    /// hides that. Never for advice alone that has no bound yet.
    fn admit(&self, source: &Source, kind: Kind, conditions: &[ConditionId], shared: &Shared, ask: &Ask) -> bool {
        if !conditions.iter().any(|id| source.informs(shared, *id) && shared.query.conditions.get(*id).is_usable()) {
            return false;
        }
        let Some(row_bytes) = shared.ledger.bytes_per_row(0..shared.query.demanded) else { return true };
        let served = || conditions.iter().filter(|id| source.informs(shared, **id));
        let keep: f64 = served().map(|id| 1.0 - shared.ledger.expected(*id, kind)).product();
        let guarded: Vec<_> = served().flat_map(|id| shared.query.conditions.get(*id).fields()).flat_map(|field| self.needs(ask, field)).collect();
        let round_trip = if ask.head { shared.round_trip_bytes() } else { 0 };
        (1.0 - keep) * row_bytes * ask.rows as f64 > (source.slot.cell_bytes(&guarded) + round_trip) as f64
    }

    /// What reading a field may take in any case, as far as the node, or the field of a struct, says.
    fn needs(&self, ask: &Ask, field: &Path) -> impl Iterator<Item = Need> {
        let child = self.path(ask, field).and_then(|path| self.visited(path.first()?.0));
        self.path(ask, field).into_iter().flat_map(|_| self.inputs()).chain(child.into_iter().flat_map(Visit::inputs))
    }

    fn inputs(&self) -> impl Iterator<Item = Need> {
        let leaf = if let Shape::Leaf(leaf, _) = self.plan.shape() { Some(leaf) } else { None };
        let shared = self.plan.refinement().into_iter().map(Cell::erase).chain(self.plan.held().iter().cloned()).map(Need::Value);
        shared.chain(leaf.into_iter().flat_map(|leaf| leaf.inputs.iter().chain(&leaf.likely).cloned()))
    }

    fn visited(&self, field: usize) -> Option<&Visit<false>> { self.fields.iter().find(|(other, _)| *other == field).map(|(_, visit)| visit) }

    /// The one place where a proof about rows of the node becomes knowledge about root rows.
    fn found(&self, (condition, generation): (ConditionId, Generation), proof: &Proof, kind: Kind, previous: &[Source], shared: &Shared, ask: &Ask, seen: &mut Seen) -> VortexResult<()> {
        let root = |set: &RowSet| root_rows(set, self.base, &self.rows());
        let excluded = root(&proof.proven_false)?;
        // Advice may tighten again.
        let proven = if shared.query.conditions.get(condition).is_advice() { RowSet::default() } else { root(&proof.proven_true)? };
        // Rows that something else has ruled out were not tested.
        let tested = seen.lacking(ask, Fact::Holds(condition));
        if !tested.is_empty() {
            // Above a struct, unopened nodes and concats may include empty addresses.
            let is_exact = ask.column.is_some() || matches!(self.plan.shape(), Shape::Struct { .. });
            // A stronger answer from the same offer can decide more rows, but tested them already.
            let again = previous.iter().any(|source| source.informs(shared, condition));
            let rejected = tested.intersect(&excluded).len();
            let satisfied = tested.intersect(&proven).len();
            if !again || rejected + satisfied > 0 {
                let rows = is_exact.then(|| if again { 0 } else { tested.len() });
                shared.ledger.consulted((condition, generation), kind, rows, rejected, satisfied);
            }
        }
        if !excluded.is_empty() || !proven.is_empty() {
            seen.findings.push(Finding { rows: self.rows(), excluded, proven: Some((Fact::Holds(condition), proven)) });
        }
        Ok(())
    }

    fn apply(&self, offer: &Offer, start: usize, not_null: bool, shared: &Shared, ask: &Ask, seen: &mut Seen, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let (previous, arrived) = offer.ready.split_at(start);
        // Evidence is optional, so what fails to load or to evaluate decides nothing. The ledger counts it
        // as futile.
        if offer.kind == Kind::Values {
            let slot = &offer.ready[0].slot;
            let Ok(values) = slot.typed::<Dictionary>() else { return Ok(()) };
            for &id in &offer.conditions {
                let condition = shared.query.conditions.get(id);
                let generation = condition.generation();
                let Ok(Some(test)) = values.test(condition, ask.rows, ctx) else { continue };
                let proof = test.proof(not_null, self.plan.rows());
                self.found((id, generation), &proof, offer.kind, previous, shared, ask, seen)?;
            }
            return Ok(());
        }
        let bound: Vec<_> = offer.ready.iter().filter_map(Source::table).collect();
        let informed = |id: &ConditionId| arrived.iter().any(|source| source.informs(shared, *id));
        for id in offer.conditions.iter().copied().filter(informed) {
            let condition = shared.query.conditions.get(id);
            let generation = condition.generation();
            // Nothing in a table that failed is to be believed, its null counts included.
            let (proof, failed) = condition.prove(&bound, ctx).map_or_else(|_| (Proof::default(), true), |proof| (proof, false));
            self.found((id, generation), &proof, offer.kind, previous, shared, ask, seen)?;
            if failed {
                continue;
            }
            if let Some(field) = condition.minds_nulls_of() && let Some((_, table)) = bound.iter().find(|(other, _)| *other == field) {
                let rows = root_rows(&table.without_nulls(), self.base, &self.rows())?;
                seen.findings.push(Finding { rows: self.rows(), excluded: RowSet::default(), proven: Some((Fact::NotNull(field.clone()), rows)) });
            }
        }
        for id in ask.conditions.iter().copied().filter(informed).filter(|id| shared.query.conditions.get(*id).is_advice()) {
            // Keep only the charged sources of this condition with matching zone cuts.
            for source in arrived.iter().filter(|source| source.informs(shared, id)) {
                let Some((_, table)) = source.table() else { continue };
                let tables = offer.ready.iter().filter(|other| other.informs(shared, id)
                    && other.table().is_some_and(|(_, t)| t.row_ends() == table.row_ends())).cloned().collect();
                seen.later.rechecks.push(Arc::new(Recheck { rows: self.rows(), condition: id, tables, memo: Mutex::default() }));
            }
        }
        Ok(())
    }

    /// The evidence of the node, and then that of its fields, of which a condition may take several.
    fn offers(&self, shared: &Shared, ask: &Ask) -> Vec<Offer> {
        let kind = if ask.column.is_some() { Kind::ColumnZones } else { Kind::TreeZones };
        let mut offers = vec![];
        for evidence in self.plan.evidence() {
            offers.extend(offers_of(kind, &|field| self.path(ask, field).map(|_| (self, Some(evidence))), shared, ask));
        }
        for nth in 0..self.fields.iter().map(|(_, v)| v.plan.evidence().len()).max().unwrap_or(0) {
            let find = |field: &Path| {
                let visit = self.visited(field.first()?.0)?;
                Some((visit, Some(visit.plan.evidence().get(nth)?)))
            };
            offers.extend(offers_of(Kind::ColumnZones, &find, shared, ask));
        }
        if matches!(self.plan.shape(), Shape::Dict { .. }) {
            offers.extend(offers_of(Kind::Values, &|field| self.path(ask, field)?.is_empty().then_some((self, None)), shared, ask));
        }
        if !self.fields.is_empty() {
            offers.extend(offers_of(Kind::Values, &|field| {
                let visit = self.visited(field.first()?.0)?;
                matches!(visit.plan.shape(), Shape::Dict { .. }).then_some((visit, None))
            }, shared, ask));
        }
        offers
    }
}

type Find<'a, const R: bool> = &'a dyn Fn(&Path) -> Option<(&'a Visit<R>, Option<&'a Evidence>)>;

fn offers_of<const R: bool>(kind: Kind, find: Find<R>, shared: &Shared, ask: &Ask) -> Vec<Offer> {
    let source = |field: &Path| {
        let (visit, evidence) = find(field)?;
        let path = field.get(visit.depth..)?;
        let cell = match evidence {
            Some(Evidence::Zones(table)) => table(path)?.erase(),
            None => {
                let Shape::Dict { values, .. } = visit.plan.shape() else { return None };
                values.entries().erase()
            }
        };
        let slot = visit.slot(&cell, shared);
        if evidence.is_none() && let Shape::Dict { codes, values } = visit.plan.shape()
            && codes.coarse_bytes().is_some_and(|n| n <= shared.round_trip_bytes())
            && codes.adjacent(values) && slot.cell_bytes(&[]) > 0
        {
            return None;
        }
        Some(Source { field: field.clone(), slot })
    };
    if kind != Kind::Values {
        // Conditions share tables, so one condition that wants a table serves the others.
        let fields_of = |id: ConditionId| shared.query.conditions.get(id).fields();
        let conditions: Vec<_> = ask.conditions.iter().copied().filter(|id| fields_of(*id).any(|field| find(field).is_some()) && shared.ledger.consult(shared.query.conditions.get(*id), kind)).collect();
        let mut fields: SmallVec<[_; 4]> = conditions.iter().flat_map(|id| fields_of(*id)).collect();
        fields.sort_unstable();
        fields.dedup();
        return vec![Offer { kind, conditions, pending: fields.into_iter().filter_map(source).collect(), ready: vec![] }];
    }
    let mut offers: Vec<Offer> = vec![];
    for &id in ask.conditions {
        let condition = shared.query.conditions.get(id);
        let Some(field) = condition.decided_by() else { continue };
        if find(field).is_none() || !shared.ledger.consult(condition, Kind::Values) {
            continue;
        }
        match offers.iter_mut().find(|offer| offer.pending[0].field == *field) {
            Some(offer) => offer.conditions.push(id),
            None => offers.extend(source(field).map(|source| Offer { kind: Kind::Values, conditions: vec![id], pending: vec![source], ready: vec![] })),
        }
    }
    offers
}

impl Source {
    fn table(&self) -> Option<(&Path, &ZoneTable)> {
        Some((&self.field, self.slot.value().ok()?.downcast_ref()?))
    }

    fn informs(&self, shared: &Shared, id: ConditionId) -> bool {
        shared.query.conditions.get(id).fields().any(|p| *p == self.field)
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
        if let resolve::Source::Cell(cell) = &self.source {
            return self.reads.unread(cell, counted, &[]);
        }
        let Some(leaf) = self.source.leaf() else { return 0 };
        leaf.inputs.iter().filter_map(|need| {
            let Need::Value(cell) = need else { return None };
            Some(self.reads.unread(cell, counted, &[]))
        }).sum()
    }
}
