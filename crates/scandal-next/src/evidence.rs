//! Visiting one plan node: which evidence to ask, what it says, and what to ask again later.

use std::ops::Range;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_ensure};

use crate::condition::{ConditionId, Conclusion, ZoneTable};
use crate::fields::Path;
use crate::ledger::Kind;
use crate::plan::{AnyCell, Cell, Evidence, FieldPath, Need, Plan, Shape};
use crate::reads::Class;
use crate::region::{Fact, Rows, Trial, root_rows};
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
    condition: ConditionId,
    tables: Vec<Source>,
    memo: Mutex<Arc<Conclusion>>,
}

impl Recheck {
    /// All pieces of a cut share the trial. They apply it to their own counts.
    pub fn proof(&self, shared: &Shared, ctx: &mut ExecutionCtx) -> Option<Arc<Conclusion>> {
        let condition = shared.conditions.get(self.condition);
        let mut memo = self.memo.lock();
        if memo.key().1 < condition.generation() {
            let tables: Vec<_> = self.tables.iter().filter_map(Source::table).collect();
            *memo = Arc::new(condition.prove(memo.rows().clone(), &tables, ctx).ok()?);
        }
        Some(Arc::clone(&memo))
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

/// Keep earlier answers for conditions that need more than one field.
struct Offer { kind: Kind, conditions: Vec<ConditionId>, pending: Vec<Source>, ready: Vec<Source> }

/// Zones or values of a field.
#[derive(Clone)]
struct Source { field: Path, slot: Request }

/// Why the node is visited.
pub struct Ask<'a> {
    pub conditions: &'a [ConditionId],
    /// Estimated candidate count for admission.
    pub rows: u64,
    /// The first live task, which nothing hides a round trip for.
    pub head: bool,
    /// The column that the node is visited for, once below the root struct. Of the evidence on the way
    /// to it, only that of its own field is asked for, so nothing is asked twice.
    pub column: Option<&'a Path>,
}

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
    pub fn end(&self) -> u64 { self.base + self.plan.rows }
    pub fn rows(&self) -> Range<u64> { self.base..self.end() }

    /// Applies what is resident at once. Evidence worth reading ends up in `wants`, and the next call
    /// applies it. Only open rows contribute to the waits. Returns whether any decision changed.
    pub fn look(&mut self, shared: &Shared, ask: &Ask, live: &mut Rows, wants: &mut Wants, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
        if matches!(self.stage, Stage::Fresh) {
            self.enter(shared)?;
            if let Some(Shape::Struct { deletes: Some(cell), .. }) = &self.plan.shape {
                let deletes = Deletes { rows: self.rows(), slot: self.slot(&cell.erase(), shared) };
                live.delete(deletes)?;
            }
            if ask.column.is_none() && matches!(self.plan.shape, Some(Shape::Struct { .. })) {
                for field in ask.conditions.iter().flat_map(|id| shared.conditions.get(*id).fields()).filter_map(|path| path.first()) {
                    // One that is not supported fails when it is read.
                    let _ = self.field(field.0, shared);
                }
            }
            let mut offers = self.offers(shared, ask);
            for offer in &mut offers {
                // Price a resident dictionary here. A dictionary bought now
                // cannot become too expensive when another column arrives.
                offer.pending.retain(|source| {
                    if !source.slot.is_done() { return self.admit(source, offer.kind, &offer.conditions, shared, ask) }
                    offer.kind != Kind::Values || source.slot.typed::<ArrayRef>().is_ok_and(|v| v.len() as u64 <= ask.rows)
                });
            }
            self.stage = Stage::Loading(offers);
        }
        let rows = self.rows();
        let Stage::Loading(offers) = &mut self.stage else { return Ok(false) };
        let exact = ask.column.is_some() || matches!(self.plan.shape, Some(Shape::Struct { .. }));
        let mut trials = vec![];
        let mut checks = vec![];
        let mut new = vec![];
        for offer in offers.iter_mut() {
            let start = offer.ready.len();
            offer.ready.extend(offer.pending.extract_if(.., |source| source.slot.is_done()));
            new.push(start);
        }
        for &id in ask.conditions {
            let condition = shared.conditions.get(id);
            let sources = |fresh: bool| offers.iter().zip(&new)
                .filter(move |(o, _)| o.conditions.contains(&id))
                .flat_map(move |(o, &start)| {
                    let (old, new) = o.ready.split_at(start);
                    (if fresh { new } else { old }).iter().map(|s| (o.kind, s))
                }).filter(move |(_, s)| s.informs(shared, id));
            for (i, (kind, source)) in sources(true).enumerate() {
                if kind == Kind::Values {
                    let Ok(values) = source.slot.typed::<ArrayRef>() else { continue };
                    let valid = |fact: &Fact| !live.lacks(rows.clone(), fact);
                    if let Ok(proof) = condition.values_for(rows.clone(), &values, ctx, valid) {
                        trials.push((Trial { proof: Arc::new(proof), kind, exact }, false));
                    }
                    continue;
                }
                let Some((_, table)) = source.table() else { continue };
                // Joint evidence is identified by its cuts, independent of
                // whether a table was offered by the struct or by a field.
                let mut group = SmallVec::<[&Source; 2]>::new();
                let mut again = false;
                if condition.fields().len() > 1 {
                    let same = |(_, s): &(Kind, &Source)| s.table().is_some_and(|(_, t)| t.row_ends() == table.row_ends());
                    if sources(true).take(i).any(|s| same(&s)) { continue }
                    for (k, s) in sources(false).filter(same) {
                        again |= k == kind;
                        group.push(s);
                    }
                    group.extend(sources(true).skip(i).filter(same).map(|(_, s)| s));
                } else {
                    group.push(source);
                }
                let tables: SmallVec<[_; 2]> = group.iter().filter_map(|s| s.table()).collect();
                let Ok(proof) = condition.prove(rows.clone(), &tables, ctx) else { continue };
                let proof = Arc::new(proof);
                if condition.is_advice() {
                    let tables = group.into_iter().cloned().collect();
                    checks.push(Arc::new(Recheck { condition: id, tables, memo: Mutex::new(Arc::clone(&proof)) }));
                }
                trials.push((Trial { proof, kind, exact }, again));
            }
        }
        let changed = live.learn(rows.clone(), &trials, &checks, &shared.ledger);
        for offer in offers {
            if offer.pending.is_empty() { continue }
            offer.conditions.retain(|id| live.lacks(rows.clone(), &Fact::Holds(*id)));
            offer.pending.retain(|source| offer.conditions.iter().any(|id| source.informs(shared, *id)));
            wants.slots.extend(offer.pending.iter().map(|source| (Arc::clone(&source.slot), Class::Evidence)));
        }
        wants.evidence = !wants.slots.is_empty();
        if !wants.evidence { self.stage = Stage::Open }
        Ok(changed)
    }

    /// Worth reading if the bytes it should save exceed those it adds, plus the round trip if nothing
    /// hides that. Never for advice alone that has no bound yet.
    fn admit(&self, source: &Source, kind: Kind, conditions: &[ConditionId], shared: &Shared, ask: &Ask) -> bool {
        if !conditions.iter().any(|id| source.informs(shared, *id) && shared.conditions.get(*id).is_usable()) {
            return false;
        }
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
        let conditions: Vec<_> = ask.conditions.iter().copied().filter(|id| fields_of(*id).iter().any(|field| find(field).is_some()) && shared.ledger.consult(shared.conditions.get(*id), kind)).collect();
        let mut fields: SmallVec<[_; 4]> = conditions.iter().flat_map(|id| {
            let c = shared.conditions.get(*id);
            c.fields().iter().cloned().chain(c.parents())
        }).collect();
        fields.sort_unstable();
        fields.dedup();
        return vec![Offer { kind, conditions, pending: fields.iter().filter_map(source).collect(), ready: vec![] }];
    }
    let mut offers: Vec<Offer> = vec![];
    for &id in ask.conditions {
        let condition = shared.conditions.get(id);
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
        let condition = shared.conditions.get(id);
        condition.fields().contains(&self.field) || condition.decided_by().is_some_and(|p| p.starts_with(&self.field))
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
