//! Visiting one plan node: which evidence to ask, what it says, and what to ask again later.

use std::ops::Range;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_ensure};

use crate::condition::{ConditionId, Conclusion, ZoneTable};
use crate::fields::{Field, Path};
use crate::ledger::Kind;
use crate::plan::{AnyCell, Cell, Evidence, Need, Plan, Shape};
use crate::reads::Class;
use crate::region::{Fact, Rows, root_rows};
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
    group: Group,
    memo: Mutex<Arc<Conclusion>>,
}

impl Recheck {
    pub fn replaces(&self, other: &Self) -> bool {
        self.group.id == other.group.id && Arc::ptr_eq(&self.group.tables[0].1, &other.group.tables[0].1)
    }

    /// All pieces of a cut share the conclusion. They apply it to their own counts.
    pub fn proof(&self, shared: &Shared, ctx: &mut ExecutionCtx) -> Option<Arc<Conclusion>> {
        let condition = shared.query.conditions.get(self.group.id);
        let mut memo = self.memo.lock();
        if memo.key.1 < condition.generation() {
            let tables = self.group.tables();
            *memo = Arc::new(condition.prove(memo.rows.clone(), &tables, ctx).ok()?);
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

enum Stage { Fresh, Loading(Vec<Source>, Vec<Group>, Vec<(usize, Arc<dyn AnyCell>)>), Open }

struct Source { kind: Kind, field: Path, slot: Request, conditions: SmallVec<[ConditionId; 2]> }

/// Tables with common cuts, retained together for later arrivals and tightening.
#[derive(Clone)]
struct Group { id: ConditionId, ends: Arc<[u64]>, tables: Vec<(Path, Request)>, fresh: Option<Kind> }

impl Group {
    fn tables(&self) -> SmallVec<[(&Path, &ZoneTable); 2]> {
        self.tables.iter().filter_map(|(p, slot)| Some((p, slot.value().ok()?.downcast_ref()?))).collect()
    }
}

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
    /// A projected field can be visited for the first time after the
    /// group's evidence pass. Consume only facts already in hand then.
    pub fn projection(&mut self, column: usize, shared: &Shared, live: &mut Rows, ctx: &mut ExecutionCtx) -> VortexResult<Visit<false>> {
        let binding = &shared.query.columns[column];
        let fresh = !shared.query.measures.is_empty() && column < shared.query.projected
            && binding.path.len() == 1 && self.visited(binding.path[0].0).is_none();
        let visit = self.field(binding, shared)?;
        if fresh {
            for source in visit.plan.evidence() {
                if let Evidence::Zones(get) = source && let Some(cell) = get(&[])
                    && let Some(value) = shared.reads.value(&cell.erase())
                    && let Some(table) = value.downcast_ref::<ZoneTable>() && table.covers(visit.plan.rows()) {
                    shared.answers(live, visit.base, column, table, ctx);
                }
            }
        }
        Ok(visit.remainder())
    }

    /// The slot of a cell that the node declares or names.
    pub fn slot(&self, cell: &Arc<dyn AnyCell>, shared: &Shared) -> Request {
        let slot = shared.reads.cell(cell);
        self.holds.iter().for_each(|holds| holds.hold(&slot));
        slot
    }
    pub fn is_open(&self) -> bool { matches!(self.stage, Stage::Open) }
    pub fn place(&self) -> Place { Place { node: Arc::as_ptr(&self.plan) as usize, base: self.base, depth: self.depth } }
    pub fn end(&self) -> u64 { self.base + self.plan.rows() }
    pub fn rows(&self) -> Range<u64> { self.base..self.end() }

    /// Applies what is resident at once. Evidence worth reading ends up in `wants`, and the next call
    /// applies it. Only open rows contribute to the waits. Returns whether any decision changed.
    pub fn look(&mut self, shared: &Shared, ask: &Ask, live: &mut Rows, wants: &mut Wants, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
        if matches!(self.stage, Stage::Fresh) {
            self.enter(shared);
            if let Shape::Struct { deletes: Some(cell), .. } = self.plan.shape() {
                live.delete(Deletes { rows: self.rows(), slot: self.slot(&cell.erase(), shared) })?;
            }
            let mut sources = vec![];
            let mut answers = vec![];
            let group = R && matches!(self.plan.shape(), Shape::Struct { .. });
            if group {
                for field in ask.conditions.iter().flat_map(|id| shared.query.conditions.get(*id).bindings()) {
                    // One that is not supported fails when it is read.
                    let _ = self.field(field, shared);
                }
            }
            self.sources(shared, ask, &mut sources, &mut answers);
            sources.retain(|s| s.slot.is_done() || self.admit(s, shared, ask));
            self.stage = Stage::Loading(sources, vec![], answers);
        }
        let rows = self.rows();
        let Stage::Loading(pending, groups, answers) = &mut self.stage else { return Ok(false) };
        let exact = !R || matches!(self.plan.shape(), Shape::Struct { .. });
        let mut changed = false;
        for source in pending.extract_if(.., |s| s.kind != Kind::Values && s.slot.is_done()) {
            let Ok(table) = source.slot.typed::<ZoneTable>() else { continue };
            if !table.covers(self.plan.rows()) { continue }
            for id in source.conditions {
                let group = match groups.iter_mut().find(|g| g.id == id && g.ends == *table.row_ends()) {
                    Some(group) => group,
                    None => { groups.push(Group { id, ends: table.row_ends().clone(), tables: vec![], fresh: None }); groups.last_mut().unwrap() }
                };
                group.tables.push((source.field.clone(), source.slot.clone()));
                group.fresh = Some(source.kind);
            }
        }
        for group in groups {
            let Some(kind) = group.fresh.take() else { continue };
            let condition = shared.query.conditions.get(group.id);
            let Ok(proof) = condition.prove(rows.clone(), &group.tables(), ctx) else { continue };
            let check = condition.is_advice().then(|| Arc::new(Recheck { group: group.clone(), memo: Mutex::new(Arc::new(proof.clone())) }));
            changed |= live.learn(&proof, kind, exact, check.as_ref(), &shared.ledger);
        }
        for source in pending.extract_if(.., |s| s.kind == Kind::Values && s.slot.is_done()) {
            let Ok(values) = source.slot.typed::<ArrayRef>() else { continue };
            for id in source.conditions {
                if !live.lacks(rows.clone(), &Fact::Holds(id)) { continue }
                let valid = |fact: &Fact| !live.lacks(rows.clone(), fact);
                if let Ok(proof) = shared.query.conditions.get(id).values_for(rows.clone(), &values, ctx, valid) {
                    changed |= live.learn(&proof, Kind::Values, exact, None, &shared.ledger);
                }
            }
        }
        pending.retain(|s| s.conditions.iter().any(|&id| live.lacks(rows.clone(), &Fact::Holds(id)) &&
            (shared.query.conditions.get(id).fields().any(|p| *p == s.field) || live.lacks(rows.clone(), &Fact::NotNull(s.field.clone())))));
        wants.slots.extend(pending.iter().map(|s| (Arc::clone(&s.slot), Class::Evidence)));
        wants.evidence = !pending.is_empty();
        if !wants.evidence {
            for (column, cell) in answers.drain(..) {
                if let Some(value) = shared.reads.value(&cell) && let Some(table) = value.downcast_ref::<ZoneTable>() && table.covers(self.plan.rows()) {
                    shared.answers(live, self.base, column, table, ctx);
                }
            }
            self.stage = Stage::Open;
        }
        Ok(changed)
    }

    /// Worth reading if the bytes it should save exceed those it adds, plus the round trip if nothing
    /// hides that. Never for advice alone that has no bound yet.
    fn admit(&self, source: &Source, shared: &Shared, ask: &Ask) -> bool {
        if !source.conditions.iter().any(|id| shared.query.conditions.get(*id).is_usable()) { return false }
        let Some(row_bytes) = shared.ledger.bytes_per_row(0..shared.query.demanded) else { return true };
        let keep: f64 = source.conditions.iter().map(|id| 1.0 - shared.ledger.expected(*id, source.kind)).product();
        let guarded: Vec<_> = source.conditions.iter().flat_map(|id| shared.query.conditions.get(*id).fields()).flat_map(|field| self.needs(ask, field)).collect();
        let round_trip = if ask.head { shared.round_trip_bytes() } else { 0 };
        (1.0 - keep) * row_bytes * ask.rows as f64 > (source.slot.cell_bytes(&guarded) + round_trip) as f64
    }

    /// What reading a field may take in any case, as far as the node, or the field of a struct, says.
    fn needs(&self, ask: &Ask, field: &Path) -> impl Iterator<Item = Need> {
        let here = field.len() >= self.depth && ask.column.is_none_or(|c| c.starts_with(field));
        let child = field.get(self.depth).and_then(|i| self.visited(i.0));
        here.then_some(self).into_iter().flat_map(Visit::inputs).chain(child.into_iter().flat_map(Visit::inputs))
    }

    fn inputs(&self) -> impl Iterator<Item = Need> {
        let leaf = if let Shape::Leaf(leaf, _) = self.plan.shape() { Some(leaf) } else { None };
        let shared = self.plan.refinement().into_iter().map(Cell::erase).chain(self.plan.held().iter().cloned()).map(Need::Value);
        shared.chain(leaf.into_iter().flat_map(|leaf| leaf.inputs.iter().chain(&leaf.likely).cloned()))
    }

    fn visited(&self, field: usize) -> Option<&Visit<false>> { self.fields.iter().find(|(other, _)| *other == field).map(|(_, visit)| visit) }

    fn sources(&self, shared: &Shared, ask: &Ask, sources: &mut Vec<Source>, answers: &mut Vec<(usize, Arc<dyn AnyCell>)>) {
        let query = &shared.query;
        if self.plan.evidence().is_empty() && self.fields.is_empty() { return }
        let mut paths = SmallVec::<[(&Path, SmallVec<[ConditionId; 2]>); 2]>::new();
        for &id in ask.conditions {
            let c = query.conditions.get(id);
            if ask.column.is_some_and(|p| !c.fields().any(|f| f == p)) { continue }
            for field in c.paths().filter(|p| p.len() >= self.depth && ask.column.is_none_or(|c| c.starts_with(p))) {
                if let Some((_, ids)) = paths.iter_mut().find(|(p, _)| *p == field) { ids.push(id) }
                else { paths.push((field, SmallVec::from_slice(&[id]))) }
            }
        }
        // At a group deletes have been registered. Below it, only the
        // current physical column can describe this visit's rows.
        let measures = !query.measures.is_empty() && (if R {
            matches!(self.plan.shape(), Shape::Struct { .. })
        } else {
            ask.column.is_some_and(|p| p.len() == self.depth)
        });
        if measures {
            for field in &query.columns[..query.projected] {
                if ask.column.is_none_or(|path| *path == field.path) && !paths.iter().any(|(p, _)| **p == field.path) { paths.push((&field.path, SmallVec::new())) }
            }
        }
        for (field, ids) in paths {
            let column = measures.then(|| query.columns[..query.projected].iter().position(|f| f.path == *field)).flatten();
            self.collect(shared, field, &ids, sources, column, answers);
            if !ids.is_empty() && let Some(child) = field.get(self.depth).and_then(|i| self.visited(i.0)) {
                child.collect(shared, field, &ids, sources, column, answers);
            }
        }
    }

    fn collect(&self, shared: &Shared, field: &Path, ids: &[ConditionId], sources: &mut Vec<Source>,
               column: Option<usize>, answers: &mut Vec<(usize, Arc<dyn AnyCell>)>) {
        let path = &field[self.depth..];
        let condition = |id| shared.query.conditions.get(id);
        for evidence in self.plan.evidence() {
            let (kind, cell) = match evidence {
                Evidence::Zones(z) => (if R { Kind::TreeZones } else { Kind::ColumnZones }, z(path).map(|t| t.erase())),
                Evidence::Values(v) if ids.iter().any(|id| condition(*id).decided_by() == Some(field)) =>
                    (Kind::Values, v(path).map(|t| t.erase())),
                _ => continue,
            };
            let Some(cell) = cell else { continue };
            if kind != Kind::Values && let Some(i) = column { answers.push((i, cell.clone())) }
            if sources.iter().any(|s| s.field == *field && matches!(&s.slot.source, resolve::Source::Cell(other) if Arc::ptr_eq(other, &cell))) { continue }
            let conditions: SmallVec<_> = ids.iter().copied().filter(|id|
                kind != Kind::Values || condition(*id).decided_by() == Some(field)).collect();
            if conditions.iter().any(|id| shared.ledger.consult(condition(*id), kind)) {
                sources.push(Source { kind, field: field.clone(), slot: self.slot(&cell, shared), conditions });
            }
        }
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
