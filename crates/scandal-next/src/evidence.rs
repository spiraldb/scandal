//! Visiting one plan node: which evidence to ask, what it says, and what to ask again later.

mod price;
pub(crate) use price::Demand;

use std::ops::Range;
use std::sync::{Arc, Weak};

use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use crate::condition::{Condition, ConditionId, Conditions, Runs, ZoneTable};
use crate::fields::{Field, Path};
use crate::ledger::Kind;
use crate::plan::{AnyCell, Dictionary, Evidence, Need, Plan, Shape};
use crate::query::Output;
use crate::reads::Class;
use crate::region::{Rows, root_rows};
use crate::resolve::{self, Holds, Request, Slot};
use crate::scan::Shared;

/// Refinements may have evidence priority too. Only an actual offer can prune the other reads.
#[derive(Default)]
pub struct Wants {
    pub slots: Vec<(Arc<Slot>, Class)>,
    pub evidence: bool,
}

/// Stored deletes of a node that were not here when it was visited.
#[derive(Clone)]
pub struct Deletes {
    pub rows: Range<u64>,
    pub slot: Request,
}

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
pub struct Place {
    node: usize,
    base: u64,
    depth: usize,
}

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

enum Stage {
    Fresh,
    Loading(Vec<Source>, Vec<Trial>, Vec<(usize, Request)>),
    Open,
}

struct Source {
    kind: Kind,
    field: Path,
    slot: Request,
    conditions: SmallVec<[ConditionId; 2]>,
    /// A zone table may also supply partial states for this projected column.
    column: Option<usize>,
}

/// One observation per purchase, including complementary sources that
/// finish on different calls. Stretches do not own learning state.
pub(crate) struct Trial {
    condition: ConditionId,
    generation: u64,
    path: Path,
    kind: Kind,
    tested: u64,
    pub decided: u64,
}

impl Trial {
    pub fn new(c: &Condition, path: &Path, kind: Kind, tested: u64) -> Self {
        Self {
            condition: c.id(),
            generation: c.generation(),
            path: path.clone(),
            kind,
            tested,
            decided: if kind == Kind::Refinement { tested } else { 0 },
        }
    }

    pub fn report(self, shared: &Shared) {
        self.record(&shared.ledger);
    }

    pub(crate) fn record(self, ledger: &crate::ledger::Ledger) {
        ledger.observed(
            (self.condition, self.generation),
            &self.path,
            self.kind,
            self.tested,
            self.decided,
        );
    }
}

type Paths<'a> = SmallVec<[(&'a Path, SmallVec<[ConditionId; 2]>); 2]>;

impl Conditions {
    /// One source path per premise including nullable parents. Keep all
    /// consumers together so a single purchase can serve several filters.
    pub(crate) fn sources(
        &self,
        ids: impl Iterator<Item = ConditionId>,
        include: impl Fn(&Condition, &Path) -> bool,
    ) -> Paths<'_> {
        let mut paths = Paths::new();
        for id in ids {
            let c = self.get(id);
            for field in c.premises().map(|f| &f.path).filter(|p| include(c, p)) {
                if let Some((_, ids)) = paths.iter_mut().find(|(p, _)| *p == field) {
                    if ids.last() != Some(&id) {
                        ids.push(id)
                    }
                } else {
                    paths.push((field, SmallVec::from_slice(&[id])))
                }
            }
        }
        paths
    }
}

impl<const R: bool> Plan<R> {
    pub(crate) fn zone_cells<'a>(
        &'a self,
        path: &'a crate::plan::FieldPath,
        membership: bool,
    ) -> impl Iterator<Item = (Kind, Arc<dyn AnyCell>)> + 'a {
        self.evidence().iter().filter_map(move |offer| match offer {
            Evidence::Zones(get) => get(path).map(|t| {
                (
                    if R {
                        Kind::TreeZones
                    } else {
                        Kind::ColumnZones
                    },
                    t.erase(),
                )
            }),
            Evidence::Membership(get) if membership => {
                get(path).map(|t| (Kind::Membership, t.erase()))
            }
            Evidence::Membership(_) => None,
        })
    }
}

impl Source {
    fn cell(&self) -> &Arc<dyn AnyCell> {
        let resolve::Source::Cell(cell) = &self.slot.source else {
            unreachable!("evidence is a cell")
        };
        cell
    }

    fn relevant(&self, rows: &Range<u64>, live: &Rows, shared: &Shared) -> bool {
        self.column.is_some() && self.slot.reads.can_build(self.cell())
            || self.conditions.iter().any(|id| {
                live.relevant(rows.clone(), shared.query.conditions.get(*id), &self.field)
            })
    }

    fn fact(&self, rows: &Range<u64>, shared: &Shared, ctx: &mut ExecutionCtx) -> Option<Runs> {
        let dtype = shared
            .query
            .conditions
            .get(self.conditions[0])
            .dtype(&self.field)?;
        if self.kind == Kind::Dictionary {
            let values = self.slot.typed::<Dictionary>().ok()?;
            if !values.array.dtype().eq_ignore_nullability(dtype) {
                return None;
            }
            Some(Runs::values(self.field.clone(), rows.end, values))
        } else {
            let table = self.slot.typed::<ZoneTable>().ok()?;
            if !table.covers(rows.end - rows.start) || !table.dtype().eq_ignore_nullability(dtype) {
                return None;
            }
            Runs::zones(self.field.clone(), rows.start, &table, ctx).ok()
        }
    }
}

/// Why the node is visited.
pub struct Ask<'a> {
    pub conditions: &'a [ConditionId],
    /// The first live task, which nothing hides a round trip for.
    pub head: bool,
    /// The column that the node is visited for, once below the root struct. Of the evidence on the way
    /// to it, only that of its own field is asked for, so nothing is asked twice.
    pub column: Option<&'a Path>,
}

impl<const R: bool> Visit<R> {
    /// `above` is what the nodes above hold.
    pub fn new(plan: Arc<Plan<R>>, base: u64, depth: usize, above: &Option<Arc<Holds>>) -> Self {
        Self {
            holds: Holds::below(above, &plan),
            plan,
            base,
            depth,
            ancestors: vec![],
            stage: Stage::Fresh,
            fields: vec![],
        }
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
    /// The plan below a node of deletes, at the same rows.
    pub fn kept(&self) -> VortexResult<Self> {
        let Shape::Deletes { child, .. } = self.plan.shape() else {
            vortex_bail!("no deletes at row {}", self.base)
        };
        self.descend(Arc::clone(child), self.base)
    }
    fn descend(&self, plan: Arc<Plan<R>>, base: u64) -> VortexResult<Self> {
        let mut next = Self::new(plan, base, self.depth, &self.holds);
        if next.plan.rows() == self.plan.rows()
            && !matches!(next.plan.shape(), Shape::Struct { .. } | Shape::Leaf(..))
        {
            next.ancestors.clone_from(&self.ancestors);
            next.ancestors.push(Arc::downgrade(&self.plan));
            vortex_ensure!(
                !next
                    .ancestors
                    .iter()
                    .any(|p| p.as_ptr() == Arc::as_ptr(&next.plan)),
                "cycle in plan at row {base}"
            );
        }
        Ok(next)
    }
    /// The same node, with its evidence already applied.
    pub fn remainder(&self) -> Self {
        let fields = self
            .fields
            .iter()
            .map(|(field, visit)| (*field, visit.remainder()))
            .collect();
        Self {
            plan: Arc::clone(&self.plan),
            base: self.base,
            depth: self.depth,
            holds: self.holds.clone(),
            ancestors: self.ancestors.clone(),
            stage: Stage::Open,
            fields,
        }
    }
    fn enter(&self, shared: &Shared) {
        shared.visited();
        self.plan.held().iter().for_each(|cell| {
            self.slot(cell, shared);
        });
    }
    /// A field of a struct that holds whole rows. Its evidence and its columns share the visit, so that
    /// what the field declares is there for both.
    pub fn field(&mut self, binding: &Field, shared: &Shared) -> VortexResult<&Visit<false>> {
        let field = binding.path[0].0;
        if let Some(at) = self.fields.iter().position(|(i, _)| *i == field) {
            return Ok(&self.fields[at].1);
        }
        let mut visit = Visit::new(
            self.plan.field(field)?,
            self.base,
            self.depth + 1,
            &self.holds,
        );
        visit.stage = Stage::Open;
        visit.enter(shared);
        self.fields.push((field, visit));
        Ok(&self.fields.last().unwrap().1)
    }
    /// A projected field first visited after the group may have its own zone table.
    pub fn projection(&mut self, column: usize, shared: &Shared) -> VortexResult<Visit<false>> {
        let binding = &shared.query.columns[column];
        let fresh = shared.query.uses_zone(column) && self.visited(binding.path[0].0).is_none();
        if fresh {
            let plan = self.plan.field(binding.path[0].0)?;
            return Ok(Visit::new(plan, self.base, self.depth + 1, &self.holds));
        }
        Ok(self.field(binding, shared)?.remainder())
    }

    /// The slot of a cell that the node declares or names.
    pub fn slot(&self, cell: &Arc<dyn AnyCell>, shared: &Shared) -> Request {
        let slot = shared.reads.cell(cell);
        self.holds.iter().for_each(|holds| holds.hold(&slot));
        slot
    }
    pub fn is_open(&self) -> bool {
        matches!(self.stage, Stage::Open)
    }
    pub fn place(&self) -> Place {
        Place {
            node: Arc::as_ptr(&self.plan) as usize,
            base: self.base,
            depth: self.depth,
        }
    }
    pub fn end(&self) -> u64 {
        self.base + self.plan.rows()
    }
    pub fn rows(&self) -> Range<u64> {
        self.base..self.end()
    }

    /// Applies what is resident at once. Evidence worth reading ends up in `wants`, and the next call
    /// applies it. Only open rows contribute to the waits. Returns whether any decision changed.
    pub fn look(
        &mut self,
        shared: &Shared,
        ask: &Ask,
        live: &mut Rows,
        wants: &mut Wants,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        if matches!(self.stage, Stage::Fresh) {
            self.enter(shared);
            if R && self.depth == 0 && self.base == 0 {
                live.initialize(&shared.query.conditions, ctx);
            }
            if let Shape::Deletes { deleted, .. } = self.plan.shape() {
                live.delete(Deletes {
                    rows: self.rows(),
                    slot: self.slot(&deleted.delete_set()?, shared),
                })?;
            }
            let mut sources = vec![];
            let group = R && matches!(self.plan.shape(), Shape::Struct { .. });
            if group {
                for field in ask
                    .conditions
                    .iter()
                    .flat_map(|id| &shared.query.conditions.get(*id).fields)
                {
                    // One that is not supported fails when it is read.
                    let _ = self.field(field, shared);
                }
            }
            self.sources(shared, ask, &mut sources);
            let trials = self.offers(&mut sources, shared, ask, live);
            self.stage = Stage::Loading(sources, trials, vec![]);
        }
        let rows = self.rows();
        let Stage::Loading(pending, trials, answers) = &mut self.stage else {
            return Ok(false);
        };
        let exact = !R || matches!(self.plan.shape(), Shape::Struct { .. });
        let mut changed = false;
        for dictionary in [false, true] {
            for source in pending.extract_if(.., |s| {
                (s.kind == Kind::Dictionary) == dictionary && s.slot.is_done()
            }) {
                if let Some(i) = source.column {
                    answers.push((i, source.slot.clone()));
                }
                if source.conditions.is_empty() || !source.relevant(&rows, live, shared) {
                    continue;
                }
                let Some(runs) = source.fact(&rows, shared, ctx) else {
                    continue;
                };
                for (id, tested, decided) in live.learn(
                    rows.clone(),
                    &runs,
                    Some(&source.slot),
                    &shared.query.conditions,
                    ctx,
                ) {
                    if let Some(t) = trials.iter_mut().find(|t| t.condition == id) {
                        t.decided += decided
                    }
                    changed |= tested > 0;
                }
            }
        }
        pending.retain(|s| s.relevant(&rows, live, shared));
        for trial in trials.extract_if(.., |t| {
            !pending.iter().any(|s| s.conditions.contains(&t.condition))
        }) {
            if exact {
                trial.report(shared)
            }
        }
        wants.slots.extend(
            pending
                .iter()
                .map(|s| (Arc::clone(&s.slot), Class::Evidence)),
        );
        wants.evidence = !pending.is_empty();
        if !wants.evidence {
            for (column, slot) in answers.drain(..) {
                if let Ok(table) = slot.typed::<ZoneTable>()
                    && table.covers(self.plan.rows())
                {
                    shared.answers(live, self.base, column, &table, ctx);
                }
            }
            self.stage = Stage::Open;
        }
        Ok(changed)
    }

    fn visited(&self, field: usize) -> Option<&Visit<false>> {
        self.fields
            .iter()
            .find(|(other, _)| *other == field)
            .map(|(_, visit)| visit)
    }

    fn sources(&self, shared: &Shared, ask: &Ask, sources: &mut Vec<Source>) {
        let query = &shared.query;
        if self.plan.evidence().is_empty()
            && self.fields.is_empty()
            && !matches!(self.plan.shape(), Shape::Dict { .. })
        {
            return;
        }
        let mut paths = query
            .conditions
            .sources(ask.conditions.iter().copied(), |c, p| {
                p.len() >= self.depth
                    && ask.column.is_none_or(|column| {
                        column.starts_with(p) && c.fields().any(|f| f == column)
                    })
            });
        // At a group deletes have been registered. Below it, only the
        // current physical column can describe this visit's rows.
        let aggregate = matches!(query.projection, Some((_, Output::Aggregate { .. })))
            && (if R {
                matches!(self.plan.shape(), Shape::Struct { .. })
            } else {
                ask.column.is_some_and(|p| p.len() == self.depth)
            });
        if aggregate {
            for (i, field) in query.columns[..query.projected].iter().enumerate() {
                if ask.column.is_none_or(|path| *path == field.path)
                    && query.uses_zone(i)
                    && !paths.iter().any(|(p, _)| **p == field.path)
                {
                    paths.push((&field.path, SmallVec::new()))
                }
            }
        }
        for (field, ids) in paths {
            let column = aggregate
                .then(|| {
                    query.columns[..query.projected]
                        .iter()
                        .position(|f| f.path == *field)
                })
                .flatten()
                .filter(|&i| query.uses_zone(i));
            self.collect(shared, field, &ids, sources, column);
            if let Some(child) = field.get(self.depth).and_then(|i| self.visited(i.0)) {
                child.collect(shared, field, &ids, sources, column);
            }
        }
    }

    fn collect(
        &self,
        shared: &Shared,
        field: &Path,
        ids: &[ConditionId],
        sources: &mut Vec<Source>,
        column: Option<usize>,
    ) {
        let path = &field[self.depth..];
        let condition = |id| shared.query.conditions.get(id);
        for (kind, cell) in self.plan.zone_cells(
            path,
            ids.iter().any(|&id| condition(id).membership().is_some()),
        ) {
            if sources
                .iter()
                .any(|s| s.field == *field && Arc::ptr_eq(s.cell(), &cell))
            {
                continue;
            }
            let column = column.filter(|_| kind != Kind::Membership);
            if column.is_some() || !ids.is_empty() {
                sources.push(Source {
                    kind,
                    field: field.clone(),
                    slot: self.slot(&cell, shared),
                    conditions: SmallVec::from_slice(ids),
                    column,
                });
            }
        }
        let Shape::Dict { values, .. } = self.plan.shape() else {
            return;
        };
        if !path.is_empty() {
            return;
        }
        let conditions: SmallVec<_> = ids
            .iter()
            .copied()
            .filter(|id| condition(*id).decided_by() == Some(field))
            .collect();
        if conditions.is_empty() {
            return;
        }
        let slot = self.slot(&values.entries().erase(), shared);
        sources.push(Source {
            kind: Kind::Dictionary,
            field: field.clone(),
            slot,
            conditions,
            column: None,
        });
    }
}

impl Slot {
    /// Bytes to read for the values that a leaf takes, beyond the cells in `counted`. They are work
    /// like its own bytes, though its weight leaves them out because leaves share them.
    pub fn value_bytes(&self, counted: &mut resolve::Counted) -> usize {
        if let resolve::Source::Cell(cell) = &self.source {
            return self.reads.unread(cell, counted);
        }
        let Some(leaf) = self.source.leaf() else {
            return 0;
        };
        leaf.inputs
            .iter()
            .filter_map(|need| {
                let Need::Value(cell) = need else { return None };
                // Resident operands have no byte dependencies. Counting one as a new
                // declaration would evict a still-shared dictionary from the walk.
                if cell.ready().is_some() {
                    return None;
                }
                Some(self.reads.unread(cell, counted))
            })
            .sum()
    }
}
