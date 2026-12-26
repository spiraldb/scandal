//! The scan's choices. No owner, worker, request queue, or clock.
mod aggregate;
mod division;
mod ledger;
mod parts;
mod learn;
mod release;
mod rank;
mod region;
use region::slots;
#[cfg(test)]
mod tests;

use std::ops::Range;
use std::sync::Arc;

use scandal::compile::DictPushdownCompiler;
use scandal::kernel::RowSet;
use scandal_next_core::seam::{Ask, Decl, Frontier, Generation, Made, Node, Region, Selection, Value, Work, Standings};
use vortex_array::arrays::BoolArray;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::condition::{ConditionId, Dictionary, Runs, ZoneTable};

use crate::fields::Path;
use crate::ledger::{Kind, Ledger};
use crate::plan::{AnyCell,Leaf,Plan,Shape};
use crate::query::{BoundQuery,Output};
use crate::scan;
use crate::selection::Rows;
use crate::split;
use ledger::{Candidate,Goal,Map};
use slots::{Id,Place,Slots,held};

pub use region::Facts;
pub use crate::recipes::{Engine,Bytes};
pub use crate::seam::Object;
pub use scandal_next_core::seam::serial::Serial;


pub struct Lattice {
    name: Vec<u8>,
    plan: Arc<Plan>,
    query: BoundQuery,
    paths: Vec<(Path,Vec<ConditionId>)>,
    aggregate: Option<aggregate::Aggregate>,
    limit: u64,
    order: Option<(crate::fields::Path,bool)>,
    session: VortexSession,
    ledger: Ledger<Goal>,
    /// Optional cut target in surviving rows. By default use natural leaf ends.
    pub batch: u64,
    pub sources: Vec<Object>,
}

impl Frontier<Engine> for Lattice {
    type Facts = Facts;

    fn open(&self) -> (Range<u64>, Facts) {
        let span = 0..self.plan.rows();
        // The seam skips empty intervals. Give the scalar identity one
        // scheduling position while keeping its input selection empty.
        let end = span.end.max(u64::from(self.aggregate.as_ref().is_some_and(|a| a.scalar())));
        (0..end,Facts::new(self,span))
    }

    fn rank(&self, region: &Region, facts: &Facts) -> u64 {
        self.order.as_ref().map_or(region.rows.start,|(path,desc)| facts.rows.rank(path,*desc,rank::encode))
    }

    fn split(&self, region: &Region, f: Facts, at: u64) -> (Facts,Facts) {
        f.cut(at,region.rows.end)
    }

    fn next(&self, region: &Region, f: &mut Facts, made: &[Made<'_, Engine>], standings: &dyn Standings) -> Ask<Engine> {
        #[cfg(feature = "counters")]
        let _sample = crate::counters::sample(crate::counters::Phase::Plan);
        if f.closed.is_none() && let Some(ask) = f.slots.name(self,region.rows.clone()) { return ask }
        // Enter gives us one turn before the core starts the recipes.
        // Publish the suffix now if this entire request belongs to the
        // prefix. A crossing scope must first bind its shared slots.
        if made.is_empty() && f.end < region.rows.end && self.limit == u64::MAX
            && !self.query.expands() && self.aggregate.as_ref().is_none_or(|a| !a.scalar())
            && matches!(f.pending.as_slice(), [(_,step)] if step.output())
            && f.slots.local_request(f.end) {
            return Ask::Cut(f.end)
        }
        if let Some(ask) = f.slots.receive(made) { return ask }
        self.advance(region,f,standings).unwrap_or_else(Ask::Fail)
    }
}

impl Candidate {
    fn open(&mut self,lay:&mut slots::Layout<'_>,at:&Place,leaf:&Leaf,cell:Option<Arc<dyn AnyCell>>) -> VortexResult<Id> {
        if let Some(cell) = cell {
            self.goal = Goal::Entries;
            lay.discover(at,cell)
        } else {
            self.goal = Goal::Open(at.own);
            lay.open(at,leaf,true)
        }
    }
}

impl Lattice {
    pub fn new(name: impl AsRef<[u8]>, plan: Arc<Plan>, mut scan: scan::Query, session: VortexSession) -> VortexResult<Self> {
        let aggregate = aggregate::Aggregate::bind(&mut scan,plan.dtype())?;
        let (bound,limit) = BoundQuery::bind(plan.dtype(),scan,&session)?;
        let conditions = &bound.conditions;
        let ids = conditions.iter().filter(|c| !c.can_fail()).map(|c| c.id());
        let mut paths: Vec<_> = conditions.sources(ids,|_,_| true).into_iter()
            .map(|(path,ids)| (path.clone(),ids.to_vec())).collect();
        if let Some(agg) = &aggregate {
            for field in &bound.columns[..bound.projected] {
                if agg.uses_table(&field.path) && !paths.iter().any(|(p,_)| *p == field.path) {
                    paths.push((field.path.clone(),vec![]));
                }
            }
        }
        Ok(Self { name: name.as_ref().to_vec(),plan,aggregate,query: bound,paths,limit,session,order: None,
            ledger: Ledger::default(),batch: u64::MAX,sources: vec![] })
    }

    /// Prefer the least key (greatest for descending order) on an unordered scan.
    pub fn best_first(&mut self, path: crate::fields::Path, descending: bool) {
        if !self.paths.iter().any(|(p,_)| *p == path) { self.paths.push((path.clone(),vec![])); }
        self.order = Some((path,descending));
    }

    fn advance(&self, r: &Region, f: &mut Facts, standings: &dyn Standings) -> VortexResult<Ask<Engine>> {
        let start = r.rows.start;
        let mut ctx = ExecutionCtx::new(self.session.clone());
        loop {
            if !f.pending.is_empty() {
                let mut waiting = vec![];
                let mut changed = false;
                for (id,step) in std::mem::take(&mut f.pending) {
                    let failed = std::iter::once(&id).chain(&step.parts).find(|k| f.slots.failures.contains(k));
                    if let Some(&bad) = failed {
                        if step.maps.is_empty() { return Ok(Ask::Close(Rows::empty(),Some(bad))) }
                        f.remove(&step.maps);
                    } else if f.slots.value(id).is_some() && step.parts.iter().all(|&k| f.slots.value(k).is_some()) {
                        changed |= !step.output();
                        self.learn(f,step,id,&mut ctx)?;
                    } else { waiting.push((id,step)); }
                }
                f.pending = waiting;
                if !f.pending.is_empty() {
                    if changed && self.aggregate.is_none() && let Some(ask) = f.unlock(self,start..f.end)? {
                        return Ok(ask)
                    }
                    if self.aggregate.is_none() && !self.query.expands() && f.end < r.rows.end
                        && f.pending.iter().all(|(_,p)| p.output()) { return Ok(Ask::Cut(f.end)) }
                    return Ok(Ask::Wait)
                }
                f.slots.ns = 0;
            }
            if let Some((rows,emit)) = &f.closed {
                return Ok(if f.end < r.rows.end { Ask::Cut(f.end) } else { Ask::Close(rows.clone(),*emit) })
            }
            let generations: Vec<_> = self.query.conditions.iter().filter(|c| c.is_advice())
                .map(|c| Generation(c.generation())).collect();
            if f.generations != generations {
                f.generations = generations;
                f.rows.tighten(&self.query.conditions,&mut ctx);
            }
            let remaining = f.remaining();
            if remaining == 0 || !f.rows.overlaps(&r.rows) {
                if f.through.is_empty() && let Some(agg) = &self.aggregate && agg.scalar() {
                    let mut lay = f.slots.layout(self,start)?;
                    let id = agg.empty(&mut lay,r.rows.clone());
                    f.pending.push((id,Candidate::new(Goal::Reduce(0),r.rows.clone())));
                    f.end = r.rows.end;
                    return Ok(lay.enter().unwrap())
                }
                return Ok(Ask::Close(Rows::empty(),None))
            }
            if f.unwrap_node(self)? { continue }
            let group = f.path.last_mut().unwrap();
            let at = group.at.clone();
            let plan = group.plan.clone();
            f.end = f.end.min(at.rows.end);
            if !f.rows.overlaps(&(start..f.end)) {
                f.closed = Some((Rows::empty(),None));
                continue
            }
            if matches!(plan.shape(),Shape::Struct { .. }) {
                group.fields(self,&mut f.slots,&mut f.sources)?;
                if let Some(at) = self.divide(r,f,standings)? { return Ok(Ask::Divide(at)) }
                let group = f.path.last().unwrap();
                f.end = f.end.min(group.boundary(self,&f.rows,start,self.batch.max(1)));
            }
            // Rows after the Nth possible result cannot affect this
            // delivery yet. Expand again if a guard removes that prefix.
            if remaining < f.end-start && !self.query.expands() && f.path.iter().any(|g|
                g.columns.iter().any(|(_,c)| matches!(c.plan.shape(),Shape::Concat { .. }))) {
                f.end = f.rows.split_at(remaining,start..f.end);
            }
            let span = start..f.end;
            if !f.rows.overlaps(&span) {
                f.closed = Some((Rows::empty(),None));
                continue
            }
            let covered = f.covered(self,span.clone());
            let mut work = span.clone();
            // Only describe the first live piece while comparing unrelated
            // obligations. Expand the winning walk below, before lowering.
            let competing = !covered && (!f.sources.is_empty() || !f.visible(span.clone()) ||
                self.query.conditions.iter().filter(|c| f.rows.lacks(span.clone(),&c.id())).nth(1).is_some());
            if !covered && f.path.iter().flat_map(|g| &g.columns).any(|(_,c)|
                matches!(c.plan.shape(),Shape::Concat { row_ends,.. } if row_ends.len() > crate::policy::BATCH_ROWS as usize)) {
                let todo = f.undecided(self,span.clone());
                if todo.len() > crate::policy::BATCH_ROWS {
                    work.end = todo.delivery_prefix(crate::policy::BATCH_ROWS,false).bounds().unwrap().end;
                }
            }
            for g in &mut f.path {
                if !g.pending.overlaps_range(work.clone()) { continue }
                let pending = &g.pending;
                let mut probe = work.clone();
                if competing && let Some(row) = pending.first_at_or_after(start) { probe.end = probe.end.min(row+1); }
                g.columns[0].1.visit(self,&|_| true,probe,&|r| pending.first_at_or_after(r),
                    &mut f.slots,&mut f.sources)?;
            }
            let uses = |id,path:&crate::fields::Path| self.query.conditions.get(id).input.columns.iter()
                .any(|&i| self.query.columns[i].path.starts_with(path));
            let projected = |path:&crate::fields::Path| self.query.columns[..self.query.projected].iter().any(|f| f.path.starts_with(path));
            let price_output = covered && (self.aggregate.is_some() || self.query.conditions.iter().any(|c| c.is_advice() && c.is_usable()));
            let discover = |path:&crate::fields::Path| price_output && projected(path)
                || self.query.conditions.iter().any(|c| uses(c.id(),path) && f.rows.lacks(span.clone(),&c.id()));
            for (_,col) in &mut f.path.last_mut().unwrap().columns {
                let mut probe = work.clone();
                if competing && let Some(row) = f.rows.next_row(start) { probe.end = probe.end.min(row+1); }
                col.visit(self,&discover,probe,&|r| f.rows.next_row(r),&mut f.slots,&mut f.sources)?;
            }
            let mut span = work;
            let reduction = if covered && let Some(agg) = &self.aggregate
                && (agg.scalar() || matches!(plan.shape(),Shape::Struct { .. })) {
                let (end,reduction) = agg.cover(self,f,span.clone(),&mut ctx);
                f.end = end;
                span.end = end;
                if !f.rows.overlaps(&span) { f.closed = Some((Rows::empty(),None)); continue }
                Some((agg,reduction))
            } else { None };
            let mut step = self.choose(f,span.clone(),reduction.as_ref(),standings);
            let early = if matches!(plan.shape(),Shape::Struct { .. }) && !covered && self.aggregate.is_none() {
                f.eligible(self,start..f.end)?
            } else { None };
            if !step.maps.is_empty() {
                let mut lay = f.slots.layout(self,start)?;
                if let Some((under,blocked)) = early {
                    for (_,col) in &f.path.last().unwrap().columns {
                        col.release(&mut lay,&mut f.pending,&projected,&under,&(start..f.end),&blocked)?;
                    }
                }
                let mut inputs = vec![];
                for m in &step.maps {
                    if !m.cell.resident_inputs() && let Some(cell) = lay.slots.probe(&m.cell) {
                        let id = lay.discover(&m.at,cell)?;
                        step.parts.clear();
                        f.pending.push((id,step));
                        return Ok(lay.enter().unwrap())
                    }
                    if let Some((codes,values)) = &m.dict {
                        let expr = if let Some(&id) = m.targets.first() {
                            Self::entry_expr(self.query.conditions.get(id))
                        } else { self.output_expr(&m.field) }.ok_or_else(|| vortex_err!("missing dictionary expression"))?;
                        let shape = split::Node::Dict { codes: codes.dtype(), values: values.dtype(), entries: values.rows() };
                        let dtype = values.dtype().union_nullability(codes.dtype().nullability());
                        let split = f.expressions.split(shape,&dtype,&expr,&|_| true)?;
                        let part = split.parts.iter().find(|p| p.child == split::Child::Values).ok_or_else(|| vortex_err!("no values part"))?;
                        let (value,parts) = lay.table(&m.at,values,&part.expr,&mut f.expressions)?;
                        inputs.push(value);
                        inputs.extend(parts);
                    } else { inputs.push(lay.cell(&m.at,m.cell.clone())?); }
                }
                let id = *inputs.last().unwrap();
                step.parts = inputs;
                f.pending.push((id,step));
                if let Some(ask) = lay.enter() { return Ok(ask) }
                continue
            }
            if competing && let Goal::Test(id) = step.goal {
                let before = f.sources.len();
                let open = f.rows.view(span.clone()).selected(Some(id));
                for (_,col) in &mut f.path.last_mut().unwrap().columns {
                    col.visit(self,&|p| uses(id,p),span.clone(),&|r| open.first_at_or_after(r),&mut f.slots,&mut f.sources)?;
                }
                if f.sources.len() > before { continue }
            }
            if competing && let Goal::Visible(i) = step.goal {
                let before = f.sources.len();
                let open = f.rows.view(span.clone()).selected(None).intersect(&f.path[i].pending);
                f.path[i].columns[0].1.visit(self,&|_| true,span.clone(),&|r| open.first_at_or_after(r),&mut f.slots,&mut f.sources)?;
                if f.sources.len() > before { continue }
            }
            let mut lay = f.slots.layout(self,start)?;
            let group = f.path.last_mut().unwrap();
            if let Some((under,blocked)) = early {
                for (_,col) in &group.columns {
                    col.release(&mut lay,&mut f.pending,&projected,&under,&(start..f.end),&blocked)?;
                }
            }
            let id = match (step.goal,plan.shape()) {
                (Goal::Visible(index),Shape::Struct { .. }) => {
                    let g = &f.path[index];
                    let col = &g.columns[0].1;
                    let under = Rows::from(f.rows.view(span.clone()).selected(None).intersect(&g.pending));
                    if under.count() == 0 {
                        f.path[index].pending = g.pending.difference(&RowSet::from_range(span));
                        if let Some(ask) = lay.enter() { return Ok(ask) }
                        continue
                    }
                    if let Some((place,cell,entries)) = col.gate(&under,lay.slots,&|_| true,false,&|_| false) {
                        step.goal = if entries { Goal::Entries } else { Goal::Field(place.own) };
                        lay.discover(place,cell)?
                    } else if competing && let Some((place,leaf,cell)) = col.prerequisite(&under,lay.slots,&|_| true,&|_| false) {
                        step.open(&mut lay,place,leaf,cell)?
                    } else {
                        let root = vortex_array::expr::BoundExpression::new_root(col.plan.dtype().clone());
                        let id = lay.part(col,&mut f.expressions,&root,&span,&under,under.count(),false)?;
                        lay.slots.observe(id);
                        step.under = under;
                        id
                    }
                }
                (_,Shape::Concat { .. }) if reduction.as_ref().is_some_and(|(_,r)| r.complete()) => {
                    let (agg,reduction) = reduction.unwrap();
                    step.under = Rows::from(f.rows.view(span.clone()).selected(None));
                    if let aggregate::Reduction::One(_,_,through) = &reduction { f.through.clone_from(through); }
                    lay.aggregate(agg,reduction,group,&mut f.expressions,&f.rows,span,step.under.clone())?
                }
                (_,Shape::Concat { row_ends,.. }) => {
                    let first = f.rows.next_row(start).unwrap();
                    let i = row_ends.partition_point(|&end| at.rows.start+end <= first);
                    let base = at.rows.start + if i == 0 { 0 } else { row_ends[i-1] };
                    let end = at.rows.start+row_ends[i];
                    if start < base { f.end = base; f.closed = Some((Rows::empty(),None)); continue }
                    // A shared footer proof has one declaration across the
                    // row groups. Give the next worker the adjacent group.
                    if end < r.rows.end && self.limit == u64::MAX
                        && self.aggregate.as_ref().is_none_or(|a| !a.scalar() && f.tables.is_empty())
                        && (f.sources.is_empty() || self.query.conditions.iter().all(|c| !c.is_advice())
                            && f.sources.iter().all(|m| m.kind == crate::ledger::Kind::TreeZones))
                        && f.path.iter().all(|g| g.columns.is_empty()
                            && g.plan.held().iter().all(|c| c.ready().is_some_and(|v| v.is::<crate::plan::Retained>()))) {
                        if !f.sources.is_empty() {
                            for m in &f.sources { f.slots.share(&m.at,&m.cell); }
                            f.slots.divide(&r.rows);
                        }
                        return Ok(Ask::Cut(end))
                    }
                    if let Some(at) = self.divide(r,f,standings)? { return Ok(Ask::Divide(at)) }
                    f.visit(self,at.child(i,base..end)?,plan.get(i)?);
                    continue
                }
                (_,Shape::Unopened(cell)) => {
                    step.goal = Goal::Describe;
                    lay.cell(&at,cell.erase())?
                }
                (goal,Shape::Struct { .. }) => {
                    let condition = match goal { Goal::Test(id) => Some(id), _ => None };
                    let under = Rows::from(f.rows.view(span.clone()).selected(condition));
                    let under = if condition.is_none() && !self.query.expands() { under.first(remaining) } else { under };
                    let needed = |p:&Path| match condition {
                        Some(id) => uses(id,p),
                        None => projected(p) && reduction.as_ref().is_none_or(|(agg,r)| agg.needed(r,p)),
                    };
                    if condition.is_none() {
                        for (_,col) in &mut group.columns {
                            col.visit(self,&needed,span.clone(),&|r| under.as_set().first_at_or_after(r),lay.slots,&mut f.sources)?;
                        }
                    }
                    let size = condition.is_some() || !self.direct();
                    let flags = |p:&Path| self.flags_only(condition,p);
                    let gate = group.columns.iter().find_map(|(_,col)| col.gate(&under,lay.slots,&needed,size,&flags));
                    if let Some((place,cell,entries)) = gate {
                        if condition.is_none() && self.aggregate.is_none() {
                            for (_,col) in &group.columns {
                                col.release(&mut lay,&mut f.pending,&needed,&under,&span,&RowSet::empty())?;
                            }
                            if !f.pending.is_empty() {
                                if let Some(ask) = lay.enter() { return Ok(ask) }
                                continue
                            }
                        }
                        step.goal = if entries { Goal::Entries } else { Goal::Field(place.own) };
                        lay.discover(place,cell)?
                    } else if competing && condition.is_some() && let Some((place,leaf,cell)) = group.columns.iter()
                        .find_map(|(_,col)| col.prerequisite(&under,lay.slots,&needed,&flags)) {
                        step.open(&mut lay,place,leaf,cell)?
                    } else {
                        step.under = under.clone();
                        if let Some((agg,reduction)) = reduction {
                            if let aggregate::Reduction::One(_,_,through) = &reduction { f.through.clone_from(through); }
                            lay.aggregate(agg,reduction,group,&mut f.expressions,&f.rows,span,under)?
                        } else {
                            lay.expression(group,&mut f.expressions,&f.rows,span,under,condition,remaining)?
                        }
                    }
                }
                _ => vortex_bail!("expected a group of columns"),
            };
            // Only the final output of the entire remaining region rules out
            // a later cut, including one after an outstanding output read.
            let ask = lay.finish(step.output() && f.end == r.rows.end);
            if !self.query.expands() && step.output() { f.reserve(step.under.count()); }
            f.pending.push((id,step));
            if let Some(ask) = ask { return Ok(ask) }
        }
    }
}
