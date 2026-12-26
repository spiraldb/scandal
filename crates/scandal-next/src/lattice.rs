//! The scan's choices. No owner, worker, request queue, or clock.
#[cfg(any(test, feature = "planner-work"))]
pub mod work;
use std::ops::ControlFlow::{self, Break, Continue};

// A part yields its slot, or asks the pending candidate to await a
// prerequisite. A kind identifies optional evidence, as at the root.
type Lower<T = Id> = ControlFlow<Vec<(Id, Option<Kind>)>, T>;

// Independent arguments can each reach a different list mapping. Keep
// lowering siblings and subscribe to all blocked parts before returning.
fn together(parts: impl Iterator<Item=VortexResult<Lower>>) -> VortexResult<Lower<Vec<Id>>> {
    let mut inputs = Vec::with_capacity(parts.size_hint().0);
    let mut waits = vec![];
    for part in parts {
        match part? {
            Continue(id) => inputs.push(id),
            Break(ids) => waits.extend(ids),
        }
    }
    Ok(if waits.is_empty() { Continue(inputs) } else { Break(waits) })
}

macro_rules! bound {
    ($part:expr) => {
        match $part? {
            Continue(value) => value,
            Break(id) => return Ok(Break(id)),
        }
    };
}

mod elements;
mod aggregate;
pub mod cursor;
mod division;
mod ledger;
mod prices;
use prices::{Published,Sample};
type Book = crate::ledger::Rates<Goal>;
mod parts;
mod learn;
mod release;
mod rank;
mod region;
use region::{Pending, Route, slots};
#[cfg(test)]
mod tests;

use std::ops::Range;
use rustc_hash::FxHashMap;
use std::sync::{Arc,OnceLock};
use vortex_array::dtype::DType;

use scandal::compile::DictPushdownCompiler;
use scandal::kernel::RowSet;
use scandal_next_core::seam::{Ask, Decl, ExprId, Frontier, Generation, Made, Region, Selection, Value, Work, Standings};
use vortex_array::arrays::BoolArray;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::condition::{ConditionId, Dictionary, Runs, ZoneTable};

use crate::fields::Path;
use crate::ledger::Kind;
use crate::plan::{Plan,Shape};
use crate::query::{BoundQuery,Output};
use crate::scan;
use crate::selection::Rows;
use crate::split;
use vortex_array::expr::BoundExpression as Expr;
use crate::recipes::Residual;
use ledger::{Candidate,Goal,Missing};
use slots::{Id,Slots,held};
use crate::seam::{Placed,place::Frame};

pub use region::Facts;
pub use crate::recipes::{Engine,Bytes};
pub use crate::seam::Object;
pub use scandal_next_core::seam::serial::Serial;


pub struct Lattice {
    name: Vec<u8>,
    plan: Arc<Plan>,
    query: BoundQuery,
    paths: Vec<(Path,Vec<ConditionId>)>,
    guards: Vec<usize>,
    demands: Vec<(Option<ConditionId>,Path,Expr,split::Part)>,
    // Scan-wide expression identities and the fixed inputs of each root.
    expressions: split::Expressions,
    tests: Vec<(ExprId,Option<Arc<Residual>>)>,
    entries: Vec<Option<(Arc<Residual>,OnceLock<(DType,DType,split::Expressions,Arc<Residual>)>)>>,
    pack: Option<Vec<(usize,Expr)>>,
    groups: Option<Arc<crate::recipes::Groups>>,
    fields: Vec<usize>,
    limit: u64,
    order: Option<(crate::fields::Path,bool)>,
    fetch: Option<u64>,
    // Clone the pristine kernel snapshot for each planner turn.
    ctx: ExecutionCtx,
    ledger: Published,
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
        let end = span.end.max(u64::from(self.query.aggregate().is_some_and(|a| a.scalar())));
        (0..end,Facts::new(self,span))
    }

    fn output_width(&self) -> usize {
        if !self.query.conditions.is_empty() || self.limit != u64::MAX { return 0 }
        self.pack.iter().flatten().map(|(_,expr)| expr.dtype().element_size().unwrap_or(16)).sum()
    }

    fn closed(&self, f:&mut Facts) {
        #[cfg(feature = "counters")]
        let _sample = crate::counters::sample(crate::counters::Phase::Plan);
        self.ledger.fold(self,std::mem::take(&mut f.feedback));
    }

    fn bound_sensitive(&self) -> bool {
        self.order.is_some() && self.query.conditions.iter().any(|c| c.is_advice())
    }

    fn rank(&self, region: &Region, facts: &Facts) -> u64 {
        let Some((path,desc)) = &self.order else { return region.rows.start };
        // A finished prefix only needs to hand off and release its scopes.
        // Ranking an empty one by its missing bound would put it last.
        if facts.closed.is_some() { return 0 }
        facts.rows.rank(path,*desc,rank::encode)
    }

    fn excluded(&self, region:&Region, f:&mut Facts) -> bool {
        if self.order.is_none() || self.query.conditions.iter().filter(|c| c.is_advice())
            .map(|c| Generation(c.generation())).eq(f.generations.iter().copied()) { return false }
        f.rows.tighten(&self.query.conditions,&mut self.ctx.clone());
        !f.rows.overlaps(&region.rows)
    }

    fn split(&self, region: &Region, f: Facts, at: u64) -> (Facts,Facts) {
        f.cut(at,region.rows.end)
    }

    fn next(&self, region: &Region, f: &mut Facts, made: &[Made<'_, Engine>], standings: &dyn Standings) -> Ask<Engine> {
        #[cfg(any(test, feature = "planner-work"))]
        let _record = work::Record(work::begin());
        #[cfg(feature = "counters")]
        let _sample = crate::counters::sample(crate::counters::Phase::Plan);
        if f.closed.is_none() && let Some(ask) = Arc::make_mut(&mut f.slots).name(self,region.rows.clone()) { return ask }
        // Enter gives us one turn before the core starts the recipes.
        // Publish the suffix now if this entire request belongs to the
        // prefix. A crossing scope must first bind its shared slots.
        if made.is_empty() && f.end < region.rows.end && self.limit == u64::MAX
            && !self.query.expands() && self.query.aggregate().is_none_or(|a| !a.scalar())
            && self.fetch.is_none() && f.emitting()
            && f.slots.local_request(f.end) {
            return Ask::Cut(f.end)
        }
        if let Some(ask) = Arc::make_mut(&mut f.slots).receive(made) {
            // A sibling can land between Enter and Slots. The core only
            // announces it once, so preserve its wake for resume.
            if !made.is_empty() {
                Arc::make_mut(&mut f.slots).ready.extend(made.iter()
                    .map(|m| (m.scope,m.slot)).filter(|id| f.pending.contains_key(id)));
            }
            if self.excluded(region,f) { return Ask::Close(Rows::empty(),None) }
            return ask
        }
        if f.end == region.rows.end && f.slots.ready.is_empty() && !made.is_empty() && !f.pending.is_empty()
            && !made.iter().any(|m| f.pending.contains_key(&(m.scope,m.slot))) {
            return Ask::Wait
        }
        self.advance(&self.ledger.rates.load(),region,f,standings,made).unwrap_or_else(Ask::Fail)
    }
}

impl Facts {
    fn adjacent(&mut self, region:&Region, at:u64) -> Ask<Engine> {
        let slots = Arc::make_mut(&mut self.slots);
        for offer in self.sources.iter() {
            for dep in &offer.dependencies { slots.share(&dep.0,&dep.2); }
        }
        slots.divide(&region.rows);
        Ask::Cut(at)
    }
}

impl Candidate {
    fn bind(&mut self, lay:&mut slots::Layout<'_>, expressions:&mut split::Expressions) -> VortexResult<Id> {
        let mut inputs = vec![];
        for dependency in &self.dependencies {
            let (at,field,cell,_) = &**dependency;
            if !cell.resident_inputs() && let Some(cell) = lay.slots.probe(cell) {
                // Joint evidence can have several independent descriptions.
                // Keep each result so More extends the right declaration.
                inputs.push(lay.discover(at,cell)?);
                self.prerequisite = Some(Goal::Entries);
                continue
            }
            if let Some((codes,values)) = &self.dict {
                let expr = if let Some(&id) = self.targets.first() {
                    lay.l.entry(id)
                } else { lay.l.output_expr(field) }.ok_or_else(|| vortex_err!("missing dictionary expression"))?;
                let split = lay.l.dictionary_split(expressions,codes.dtype(),values.dtype(),&expr)?;
                let part = split.split.parts.iter().find(|p| p.child == split::Child::Values).ok_or_else(|| vortex_err!("no values part"))?;
                let (value,parts) = lay.table(at,values,part)?;
                inputs.push(value);
                inputs.extend(parts);
            } else { inputs.push(lay.cell(at,cell.clone())?); }
        }
        let id = *inputs.last().unwrap();
        self.parts = inputs;
        Ok(id)
    }

    fn open(&mut self,lay:&mut slots::Layout<'_>,at:&Frame,plan:&Arc<crate::plan::ColumnPlan>) -> VortexResult<Id> {
        let Shape::Leaf(leaf) = plan.shape() else { vortex_bail!("expected leaf") };
        let cell = lay.slots.open_inputs(at,leaf).iter().find_map(|need| match need {
            crate::plan::Need::Value(v) => lay.slots.probe(v),
            _ => None,
        });
        if let Some(cell) = cell {
            self.prerequisite = Some(Goal::Entries);
            lay.discover(at,cell)
        } else {
            self.prerequisite = Some(Goal::Open(at.own));
            lay.open(at,plan,true)
        }
    }
}

impl Lattice {
    pub fn new(name: impl AsRef<[u8]>, plan: Arc<Plan>, scan: scan::Query, session: VortexSession) -> VortexResult<Self> {
        let (bound,limit) = BoundQuery::bind(plan.dtype(),scan,&session)?;
        let conditions = &bound.conditions;
        let ids = conditions.iter().filter(|c| !c.can_fail()).map(|c| c.id());
        let mut paths: Vec<_> = conditions.sources(ids,|_,_| true).into_iter()
            .map(|(path,ids)| (path.clone(),ids.to_vec())).collect();
        if let Some(agg) = bound.aggregate() {
            for field in &bound.columns[..bound.projected] {
                if agg.uses_table(&field.path) && !paths.iter().any(|(p,_)| *p == field.path) {
                    paths.push((field.path.clone(),vec![]));
                }
            }
        }
        let mut guards:Vec<_> = conditions.iter().flat_map(|c| &c.input.columns)
            .map(|&i| bound.columns[i].path[0].0).collect();
        guards.sort_unstable();
        guards.dedup();
        let mut fields:Vec<_> = bound.columns.iter().map(|f| f.path[0].0).collect();
        fields.sort_unstable();
        fields.dedup();
        let mut expressions = split::Expressions::default();
        let mut demands = vec![];
        if let Some(expr) = bound.expression() {
            expressions.demands(None,plan.dtype(),expr,&mut vec![],&mut demands)?;
        }
        let mut tests = Vec::with_capacity(conditions.iter().len());
        for condition in conditions.iter() {
            // Odd IDs are selection results, even IDs are arrays. Advice has
            // a stable identity but its residual belongs to one generation.
            let id = ExprId((2*expressions.intern(condition.expr()).0+1).try_into()?);
            let test = if condition.is_advice() { None } else {
                expressions.demands(Some(condition.id()),plan.dtype(),condition.expr(),&mut vec![],&mut demands)?;
                let split = expressions.split(split::Node::Struct,plan.dtype(),condition.expr(),&|_| true)?;
                let widths = vec![1;split.parts.len()];
                Some(Arc::new(Residual::new(split,widths)?))
            };
            tests.push((id,test));
        }
        let entries = conditions.iter().map(|c| {
            if c.is_advice() { return Ok(None) }
            let Some(expr) = Self::entry_expr(c) else { return Ok(None) };
            let dtype = c.dtype(c.decided_by().unwrap()).unwrap();
            let test = Residual::new(split::Split::leaf(dtype,&expr),vec![])?;
            Ok(Some((Arc::new(test),OnceLock::new())))
        }).collect::<VortexResult<_>>()?;
        let mut pack = bound.expression().and_then(parts::direct);
        let groups = match bound.aggregate() {
            Some(agg @ Output::Aggregate { keys, requests, .. })
                if agg.original_inputs()
                    && bound.columns[..bound.projected].iter().all(|f| f.path.len() == 1 && !f.dtype.is_struct()) =>
            {
                // Bind each physical column once. The group kernel evaluates the
                // original expressions, including any shared products, by name.
                let fields = &bound.columns[..bound.projected];
                pack = Some(fields.iter().map(|f| (f.path[0].0, Expr::new_root(f.dtype.clone()))).collect());
                let names = fields.iter().map(|f| f.name.clone()).collect();
                Some(crate::recipes::Groups::original(names, keys, requests))
            }
            Some(Output::Aggregate { keys, requests, pack:args, .. }) if !keys.is_empty() =>
                Some(crate::recipes::Groups::bind(args.dtype(),keys.len(),Output::measures(plan.dtype(),args,keys.len(),requests)?,pack.is_some())?),
            _ => None,
        };
        Ok(Self { demands,expressions,tests,entries,pack,groups,name: name.as_ref().to_vec(),plan,query: bound,paths,guards,fields,limit,ctx: ExecutionCtx::new(session),order: None, fetch: None,
            ledger: Published::default(),batch: u64::MAX,sources: vec![] })
    }

    fn test_key(&self, group:&Placed, id:ConditionId, generation:u64) -> Work {
        Work::Eval(group.at.own.node(),self.tests[id.0 as usize].0,Generation(generation))
    }

    pub(crate) fn cursor_gap(&self) -> Option<&'static str> {
        if self.query.expands() { return Some("unnest") }
        if self.query.conditions.iter().any(|c| c.can_fail()) { return Some("fallible test") }
        self.query.columns.iter().any(|f| f.path.len() != 1 || f.dtype.is_struct()
            || f.dtype.is_list() || f.dtype.is_fixed_size_list()).then_some("nested field")
    }

    pub(crate) fn file_cursor_gap(&self, heap: Option<scan::TopK>) -> Option<&'static str> {
        // A file without a density certificate may defer deletes and
        // column layouts. The cursor requires flat, directly readable pages.
        if self.plan.dense_prefix().is_none() { return Some("deferred layout or deletes") }
        // Moving advice works on the cursor. Ranking known zones and
        // handing over exactly the initial heap fill still require owner.
        if let Some(heap) = heap && self.plan.zone_cells(&[heap.field], false).next().is_some() {
            return Some("ranked TopK with catalog zones")
        }
        self.cursor_gap()
    }

    pub(crate) fn top_k(&mut self, heap: scan::TopK) {
        if heap.fetch > 0 && self.query.conditions.iter().any(|c| c.is_advice()) {
            self.best_first(heap.field.into(),heap.descending);
            self.fetch = Some(heap.fetch);
        }
    }

    /// Prefer the least key (greatest for descending order) on an unordered scan.
    pub fn best_first(&mut self, path: crate::fields::Path, descending: bool) {
        if !self.paths.iter().any(|(p,_)| *p == path) { self.paths.push((path.clone(),vec![])); }
        self.order = Some((path,descending));
    }

    fn advance(&self, rates:&Book, r: &Region, f: &mut Facts, standings: &dyn Standings, mut made:&[Made<'_,Engine>]) -> VortexResult<Ask<Engine>> {
        let start = r.rows.start;
        let mut ctx = self.ctx.clone();
        loop {
            if !f.pending.is_empty() {
                if let Some(ask) = self.resume(rates,r,f,made,&mut ctx)? { return Ok(ask) }
                made = &[];
                if !f.pending.is_empty() { continue }
            }
            if let Some((rows,emit)) = &f.closed {
                return Ok(if f.end < r.rows.end { Ask::Cut(f.end) } else { Ask::Close(rows.clone(),*emit) })
            }
            let generations: Vec<_> = self.query.conditions.iter().filter(|c| c.is_advice())
                .map(|c| Generation(c.generation())).collect();
            if *f.generations != generations {
                f.generations = Arc::new(generations);
                f.rows.tighten(&self.query.conditions,&mut ctx);
            }
            let remaining = f.remaining();
            // Sizing only changes the end. Seek once, even for sparse rows.
            let first = f.rows.next_row(start).unwrap_or(r.rows.end);
            if remaining == 0 || first >= r.rows.end {
                // The final address owns the identity, including after empty file cuts.
                if r.rows.end == self.plan.rows().max(1) && f.through.is_empty() && let Some(agg) = self.query.aggregate() && agg.scalar() {
                    let mut lay = Arc::make_mut(&mut f.slots).layout(self,start)?;
                    let id = agg.empty(&mut lay,r.rows.clone());
                    f.pending.entry(lay.slots.subscribe(id)).or_default().0.push(Candidate::new(Goal::Reduce(0),r.rows.clone()));
                    f.end = r.rows.end;
                    return Ok(lay.enter().unwrap())
                }
                return Ok(Ask::Close(Rows::empty(),None))
            }
            if f.unwrap_node(self)? { continue }
            let group = f.path.last().unwrap();
            let origin = group.at.rows.start;
            let plan = group.plan.clone();
            f.end = f.end.min(group.at.rows.end);
            if first >= f.end {
                f.closed = Some((Rows::empty(),None));
                continue
            }
            // Only a boundary calculation needs the output shapes before
            // any row has passed. Keep the same natural ends and limit.
            let whole = plan.rows() <= self.batch.max(1).min(crate::policy::BATCH_ROWS).min(remaining);
            if !whole && matches!(plan.shape(),Shape::Struct { .. }) {
                if group.children.len() < self.fields.len() {
                    f.fields(self,&self.fields)?;
                }
                // Price covered scalar proofs before dividing. Both cut paths
                // require visibility and only need to know if any test remains.
                let pending = |f:&Facts| self.query.conditions.iter()
                    .any(|c| !c.is_advice() && f.rows.lacks(start..f.end,&c.id()));
                if (!self.query.aggregate().is_some_and(Output::scalar) || pending(f))
                    && let Some(ask) = self.divide(rates,r,f,standings)? { return Ok(ask) }
                let group = f.path.last().unwrap();
                f.end = f.end.min(group.boundary(self,&f.rows,start,self.batch.max(1)));
                // A full queue is temporary. Before committing a guard
                // to a run, leave the next independent segment available
                // for a worker whose current recipe finishes first.
                if self.limit == u64::MAX && standings.request_limit() > 1 && pending(f)
                    && f.visible(r.rows.clone()) && f.through.is_empty()
                    && !f.slots.started_in(&r.rows) && !self.proof_before_cut(rates,f,r,standings) {
                    let at = if f.end < r.rows.end && f.end < group.at.rows.end {
                        group.children.iter().all(|(_,c)| c.ends().is_some_and(|ends|
                            ends.binary_search(&(f.end-origin)).is_ok())).then_some(f.end)
                    } else if self.query.aggregate().is_none() && !self.query.expands()
                        // A new output batch exports its dictionaries again.
                        // Let divide price parallelism and stream release a
                        // paid prefix instead of forcing every code page out.
                        && !self.query.columns[..self.query.projected].iter()
                            .any(|p| matches!(group.column(p.path[0].0).plan.shape(), Shape::Dict { .. }))
                    {
                        group.shared_end(start,f.end)
                    } else { None };
                    if let Some(at) = at { return Ok(f.adjacent(r,at)) }
                }
            }
            // Rows after the Nth possible result cannot affect this
            // delivery yet. Expand again if a guard removes that prefix.
            if remaining < f.end-start && !self.query.expands() && f.path.iter().any(|g|
                g.children.iter().any(|(_,c)| matches!(c.plan.shape(),Shape::Concat { .. }))) {
                f.end = f.rows.split_at(remaining,start..f.end);
            }
            let span = start..f.end;
            if first >= span.end {
                f.closed = Some((Rows::empty(),None));
                continue
            }
            let blocked = f.undecided(self,span.clone());
            let covered = plan.is_dense() && blocked.is_empty();
            if whole && matches!(plan.shape(),Shape::Struct { .. }) {
                let fields = if !covered && blocked.len() == f.rows.count(span.clone()) {
                    &self.guards
                } else { &self.fields };
                if f.path.last().unwrap().children.len() < fields.len() {
                    f.fields(self,fields)?;
                }
            }
            let sparse = covered && matches!(plan.shape(),Shape::Struct { .. })
                && f.rows.count(span.clone()) < span.end-span.start;
            let direct = covered && self.query.aggregate().is_none() && self.order.is_none()
                && !self.query.conditions.iter().any(|c| c.is_advice())
                && matches!(plan.shape(),Shape::Struct { .. }) && self.direct();
            let project = |f:&mut Facts| -> VortexResult<Option<Ask<Engine>>> {
                let pack = self.pack.as_ref().unwrap();
                if !whole { f.stream(self,start,standings)?; }
                let span = start..f.end;
                let under = Rows::from(f.rows.selected_in(span.clone(),None)).first(remaining);
                if !whole && standings.pressure() > 0 && f.end == r.rows.end
                    && let Some(ask) = self.open_for_cut(rates,r,f,standings,&under)? {
                    return Ok(Some(ask))
                }
                f.project(self,pack,span,under,r.rows.end)
            };
            if direct && (!sparse || !f.inputs.is_empty()) {
                if let Some(ask) = project(f)? { return Ok(ask) }
                continue
            }
            let mut work = span.clone();
            // Only describe the first live piece while comparing unrelated
            // obligations. Expand the winning walk below, before lowering.
            let competing = !covered && (!f.sources.is_empty() || !f.visible(span.clone()) ||
                self.query.conditions.iter().filter(|c| f.rows.lacks(span.clone(),&c.id())).nth(1).is_some());
            if !covered && f.path.iter().flat_map(|g| &g.children).any(|(_,c)|
                matches!(c.plan.shape(),Shape::Concat { row_ends,.. } if row_ends.len() > crate::policy::BATCH_ROWS as usize)) {
                if blocked.len() > crate::policy::BATCH_ROWS {
                    work.end = blocked.delivery_prefix(crate::policy::BATCH_ROWS,false).bounds().unwrap().end;
                }
            }
            if !f.visible(work.clone()) {
                for g in Arc::make_mut(&mut f.path) {
                    if !g.pending.overlaps_range(work.clone()) { continue }
                    let pending = g.pending.intersect(&f.rows.selected_in(work.clone(),None));
                    let mut probe = work.clone();
                    if competing && let Some(row) = pending.first_at_or_after(start) { probe.end = probe.end.min(row+1); }
                    g.children[0].1.visit(self,&|_| true,probe,&|r| pending.first_at_or_after(r),
                        Arc::make_mut(&mut f.slots),Arc::make_mut(&mut f.sources))?;
                }
            }
            let uses = |id,path:&crate::fields::Path| self.query.conditions.get(id).input.columns.iter()
                .any(|&i| self.query.columns[i].path.starts_with(path));
            let projected = |path:&crate::fields::Path| self.query.columns[..self.query.projected].iter().any(|f| f.path.starts_with(path));
            let price_output = sparse || covered && (self.query.aggregate().is_some() || self.query.conditions.iter().any(|c| c.is_advice() && c.is_usable()));
            let discover = |path:&crate::fields::Path| price_output && projected(path)
                || self.query.conditions.iter().any(|c| uses(c.id(),path) && f.rows.lacks(span.clone(),&c.id()));
            if matches!(plan.shape(),Shape::Struct { .. }) && (!covered || price_output) {
                let group = Arc::make_mut(&mut f.path).last_mut().unwrap();
                if price_output {
                    for (_,col) in &mut group.children {
                        col.visit(self,&discover,work.clone(),&|r| f.rows.next_row(r),Arc::make_mut(&mut f.slots),Arc::make_mut(&mut f.sources))?;
                    }
                } else {
                    for &i in &self.guards {
                        let col = group.follow(&[i])?;
                        if !col.branch() { continue }
                        for c in self.query.conditions.iter() {
                            if !uses(c.id(),col.path.as_ref().unwrap()) { continue }
                            let rows = f.rows.selected_in(work.clone(),Some(c.id()));
                            let Some(mut probe) = rows.bounds() else { continue };
                            if competing { probe.end = probe.start+1; }
                            col.visit(self,&|p| uses(c.id(),p),probe,&|r| rows.first_at_or_after(r),
                                Arc::make_mut(&mut f.slots),Arc::make_mut(&mut f.sources))?;
                        }
                    }
                }
            }
            let mut span = work;
            // Only a covered prefix can spend a limit. Clip before deriving
            // partials, including count(*) at an interior concat node.
            if covered && self.query.aggregate().is_some() && f.rows.count(span.clone()) > remaining {
                span.end = f.rows.split_at(remaining,span.clone());
                f.end = span.end;
            }
            let reduction = if covered && let Some(agg) = self.query.aggregate()
                && (agg.scalar() || matches!(plan.shape(),Shape::Struct { .. })) {
                let (end,reduction) = agg.cover(rates,self,f,span.clone(),&mut ctx);
                f.end = end;
                span.end = end;
                if first >= span.end { f.closed = Some((Rows::empty(),None)); continue }
                Some((agg,reduction))
            } else { None };
            let mut missing = Missing::new(standings);
            let (mut step,priced) = self.choose(rates,f,span.clone(),reduction.as_ref(),&mut missing);
            if !whole && step.kind.is_none() && matches!(plan.shape(),Shape::Struct { .. })
                && reduction.as_ref().is_some_and(|(agg,r)| agg.scalar() && !r.complete())
                && let Some(ask) = self.divide(rates,r,f,standings)? { return Ok(ask) }
            // A heap can be late or still very loose after K rows.
            // Limit only delivery, leaving guards and paid probes intact.
            // Grow the sample by a wave of completions. Each worker
            // can see the same history, so spend only its share.
            if step.output() && matches!(plan.shape(),Shape::Struct { .. })
                && let Some(k) = self.fetch {
                let sample = k.max(rates.rows(Goal::Emit(0)).div_ceil(standings.workers().max(1) as u64));
                if f.rows.count(span.clone()) > sample {
                    span.end = f.rows.split_at(sample,span.clone());
                    step.span.end = span.end;
                    f.end = span.end;
                }
            }
            if direct && step.kind.is_none() {
                if let Some(ask) = project(f)? { return Ok(ask) }
                continue
            }
            let early = if matches!(plan.shape(),Shape::Struct { .. }) && !covered && self.query.aggregate().is_none() {
                f.eligible(self,start..f.end,blocked)?
            } else { None };
            // Probe and lower both flag plans and written tests through
            // the same selected dependency walk.
            let visibility = match step.goal { Goal::Visible(i) => Some(i), _ => None };
            let condition = match step.goal {
                Goal::Test(id) | Goal::Advice(id) if step.kind.is_none() => Some(id),
                _ => None,
            };
            let guard = visibility.is_some() || condition.is_some();
            let needed = |p:&Path| match condition {
                _ if visibility.is_some() => true,
                Some(id) => uses(id,p),
                None => projected(p) && reduction.as_ref().is_none_or(|(agg,r)| agg.needed(r,p)),
            };
            if step.kind.is_none() && matches!(plan.shape(),Shape::Struct { .. }) {
                let mut selected = f.rows.selected_in(span.clone(),condition);
                if let Some(i) = visibility {
                    selected = selected.intersect(&f.path[i].pending);
                    if selected.is_empty() {
                        Arc::make_mut(&mut f.path)[i].pending = f.path[i].pending.difference(&RowSet::from_range(span));
                        continue
                    }
                }
                step.under = Rows::from(selected);
                if !guard && !self.query.expands() { step.under = step.under.first(remaining); }
                if guard && competing || !price_output && (!guard || matches!(step.goal,Goal::Advice(_))) {
                    let before = f.sources.len();
                    let index = visibility.unwrap_or(f.path.len()-1);
                    let group = &mut Arc::make_mut(&mut f.path)[index];
                    let next = |r| step.under.as_set().first_at_or_after(r);
                    if condition.is_some() {
                        for &i in &self.guards {
                            let col = group.follow(&[i])?;
                            if col.branch() && needed(col.path.as_ref().unwrap()) {
                                col.visit(self,&needed,span.clone(),&next,Arc::make_mut(&mut f.slots),Arc::make_mut(&mut f.sources))?;
                            }
                        }
                    } else {
                        for (_,col) in &mut group.children {
                            col.visit(self,&needed,span.clone(),&next,Arc::make_mut(&mut f.slots),Arc::make_mut(&mut f.sources))?;
                        }
                    }
                    if guard && f.sources.len() > before { continue }
                }
            }
            let ahead = if matches!(plan.shape(),Shape::Struct { .. }) {
                self.ahead(rates,f,&step,r,&mut missing,reduction.as_ref())
            } else { vec![] };
            let mut lay = Arc::make_mut(&mut f.slots).layout(self,start)?;
            lay.view = Some((standings,rates,&mut f.feedback));
            let group = f.path.last().unwrap();
            if let Some((under,blocked)) = early {
                group.release_ready(&mut lay,&mut f.pending,&projected,&under,&(start..f.end),&blocked)?;
            }
            if step.kind.is_some() {
                let first = lay.scope.len() as u32;
                let id = step.bind(&mut lay,&mut f.expressions)?;
                for i in first..lay.scope.len() as u32 { lay.scope.evidence(i); }
                lay.ahead(group.at.rows.end.min(r.rows.end),ahead);
                f.pending.entry(lay.slots.subscribe(id)).or_default().0.push(step);
                if let Some(ask) = lay.enter() { return Ok(ask) }
                continue
            }
            let id = match (step.goal,plan.shape()) {
                (_,Shape::Concat { .. }) if reduction.as_ref().is_some_and(|(_,r)| r.complete()) => {
                    let (agg,reduction) = reduction.unwrap();
                    step.under = Rows::from(f.rows.selected_in(span.clone(),None));
                    f.through.clone_from(&reduction.through);
                    lay.aggregate(agg,reduction,group,&mut f.expressions,&f.rows,span,step.under.clone())?
                        .continue_value().expect("complete reduction")
                }
                (_,Shape::Concat { row_ends,.. }) => {
                    let first = f.rows.next_row(start).unwrap();
                    let i = row_ends.partition_point(|&end| origin+end <= first);
                    let base = origin + if i == 0 { 0 } else { row_ends[i-1] };
                    let end = origin+row_ends[i];
                    if start < base { f.end = base; f.closed = Some((Rows::empty(),None)); continue }
                    // With spare workers, split before decoding. Both children
                    // inherit zone tables with disjoint selections. Only
                    // an answer spanning the cut ties them together. Without
                    // pressure, keep the running extrema for later pruning.
                    let idle = standings.pressure();
                    // A live cut keeps this path on both sides. Its last
                    // child must retire the path before the parent continues.
                    if end < r.rows.end.min(group.at.rows.end) && self.limit == u64::MAX
                        && (idle > 0 || reduction.is_none() && f.tables.is_empty())
                        && f.through.iter().all(|&at| at <= start)
                        && (f.sources.is_empty() || self.query.conditions.iter().all(|c| !c.is_advice())
                            && f.sources.iter().all(|m| m.kind == Some(crate::ledger::Kind::TreeZones)))
                        && f.path.iter().all(|g| g.children.is_empty()
                            && g.plan.held().iter().all(|c| c.ready().is_some_and(|v| v.is::<crate::plan::Retained>()))) {
                        // Start the first group immediately. With a starved
                        // suffix, let both sides peel adjacent groups. Never
                        // put the next cursor farther than one worker wave.
                        if i != 0 && idle > 1 && self.order.is_none() {
                            let ends = &row_ends[i..];
                            let groups = ends.partition_point(|&e| origin+e <= r.rows.end);
                            // A distant result holds its output until all
                            // preceding groups close. Limit that gap by
                            // the same share used for a covered pack.
                            let width:usize = self.query.columns[..self.query.projected].iter()
                                .map(|c| c.dtype.element_size().unwrap_or(16)).sum();
                            let rows = (standings.worker_bytes()/width.max(1)) as u64;
                            let take = ends[..idle.min(groups/2)]
                                .partition_point(|&e| origin+e-start <= rows).max(1);
                            return Ok(f.adjacent(r,origin+ends[take-1]))
                        }
                        return Ok(f.adjacent(r,end))
                    }
                    if let Some(ask) = self.divide(rates,r,f,standings)? { return Ok(ask) }
                    let child = f.path.last().unwrap().piece(i)?;
                    f.visit(self,child);
                    continue
                }
                (_,Shape::Unopened(cell)) => {
                    step.prerequisite = Some(Goal::Describe);
                    lay.scope.structure = true;
                    if let Some(span) = cell.suffix() {
                        lay.trailer(&group.at,cell.erase(),span)?
                    } else { lay.cell(&group.at,cell.erase())? }
                }
                (_,Shape::Struct { .. }) => {
                    let group = &f.path[visibility.unwrap_or(f.path.len()-1)];
                    let under = step.under.clone();
                    // Only a key-only DISTINCT can replace exact grouping
                    // after learning the dictionary's cardinality.
                    let distinct = matches!(&reduction,
                        Some((Output::Aggregate { keys,requests,.. },r))
                        if r.goal == Goal::Groups && keys.len() == 1 && requests.is_empty());
                    let size = condition.is_some() || distinct || !guard && !self.direct();
                    let flags = |p:&Path| visibility.is_none() && self.flags_only(condition,p);
                    // A bound can arrive during a projected read. Open
                    // those inputs together and reprice before decoding.
                    // Resident projections remain eligible immediately.
                    let late = step.output() && self.query.conditions.iter().any(|c| c.is_advice());
                    let mut reprice = false;
                    let mut open = |leaf:&crate::plan::Leaf| {
                        reprice |= guard && priced || late && leaf.inputs().iter().any(|n|
                            !matches!(n,crate::plan::Need::Value(c) if c.resident_inputs()));
                    };
                    let fields:&[usize] = if visibility.is_some() { &[1] }
                        else if condition.is_some() { &self.guards } else { &self.fields };
                    let gate = fields.iter().map(|&i| group.column(i))
                        .filter(|col| col.path.as_ref().is_none_or(&needed))
                        .find_map(|col| col.gate(&under,lay.slots,&needed,size,&flags,&mut open));
                    if reprice || (guard || late) && gate.is_some() {
                        let decides = |at| condition.is_some_and(|id| f.sources.iter().any(|offer|
                            offer.dict.is_some() && offer.targets.contains(&id) && offer.dependencies[0].0.own == at));
                        for &i in fields {
                            group.column(i).prepare(&mut lay,&mut f.pending,&under,&needed,&flags,(guard || size).then_some(&decides))?;
                        }
                        lay.ahead(group.at.rows.end.min(r.rows.end),ahead);
                        if let Some(ask) = lay.enter() { return Ok(ask) }
                        continue
                    }
                    if let Some((column,cell,entries)) = gate {
                        let place = &column.at;
                        if !distinct {
                            group.release_ready(&mut lay,&mut f.pending,&needed,&under,&span,&RowSet::empty())?;
                            if !f.pending.is_empty() {
                                if let Some(ask) = lay.enter() { return Ok(ask) }
                                continue
                            }
                        }
                        step.prerequisite = Some(if entries { Goal::Entries } else { Goal::Field(place.own) });
                        lay.discover(place,cell)?
                    } else if visibility.is_some() {
                        let col = &group.children[0].1;
                        let root = vortex_array::expr::BoundExpression::new_root(col.plan.dtype().clone());
                        let id = lay.part(col,&mut f.expressions,&root,&span,&under,under.count(),false)?
                            .continue_value().expect("boolean visibility");
                        lay.slots.observe(id);
                        id
                    } else {
                        let result = if let Some((agg,reduction)) = reduction {
                            let through = reduction.through.clone();
                            let result = lay.aggregate(agg,reduction,group,&mut f.expressions,&f.rows,span,under)?;
                            if result.is_continue() { f.through = through; }
                            result
                        } else {
                            let test = if let Some(id) = condition {
                                let c = self.query.conditions.get(id);
                                let expr = if c.is_advice() {
                                    let Some(expr) = c.snapshot(step.generation) else { continue };
                                    expr
                                } else { c.expr().clone() };
                                Some((id,self.test_key(group,id,step.generation),expr))
                            } else { None };
                            lay.expression(group,&mut f.expressions,&f.rows,span,under,test,remaining)?
                        };
                        match result {
                            Continue(id) => id,
                            Break(waits) => {
                                for (id,kind) in waits {
                                    let mut part = Candidate::new(Goal::Elements,step.span.clone());
                                    part.kind = kind;
                                    part.prerequisite = Some(Goal::Elements);
                                    let (steps,_) = f.pending.entry(lay.slots.subscribe(id)).or_default();
                                    if steps.is_empty() { steps.push(part); }
                                }
                                if let Some(ask) = lay.enter() { return Ok(ask) }
                                continue
                            }
                        }
                    }
                }
                _ => vortex_bail!("expected a group of columns"),
            };
            // Only the final output of the entire remaining region rules out
            // a later cut, including one after an outstanding output read.
            let id = lay.slots.subscribe(id);
            lay.ahead(group.at.rows.end.min(r.rows.end),ahead);
            let ask = lay.finish(step.output() && f.end == r.rows.end);
            if !self.query.expands() && step.output() { f.reserve(step.under.count()); }
            f.pending.entry(id).or_default().0.push(step);
            if let Some(ask) = ask { return Ok(ask) }
        }
    }
}
