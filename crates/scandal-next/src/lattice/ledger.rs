//! Compare continuations and offers on the same snapshot of the core.
use super::*;
use std::cell::RefCell;
use std::sync::OnceLock;
use rustc_hash::FxHashMap;
use crate::fields::Path;
use crate::ledger::Kind;
use crate::plan::{AnyCell, ColumnPlan, Need, Shape};
use crate::policy::Link;
use scandal_next_core::seam::Span;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Goal {
    Visible(usize), Test(ConditionId), Advice(ConditionId), Rank,
    Elements, Groups, Distinct(usize,bool), Reduce(usize), Emit(usize), Describe, Field(Decl), Open(Decl), Entries,
}

impl From<ConditionId> for Goal {
    fn from(id:ConditionId) -> Self { Self::Test(id) }
}

#[derive(Clone)]
pub(super) struct Candidate {
    pub goal: Goal,
    pub span: Range<u64>,
    // A purchase keeps its obligation while discovery resolves a prerequisite.
    pub prerequisite: Option<Goal>,
    pub kind: Option<Kind>,
    pub dependencies: Vec<Arc<(Frame,Path,Arc<dyn AnyCell>,OnceLock<Runs>)>>,
    pub targets: Vec<ConditionId>,
    pub dict: Option<(Arc<ColumnPlan>,Arc<ColumnPlan>)>,
    pub generation: u64,
    pub tested: u64,
    pub under: Rows,
    pub parts: Vec<Id>,
    pub spans: Vec<Span>,
    pub keys: Vec<vortex_array::scalar::Scalar>,
    pub answers: Vec<Option<vortex_array::scalar::Scalar>>,
    pub through: Vec<u64>,
    cpu: f64,
    reject: f64,
    empty: f64,
}

impl Candidate {
    pub fn new(goal:Goal, span:Range<u64>) -> Self {
        #[cfg(any(test, feature = "planner-work"))]
        work::count(|t| t.choices += 1);
        Self {goal,span,prerequisite:None,kind:None,dependencies:vec![],targets:vec![],dict:None,generation:0,tested:0,under:Rows::empty(),parts:vec![],
            keys:vec![],answers:vec![],through:vec![],spans:vec![],cpu:0.,reject:0.,empty:0.}
    }

    pub fn offer(at:&Frame,field:&Path,cell:Arc<dyn AnyCell>,kind:Kind,
                 targets:Vec<ConditionId>,dict:Option<(Arc<ColumnPlan>,Arc<ColumnPlan>)>) -> Self {
        let mut step = Self::new(Goal::Field(at.own),at.rows.clone());
        step.dependencies.push(Arc::new((at.clone(),field.clone(),cell,OnceLock::new())));
        step.kind = Some(kind);
        step.targets = targets;
        step.dict = dict;
        step
    }

    pub fn output(&self) -> bool {
        self.kind.is_none() && self.prerequisite.is_none() && matches!(self.goal,Goal::Reduce(_) | Goal::Emit(_))
    }

    fn legal(&self,l:&Lattice, exact:&[Self], paid:Option<Goal>) -> bool {
        let Goal::Test(id) = self.goal else { return true };
        let c = l.query.conditions.get(id);
        !c.can_fail() || exact.iter().all(|p| Some(p.goal) == paid || match p.goal {
            Goal::Visible(_) => false,
            Goal::Test(other) => !c.must_follow().contains(&other.0),
            _ => true,
        })
    }
}

#[cfg(test)]
thread_local! { pub(super) static QUOTES: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }

// A Standings snapshot lasts one decision. The same cell may be reached
// through multiple fields or a chain of shared prerequisites. A local object
// number only denotes the same bytes under the same source listing.
struct Missing<'a> {
    slots: &'a Slots,
    view: &'a dyn Standings,
    sets: smallvec::SmallVec<[(Arc<dyn AnyCell>,usize,Range<usize>);4]>,
    spans: Vec<Span>,
}

impl<'a> Missing<'a> {
    fn new(slots:&'a Slots, view:&'a dyn Standings) -> Self {
        Self { slots, view, sets: Default::default(), spans: vec![] }
    }

    fn cell(&mut self, at:&Frame, cell:&Arc<dyn AnyCell>) -> Range<usize> {
        if !self.slots.outstanding(cell,self.view) { return 0..0 }
        self.inputs(self.slots.home(at,cell),cell)
    }

    fn inputs(&mut self, at:&Frame, cell:&Arc<dyn AnyCell>) -> Range<usize> {
        let needs = self.slots.inputs(cell);
        if needs.is_empty() { return 0..0 }
        let listing = at.sources.0.as_ref().map_or(0,|s| Arc::as_ptr(s) as usize);
        if let Some(i) = self.sets.iter().position(|(other,source,_)| {
            if *source != listing { return false }
            if Arc::ptr_eq(other,cell) { return true }
            let inputs = self.slots.inputs(other);
            inputs.len() == needs.len() && inputs.iter().zip(needs).all(|pair| match pair {
                (Need::Value(a),Need::Value(b)) => Arc::ptr_eq(a,b),
                (Need::Bytes(a),Need::Bytes(b)) => a == b,
                _ => false,
            })
        }) { return self.sets[i].2.clone() }
        #[cfg(test)]
        work::count(|t| t.unpaid += 1);
        let start = self.spans.len();
        for need in needs {
            match need {
                Need::Value(c) => {
                    let end = self.spans.len();
                    let range = self.cell(at,c);
                    if range.start < end && !range.is_empty() { self.spans.extend_from_within(range); }
                }
                Need::Bytes(b) => self.slots.quote(at,*b,&mut self.spans),
            }
        }
        let range = start..self.spans.len();
        self.sets.push((cell.clone(),listing,range.clone()));
        range
    }

    fn demand(&mut self, col:&Placed<false>, take:&dyn Fn(&Placed<false>)->bool, spans:&mut Vec<Span>) {
        #[cfg(any(test, feature = "planner-work"))]
        crate::lattice::work::count(|t| t.visits += 1);
        if !take(col) || self.slots.opened(&col.at) { return }
        let (direct,shared) = col.price.get_or_init(|| {
            #[cfg(test)]
            QUOTES.set(QUOTES.get()+1);
            let mut direct = vec![];
            let mut shared = vec![];
            match col.plan.shape() {
                Shape::Dict { values,.. } => shared.push(values.entries().erase()),
                Shape::Packed(c) | Shape::Unopened(c) => shared.push(c.erase()),
                Shape::Leaf(leaf) => {
                    let inputs = self.slots.open_inputs(&col.at);
                    let likely = leaf.likely.iter().filter(|_| inputs.is_none());
                    for need in inputs.unwrap_or(leaf.inputs()).iter().chain(likely) {
                        match need {
                            Need::Bytes(b) => self.slots.quote(&col.at,*b,&mut direct),
                            Need::Value(c) => shared.push(c.clone()),
                        }
                    }
                }
                _ => {}
            }
            (direct,shared)
        });
        spans.extend_from_slice(direct);
        for c in shared {
            let range = self.cell(&col.at,c);
            spans.extend_from_slice(&self.spans[range]);
        }
        for (_,child) in &col.children { self.demand(child,take,spans); }
    }

}

impl Lattice {
    // Waiting buys the chance of avoiding the code bytes. A surviving
    // group pays another exposed trip. Only an actual entry predicate
    // can earn that saving, never a projection or a grouped argument.
    pub(super) fn wait_for_entries(&self, offers:&[Candidate], dict:&Placed<false>, codes:&Placed<false>,
        test:Option<ConditionId>, slots:&Slots, view:&dyn Standings) -> bool {
        let Some(id) = test else { return false };
        let Some(offer) = offers.iter().find(|s| s.dict.is_some() && s.targets.contains(&id)
            && s.dependencies[0].0.own == dict.at.own) else { return false };
        let (_,field,cell,_) = &*offer.dependencies[0];
        let mut spans = vec![];
        let mut missing = Missing::new(slots,view);
        missing.demand(codes,&|_| true,&mut spans);
        if spans.is_empty() { return true }
        let n = spans.len();
        let entries = missing.inputs(&dict.at,cell);
        spans.extend_from_slice(&missing.spans[entries]);
        if n == spans.len() { return true }
        let (_,saved) = self.ledger.quote(Goal::Test(id),self.query.conditions.get(id).generation(),field,Kind::Dictionary,dict.at.own);
        if saved == 0. { return false }
        view.prepare(&spans);
        let link = view.link();
        let extra = (view.cost(&spans) - view.cost(&spans[n..])).max(0) as f64;
        saved * extra > (1.-saved) * link.latency_ns as f64 * link.bytes_per_s as f64 / 1e9
    }

    // An entry test replaces row tests but still has to look up the codes.
    pub fn share(rows: u64, entries: u64, test_ns: f64, gather_ns: f64) -> bool {
        entries <= rows && (rows-entries) as f64 * test_ns > rows as f64 * gather_ns
    }

    pub(super) fn collect<const R: bool>(&self, at: &Frame, plan: &Arc<Plan<R>>, column: Option<&Path>, out: &mut Vec<Candidate>) {
        if let Some(path) = column && at.reach.is_none() && !path.is_empty()
            && !plan.dtype().is_nullable() && (!plan.evidence().is_empty() || matches!(plan.shape(),Shape::Dict { .. }))
            && self.query.columns.iter().any(|f| f.path == *path && f.dtype.is_nullable()) {
            return
        }
        if self.paths.is_empty() && self.guards.is_empty() && self.direct()
            && column.is_none_or(|p| !p.is_empty()) { return }
        // A field below an element edge has ordinals relative to the
        // element. It cannot match a condition bound to the root schema.
        if let Some(field) = column && (field.is_empty() || at.reach.is_some()) {
            for (kind,cell) in plan.zone_cells(&[],false) {
                out.push(Candidate::offer(at,field,cell,kind,vec![],None));
            }
            return
        }
        if let Some(path) = column && let Some(cell) = plan.refinement()
            && !matches!(plan.shape(),Shape::Unopened(_)) {
            let targets = self.query.conditions.iter().filter(|c| !c.is_advice() &&
                c.fields().any(|p| p.starts_with(path))).map(|c| c.id()).collect::<Vec<_>>();
            if !targets.is_empty() && !path.is_empty() {
                out.push(Candidate::offer(at,path,cell.erase(),Kind::Refinement,targets,None));
            }
        }
        if plan.evidence().is_empty() && !matches!(plan.shape(),Shape::Dict { .. }) { return }
        if let Shape::Dict { codes,values } = plan.shape() && let Some(field) = column
            && (values.dtype().is_nullable() || !self.flags_only(None,field)) && self.output_expr(field).is_some() {
            out.push(Candidate::offer(at,field,values.entries().erase(),Kind::Dictionary,
                vec![],Some((codes.clone(),values.clone()))));
        }
        for (field,ids) in &self.paths {
            if column.is_some_and(|p| !field.starts_with(p)) { continue }
            for (kind,cell) in plan.zone_cells(&field[column.map_or(0,|p| p.len())..],
                ids.iter().any(|&id| self.query.conditions.get(id).membership().is_some())) {
                if out.iter().any(|s| s.span == at.rows && s.dependencies.iter().any(|d| &d.1 == field && Arc::ptr_eq(&d.2,&cell))) { continue }
                out.push(Candidate::offer(at,field,cell,kind,ids.to_vec(),None));
            }
            // Values are evidence of this occurrence, even inside a
            // concat. Codes have their own domain and are never a premise.
            if let Shape::Dict { codes, values } = plan.shape() && column == Some(field) {
                for &id in ids {
                    let c = self.query.conditions.get(id);
                    if !values.dtype().is_nullable() && self.flags_only(Some(id),field) { continue }
                    if c.is_advice() || c.decided_by() != Some(field)
                        || self.entries[id.0 as usize].is_none() { continue }
                    out.push(Candidate::offer(at,field,values.entries().erase(),Kind::Dictionary,
                        vec![id],Some((codes.clone(),values.clone()))));
                }
            }
        }
    }

    pub(super) fn output_expr(&self,field:&Path) -> Option<vortex_array::expr::BoundExpression> {
        if self.query.aggregate().is_some() || self.direct() || field.len()!=1 { return None }
        let (_,Output::Project(expr)) = self.query.projection.as_ref()? else { return None };
        let (i,expr) = DictPushdownCompiler::rewrite_single_column(expr)?;
        (i == field[0] && !expr.is_root() && DictPushdownCompiler::is_infallible_expr(&expr)).then_some(expr)
    }

    pub(super) fn entry_expr(c:&crate::condition::Condition) -> Option<vortex_array::expr::BoundExpression> {
        let mut e = c.expr().clone();
        for field in c.decided_by()?.iter() {
            let (i,next) = DictPushdownCompiler::rewrite_single_column(&e)?;
            if *field != i { return None }
            e = next;
        }
        Some(e)
    }

    // Derive only the obligations that can be discharged at this node.
    pub(super) fn choose(&self, f:&Facts, span:Range<u64>, reduction:Option<&(&Output,Candidate)>,
                         view:&dyn Standings) -> (Candidate,bool) {
        let group = f.path.last().unwrap();
        let fields = matches!(group.plan.shape(),Shape::Struct { .. });
        let mut exact = smallvec::SmallVec::<[Candidate; 2]>::new();
        let live = f.rows.selected_in(span.clone(),None).len();
        for (i,g) in f.path.iter().enumerate() {
            if !g.pending.overlaps_range(span.clone()) { continue }
            let mut step = Candidate::new(Goal::Visible(i),span.clone());
            step.tested = live;
            exact.push(step);
        }
        f.rows.guards(span.clone(),&self.query.conditions,|guards,_| {
            for &(id,n) in guards {
                let mut step = Candidate::new(Goal::Test(id),span.clone());
                step.tested = n;
                exact.push(step);
            }
        });
        let output = exact.is_empty();
        let emit = || Candidate::new(if reduction.is_some() { Goal::Reduce(0) } else { Goal::Emit(0) },span.clone());
        if f.sources.is_empty() {
            if output { return (emit(),false) }
            if exact.len() == 1 { return (exact.pop().unwrap(),false) }
        }
        if output && reduction.is_none() && self.direct() && self.order.is_none()
            && !self.query.conditions.iter().any(|c| c.is_advice() && c.is_usable()) {
            return (emit(),false)
        }
        if output {
            for (i,field) in self.query.columns[..self.query.projected].iter().enumerate() {
                if reduction.is_some_and(|(agg,r)| !agg.needed(r,&field.path)) { continue }
                let goal = if reduction.is_some() { Goal::Reduce(i) } else { Goal::Emit(i) };
                let mut step = Candidate::new(goal,span.clone());
                step.tested = live;
                exact.push(step);
            }
        }
        let overlap = |s:&Range<u64>| s.start.max(span.start)..s.end.min(span.end);
        // Establish actual competition before walking or quoting any exact inputs.
        let mut missing = Missing::new(&f.slots,view);
        let mut active = smallvec::SmallVec::<[_;4]>::new();
        for source in f.sources.iter() {
            let (at,field,cell,_) = &*source.dependencies[0];
            let rows = overlap(&source.span);
            if rows.is_empty() || (rows != span && !f.rows.overlaps(&rows)) || live == 0 { continue }
            // A dictionary competes only after its cardinality is known.
            // Avoid building and cloning a purchase just to discard it.
            let entries = if let Some((_,values)) = &source.dict {
                let Some(n) = f.slots.entries(values) else { continue };
                Some(n)
            } else { None };
            let zones = matches!(source.kind,Some(Kind::TreeZones | Kind::ColumnZones));
            let mut targets = smallvec::SmallVec::<[Goal;1]>::new();
            if zones && self.order.as_ref().is_some_and(|(p,_)| field == p) && (source.goal == Goal::Rank || cell.ready().is_some()) {
                targets.push(Goal::Rank);
            }
            for &id in &source.targets {
                let c = self.query.conditions.get(id);
                if source.kind == Some(Kind::Membership) && c.membership().is_none() { continue }
                if !c.is_usable() || !f.rows.relevant(rows.clone(),c,field) { continue }
                if source.kind == Some(Kind::Refinement) && (f.slots.decoded(&at.own,view)
                    || f.rows.undecided(source.span.clone(),id) == source.span.end-source.span.start) { continue }
                targets.push(if c.is_advice() { Goal::Advice(id) } else { Goal::Test(id) });
            }
            if output && source.dict.is_some() && source.targets.is_empty()
                && let Some(i) = self.query.columns[..self.query.projected].iter().position(|f| f.path == *field) {
                targets.push(Goal::Emit(i));
            }
            if zones {
                for step in &exact {
                    match step.goal {
                        Goal::Visible(i) if field.is_empty() && f.path[i].children[0].1.contains(&at.own) => targets.push(step.goal),
                        Goal::Reduce(i) if self.query.columns[i].path == *field &&
                            reduction.is_some_and(|(agg,r)| {
                                if r.goal != Goal::Groups { return agg.uses_table(field) }
                                // Until every key is constant, a measure's zones
                                // alone cannot replace a grouped reduction.
                                let Output::Aggregate { key_fields,.. } = agg else { return false };
                                field.len() == 1 && key_fields.contains(&Some(field[0]))
                            }) => targets.push(step.goal),
                        _ => {}
                    }
                }
            }
            for goal in targets { active.push((goal,Some(source),entries)); }
        }

        // Joint evidence has its own trial and return. Group in declaration
        // order before discarding spent offers. Only a possible partner can
        // require an input walk before the return is known.
        let mut options = smallvec::SmallVec::<[Candidate;1]>::new();
        for i in 0..active.len() {
            let (goal,Some(source),entries) = active[i] else { continue };
            let (at,field,cell,_) = &*source.dependencies[0];
            let mut kind = source.kind.unwrap();
            let mut inputs = None;
            let mut partners = smallvec::SmallVec::<[&Candidate;1]>::new();
            if matches!(kind,Kind::TreeZones | Kind::ColumnZones) {
                for (other,partner,_) in &mut active[i+1..] {
                    let Some(next) = *partner else { continue };
                    if *other != goal || at.rows != next.span ||
                        !matches!(next.kind,Some(Kind::TreeZones | Kind::ColumnZones)) { continue }
                    let range = inputs.get_or_insert_with(|| missing.cell(at,cell));
                    let (frame,_,value,_) = &*next.dependencies[0];
                    let same = if range.start == range.end {
                        f.slots.paid(frame,value,view)
                    } else {
                        let second = missing.cell(frame,value);
                        missing.spans[range.clone()] == missing.spans[second]
                    };
                    if same {
                        partners.push(next);
                        *partner = None;
                        kind = Kind::Joint;
                    }
                }
            }
            let generation = match goal {
                Goal::Advice(id) | Goal::Test(id) => self.query.conditions.get(id).generation(),
                _ => source.generation,
            };
            let (reject,empty) = self.ledger.quote(goal,generation,field,kind,at.own);
            if reject == 0. && empty == 0. && !matches!(kind,Kind::Refinement | Kind::Dictionary) { continue }
            let rows = overlap(&source.span);
            let tested = match goal {
                Goal::Advice(id) | Goal::Test(id) => f.rows.undecided(rows.clone(),id),
                _ if rows == span => live,
                _ => f.rows.count(rows.clone()),
            };
            let mut cpu = 0.;
            if let Some(entries) = entries {
                let future = match goal {
                    Goal::Test(id) => f.rows.undecided(at.rows.clone(),id),
                    Goal::Emit(_) => f.rows.count(at.rows.clone()).min(f.remaining()),
                    _ => continue,
                };
                let rate = self.ledger.filter(goal,generation).0.unwrap_or(3.);
                if !Self::share(future,entries,rate,1.) { continue }
                cpu = (entries as f64 * rate + future as f64) * tested as f64 / future as f64;
            }
            let mut step = source.clone();
            step.goal = goal;
            step.span = rows;
            step.kind = Some(kind);
            step.generation = generation;
            step.tested = tested;
            step.reject = reject;
            step.empty = empty;
            step.cpu += cpu;
            if kind == Kind::Refinement && let Goal::Test(id) = goal {
                step.empty = 1. - f.rows.undecided(at.rows.clone(),id) as f64 / (at.rows.end-at.rows.start) as f64;
            }
            for partner in partners {
                step.dependencies.extend_from_slice(&partner.dependencies);
                step.targets.extend_from_slice(&partner.targets);
            }
            let range = inputs.unwrap_or_else(|| missing.cell(at,cell));
            step.spans.extend_from_slice(&missing.spans[range]);
            options.push(step);
        }
        if options.is_empty() {
            if output { return (emit(),false) }
            let mut legal = exact.iter().enumerate().filter(|(_,s)| s.legal(self,&exact,None));
            if let Some((i,_)) = legal.next() && legal.next().is_none() { return (exact.swap_remove(i),false) }
        }
        for step in &mut exact {
            let (rate,reject,empty) = self.ledger.filter(step.goal,0);
            let mut unit = 3.;
            if !output { step.reject = reject; step.empty = empty; }
            match step.goal {
                Goal::Visible(i) => {
                    let g = &f.path[i];
                    missing.demand(&g.children[0].1,&|col| g.pending.overlaps_range(overlap(&col.at.rows)),
                        &mut step.spans);
                }
                Goal::Test(id) => {
                    let c = self.query.conditions.get(id);
                    unit *= c.fields().len().max(1) as f64;
                    for path in c.fields().filter(|_| fields) {
                        missing.demand(group.column(path[0].0),&|col| {
                            let rows = overlap(&col.at.rows);
                            !rows.is_empty() && f.rows.lacks(rows,&id) && col.path.as_ref()
                                .is_none_or(|p| p.starts_with(path) || path.starts_with(p))
                        },&mut step.spans);
                    }
                }
                Goal::Emit(i) | Goal::Reduce(i) if fields => {
                    let path = &self.query.columns[i].path;
                    missing.demand(group.column(path[0].0),&|col| !overlap(&col.at.rows).is_empty()
                        && col.path.as_ref().is_none_or(|p| path.starts_with(p) || p.starts_with(path)),&mut step.spans);
                }
                _ => {}
            }
            step.cpu = rate.unwrap_or(unit) * step.tested as f64;
        }
        let later = |id,end| if end <= group.at.rows.end && end > span.end {
            f.rows.undecided(span.end..end,id)
        } else { 0 };
        self.price(exact,options,live,output.then_some(&emit),later,view)
    }

    // Both domains use the same ordering, marginal byte quotes and
    // expected savings. Only root output has a combined emit alternative.
    fn price(&self,mut exact:smallvec::SmallVec<[Candidate;2]>,options:smallvec::SmallVec<[Candidate;1]>,live:u64,
             emit:Option<&dyn Fn()->Candidate>,later:impl Fn(ConditionId,u64)->u64,view:&dyn Standings) -> (Candidate,bool) {
        let output = emit.is_some();
        #[cfg(any(test, feature = "planner-work"))]
        work::count(|t| t.offers += exact.len() + options.len());
        let demands = exact.iter().chain(&options).flat_map(|s| s.spans.iter().cloned())
            .collect::<smallvec::SmallVec<[_;4]>>();
        let estimate = if demands.is_empty() {
            scandal_next_core::Estimate { latency_ns:0, bytes_per_s:0 }
        } else {
            view.prepare(&demands);
            view.link()
        };
        let link = Link {latency:estimate.latency_ns,bandwidth:estimate.bytes_per_s as f64/1e9,consumption:1.};
        // Even erasing *all* remaining work cannot repay a quote if
        // the sum of unjoined reads and exact CPU is below its cost.
        // Keep resident proofs and rank decisions independent of the link.
        if !output && options.iter().all(|s| !s.spans.is_empty()) {
            let ceiling = exact.iter().map(|s| s.cpu + s.spans.iter().map(|b| {
                link.time(b.len() as usize, b.len() as f64 * 0.5, true)
            }).sum::<f64>()).sum::<f64>();
            if ceiling < 100. && exact.iter().any(|s| !s.spans.is_empty())
                && let Some(i) = exact.iter().position(|s| s.legal(self,&exact,None)) {
                return (exact.swap_remove(i),false)
            }
        }
        // Standings is a snapshot for this call. A later Made can change
        // both paid extents and exposed delay.
        let quotes = RefCell::new(FxHashMap::default());
        let bytes = |spans:&[Span]| {
            if spans.is_empty() { return 0 }
            let mut key = spans.to_vec();
            key.sort_unstable_by_key(|s| (s.source,s.bytes.start,s.bytes.end));
            key.dedup();
            if let Some(&cost) = quotes.borrow().get(&key) { return cost }
            #[cfg(any(test, feature = "planner-work"))]
            work::count(|t| t.prices += 1);
            let cost = view.cost(spans).max(0) as usize;
            quotes.borrow_mut().insert(key,cost);
            cost
        };
        let read = |n:usize| link.time(n,n as f64 * 0.5,true);
        let union = |steps:&[&Candidate]| steps.iter().flat_map(|s| s.spans.iter().cloned()).collect::<Vec<_>>();
        // Price a legal prefix against the actual union of earlier inputs.
        // An empty batch erases a later transfer. Partial rejection saves CPU.
        let cost = |s:&Candidate, paid:&[&Candidate]| {
            let mut spans = union(paid);
            let before = bytes(&spans);
            spans.extend_from_slice(&s.spans);
            let additional = bytes(&spans).saturating_sub(before);
            let mut io = read(additional);
            let mut cpu = s.cpu;
            for p in paid { io *= 1.-p.empty; cpu *= 1.-p.reject; }
            io+cpu
        };
        let all = union(&exact.iter().collect::<Vec<_>>());
        let total = bytes(&all);
        let mut best = f64::INFINITY;
        let mut index = 0;
        // All projected fields feed the same emit. There is no second
        // ordering decision between arguments of that recipe.
        if output { best = read(total) + exact.iter().map(|s| s.cpu).sum::<f64>(); }
        for (i,a) in exact.iter().enumerate().filter(|(_,s)| !output && s.legal(self,&exact,None)) {
            let rest = || exact.iter().filter(|b| b.goal != a.goal);
            let next = rest().filter(|b| b.legal(self,&exact,Some(a.goal))).map(|b| {
                cost(b,&[a]) + rest().filter(|c| c.goal != b.goal).map(|c| cost(c,&[a,b])).sum::<f64>()
            }).reduce(f64::min).unwrap_or(0.);
            let price = cost(a,&[]) + next;
            if price < best || price == best && cost(a,&[]) < cost(&exact[index],&[]) { index = i; best = price; }
        }

        let mut winner = None;
        let mut gain = 0.;
        for mut step in options {
            let kind = step.kind.unwrap();
            let (mut fraction,mut full) = (step.reject,step.empty);
            let affects = |s:&Candidate| s.goal == step.goal || matches!(step.goal,Goal::Advice(_))
                || matches!(s.goal,Goal::Test(id) if step.targets.contains(&id));
            let rest = union(&exact.iter().filter(|s| !affects(s)).collect::<Vec<_>>());
            let freed = total.saturating_sub(bytes(&rest));
            let mut wave = all.clone();
            wave.extend_from_slice(&step.spans);
            let added = bytes(&wave).saturating_sub(total);
            step.cpu += bytes(&step.spans) as f64 / 16.;
            if kind == Kind::Refinement {
                if !matches!(step.goal,Goal::Test(_)) { continue }
                full = step.empty;
                fraction = 0.;
            }
            if step.dict.is_some() {
                fraction = 1.;
                if matches!(step.goal,Goal::Emit(_)) { full = 0.; }
            }
            let mut saved = 0.;
            let mut complete = true;
            for s in exact.iter().filter(|s| affects(s)) {
                if step.tested < s.tested { complete = false; }
                saved += s.cpu * fraction * (step.tested as f64/s.tested.max(1) as f64).min(1.);
            }
            if complete { saved += read(freed) * full; }
            // Advice purchased once can save later independent projections
            // across the same table. Estimate those at this piece's density.
            if output && complete && let Goal::Advice(id) = step.goal && step.tested > 0 {
                saved *= 1. + later(id,step.dependencies[0].0.rows.end) as f64 / step.tested as f64;
            }
            // Ordering alone can use already materialized bounds, never buy a read.
            if step.goal == Goal::Rank {
                let cost = if best.is_finite() { best } else { live as f64 * 3. };
                saved = cost * fraction * step.tested as f64 / live.max(1) as f64;
            }
            let price = link.time(added,step.cpu,true);
            // A different first obligation can erase even a profitable
            // purchase. Compare the saving with the same purchase after it.
            let deferred = exact.get(index).filter(|a| !output && !affects(a)).map_or(0.,|a| {
                let io = if complete { read(freed)*full } else { 0. };
                (saved-io)*a.reject + io*a.empty
            });
            let net = saved - price - deferred;
            if net > gain {
                gain = net;
                winner = Some(step);
            }
        }
        (winner.unwrap_or_else(|| if let Some(emit) = emit { emit() } else { exact.swap_remove(index) }),true)
    }
}

impl slots::Layout<'_> {
    pub(super) fn element_goal(&self,col:&Placed<false>,open:&RowSet,mut options:Vec<Candidate>) -> Option<Candidate> {
        let view = self.view?;
        let mut missing = Missing::new(self.slots,view);
        options.retain_mut(|step| {
            step.tested = open.intersect(&RowSet::from_range(step.span.clone())).len();
            if step.tested == 0 { return false }
            let (at,_,cell,_) = &*step.dependencies[0];
            if let Some((_,values)) = &step.dict {
                let Some(entries) = self.slots.entries(values) else { return false };
                let rate = self.l.ledger.filter(Goal::Elements,0).0.unwrap_or(3.);
                if !Lattice::share(step.tested,entries,rate,1.) { return false }
                step.cpu = entries as f64 * rate + step.tested as f64;
            }
            (step.reject,step.empty) = self.l.ledger.quote(step.goal,step.generation,&step.dependencies[0].1,step.kind.unwrap(),at.own);
            let range = missing.inputs(self.slots.home(at,cell),cell);
            step.spans.extend_from_slice(&missing.spans[range]);
            true
        });
        if options.is_empty() { return None }
        let mut exact = Candidate::new(Goal::Elements,col.at.rows.clone());
        exact.tested = open.len();
        exact.cpu = self.l.ledger.filter(exact.goal,0).0.unwrap_or(3.) * exact.tested as f64;
        missing.demand(col,&|p| open.overlaps_range(p.at.rows.clone()),&mut exact.spans);
        let (step,_) = self.l.price(smallvec::smallvec![exact],smallvec::SmallVec::from_vec(options),open.len(),None,|_,_| 0,view);
        step.kind.map(|_| step)
    }
}
