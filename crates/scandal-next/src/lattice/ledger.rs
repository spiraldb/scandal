//! Compare continuations and offers on the same snapshot of the core.
use super::*;
use crate::fields::Path;
use crate::ledger::Kind;
use crate::plan::{AnyCell, ColumnPlan, Need, Shape};
use crate::policy::Link;
use scandal_next_core::seam::Span;

#[derive(Clone)]
pub(super) struct Map {
    pub at: Place,
    pub field: Path,
    pub cell: Arc<dyn AnyCell>,
    pub kind: Kind,
    pub targets: Vec<ConditionId>,
    pub dict: Option<(Arc<ColumnPlan>, Arc<ColumnPlan>)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Goal {
    Visible(usize), Test(ConditionId), Advice(ConditionId), Rank,
    Reduce(usize), Emit(usize), Describe, Field(Decl), Open(Decl), Entries,
}

impl From<ConditionId> for Goal {
    fn from(id:ConditionId) -> Self { Self::Test(id) }
}

pub(super) struct Candidate {
    pub goal: Goal,
    pub span: Range<u64>,
    pub maps: Vec<Map>,
    pub generation: u64,
    pub tested: u64,
    pub under: Rows,
    pub parts: Vec<Id>,
    pub spans: Vec<Span>,
    cpu: f64,
    reject: f64,
    empty: f64,
}

impl Candidate {
    pub fn new(goal:Goal, span:Range<u64>) -> Self {
        Self {goal,span,maps:vec![],generation:0,tested:0,under:Rows::empty(),parts:vec![],
            spans:vec![],cpu:0.,reject:0.,empty:0.}
    }

    pub fn output(&self) -> bool {
        self.maps.is_empty() && matches!(self.goal,Goal::Reduce(_) | Goal::Emit(_))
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

impl Slots {
    fn unpaid(&self, at:&Place, needs: &[Need], spans: &mut Vec<Span>, view: &dyn Standings) {
        for need in needs {
            match need {
                Need::Value(c) if self.outstanding(c,view) => self.unpaid(self.home(at,c),self.inputs(c),spans,view),
                Need::Value(_) => {}
                Need::Bytes(b) => self.quote(at,*b,spans),
            }
        }
    }

    fn demand(&self, col:&region::Column, take:&dyn Fn(&region::Column)->bool, spans:&mut Vec<Span>, view:&dyn Standings) {
        if !take(col) || self.opened(&col.at) { return }
        let (direct,shared) = col.price.get_or_init(|| {
            #[cfg(test)]
            QUOTES.set(QUOTES.get()+1);
            let mut direct = vec![];
            let mut shared = vec![];
            match col.plan.shape() {
                Shape::Dict { values,.. } => shared.push(values.entries().erase()),
                Shape::Packed(c) | Shape::Unopened(c) => shared.push(c.erase()),
                Shape::Leaf(leaf) => {
                    let inputs = self.open_inputs(&col.at);
                    let likely = leaf.likely.iter().filter(|_| inputs.is_none());
                    for need in inputs.unwrap_or(leaf.inputs()).iter().chain(likely) {
                        match need {
                            Need::Bytes(b) => self.quote(&col.at,*b,&mut direct),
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
            if self.outstanding(c,view) { self.unpaid(self.home(&col.at,c),self.inputs(c),spans,view); }
        }
        for (_,child) in &col.pages { self.demand(child,take,spans,view); }
    }

}

impl Lattice {
    // An entry test replaces row tests but still has to look up the codes.
    pub fn share(rows: u64, entries: u64, test_ns: f64, gather_ns: f64) -> bool {
        entries <= rows && (rows-entries) as f64 * test_ns > rows as f64 * gather_ns
    }

    /// A list selection pays per parent, while whole decoding pays per
    /// element. Use measured codec and mapping costs, without a fixed density.
    pub fn select_elements(parents: u64, selected: u64, elements: u64, wanted: u64, decode_ns: f64, select_ns: f64) -> bool {
        selected < parents && elements.saturating_sub(wanted) as f64 * decode_ns > selected as f64 * select_ns
    }

    pub(super) fn collect<const R: bool>(&self, at: &Place, plan: &Arc<Plan<R>>, column: Option<&Path>, out: &mut Vec<Map>) {
        if let Some(path) = column && let Some(cell) = plan.refinement()
            && !matches!(plan.shape(),Shape::Unopened(_)) {
            let targets = self.query.conditions.iter().filter(|c| !c.is_advice() &&
                c.fields().any(|p| p.starts_with(path))).map(|c| c.id()).collect::<Vec<_>>();
            if !targets.is_empty() && !path.is_empty() {
                out.push(Map { at:at.clone(),field:path.clone(),cell:cell.erase(),targets,kind:Kind::Refinement,dict:None });
            }
        }
        if plan.evidence().is_empty() && !matches!(plan.shape(),Shape::Dict { .. }) { return }
        if let Some(field) = column.filter(|p| p.is_empty()) {
            for cell in plan.zone_cells(&[]) {
                out.push(Map { at:at.clone(), field:field.clone(), cell, kind:Kind::ColumnZones, targets:vec![], dict:None });
            }
            return
        }
        if let Shape::Dict { codes,values } = plan.shape() && let Some(field) = column
            && self.output_expr(field).is_some() {
            out.push(Map {at:at.clone(),field:field.clone(),cell:values.entries().erase(),
                targets:vec![],kind:Kind::Dictionary,dict:Some((codes.clone(),values.clone()))});
        }
        for (field,ids) in &self.paths {
            if column.is_some_and(|p| !field.starts_with(p)) { continue }
            for cell in plan.zone_cells(&field[column.map_or(0,|p| p.len())..]) {
                if out.iter().any(|s| s.field == *field && s.at.rows == at.rows && Arc::ptr_eq(&s.cell,&cell)) { continue }
                out.push(Map { at: at.clone(), cell, field: field.clone(), targets: ids.to_vec(),
                    kind: if R { Kind::TreeZones } else { Kind::ColumnZones }, dict: None });
            }
            // Values are evidence of this occurrence, even inside a
            // concat. Codes have their own domain and are never a premise.
            if let Shape::Dict { codes, values } = plan.shape() && column == Some(field) {
                for &id in ids {
                    let c = self.query.conditions.get(id);
                    if c.is_advice() || c.decided_by() != Some(field)
                        || Self::entry_expr(c).is_none() { continue }
                    out.push(Map { at: at.clone(), field: field.clone(), cell: values.entries().erase(),
                        targets: vec![id], kind: Kind::Dictionary, dict: Some((codes.clone(), values.clone())) });
                }
            }
        }
    }

    pub(super) fn output_expr(&self,field:&Path) -> Option<vortex_array::expr::BoundExpression> {
        if self.aggregate.is_some() || self.direct() || field.len()!=1 { return None }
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

    pub(super) fn worth_cut(&self, saved:u64, cuts:u64) -> bool {
        // Keep a kernel batch's worth of work per extra group table.
        let (unit,_,_) = self.ledger.filter(Goal::Reduce(0),0);
        let unit = unit.unwrap_or(3.);
        saved as f64 * unit > cuts as f64 * crate::policy::BATCH_ROWS as f64 * 3.
    }

    // Derive only the obligations that can be discharged at this node.
    pub(super) fn choose(&self, f:&Facts, span:Range<u64>, reduction:Option<&(&aggregate::Aggregate,aggregate::Reduction)>,
                         view:&dyn Standings) -> Candidate {
        let group = f.path.last().unwrap();
        let fields = matches!(group.plan.shape(),Shape::Struct { .. });
        let mut exact = vec![];
        let live = f.rows.count(span.clone());
        for (i,g) in f.path.iter().enumerate() {
            if !g.pending.overlaps_range(span.clone()) { continue }
            let mut step = Candidate::new(Goal::Visible(i),span.clone());
            step.tested = live;
            exact.push(step);
        }
        for c in self.query.conditions.iter().filter(|c| !c.is_advice()) {
            let n = f.rows.undecided(span.clone(),c.id());
            if n > 0 {
                let mut step = Candidate::new(Goal::Test(c.id()),span.clone());
                step.tested = n;
                exact.push(step);
            }
        }
        let output = exact.is_empty();
        let emit = || Candidate::new(if reduction.is_some() { Goal::Reduce(0) } else { Goal::Emit(0) },span.clone());
        // No marginal price can change a forced move.
        if f.sources.iter().all(|s| s.kind == Kind::Refinement && s.targets.iter().all(|id|
            f.rows.undecided(s.at.rows.clone(),*id) == s.at.rows.end-s.at.rows.start)) {
            if output { return emit() }
            if exact.len() == 1 { return exact.pop().unwrap() }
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
        for step in &mut exact {
            let (rate,reject,empty) = self.ledger.filter(step.goal,0);
            let mut unit = 3.;
            if !output { step.reject = reject; step.empty = empty; }
            match step.goal {
                Goal::Visible(i) => {
                    let g = &f.path[i];
                    f.slots.demand(&g.columns[0].1,&|col| g.pending.overlaps_range(overlap(&col.at.rows)),
                        &mut step.spans,view);
                }
                Goal::Test(id) => {
                    let c = self.query.conditions.get(id);
                    unit *= c.fields().len().max(1) as f64;
                    for path in c.fields().filter(|_| fields) {
                        f.slots.demand(group.column(path[0].0),&|col| {
                            let rows = overlap(&col.at.rows);
                            !rows.is_empty() && f.rows.lacks(rows,&id) && col.path.as_ref()
                                .is_none_or(|p| p.starts_with(path) || path.starts_with(p))
                        },&mut step.spans,view);
                    }
                }
                Goal::Emit(i) | Goal::Reduce(i) if fields => {
                    let path = &self.query.columns[i].path;
                    f.slots.demand(group.column(path[0].0),&|col| !overlap(&col.at.rows).is_empty()
                        && col.path.as_ref().is_none_or(|p| path.starts_with(p) || p.starts_with(path)),&mut step.spans,view);
                }
                _ => {}
            }
            step.cpu = rate.unwrap_or(unit) * step.tested as f64;
        }
        let estimate = view.link();
        let link = Link {latency:estimate.latency_ns,bandwidth:estimate.bytes_per_s as f64/1e9,consumption:1.};
        let bytes = |spans:&[Span]| view.cost(spans).max(0) as usize;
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
        for (i,a) in exact.iter().enumerate().filter(|(_,s)| s.legal(self,&exact,None)) {
            let rest = || exact.iter().filter(|b| b.goal != a.goal);
            let next = rest().filter(|b| b.legal(self,&exact,Some(a.goal))).map(|b| {
                cost(b,&[a]) + rest().filter(|c| c.goal != b.goal).map(|c| cost(c,&[a,b])).sum::<f64>()
            }).reduce(f64::min).unwrap_or(0.);
            let price = cost(a,&[]) + next;
            if price < best || price == best && cost(a,&[]) < cost(&exact[index],&[]) { index = i; best = price; }
            if output { break }
        }

        let mut options:Vec<Candidate> = vec![];
        for m in &f.sources {
            let rows = overlap(&m.at.rows);
            if rows.is_empty() || !f.rows.overlaps(&rows) { continue }
            let mut inputs = vec![];
            f.slots.unpaid(&m.at,&[Need::Value(m.cell.clone())],&mut inputs,view);
            let zones = matches!(m.kind,Kind::TreeZones | Kind::ColumnZones);
            if zones && self.order.as_ref().is_some_and(|(p,_)| m.field == *p) && m.cell.ready().is_some() {
                let mut rank = Candidate::new(Goal::Rank,rows.clone());
                rank.maps.push(m.clone());
                rank.tested = f.rows.count(rows.clone());
                options.push(rank);
            }
            let mut targets = vec![];
            for &id in &m.targets {
                let c = self.query.conditions.get(id);
                if !c.is_usable() || !f.rows.relevant(rows.clone(),c,&m.field) { continue }
                if m.kind == Kind::Refinement && f.slots.decoded(&m.at.own,view) { continue }
                targets.push(if c.is_advice() { Goal::Advice(id) } else { Goal::Test(id) });
            }
            if output && m.dict.is_some() && m.targets.is_empty()
                && let Some(i) = self.query.columns[..self.query.projected].iter().position(|f| f.path == m.field) {
                targets.push(Goal::Emit(i));
            }
            if zones {
                for step in &exact {
                    match step.goal {
                        Goal::Visible(i) if m.field.is_empty() && f.path[i].columns[0].1.contains(&m.at.own) => targets.push(step.goal),
                        Goal::Reduce(i) if self.query.columns[i].path == m.field &&
                            reduction.is_some_and(|(agg,_)| agg.uses_table(&m.field)) => targets.push(step.goal),
                        _ => {}
                    }
                }
            }
            for goal in targets {
                if zones && let Some(step) = options.iter_mut().find(|s| s.goal == goal && s.maps[0].at.rows == m.at.rows
                    && matches!(s.maps[0].kind,Kind::TreeZones | Kind::ColumnZones) && s.spans == inputs) {
                    step.maps.push(m.clone());
                    continue
                }
                let mut step = Candidate::new(goal,rows.clone());
                step.tested = match goal {
                    Goal::Advice(id) | Goal::Test(id) => {
                        step.generation = self.query.conditions.get(id).generation();
                        f.rows.undecided(rows.clone(),id)
                    }
                    _ => f.rows.count(rows.clone()),
                };
                step.spans.clone_from(&inputs);
                step.maps.push(m.clone());
                options.push(step);
            }
        }

        let mut winner = None;
        let mut gain = 0.;
        for mut step in options {
            let m = &step.maps[0];
            let kind = if step.maps.len()>1 {Kind::Joint} else {m.kind};
            let (mut fraction,mut full) = self.ledger.estimate(step.goal,step.generation,&m.field,kind);
            let affects = |s:&Candidate| s.goal == step.goal || matches!(step.goal,Goal::Advice(_))
                || matches!(s.goal,Goal::Test(id) if step.maps.iter().any(|map| map.targets.contains(&id)));
            let rest = union(&exact.iter().filter(|s| !affects(s)).collect::<Vec<_>>());
            let freed = total.saturating_sub(bytes(&rest));
            let mut wave = all.clone();
            wave.extend_from_slice(&step.spans);
            let added = bytes(&wave).saturating_sub(total);
            step.cpu = bytes(&step.spans) as f64 / 16.;
            if kind == Kind::Refinement {
                let Goal::Test(id) = step.goal else { continue };
                full = 1. - f.rows.undecided(m.at.rows.clone(),id) as f64 / (m.at.rows.end-m.at.rows.start) as f64;
                fraction = 0.;
            }
            if let Some((_,values)) = &m.dict {
                let Some(entries) = f.slots.entries(values) else { continue };
                let future = match step.goal {
                    Goal::Test(id) => f.rows.undecided(m.at.rows.clone(),id),
                    Goal::Emit(_) => f.rows.count(m.at.rows.clone()).min(f.remaining()),
                    _ => continue,
                };
                let rate = self.ledger.filter(step.goal,step.generation).0.unwrap_or(3.);
                if !Self::share(future,entries,rate,1.) { continue }
                step.cpu += (entries as f64 * rate + future as f64) * step.tested as f64 / future as f64;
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
        winner.unwrap_or_else(|| if output { emit() } else { exact.swap_remove(index) })
    }
}
