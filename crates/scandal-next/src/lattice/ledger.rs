//! Compare continuations and offers on the same snapshot of the core.
use super::*;
use crate::evidence::Demand;
use crate::fields::Path;
use crate::ledger::{Action, Kind, Offer};
use crate::plan::{AnyCell, ColumnPlan, Need, Shape};
use crate::policy::Link;
use scandal_next_core::seam::Span;

#[derive(Clone)]
pub(super) struct Evidence {
    pub at: Place,
    pub field: Path,
    pub cell: Arc<dyn AnyCell>,
    pub kind: Kind,
    pub targets: Vec<ConditionId>,
    pub dict: Option<(Arc<ColumnPlan>, Arc<ColumnPlan>)>,
}

pub(super) enum Choice {
    Evidence(Vec<usize>),
    Exact(ConditionId),
    Delete(usize),
    Covered,
}

#[cfg(test)]
thread_local! { pub(super) static QUOTES: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }

impl Slots {
    fn unpaid(&self, needs: &[Need], spans: &mut Vec<Span>, view: &dyn Standings) {
        for need in needs {
            match need {
                Need::Value(c) if self.outstanding(c,view) => self.unpaid(c.inputs(),spans,view),
                Need::Value(_) => {}
                Need::Bytes(b) => spans.push(self.quote(*b)),
            }
        }
    }

    fn demand(&self, col:&region::Column, take:&dyn Fn(&region::Column)->bool, spans:&mut Vec<Span>, view:&dyn Standings) {
        if !take(col) { return }
        let (direct,shared) = col.price.get_or_init(|| {
            #[cfg(test)]
            QUOTES.set(QUOTES.get()+1);
            let mut direct = vec![];
            let mut shared = vec![];
            if let Shape::Dict { values,.. } = col.plan.shape() {
                shared.push(values.entries().erase());
            } else {
                Demand::inputs(&col.plan,&mut |need| match need {
                    Need::Bytes(b) => direct.push(self.quote(*b)),
                    Need::Value(c) => shared.push(c.clone()),
                });
            }
            (direct,shared)
        });
        spans.extend_from_slice(direct);
        for c in shared {
            if self.outstanding(c,view) { self.unpaid(c.inputs(),spans,view); }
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

    pub(super) fn collect<const R: bool>(&self, at: &Place, plan: &Arc<Plan<R>>, column: Option<&Path>, out: &mut Vec<Evidence>) {
        if plan.evidence().is_empty() && !matches!(plan.shape(),Shape::Dict { .. }) { return }
        if let Some(field) = column.filter(|p| p.is_empty()) {
            for cell in plan.zone_cells(&[]) {
                out.push(Evidence { at:at.clone(), field:field.clone(), cell, kind:Kind::ColumnZones, targets:vec![], dict:None });
            }
            return
        }
        for (field,ids) in &self.paths {
            if column.is_some_and(|p| !field.starts_with(p)) { continue }
            for cell in plan.zone_cells(&field[column.map_or(0,|p| p.len())..]) {
                if out.iter().any(|s| s.field == *field && s.at.rows == at.rows && Arc::ptr_eq(&s.cell,&cell)) { continue }
                out.push(Evidence { at: at.clone(), cell, field: field.clone(), targets: ids.to_vec(),
                    kind: if R { Kind::TreeZones } else { Kind::ColumnZones }, dict: None });
            }
            // Values are evidence of this occurrence, even inside a
            // concat. Codes have their own domain and are never a premise.
            if let Shape::Dict { codes, values } = plan.shape() && field.len() == 1 {
                for &id in ids {
                    let c = self.query.conditions.get(id);
                    if c.is_advice() || c.decided_by() != Some(field)
                        || DictPushdownCompiler::rewrite_single_column(c.expr()).is_none() { continue }
                    out.push(Evidence { at: at.clone(), field: field.clone(), cell: values.entries().erase(),
                        targets: vec![id], kind: Kind::Dictionary, dict: Some((codes.clone(), values.clone())) });
                }
            }
        }
    }

    pub(super) fn choose(&self, f: &Facts, span: Range<u64>, reduction:Option<&(&aggregate::Aggregate,aggregate::Reduction)>, view: &dyn Standings) -> Choice {
        let group = f.path.last().unwrap();
        // A ready table has no transfer or parse cost. Ranking never
        // promotes a deferred recipe to a purchase.
        if let Some((path,_)) = &self.order && let Some(i) = f.sources.iter().position(|s|
            s.field == *path && matches!(s.kind,Kind::TreeZones | Kind::ColumnZones) && s.cell.ready().is_some()) {
            return Choice::Evidence(vec![i])
        }
        let flags = f.path.iter().position(|g| g.pending.overlaps_range(span.clone()));
        // A refinement can only save work on rows already excluded.
        if flags.is_none() && f.sources.iter().all(|s| s.kind == Kind::Refinement &&
            s.targets.iter().all(|id| f.rows.undecided(s.at.rows.clone(),*id) == s.at.rows.end-s.at.rows.start)) {
            let mut open = self.query.conditions.iter().filter(|c| !c.is_advice() && f.rows.lacks(span.clone(),&c.id()));
            let Some(c) = open.next() else { return Choice::Covered };
            if open.next().is_none() { return Choice::Exact(c.id()) }
        }
        // A file may answer before the walk reaches any groups. Only
        // fixed recipes over resident metadata can certify that shortcut.
        if matches!(group.plan.shape(),Shape::Concat { .. }) {
            if let Some((agg,r)) = reduction {
                if !r.complete() && let Some(i) = f.sources.iter().position(|s|
                    agg.needed(r,&s.field) && agg.uses_table(&s.field) && s.cell.resident_inputs()) {
                    return Choice::Evidence(vec![i])
                }
                return Choice::Covered
            }
            // A proof about the flags can establish visibility for the
            // entire file. Leave actual flag reads to the surviving groups.
            if flags.is_some() && self.aggregate.is_some() && group.plan.is_dense()
                && self.query.conditions.iter().all(|c| !f.rows.lacks(span.clone(),&c.id()))
                && let Some(i) = f.sources.iter().position(|s| s.field.is_empty() && s.cell.resident_inputs()) {
                return Choice::Evidence(vec![i])
            }
        }
        let estimate = view.link();
        let link = Link { latency: estimate.latency_ns, bandwidth: estimate.bytes_per_s as f64 / 1e9, consumption: 1. };
        let positive = |n: i128| n.clamp(0,usize::MAX as i128) as usize;
        let bytes = |spans: &[Span]| positive(view.cost(spans));
        let mut scopes = vec![];
        let mut offers = vec![];
        let visibility = ConditionId(self.query.conditions.len() as u32);
        if let Some(i) = flags && matches!(group.plan.shape(),Shape::Struct { .. }) {
            let wrapper = &f.path[i];
            let mut demand = vec![];
            f.slots.demand(&wrapper.columns[0].1,&|col| col.at.rows.start < span.end && col.at.rows.end > span.start
                && wrapper.pending.overlaps_range(col.at.rows.clone()),&mut demand,view);
            let read = bytes(&demand);
            let mut offer = Offer::output(visibility,link.time(read,read as f64 * 0.5,true),f.rows.count(span.clone()));
            offer.saved = 0.5;
            scopes.push((visibility,demand));
            offers.push(offer);
        }
        for c in self.query.conditions.iter().filter(|c| !c.is_advice() && (flags.is_none() || !c.can_fail())) {
            let n = f.rows.undecided(span.clone(),c.id());
            if n == 0 { continue }
            let mut demand = vec![];
            for path in c.fields() {
                if let Some((_,col)) = group.columns.iter().find(|(i,_)| *i == path[0].0)
                {
                    f.slots.demand(col,&|child| f.rows.lacks(child.at.rows.clone(),&c.id())
                        && child.path.as_ref().is_none_or(|p| p.starts_with(path) || path.starts_with(p)),&mut demand,view);
                }
            }
            let cost = bytes(&demand);
            offers.push(self.ledger.exact(c,n,cost,link,true));
            scopes.push((c.id(),demand));
        }
        let output = offers.is_empty();
        if output {
            if flags.is_some() || !matches!(group.plan.shape(),Shape::Struct { .. }) || f.sources.is_empty()
                || reduction.is_none() && !self.query.conditions.iter().any(|c| c.is_advice() && c.is_usable()) {
                return Choice::Covered
            }
            for (i,field) in self.query.columns[..self.query.projected].iter().enumerate() {
                if reduction.is_some_and(|(agg,r)| !agg.needed(r,&field.path)) { continue }
                let mut demand = vec![];
                f.slots.demand(group.column(field.path[0].0),&|col| col.at.rows.start < span.end && col.at.rows.end > span.start
                    && col.path.as_ref().is_none_or(|p| field.path.starts_with(p)),&mut demand,view);
                let read = bytes(&demand);
                let target = ConditionId(i as u32);
                offers.push(Offer::output(target,link.time(read,read as f64 * 0.5,true),f.rows.count(span.clone())));
                scopes.push((target,demand));
            }
            if offers.is_empty() { return Choice::Covered }
        }
        let all: Vec<_> = scopes.iter().flat_map(|(_,d)| d.iter().cloned()).collect();
        let total = view.cost(&all);
        // Only co-purchase complementary maps that owe the same inputs.
        // Otherwise the cost of one can suppress a cheaper proof.
        let inputs: Vec<_> = f.sources.iter().map(|s| {
            let mut spans = vec![];
            f.slots.unpaid(&[Need::Value(s.cell.clone())],&mut spans,view);
            spans
        }).collect();
        let mut purchases = Vec::new();
        if let Some(offer) = offers.first().filter(|o| !output && o.target == visibility) {
            let mut zones = vec![];
            for (i,s) in f.sources.iter().enumerate() {
                if !s.field.is_empty() || s.at.rows.start >= span.end || s.at.rows.end <= span.start { continue }
                let cost = bytes(&inputs[i]);
                zones.push(offer.zone(purchases.len(),link.time(cost,cost as f64/16.,true),offer.read));
                purchases.push(vec![i]);
            }
            offers.extend(zones);
        }
        if let Some((agg,_)) = reduction {
            for (k,(id,_)) in scopes.iter().enumerate() {
                let path = &self.query.columns[id.0 as usize].path;
                if !agg.uses_table(path) { continue }
                let rest = scopes.iter().filter(|(other,_)| other != id).flat_map(|(_,d)| d.iter().cloned()).collect::<Vec<_>>();
                let freed = positive(total - view.cost(&rest));
                for (i,s) in f.sources.iter().enumerate() {
                    if s.field != *path || !matches!(s.kind,Kind::TreeZones | Kind::ColumnZones)
                        || s.at.rows.start >= span.end || s.at.rows.end <= span.start { continue }
                    // An initially empty request can still ask for More.
                    if inputs[i].is_empty() && !s.cell.resident_inputs() && f.slots.outstanding(&s.cell,view) { continue }
                    let mut wave = all.clone();
                    wave.extend_from_slice(&inputs[i]);
                    let cost = link.time(positive(view.cost(&wave) - total),bytes(&inputs[i]) as f64/16.,true);
                    let zone = offers[k].zone(purchases.len(),cost,link.time(freed,freed as f64 * 0.5,rest.is_empty()));
                    offers.push(zone);
                    purchases.push(vec![i]);
                }
            }
        }
        for c in self.query.conditions.iter().filter(|c| c.is_usable() && (!output || c.is_advice())) {
            let mut groups: Vec<Vec<usize>> = vec![];
            for (i,s) in f.sources.iter().enumerate() {
                let overlap = span.start.max(s.at.rows.start)..span.end.min(s.at.rows.end);
                if overlap.is_empty() || !s.targets.contains(&c.id()) || !f.rows.relevant(overlap,c,&s.field) { continue }
                if s.kind == Kind::Dictionary {
                    let (_,table) = s.dict.as_ref().unwrap();
                    let n = f.rows.undecided(s.at.rows.clone(),c.id());
                    if f.slots.entries(table).is_some_and(|entries| Self::share(n,entries,3.,1.)) { groups.push(vec![i]); }
                } else if s.kind == Kind::Refinement {
                    if !f.slots.decoded(&s.at.own,view) { groups.push(vec![i]); }
                } else if let Some(set) = groups.iter_mut().find(|set| {
                    let other = &f.sources[set[0]];
                    matches!(other.kind,Kind::ColumnZones | Kind::TreeZones) && other.at.rows == s.at.rows
                        && inputs[set[0]] == inputs[i]
                }) { set.push(i) }
                else { groups.push(vec![i]) }
            }
            for indices in groups {
                let s = &f.sources[indices[0]];
                let kind = if indices.len() > 1 { Kind::Joint } else { s.kind };
                let mut extra = vec![];
                for &i in &indices { extra.extend_from_slice(&inputs[i]); }
                let raw = bytes(&extra);
                let mut wave = all.clone();
                wave.extend(extra);
                let added = positive(view.cost(&wave) - total);
                let overlap = span.start.max(s.at.rows.start)..span.end.min(s.at.rows.end);
                let n = f.rows.undecided(overlap,c.id()) as f64;
                let fraction = n / f.rows.undecided(span.clone(),c.id()).max(1) as f64;
                let cpu = s.dict.as_ref().map_or(raw as f64 / 16., |(_,table)| {
                    let future = f.rows.undecided(s.at.rows.clone(),c.id()) as f64;
                    (f.slots.entries(table).unwrap() as f64 * 3. + future) * n / future.max(1.)
                });
                let key = purchases.iter().position(|set| *set == indices).unwrap_or(purchases.len());
                let mut offer = self.ledger.optional(key,c,&s.field,kind,link.time(added,cpu,true));
                if s.dict.is_some() {
                    // A whole table substitutes for the row tests, even when
                    // both truth values occur and we still need codes.
                    offer.saved = 1.;
                }
                offer.saved *= fraction;
                let remaining: Vec<_> = scopes.iter().filter(|(id,_)| !indices.iter().all(|&j| f.sources[j].targets.contains(id)))
                    .flat_map(|(_,d)| d.iter().cloned()).collect();
                let released = positive(total - view.cost(&remaining));
                offer.read = if fraction < 1. { 0. } else { link.time(released,0.,remaining.is_empty()) };
                if kind == Kind::Refinement {
                    // Finer boundaries can save transfer, never a comparison.
                    let n = f.rows.undecided(s.at.rows.clone(),c.id());
                    offer.action = Action::Evidence(key);
                    offer.saved = 0.;
                    offer.settled = 1. - n as f64 / (s.at.rows.end-s.at.rows.start) as f64;
                }
                if c.is_advice() {
                    // Advice can save required tests on rejected rows. It
                    // can never create an exact obligation of its own.
                    for (id,_) in &scopes {
                        let mut credit = self.ledger.optional(key,c,&s.field,kind,offer.cost);
                        credit.target = *id;
                        credit.saved *= fraction;
                        credit.read = if fraction == 1. { f64::INFINITY } else { 0. };
                        offers.push(credit);
                    }
                } else { offers.push(offer) }
                if key == purchases.len() { purchases.push(indices) }
            }
        }
        match Offer::choose(&offers) {
            Some(Action::Evidence(i)) => Choice::Evidence(purchases.swap_remove(i)),
            Some(Action::Exact(_)) if output => Choice::Covered,
            Some(Action::Exact(id)) if id == visibility => Choice::Delete(flags.unwrap()),
            Some(Action::Exact(id)) => Choice::Exact(id),
            _ => unreachable!("there is a required condition"),
        }
    }
}
