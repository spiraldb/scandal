//! The old ledger's exact continuation and evidence offers, priced against
//! the frontier's paid declarations instead of the read registry.
use super::*;
use crate::evidence::Demand;
use crate::fields::Path;
use crate::ledger::{Action, Kind, Offer};
use crate::plan::{AnyCell, ColumnPlan, Need, Shape};
use crate::policy::Link;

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
    Covered,
}

impl Slots {
    fn unpaid(&self, needs: &[Need], spans: &mut Vec<(u32,u64,u32)>) {
        for need in needs {
            match need {
                Need::Value(c) if !self.paid(c) => self.unpaid(c.inputs(),spans),
                Need::Value(_) => {}
                Need::Bytes(b) => {
                    let mut left = RowSet::from_range(b.offset..b.offset.saturating_add(b.len.into()));
                    for (s,_) in &self.spans {
                        if s.object == b.object {
                            left = left.difference(&RowSet::from_range(s.offset..s.offset.saturating_add(s.len.into())));
                        }
                    }
                    left.visit_runs(|r| spans.push((b.object,r.start,(r.end-r.start) as u32)));
                }
            }
        }
    }

    fn demand(&self, col:&region::Column, take:&dyn Fn(&region::Column)->bool, spans:&mut Vec<(u32,u64,u32)>) {
        if !take(col) { return }
        if let Shape::Dict { values,.. } = col.plan.shape() {
            self.unpaid(&[Need::Value(values.entries().erase())],spans);
        } else {
            Demand::inputs(&col.plan,&mut |need| self.unpaid(std::slice::from_ref(need),spans));
        }
        for (_,child) in &col.pages { self.demand(child,take,spans); }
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
        let conditions = &self.query.conditions;
        let mut paths = conditions.sources(conditions.iter().filter(|c| !c.can_fail()).map(|c| c.id()),
            |_,path| column.is_none_or(|p| path.starts_with(p)));
        if self.aggregate.is_some() {
            for field in &self.query.columns[..self.query.projected] {
                if column.is_none_or(|p| field.path.starts_with(p)) && !paths.iter().any(|(p,_)| **p == field.path) {
                    paths.push((&field.path,Default::default()));
                }
            }
        }
        if let Some((key,_)) = &self.order && !paths.iter().any(|(p,_)| *p == key)
            && column.is_none_or(|p| key.starts_with(p)) {
            paths.push((key,Default::default()));
        }
        for (field,ids) in paths {
            for cell in plan.zone_cells(&field[column.map_or(0,|p| p.len())..]) {
                if out.iter().any(|s| s.field == *field && s.at.rows == at.rows && Arc::ptr_eq(&s.cell,&cell)) { continue }
                out.push(Evidence { at: at.clone(), cell, field: field.clone(), targets: ids.to_vec(),
                    kind: if R { Kind::TreeZones } else { Kind::ColumnZones }, dict: None });
            }
            // Values are evidence of this occurrence, even inside a
            // concat. Codes have their own domain and are never a premise.
            if let Shape::Dict { codes, values } = plan.shape() && field.len() == 1 {
                for id in ids {
                    let c = self.query.conditions.get(id);
                    if c.is_advice() || c.decided_by() != Some(field)
                        || DictPushdownCompiler::rewrite_single_column(c.expr()).is_none() { continue }
                    out.push(Evidence { at: at.clone(), field: field.clone(), cell: values.entries().erase(),
                        targets: vec![id], kind: Kind::Dictionary, dict: Some((codes.clone(), values.clone())) });
                }
            }
        }
    }

    pub(super) fn choose(&self, f: &Facts, span: Range<u64>, reduction:Option<&(&aggregate::Aggregate,aggregate::Reduction)>) -> Choice {
        let group = f.path.last().unwrap();
        // A ready table has no transfer or parse cost. Ranking never
        // promotes a deferred recipe to a purchase.
        if let Some((path,_)) = &self.order && let Some(i) = f.sources.iter().position(|s|
            s.field == *path && matches!(s.kind,Kind::TreeZones | Kind::ColumnZones) && s.cell.ready().is_some()) {
            return Choice::Evidence(vec![i])
        }
        let estimate = self.link.estimate();
        let link = Link { latency: estimate.latency_ns, bandwidth: estimate.bytes_per_s as f64 / 1e9, consumption: 1. };
        let bytes = |spans: &[(u32,u64,u32)]| {
            let mut demand = Demand::default();
            demand.extend(spans.iter().copied());
            demand.bytes(link)
        };
        let mut scopes = vec![];
        let mut offers = vec![];
        for c in self.query.conditions.iter().filter(|c| !c.is_advice()) {
            let n = f.rows.undecided(span.clone(),c.id());
            if n == 0 { continue }
            let mut demand = vec![];
            for path in c.fields() {
                if let Some((_,col)) = group.columns.iter().find(|(i,_)| *i == path[0].0)
                {
                    f.slots.demand(col,&|child| f.rows.lacks(child.at.rows.clone(),&c.id())
                        && child.path.as_ref().is_none_or(|p| p.starts_with(path) || path.starts_with(p)),&mut demand);
                }
            }
            let cost = bytes(&demand);
            offers.push(self.ledger.exact(c,n,cost,link,true));
            scopes.push((c.id(),demand));
        }
        let output = offers.is_empty();
        if output {
            if !group.visible || !matches!(group.plan.shape(),Shape::Struct { .. }) || f.sources.is_empty()
                || reduction.is_none() && !self.query.conditions.iter().any(|c| c.is_advice() && c.is_usable()) {
                return Choice::Covered
            }
            for (i,field) in self.query.columns[..self.query.projected].iter().enumerate() {
                if reduction.is_some_and(|(agg,r)| !agg.needed(r,&field.path)) { continue }
                let mut demand = vec![];
                f.slots.demand(group.column(field.path[0].0),&|col| col.at.rows.start < span.end && col.at.rows.end > span.start
                    && col.path.as_ref().is_none_or(|p| field.path.starts_with(p)),&mut demand);
                let read = bytes(&demand);
                let target = ConditionId(i as u32);
                offers.push(Offer::output(target,link.time(read,read as f64 * 0.5,true),f.rows.count(span.clone())));
                scopes.push((target,demand));
            }
            if offers.is_empty() { return Choice::Covered }
        }
        let all: Vec<_> = scopes.iter().flat_map(|(_,d)| d.iter().copied()).collect();
        let total = bytes(&all);
        // Only co-purchase complementary maps that owe the same inputs.
        // Otherwise the cost of one can suppress a cheaper proof.
        let inputs: Vec<_> = f.sources.iter().map(|s| {
            let mut spans = vec![];
            f.slots.unpaid(&[Need::Value(s.cell.clone())],&mut spans);
            spans
        }).collect();
        let mut purchases = Vec::new();
        if let Some((agg,_)) = reduction {
            for (k,(id,_)) in scopes.iter().enumerate() {
                let path = &self.query.columns[id.0 as usize].path;
                if !agg.uses_table(path) { continue }
                let rest = scopes.iter().filter(|(other,_)| other != id).flat_map(|(_,d)| d.iter().copied()).collect::<Vec<_>>();
                let freed = total.saturating_sub(bytes(&rest));
                for (i,s) in f.sources.iter().enumerate() {
                    if s.field != *path || !matches!(s.kind,Kind::TreeZones | Kind::ColumnZones)
                        || s.at.rows.start >= span.end || s.at.rows.end <= span.start { continue }
                    let mut wave = all.clone();
                    wave.extend_from_slice(&inputs[i]);
                    let cost = link.time(bytes(&wave).saturating_sub(total),bytes(&inputs[i]) as f64/16.,true);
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
                    if !f.slots.decoded(&s.at.own) { groups.push(vec![i]); }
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
                let added = bytes(&wave).saturating_sub(total);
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
                    .flat_map(|(_,d)| d.iter().copied()).collect();
                let released = total.saturating_sub(bytes(&remaining));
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
            Some(Action::Exact(id)) => Choice::Exact(id),
            _ => unreachable!("there is a required condition"),
        }
    }
}
