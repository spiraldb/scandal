//! Compare purchases on the live part of a declaring scope.
use rustc_hash::FxHashSet;
use scandal::kernel::CoalesceConfig;

use super::{Ask, Source, Trial, Visit};
use crate::ledger::{Action, Kind, Offer};
use crate::plan::{Need, Plan, Shape};
use crate::policy::{Link, MAX_GAP, MAX_READ};
use crate::region::{LeafRef, Rows};
use crate::resolve;
use crate::scan::Shared;

#[derive(Clone, Default)]
pub(crate) struct Demand {
    cells: FxHashSet<usize>,
    spans: Vec<(u32, u64, u32)>,
}

impl Demand {
    fn add(&mut self, need: &Need, shared: &Shared) {
        match need {
            Need::Bytes(b) => {
                let len = shared.reads.unread_len(*b);
                if len > 0 {
                    self.spans.push((b.object, b.offset, len))
                }
            }
            Need::Value(cell) => {
                if self.cells.insert(resolve::address(cell)) && shared.reads.value(cell).is_none() {
                    for child in cell.inputs() {
                        self.add(child, shared)
                    }
                }
            }
        }
    }

    /// Predicted inputs affect the price only. The recipe still declares
    /// the actual dependencies when it runs.
    pub(crate) fn inputs<const R: bool>(plan: &Plan<R>, add: &mut impl FnMut(&Need)) {
        match plan.shape() {
            Shape::Leaf(leaf) => leaf.inputs.iter().chain(&leaf.likely).for_each(add),
            Shape::Packed(cell) => add(&Need::Value(cell.erase())),
            Shape::Unopened(cell) => add(&Need::Value(cell.erase())),
            Shape::Dict { codes, values } => {
                add(&Need::Value(values.entries().erase()));
                Self::inputs(codes, add);
            }
            _ => {}
        }
    }

    /// Charge mandatory structure or the coarse leaf, and expose the
    /// optional alternative in the same pass over the field.
    fn plan<const R: bool>(&mut self, plan: &Plan<R>, shared: &Shared) -> Option<usize> {
        Self::inputs(plan, &mut |need| self.add(need, shared));
        plan.refinement()
            .filter(|_| !matches!(plan.shape(), Shape::Unopened(_)))
            .map(|c| shared.reads.unread(&c.erase(), &mut Default::default()))
    }

    pub(crate) fn include(&mut self, leaf: &LeafRef, shared: &Shared) {
        for slot in leaf.slots() {
            if slot.is_here() || slot.weight() > 0 && slot.unreserved() == 0 {
                continue;
            }
            if let resolve::Source::Cell(cell) = &slot.source {
                self.add(&Need::Value(cell.clone()), shared)
            } else if let Some(source) = slot.source.leaf() {
                for need in &source.inputs {
                    self.add(need, shared)
                }
            }
        }
    }

    pub(crate) fn bytes(&mut self, link: Link) -> usize {
        CoalesceConfig::new(MAX_GAP.min(link.round_trip() as u64), MAX_READ)
            .with_unconditional_gap_bytes(0)
            .transfer_bytes(&mut self.spans) as usize
    }
}

impl<const R: bool> Visit<R> {
    pub(super) fn offers(
        &self,
        sources: &mut Vec<Source>,
        shared: &Shared,
        ask: &Ask,
        live: &Rows,
    ) -> Vec<Trial> {
        sources.retain(|s| s.relevant(&self.rows(), live, shared));
        if sources.is_empty() {
            return vec![];
        }
        let link = shared.link();
        let exposed =
            ask.head && shared.has_spare(0) && !matches!(self.plan.shape(), Shape::Unopened(_));
        let mut all = Demand::default();
        let mut scopes = vec![];
        let mut offers = vec![];
        for &id in ask.conditions {
            let c = shared.query.conditions.get(id);
            let rows = live.undecided(self.rows(), id);
            if rows == 0 || !c.is_usable() {
                continue;
            }
            let mut demand = Demand::default();
            let has_source = sources.iter().any(|s| s.conditions.contains(&id));
            for path in c
                .fields()
                .filter(|p| p.len() >= self.depth && ask.column.is_none_or(|c| c.starts_with(p)))
            {
                let child = path.get(self.depth).and_then(|i| self.visited(i.0));
                let finer = demand
                    .plan(&self.plan, shared)
                    .or_else(|| demand.plan(&child?.plan, shared));
                if let Some(n) = finer
                    && has_source
                {
                    offers.push(shared.ledger.optional(
                        0,
                        c,
                        path,
                        Kind::Refinement,
                        link.time(n, n as f64 / 8., exposed),
                    ));
                }
            }
            let bytes = demand.bytes(link);
            all.spans.extend_from_slice(&demand.spans);
            scopes.push((id, rows, demand, bytes));
        }
        let total = all.bytes(link);
        let mut purchases: Vec<(Vec<usize>, Vec<Trial>)> = vec![];
        let mut take: Vec<_> = sources
            .iter()
            .map(|s| {
                s.slot.is_done() || shared.reads.unread(s.cell(), &mut Default::default()) == 0
            })
            .collect();
        for &(id, rows, ref demand, bytes) in &scopes {
            let c = shared.query.conditions.get(id);
            let width = shared
                .ledger
                .bytes_per_row(shared.takes(id).iter().copied());
            let estimate = width.unwrap_or(8. * c.fields().len() as f64) * rows as f64;
            let exact = shared.ledger.exact(
                c,
                rows,
                if bytes > 0 { bytes } else { estimate as usize },
                link,
                exposed,
            );
            let evaluation = exact.cost - exact.read;
            let group = || (0..sources.len()).filter(|&i| sources[i].conditions.contains(&id));
            // Independent non-null dictionaries can replace an index. Otherwise
            // counts, bounds and values may only decide in combination.
            let separate = c.decided_by().is_some()
                && c.fields[0].nulls().next().is_none()
                && group().all(|i| {
                    !take[i] && !demand.cells.contains(&resolve::address(sources[i].cell()))
                });
            let (maps, values): (Vec<_>, _) =
                group().partition(|&i| !separate || sources[i].kind != Kind::Dictionary);
            for indices in [maps, values] {
                let Some(&i) = indices.first() else { continue };
                let first = &sources[i];
                // A resident zone contributes no transfer. Learn the
                // marginal purchase under the index that actually costs.
                let mut paid = indices.iter().filter(|&&j| !take[j]);
                let kind = match (paid.next(), paid.next()) {
                    (Some(&j), None) if sources[j].kind == Kind::Membership => Kind::Membership,
                    _ if indices.len() > 1 => Kind::Joint,
                    _ => first.kind,
                };
                let mut purchase = Demand::default();
                for &j in &indices {
                    purchase.add(&Need::Value(sources[j].cell().clone()), shared)
                }
                let raw = purchase.bytes(link);
                let values = indices.iter().any(|&j| sources[j].kind == Kind::Dictionary);
                let mut wave = all.clone();
                wave.spans.extend(purchase.spans);
                let added = wave.bytes(link).saturating_sub(total);
                let mut cost = link.time(added, raw as f64 / 16., exposed);
                if values && raw > 0 {
                    if width.is_some() {
                        cost += evaluation * (raw as f64 / estimate.max(1.)).min(1.)
                    }
                    if exposed && added == 0 {
                        cost += link.latency as f64
                    }
                }
                let key = purchases
                    .iter()
                    .position(|(set, _)| *set == indices)
                    .unwrap_or(purchases.len());
                let mut offer = shared.ledger.optional(key, c, &first.field, kind, cost);
                if bytes > 0 {
                    // Credit only the ranges lost from the joined read when
                    // the purchase resolves every remaining user of them.
                    let mut rest = Demand::default();
                    let remains = scopes.iter().filter(|(other, ..)| {
                        indices
                            .iter()
                            .any(|&j| !sources[j].conditions.contains(other))
                    });
                    rest.spans
                        .extend(remains.flat_map(|(_, _, work, _)| work.spans.iter().copied()));
                    let released = total.saturating_sub(rest.bytes(link)).min(bytes);
                    offer.read = exact.read * released as f64 / bytes as f64;
                }
                offers.push(offer);
                if key == purchases.len() {
                    purchases.push((indices, vec![]))
                }
                purchases[key]
                    .1
                    .push(Trial::new(c, &first.field, kind, rows));
            }
            offers.push(exact);
        }
        let mut trials = vec![];
        while let Some(action) = Offer::choose(&offers) {
            match action {
                Action::Exact(_) => break,
                Action::Refine(id) => offers.retain(|o| o.exact() || o.target != id),
                Action::Evidence(i) => {
                    let (indices, used) = &mut purchases[i];
                    for &j in indices.iter() {
                        take[j] = true
                    }
                    offers.retain(|o| o.exact() || !used.iter().any(|t| t.condition == o.target));
                    trials.append(used);
                }
            }
        }
        let mut choices = take.into_iter();
        sources.retain(|_| choices.next().unwrap());
        trials
    }
}
