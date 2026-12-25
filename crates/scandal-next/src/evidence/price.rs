//! Compare purchases on the live part of a declaring scope.
use rustc_hash::FxHashSet;
use scandal::kernel::CoalesceConfig;

use super::{Ask, Source, Trial, Visit};
use crate::ledger::{Action, Kind, Offer};
use crate::plan::{Need, Shape};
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
                if len > 0 { self.spans.push((b.object, b.offset, len)) }
            }
            Need::Value(cell) => {
                if self.cells.insert(resolve::address(cell)) && shared.reads.value(cell).is_none() {
                    for child in cell.inputs() { self.add(child, shared) }
                }
            }
        }
    }

    pub(crate) fn include(&mut self, leaf: &LeafRef, shared: &Shared) {
        if leaf.slot.is_here() || leaf.slot.weight() > 0 && leaf.slot.unreserved() == 0 { return }
        if let Some(source) = leaf.slot.source.leaf() {
            for need in &source.inputs { self.add(need, shared) }
        }
    }

    pub(crate) fn bytes(&mut self, link: Link) -> usize {
        CoalesceConfig::new(MAX_GAP.min(link.round_trip() as u64), MAX_READ)
            .with_unconditional_gap_bytes(0).transfer_bytes(&mut self.spans) as usize
    }
}

impl<const R: bool> Visit<R> {
    /// Price the exact continuations on the same live rows as the
    /// optional work. A wave can contain several profitable purchases.
    pub(super) fn offers(&self, sources: &mut Vec<Source>, shared: &Shared, ask: &Ask, live: &Rows) -> Vec<Trial> {
        sources.retain(|s| s.relevant(&self.rows(), live, shared));
        if sources.is_empty() { return vec![] }
        let mut take: Vec<_> = sources.iter().map(|s| s.slot.is_done()
            || matches!(&s.slot.source, resolve::Source::Cell(cell) if shared.reads.cell_bytes(cell, &[]) == 0)
        ).collect();
        let mut trials = vec![];
        let mut offers = vec![];
        let mut bundles: Vec<(Vec<usize>, Vec<Trial>)> = vec![];
        let link = shared.link();
        let exposed = ask.head && shared.has_spare(0) && !matches!(self.plan.shape(), Shape::Unopened(_));
        let mut all = Demand::default();
        let mut scopes = vec![];
        for &id in ask.conditions {
            let c = shared.query.conditions.get(id);
            let rows = live.undecided(self.rows(), id).min(ask.rows);
            if rows == 0 || !c.is_usable() { continue }
            let mut demand = Demand::default();
            for need in c.fields().flat_map(|field| self.needs(ask, field)) { demand.add(&need, shared) }
            let bytes = demand.bytes(link);
            all.spans.extend_from_slice(&demand.spans);
            scopes.push((id, rows, demand, bytes));
        }
        let total = all.bytes(link);
        for &(id, rows, ref demand, known_bytes) in &scopes {
            let c = shared.query.conditions.get(id);
            let bytes = if known_bytes > 0 { known_bytes } else {
                let per_row = shared.ledger.bytes_per_row(shared.takes(id).iter().copied()).unwrap_or(8. * c.fields().len() as f64);
                (per_row * rows as f64) as usize
            };
            let exact = shared.ledger.exact(c, rows, bytes, link, exposed);
            let exact_cost = exact.cost;
            let evaluation = exact_cost - exact.read;
            let segment = if known_bytes == 0 { 0. } else { exact.read / exact.cost.max(1.) };
            offers.push(exact);
            let group: Vec<_> = (0..sources.len()).filter(|&i| sources[i].conditions.contains(&id)).collect();
            if group.is_empty() { continue }
            // Missing counts and bounds, including those of different
            // fields, can be necessary together. Price their union once.
            let mut price = |indices: Vec<usize>| {
                let first = &sources[indices[0]];
                let kind = if indices.len() > 1 { Kind::Joint } else { first.kind };
                let mut purchase = Demand::default();
                let mut values = false;
                for &i in &indices {
                    let s = &sources[i];
                    if !s.slot.is_done() && let resolve::Source::Cell(cell) = &s.slot.source {
                        purchase.add(&Need::Value(cell.clone()), shared);
                        values |= s.kind == Kind::Values;
                    }
                }
                // A dictionary needed by the exact leaf costs no extra
                // transfer. Separating it from the codes can still expose
                // a wait and we must evaluate the entries. Estimate their
                // count from observed compressed bytes per row.
                let raw = purchase.bytes(link);
                let mut wave = all.clone();
                wave.spans.extend(purchase.spans);
                let added = wave.bytes(link).saturating_sub(total);
                let mut cpu = raw as f64 / 16.;
                if values && raw > 0 && let Some(width) = shared.ledger.bytes_per_row(shared.takes(id).iter().copied()) {
                    cpu += evaluation * (raw as f64 / (width * rows as f64).max(1.)).min(1.);
                }
                let wait = if raw > 0 && exposed && (added > 0 || values) { link.latency as f64 } else { 0. };
                let cost = link.time(added, cpu, false) + wait;
                let bundle = bundles.iter().position(|(set, _)| *set == indices).unwrap_or(bundles.len());
                let mut offer = shared.ledger.optional(bundle, c, &first.field, kind, cost);
                if known_bytes > 0 && scopes.len() > 1 {
                    let mut rest = Demand::default();
                    for (other, _, work, _) in &scopes {
                        if !indices.iter().all(|&i| sources[i].conditions.contains(other)) {
                            rest.spans.extend_from_slice(&work.spans);
                        }
                    }
                    let released = total.saturating_sub(rest.bytes(link)).min(known_bytes);
                    offer.credit = evaluation + (exact_cost - evaluation) * released as f64 / known_bytes as f64;
                }
                offers.push(offer);
                if bundle == bundles.len() { bundles.push((indices, vec![])) }
                bundles[bundle].1.push(Trial { condition: id, generation: c.generation(),
                    path: first.field.clone(), kind, tested: rows, decided: 0, segment });
            };
            // A non-null column's values and its zone index can
            // substitute for one another. Price either as a first step.
            if c.paths().count() == 1 && group.iter().all(|&i| !take[i])
                && group.iter().all(|&i| matches!(&sources[i].slot.source, resolve::Source::Cell(cell) if !demand.cells.contains(&resolve::address(cell))))
                && group.iter().any(|&i| sources[i].kind == Kind::Values)
                && group.iter().any(|&i| sources[i].kind != Kind::Values)
                && c.dtype(&sources[group[0]].field).is_some_and(|t| !t.is_nullable()) {
                for values in [false, true] {
                    price(group.iter().copied().filter(|&i| (sources[i].kind == Kind::Values) == values).collect());
                }
            } else { price(group) }
            // Refinement is an alternative purchase even if this map
            // was declared one level above the coarse column. The
            // descent will take it only if a live row still needs it.
            for path in c.fields() {
                let index = |cell| {
                    let price = shared.reads.cell_bytes(&cell, &[]);
                    shared.ledger.optional(0, c, path, Kind::Refinement,
                        link.time(price, price as f64 / 8., exposed))
                };
                if let Shape::Leaf(_, Some(cell)) = self.plan.shape() {
                    offers.push(index(cell.erase()));
                } else if let Some(child) = path.get(self.depth).and_then(|i| self.visited(i.0))
                    && let Shape::Leaf(_, Some(cell)) = child.plan.shape() {
                    offers.push(index(cell.erase()));
                }
            }
        }
        while let Some(action) = Offer::choose(&offers) {
            match action {
                Action::Exact(_) => break,
                Action::Refine(id) => offers.retain(|o| matches!(o.action, Action::Exact(_)) || o.target != id),
                Action::Evidence(i) => {
                    let (indices, used) = &bundles[i];
                    for &source in indices { take[source] = true }
                    for trial in used {
                        if !trials.iter().any(|t: &Trial| t.condition == trial.condition) { trials.push(trial.clone()); }
                    }
                    offers.retain(|o| matches!(o.action, Action::Exact(_)) || !used.iter().any(|t| t.condition == o.target));
                }
            }
        }
        let mut choices = take.into_iter();
        sources.retain(|_| choices.next().unwrap());
        trials
    }
}
