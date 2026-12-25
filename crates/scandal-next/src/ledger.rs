//! What the scan has learned about its conditions, evidence and leaves.

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::condition::{Condition, ConditionId, Generation};
use crate::fields::Path;
use crate::policy::{Link, TRIAL_SHARE};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind { TreeZones, ColumnZones, Values, Joint, Refinement }

/// Which rows a condition is evaluated on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Form {
    /// The candidates, so their columns are filtered first.
    Survivors,
    /// All rows that the columns were read for, in whatever encoding they have.
    Whole,
}

#[derive(Default)]
pub struct Ledger(Mutex<Inner>);

#[derive(Default)]
struct Inner {
    /// Rows of the files that a limited scan opened, and their number.
    opened: (u64, u64),
    filters: FxHashMap<ConditionId, Filter>,
    /// Of all conditions, for one that has not been evaluated on whole columns.
    whole: Cost,
    evidence: FxHashMap<(ConditionId, Path, Kind), Experience>,
    /// Bytes and rows of leaves by column.
    leaves: FxHashMap<usize, (u64, u64)>,
    /// First child width of the last refinement, for estimating page coverage.
    pages: FxHashMap<usize, u64>,
}

#[derive(Default)]
struct Filter {
    rows: u64,
    rejected: u64,
    nanos: u64,
    /// By [`Form`].
    forms: [Cost; 2],
    /// Expected excess of evaluating in the form that looked worse, to measure it again.
    tried: f64,
    generation: Generation,
}

/// Nanoseconds a row in the last two runs. Whatever disturbs a run makes it longer, and the first
/// one is always cold, so the lower counts, and nothing does before the second.
#[derive(Clone, Copy, Default)]
struct Cost(Option<f64>, Option<f64>, u64);

impl Cost {
    fn add(&mut self, rows: u64, nanos: u64) {
        if rows > 0 && nanos > 0 {
            *self = Self(Some(nanos as f64 / rows as f64), self.0, self.2.saturating_add(rows));
        }
    }
    fn per_row(&self) -> Option<f64> { (self.2 >= 16384).then_some(self.0?.min(self.1?)) }
}

/// An estimate is conditional on the predicate generation. Keep how
/// often *all* work disappeared separately from the average saving.
#[derive(Default, Clone, Copy)]
struct Experience {
    generation: Generation,
    observations: u32,
    saved: f64,
    settled: f64,
    attempts: u32,
}

impl Experience {
    fn update(&mut self, fraction: f64) {
        self.observations = self.observations.saturating_add(1);
        let weight = 1.0 / f64::from(self.observations.min(8));
        self.saved += weight * (fraction - self.saved);
        self.settled += weight * (f64::from(fraction == 1.) - self.settled);
    }

    fn estimate(&self) -> (f64, f64) {
        let n = f64::from(self.observations);
        ((self.saved * n + 0.25) / (n + 1.), (self.settled * n + 0.25) / (n + 1.))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Action { Exact(ConditionId), Evidence(usize), Refine(ConditionId) }

/// All costs in ns. Only exact work appears on the credit side.
pub struct Offer {
    pub action: Action,
    pub cost: f64,
    pub read: f64,
    /// Cap an optional purchase by the exact work that would
    /// disappear if its entire scope were settled.
    pub credit: f64,
    pub saved: f64,
    pub settled: f64,
    pub target: ConditionId,
    // Read and decode work already paid when an earlier conjunct
    // took this column. Evaluation is specific to the expression.
    columns: SmallVec<[(usize, f64); 2]>,
    pub after: u32,
}

impl Offer {
    fn exact(&self) -> bool { matches!(self.action, Action::Exact(_)) }

    fn legal(&self, offers: &[Self], done: Option<ConditionId>) -> bool {
        !offers.iter().any(|p| p.exact() && p.target.0 < self.after && Some(p.target) != done)
    }

    fn marginal(&self, paid: &[&Self]) -> f64 {
        let reusable: f64 = self.columns.iter().filter(|(field, _)|
            paid.iter().any(|o| o.columns.iter().any(|(f, _)| f == field))).map(|(_, price)| price).sum();
        (self.cost - reusable).max(0.)
    }

    // Compare all six orders for three conjuncts. For longer filters,
    // look ahead one purchase and charge the remaining work once.
    fn total(&self, offers: &[Self], discount: Option<(&Self, f64)>) -> f64 {
        let cost = |o: &Self, paid: &[&Self]| {
            let cost = o.marginal(paid);
            let Some((purchase, saved)) = discount else { return cost };
            // Multiple conjuncts can use the same purchase. Charge the
            // inputs once, but allow each to save its own evaluation.
            if purchase.target == o.target {
                cost - cost.min(purchase.credit) * saved
            } else if let Some(p) = offers.iter().find(|p| p.action == purchase.action && p.target == o.target) {
                cost - cost.min(p.credit) * p.saved
            } else { cost }
        };
        let remaining = || offers.iter().filter(|o| o.exact() && o.target != self.target);
        let mut rest = f64::INFINITY;
        for second in remaining().filter(|o| o.legal(offers, Some(self.target))) {
            let last = remaining().filter(|o| o.target != second.target)
                .map(|o| cost(o, &[self, second])).sum::<f64>();
            rest = rest.min(cost(second, &[self]) + (1. - second.saved) * last);
        }
        cost(self, &[]) + if rest.is_finite() { (1. - self.saved) * rest } else { 0. }
    }

    fn exact_plan(offers: &[Self], discount: Option<(&Self, f64)>) -> Option<(Action, f64)> {
        offers.iter().filter(|o| o.exact() && o.legal(offers, None))
            .map(|o| (o.action, o.total(offers, discount)))
            .min_by(|a, b| a.1.total_cmp(&b.1))
    }

    pub fn choose(offers: &[Self]) -> Option<Action> {
        let mut best = Self::exact_plan(offers, None)?;
        let exact = best.1;
        for o in offers.iter().filter(|o| !o.exact()) {
            let left = |fraction| Self::exact_plan(offers, Some((o, fraction))).unwrap().1;
            let mut rest = left(o.saved);
            if o.cost + rest >= exact { continue }
            // A competing purchase on the same obligation disappears
            // only if we settle the entire scope. Its credit cannot
            // exceed what the first purchase left.
            for other in offers.iter().filter(|p| !p.exact() && p.action != o.action && p.target == o.target) {
                let both = o.saved + (1. - o.saved) * other.saved;
                rest = rest.min((1. - o.settled) * other.cost + left(both));
            }
            if o.cost + rest < best.1 { best = (o.action, o.cost + rest) }
        }
        Some(best.0)
    }
}

impl Ledger {
    pub fn exact(&self, c: &Condition, rows: u64, bytes: usize, link: Link, exposed: bool) -> Offer {
        let inner = self.0.lock();
        let sample = inner.filters.get(&c.id()).filter(|f| f.generation == c.generation());
        let (rate, removed) = sample.map_or((None, 0.5), |f| {
            let rate = f.forms.iter().filter_map(Cost::per_row).reduce(f64::min);
            (rate, (f.rejected as f64 + 0.5) / (f.rows as f64 + 1.))
        });
        let cpu = rate.unwrap_or(3. * c.fields().len().max(1) as f64) * rows as f64;
        let read = link.time(bytes, if rate.is_some() { 0. } else { bytes as f64 * 0.5 }, exposed);
        let share = read / c.input.columns.len().max(1) as f64;
        let columns = c.input.columns.iter().map(|&field| (field, share)).collect();
        Offer { action: Action::Exact(c.id()), cost: read + cpu, read, credit: 0., saved: removed, settled: 0.,
            target: c.id(), columns, after: c.must_follow().end }
    }

    pub fn optional(&self, action: usize, c: &Condition, path: &Path, kind: Kind, cost: f64) -> Offer {
        let mut inner = self.0.lock();
        let entry = inner.evidence.entry((c.id(), path.clone(), kind)).or_default();
        if entry.generation < c.generation() { *entry = Experience { generation: c.generation(), ..Default::default() } }
        entry.attempts = entry.attempts.wrapping_add(1);
        let (saved, settled) = if entry.attempts % (1. / TRIAL_SHARE) as u32 == 0 {
            Experience::default().estimate()
        } else if entry.observations >= 2 && entry.saved == 0. {
            // Two complete scopes with no savings retire the prior.
            // The next observed gap or trial can restart purchases.
            (0., 0.)
        } else { entry.estimate() };
        let action = if kind == Kind::Refinement { Action::Refine(c.id()) } else { Action::Evidence(action) };
        Offer { action, cost, read: 0., credit: f64::INFINITY, saved, settled, target: c.id(), columns: SmallVec::new(), after: 0 }
    }

    pub fn observed(&self, key: (ConditionId, Generation), path: &Path, kind: Kind, tested: u64, decided: u64) {
        if tested == 0 { return }
        let mut inner = self.0.lock();
        let entry = inner.evidence.entry((key.0, path.clone(), kind)).or_default();
        if key.1 < entry.generation { return }
        if key.1 > entry.generation { *entry = Experience { generation: key.1, ..Default::default() } }
        entry.update(decided as f64 / tested as f64);
    }

    #[cfg(test)]
    pub fn expected(&self, condition: ConditionId, kind: Kind) -> f64 {
        self.0.lock().evidence.iter().find(|((id, _, k), _)| *id == condition && *k == kind)
            .map_or(0.25, |(_, e)| e.estimate().0)
    }

    /// What evaluating the condition is expected to take least for, on `candidates` or on all `rows`.
    /// Both are measured, so the form that looks worse is tried again when that is expected to cost a
    /// small part of the time the condition has taken.
    pub fn form(&self, condition: ConditionId, candidates: u64, rows: u64) -> Form {
        if candidates == rows {
            return Form::Whole;
        }
        let mut inner = self.0.lock();
        let others = inner.whole.per_row();
        let Some(entry) = inner.filters.get_mut(&condition) else { return Form::Survivors };
        let [survivors, whole] = entry.forms.map(|cost| cost.per_row());
        let Some(survivors) = survivors else { return Form::Survivors };
        // A row in place takes no longer than one that is taken out first, if nothing else is known.
        let whole = whole.or(others).unwrap_or(survivors) * rows as f64;
        let survivors = survivors * candidates as f64;
        let excess = (whole - survivors).abs();
        let again = entry.tried + excess <= entry.nanos as f64 * TRIAL_SHARE;
        entry.tried += if again { excess } else { 0.0 };
        if (whole < survivors) != again { Form::Whole } else { Form::Survivors }
    }

    /// `rows` were tested, and `evaluated` is how many it took in this form.
    pub fn filtered(&self, (condition, generation): (ConditionId, Generation), form: Form, evaluated: u64, rows: u64, rejected: u64, nanos: u64) {
        let mut inner = self.0.lock();
        let Inner { filters, whole, .. } = &mut *inner;
        let entry = filters.entry(condition).or_default();
        if generation < entry.generation { return }
        if generation > entry.generation { *entry = Filter { generation, ..Default::default() } }
        if form == Form::Whole {
            whole.add(evaluated, nanos);
        }
        entry.rows += rows;
        entry.rejected += rejected;
        entry.nanos += nanos;
        entry.forms[form as usize].add(evaluated, nanos);
    }

    pub fn opened(&self, rows: u64) {
        let mut inner = self.0.lock();
        inner.opened = (inner.opened.0.saturating_add(rows), inner.opened.1 + 1);
    }

    /// Mean rows of a file, once one is open.
    pub fn rows_per_file(&self) -> Option<f64> {
        let (rows, files) = self.0.lock().opened;
        (files > 0).then(|| rows as f64 / files as f64)
    }

    /// Limit lookahead uses the most selective observed conjunct.
    /// Keep the window's original 100-row prior. A handful of misses
    /// in the first file must not open the rest of the directory.
    pub fn passing(&self, conditions: impl Iterator<Item = ConditionId>) -> f64 {
        let inner = self.0.lock();
        conditions.map(|id| inner.filters.get(&id).map_or(0.5, |f|
            1. - (f.rejected as f64 + 50.) / (f.rows as f64 + 100.))).fold(1., f64::min)
    }

    pub fn page_width(&self, field: usize) -> Option<u64> { self.0.lock().pages.get(&field).copied() }

    pub fn refined(&self, field: usize, width: u64) {
        if width > 0 { self.0.lock().pages.insert(field, width); }
    }

    /// Bytes and rows of leaves that were found, by column.
    pub fn leaves(&self, found: impl Iterator<Item = (usize, (usize, u64))>) {
        let mut inner = self.0.lock();
        for (field, (bytes, rows)) in found {
            let entry = inner.leaves.entry(field).or_default();
            entry.0 += bytes as u64;
            entry.1 += rows;
        }
    }

    /// None until a leaf of any of these fields has been seen.
    pub fn bytes_per_row(&self, fields: impl Iterator<Item = usize>) -> Option<f64> {
        let inner = self.0.lock();
        fields.filter_map(|field| inner.leaves.get(&field)).map(|&(bytes, rows)| bytes as f64 / rows.max(1) as f64).reduce(|a, b| a + b)
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, Nullability, PType, StructFields};
    use vortex_expr::col;
    use vortex_functions::expr::is_null;

    use crate::condition::Conditions;
    use super::*;

    #[test]
    fn sparse_with_frozen_clock() {
        let ledger = Ledger::default();
        for _ in 0..4 {
            let form = ledger.form(ConditionId(0), 1, 100000);
            assert_eq!(form, Form::Survivors);
            ledger.filtered((ConditionId(0), 0), form, 1, 1, 1, 0);
        }
    }

    #[test]
    fn lookup_and_refinement_reverse_after_drift() {
        let int = DType::Primitive(PType::I64, Nullability::Nullable);
        let dtype = DType::Struct(StructFields::new(["a"].into_iter().collect(), vec![int]), Nullability::NonNullable);
        let expr = is_null(col("a")).bind(&dtype).unwrap();
        let conditions = Conditions::compile(&dtype, Some(&expr), &[], &scandal::session::new_scan_session()).unwrap();
        let c = conditions.get(ConditionId(0));
        let path = c.decided_by().unwrap();
        for index in [Kind::Values, Kind::Refinement] {
            for reverse in [false, true] {
                let ledger = Ledger::default();
                for settles in [reverse, !reverse] {
                    for i in 0..100 {
                        let saved = if settles { 100 * u64::from(i % 5 == 0) } else { 20 };
                        ledger.observed((c.id(), 0), path, Kind::ColumnZones, 100, saved);
                        ledger.observed((c.id(), 0), path, index, 100, 100);
                    }
                    let exact = Offer { action: Action::Exact(c.id()), cost: 100., read: 0., credit: 0., saved: 1.,
                        settled: 1., target: c.id(), columns: SmallVec::new(), after: 0 };
                    let map = ledger.optional(0, c, path, Kind::ColumnZones, 1.);
                    let lookup = ledger.optional(1, c, path, index, 10.);
                    let choice = if settles { map.action } else { lookup.action };
                    assert_eq!(Offer::choose(&[exact, map, lookup]), Some(choice));
                }
            }
        }
    }

    #[test]
    fn shared_map_pays_once_and_cannot_save_a_bridged_read() {
        // Two comparisons cost 10 each. The 90 of transfer remains in
        // the joined range even if both comparisons disappear.
        let exact = |id| Offer { action: Action::Exact(id), cost: 100., read: 90., credit: 0.,
            saved: 0., settled: 0., target: id, columns: [(0, 90.)].into_iter().collect(), after: 0 };
        let map = |id| Offer { action: Action::Evidence(0), cost: 15., read: 0., credit: 10.,
            saved: 1., settled: 1., target: id, columns: SmallVec::new(), after: 0 };
        let (a, b) = (ConditionId(0), ConditionId(1));
        let mut offers = vec![exact(a), exact(b), map(a)];
        assert!(matches!(Offer::choose(&offers), Some(Action::Exact(_))));
        offers.push(map(b));
        assert_eq!(Offer::choose(&offers), Some(Action::Evidence(0)));
    }

    #[test]
    fn stale_observations_after_tightening() {
        let ledger = Ledger::default();
        let id = ConditionId(0);
        let path = Path::from(scandal::FieldOrdinal(0));
        ledger.filtered((id, 1), Form::Whole, 100, 100, 100, 100);
        ledger.filtered((id, 0), Form::Whole, 100, 100, 0, 100);
        ledger.observed((id, 1), &path, Kind::Values, 100, 100);
        ledger.observed((id, 0), &path, Kind::Values, 100, 0);
        assert_eq!(ledger.0.lock().filters[&id].rows, 100);
        assert_eq!(ledger.expected(id, Kind::Values), 0.625);
    }
}
