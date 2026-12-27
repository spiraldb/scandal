//! What the scan has learned about its conditions, evidence and leaves.

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use std::hash::Hash;

use crate::condition::{Condition, ConditionId, Generation};
use crate::fields::Path;
use crate::policy::{Link, TRIAL_SHARE};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    TreeZones,
    ColumnZones,
    Membership,
    Dictionary,
    Joint,
    Refinement,
}

pub struct Ledger<K = ConditionId>(Mutex<Rates<K>>);

impl<K> Default for Ledger<K> {
    fn default() -> Self {
        Self(Mutex::new(Rates::default()))
    }
}

impl<K> Default for Rates<K> {
    fn default() -> Self {
        Self {
            opened: (0, 0),
            filters: FxHashMap::default(),
            evidence: FxHashMap::default(),
            leaves: FxHashMap::default(),
            pages: FxHashMap::default(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Rates<K> {
    /// Rows of the files that a limited scan opened, and their number.
    opened: (u64, u64),
    filters: FxHashMap<K, Filter>,
    evidence: FxHashMap<(K, Path, Kind), Experience>,
    /// Bytes and rows of leaves by column.
    leaves: FxHashMap<usize, (u64, u64)>,
    /// First child width of the last refinement, for estimating page coverage.
    pages: FxHashMap<usize, u64>,
}

#[derive(Default, Clone)]
struct Filter {
    rows: u64,
    rejected: u64,
    empty: u64,
    emptied_rows: u64,
    batches: u64,
    rate: Option<f64>,
    work: scandal_next_core::Work,
    generation: Generation,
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
    nanos: f64,
}

impl Experience {
    fn estimate(&self) -> (f64, f64) {
        if self.observations >= 2 && self.saved == 0. {
            return (0., 0.);
        }
        self.smoothed()
    }

    fn smoothed(&self) -> (f64, f64) {
        let n = f64::from(self.observations);
        (
            (self.saved * n + 0.25) / (n + 1.),
            (self.settled * n + 0.25) / (n + 1.),
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Action {
    Exact(ConditionId),
    Evidence(usize),
    Refine(ConditionId),
}

/// All costs in ns. Only exact work appears on the credit side.
pub struct Offer {
    pub action: Action,
    pub cost: f64,
    /// Transfer owed by an exact action or releasable by an optional one.
    pub read: f64,
    pub saved: f64,
    pub settled: f64,
    pub target: ConditionId,
    // Read and decode work already paid when an earlier conjunct
    // took this column. Evaluation is specific to the expression.
    columns: SmallVec<[usize; 2]>,
    pub after: u32,
}

impl Offer {
    pub fn exact(&self) -> bool {
        matches!(self.action, Action::Exact(_))
    }

    // Price the first two legal steps, then the remaining obligations.
    // Each purchase may replace several comparisons on one input.
    fn exact_plan(offers: &[Self], purchases: &[Action]) -> Option<(Action, f64)> {
        let cost = |o: &Self, paid: &[&Self]| {
            let shared = o
                .columns
                .iter()
                .filter(|f| paid.iter().any(|p| p.columns.contains(f)))
                .count();
            let mut read = o.read * (1. - shared as f64 / o.columns.len().max(1) as f64);
            let mut cpu = o.cost - o.read;
            // Exact filters save CPU per rejected row, but save a read only
            // on an empty batch. Finer leaves measure bytes avoided directly.
            let optional = purchases.iter().filter_map(|a| {
                offers
                    .iter()
                    .find(|p| p.target == o.target && p.action == *a)
            });
            for p in paid.iter().copied().chain(optional) {
                cpu *= 1. - p.saved;
                let released = if p.exact() { read } else { read.min(p.read) };
                read -= released
                    * if matches!(p.action, Action::Refine(_)) {
                        p.saved
                    } else {
                        p.settled
                    };
            }
            cpu + read
        };
        let remaining = |done| {
            offers
                .iter()
                .filter(move |o| o.exact() && Some(o.target) != done)
        };
        let legal = |o: &Self, done| remaining(done).all(|p| p.target.0 >= o.after);
        remaining(None)
            .filter(|o| legal(o, None))
            .map(|first| {
                let rest = || remaining(Some(first.target));
                let next = rest()
                    .filter(|o| legal(o, Some(first.target)))
                    .map(|second| {
                        cost(second, &[first])
                            + rest()
                                .filter(|o| o.target != second.target)
                                .map(|o| cost(o, &[first, second]))
                                .sum::<f64>()
                    })
                    .reduce(f64::min)
                    .unwrap_or(0.);
                (first, cost(first, &[]) + next)
            })
            .min_by(|a, b| a.1.total_cmp(&b.1).then(a.0.read.total_cmp(&b.0.read)))
            .map(|(o, total)| (o.action, total))
    }

    pub fn choose(offers: &[Self]) -> Option<Action> {
        let mut best = Self::exact_plan(offers, &[])?;
        let exact = best.1;
        for o in offers.iter().filter(|o| !o.exact()) {
            let left = |actions: &[Action]| Self::exact_plan(offers, actions).unwrap().1;
            let mut rest = left(&[o.action]);
            if o.cost + rest >= exact {
                continue;
            }
            // A competing purchase on the same obligation disappears
            // only if we settle the entire scope. Its credit cannot
            // exceed what the first purchase left.
            for other in offers
                .iter()
                .filter(|p| !p.exact() && p.action != o.action && p.target == o.target)
            {
                rest = rest.min((1. - o.settled) * other.cost + left(&[o.action, other.action]));
            }
            if o.cost + rest < best.1 {
                best = (o.action, o.cost + rest)
            }
        }
        Some(best.0)
    }
}

impl Ledger {
    pub fn exact(
        &self,
        c: &Condition,
        rows: u64,
        bytes: usize,
        link: Link,
        exposed: bool,
    ) -> Offer {
        let (rate, saved, settled) = self.filter(c.id(), c.generation());
        let cpu = rate.unwrap_or(3. * c.fields().len().max(1) as f64) * rows as f64;
        let read = link.time(
            bytes,
            if rate.is_some() {
                0.
            } else {
                bytes as f64 * 0.5
            },
            exposed,
        );
        let columns = c.input.columns.clone();
        Offer {
            action: Action::Exact(c.id()),
            cost: read + cpu,
            read,
            saved,
            settled: settled.unwrap_or_default(),
            target: c.id(),
            columns,
            after: c.must_follow().end,
        }
    }

    pub fn optional(
        &self,
        action: usize,
        c: &Condition,
        path: &Path,
        kind: Kind,
        cost: f64,
    ) -> Offer {
        let (saved, settled) = self.estimate(c.id(), c.generation(), path, kind);
        let action = if kind == Kind::Refinement {
            Action::Refine(c.id())
        } else {
            Action::Evidence(action)
        };
        Offer {
            action,
            cost,
            read: f64::INFINITY,
            saved,
            settled,
            target: c.id(),
            columns: SmallVec::new(),
            after: 0,
        }
    }
}

impl<K: Eq + Hash + Copy> Ledger<K> {
    pub(crate) fn estimate(
        &self,
        goal: K,
        generation: Generation,
        path: &Path,
        kind: Kind,
    ) -> (f64, f64) {
        let mut inner = self.0.lock();
        let entry = inner
            .evidence
            .entry((goal, path.clone(), kind))
            .or_default();
        if entry.generation < generation {
            *entry = Experience {
                generation,
                ..Default::default()
            }
        }
        entry.attempts = entry.attempts.wrapping_add(1);
        let trial = entry.attempts.is_multiple_of((1. / TRIAL_SHARE) as u32);
        // Membership can only reject the entire domain or leave it
        // unchanged. Start the binary outcome with equal odds.
        if kind == Kind::Membership && entry.observations == 0 {
            return (0.5, 0.5);
        }
        if trial || entry.generation > generation {
            Experience::default()
        } else {
            *entry
        }
        .estimate()
    }

    pub(crate) fn filter(
        &self,
        goal: K,
        generation: Generation,
    ) -> (Option<f64>, f64, Option<f64>) {
        self.0.lock().filter(goal, generation)
    }

    pub fn observed(
        &self,
        key: (K, Generation),
        path: &Path,
        kind: Kind,
        tested: u64,
        decided: u64,
    ) {
        self.0.lock().observed(key, path, kind, tested, decided, 0);
    }

    pub fn filtered(&self, key: (K, Generation), rows: u64, rejected: u64, nanos: u64) {
        self.0.lock().filtered(key, rows, rejected, nanos);
    }

    #[cfg(test)]
    pub fn expected(&self, condition: impl Into<K>, kind: Kind) -> f64 {
        self.0.lock().expected(condition, kind)
    }
}

impl<K: Eq + Hash + Copy> Rates<K> {
    /// Half a success and half a miss before the first observation.
    pub(crate) fn evidence_price(
        &self, goal: K, generation: Generation, path: &Path, kind: Kind,
    ) -> (f64, f64, bool) {
        let Some(e) = self.evidence.get(&(goal, path.clone(), kind))
            .filter(|e| e.generation == generation) else { return (0.5, 0., false) };
        let n = f64::from(e.observations);
        ((e.saved * n + 0.5) / (n + 1.), e.nanos, true)
    }

    /// A one-row residual contributes one row of evidence about empty
    /// stretches. Start with one stretch at the observed rejection rate.
    pub(crate) fn rejection(&self, goal: K, rows: u64) -> (f64, f64) {
        let Some(f) = self.filters.get(&goal) else { return (0.5, 0.5) };
        let cut = (f.rejected as f64 + 0.5) / (f.rows as f64 + 1.);
        let weight = rows.max(1) as f64;
        (cut, (f.emptied_rows as f64 + weight * cut) / (f.rows as f64 + weight))
    }

    pub(crate) fn width(&self, col: usize) -> Option<u64> {
        self.pages.get(&col).copied()
    }
    pub(crate) fn record_width(&mut self, col: usize, width: u64) {
        self.pages.insert(col, width.max(1));
    }

    pub(crate) fn rows(&self, goal: K) -> u64 {
        self.filters.get(&goal).map_or(0, |f| f.rows)
    }

    pub(crate) fn recipe(&self, goal: K) -> Option<(f64, f64)> {
        self.filters.get(&goal)?.work.price()
    }

    pub(crate) fn filter(
        &self,
        goal: K,
        generation: Generation,
    ) -> (Option<f64>, f64, Option<f64>) {
        let inner = self;
        let sample = inner
            .filters
            .get(&goal)
            .filter(|f| f.generation == generation);
        let saved = sample.map_or(0.5, |f| (f.rejected as f64 + 0.5) / (f.rows as f64 + 1.));
        let settled = sample.map(|f| f.empty as f64 / f.batches as f64);
        (sample.and_then(|f| f.rate), saved, settled)
    }

    pub fn observed(
        &mut self,
        key: (K, Generation),
        path: &Path,
        kind: Kind,
        tested: u64,
        decided: u64,
        nanos: u64,
    ) {
        if tested == 0 {
            return;
        }
        let inner = self;
        let entry = inner
            .evidence
            .entry((key.0, path.clone(), kind))
            .or_default();
        if key.1 < entry.generation {
            return;
        }
        if key.1 > entry.generation {
            *entry = Experience {
                generation: key.1,
                ..Default::default()
            }
        }
        entry.observations = entry.observations.saturating_add(1);
        // Keep adapting after a change of distribution without
        // fixing the history length in advance.
        let weight = 1. / f64::from(entry.observations).sqrt();
        let fraction = decided as f64 / tested as f64;
        entry.saved += weight * (fraction - entry.saved);
        entry.settled += weight * (f64::from(tested == decided) - entry.settled);
        entry.nanos += weight * (nanos as f64 - entry.nanos);
    }

    #[cfg(test)]
    pub fn expected(&self, condition: impl Into<K>, kind: Kind) -> f64 {
        let condition = condition.into();
        self.evidence
            .iter()
            .find(|((id, _, k), _)| *id == condition && *k == kind)
            .map_or(0.25, |(_, e)| e.estimate().0)
    }

    pub fn filtered(
        &mut self,
        (condition, generation): (K, Generation),
        rows: u64,
        rejected: u64,
        nanos: u64,
    ) {
        let inner = self;
        let entry = inner.filters.entry(condition).or_default();
        if generation < entry.generation {
            return;
        }
        if generation > entry.generation {
            *entry = Filter {
                generation,
                ..Default::default()
            }
        }
        entry.rows += rows;
        entry.rejected += rejected;
        entry.batches += 1;
        entry.empty += u64::from(rows == rejected);
        entry.emptied_rows += rows * u64::from(rows == rejected);
        if rows > 0 && nanos > 0 {
            entry.work.add(rows, nanos);
            let rate = nanos as f64 / rows as f64;
            entry.rate = Some(entry.rate.unwrap_or(rate).min(rate));
        }
    }
}

impl Ledger {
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
        conditions
            .map(|id| {
                inner.filters.get(&id).map_or(0.5, |f| {
                    1. - (f.rejected as f64 + 50.) / (f.rows as f64 + 100.)
                })
            })
            .fold(1., f64::min)
    }

    pub fn page_width(&self, field: usize) -> Option<u64> {
        self.0.lock().pages.get(&field).copied()
    }

    pub fn refined(&self, field: usize, width: u64) {
        if width > 0 {
            self.0.lock().pages.insert(field, width);
        }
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
        fields
            .filter_map(|field| inner.leaves.get(&field))
            .map(|&(bytes, rows)| bytes as f64 / rows.max(1) as f64)
            .reduce(|a, b| a + b)
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, Nullability, PType, StructFields};
    use vortex_expr::col;
    use vortex_functions::expr::is_null;

    use super::*;
    use crate::condition::Conditions;

    #[test]
    fn sparse_with_frozen_clock() {
        let ledger = Ledger::default();
        for _ in 0..4 {
            ledger.filtered((ConditionId(0), 0), 1, 1, 0);
        }
        let inner = ledger.0.lock();
        let f = &inner.filters[&ConditionId(0)];
        assert_eq!((f.rows, f.empty, f.rate), (4, 4, None));
    }

    #[test]
    fn only_empty_batches_save_a_later_transfer() {
        // Both tests reject half their rows. The slower test can pay for
        // going first only if whole batches (and thus reads) disappear.
        let exact = |id, cpu, read, settled| Offer {
            action: Action::Exact(ConditionId(id)),
            cost: cpu + read,
            read,
            saved: 0.5,
            settled,
            target: ConditionId(id),
            columns: SmallVec::new(),
            after: 0,
        };
        for (settled, first, total) in [(0., 0, 120.), (0.5, 1, 75.)] {
            let offers = [exact(0, 10., 100., 0.), exact(1, 20., 0., settled)];
            assert_eq!(
                Offer::exact_plan(&offers, &[]),
                Some((Action::Exact(ConditionId(first)), total))
            );
        }
    }

    #[test]
    fn lookup_and_refinement_reverse_after_drift() {
        let int = DType::Primitive(PType::I64, Nullability::Nullable);
        let dtype = DType::Struct(
            StructFields::new(["a"].into_iter().collect(), vec![int]),
            Nullability::NonNullable,
        );
        let expr = is_null(col("a")).bind(&dtype).unwrap();
        let conditions = Conditions::compile(
            &dtype,
            Some(&expr),
            &[],
            &scandal::session::new_scan_session(),
        )
        .unwrap();
        let c = conditions.get(ConditionId(0));
        let path = c.decided_by().unwrap();
        for index in [Kind::Dictionary, Kind::Refinement] {
            for reverse in [false, true] {
                let ledger = Ledger::default();
                for settles in [reverse, !reverse] {
                    // Replay the same scopes in both orders. The index always
                    // settles its scope, so an index first costs 10 every time.
                    let mut map_first = 0;
                    for i in 0..100 {
                        let saved = if settles {
                            100 * u64::from(i % 5 == 0)
                        } else {
                            20
                        };
                        map_first += 1 + 10 * u64::from(saved < 100);
                        ledger.observed((c.id(), 0), path, Kind::ColumnZones, 100, saved);
                        ledger.observed((c.id(), 0), path, index, 100, 100);
                    }
                    let exact = Offer {
                        action: Action::Exact(c.id()),
                        cost: 100.,
                        read: 0.,
                        saved: 1.,
                        settled: 1.,
                        target: c.id(),
                        columns: SmallVec::new(),
                        after: 0,
                    };
                    let map = ledger.optional(0, c, path, Kind::ColumnZones, 1.);
                    let lookup = ledger.optional(1, c, path, index, 10.);
                    let choice = if map_first < 100 * 10 {
                        map.action
                    } else {
                        lookup.action
                    };
                    assert_eq!(Offer::choose(&[exact, map, lookup]), Some(choice));
                }
            }
        }
    }

    #[test]
    fn shared_map_pays_once_and_cannot_save_a_bridged_read() {
        // Two comparisons cost 10 each. The 90 of transfer remains in
        // the joined range even if both comparisons disappear.
        let exact = |id| Offer {
            action: Action::Exact(id),
            cost: 100.,
            read: 90.,
            saved: 0.,
            settled: 0.,
            target: id,
            columns: SmallVec::from_slice(&[0]),
            after: 0,
        };
        let map = |id| Offer {
            action: Action::Evidence(0),
            cost: 15.,
            read: 0.,
            saved: 1.,
            settled: 1.,
            target: id,
            columns: SmallVec::new(),
            after: 0,
        };
        let (a, b) = (ConditionId(0), ConditionId(1));
        let mut offers = vec![exact(a), exact(b), map(a)];
        let with_map =
            |offers: &[Offer]| 15. + Offer::exact_plan(offers, &[Action::Evidence(0)]).unwrap().1;
        assert_eq!(Offer::exact_plan(&offers, &[]).unwrap().1, 110.);
        assert_eq!(with_map(&offers), 115.);
        assert!(matches!(Offer::choose(&offers), Some(Action::Exact(_))));
        offers.push(map(b));
        assert_eq!(with_map(&offers), 105.);
        assert_eq!(Offer::choose(&offers), Some(Action::Evidence(0)));
    }

    #[test]
    fn a_miss_can_recover_and_a_residual_is_not_a_full_stretch() {
        let mut book = Rates::default();
        let path = Path::from(scandal::FieldOrdinal(0));
        let price = |book: &Rates<usize>| book.evidence_price(0, 0, &path, Kind::Membership);
        book.observed((0, 0), &path, Kind::Membership, 10, 0, 2300);
        let (p, cpu, _) = price(&book);
        assert!(p > 0. && p < 0.5 && cpu == 2300.);
        book.observed((0, 0), &path, Kind::Membership, 10, 10, 1100);
        assert!(price(&book).0 > p);
        book.filtered((0, 0), 65536, 65535, 1);
        book.filtered((1, 0), 1, 1, 1);
        let a = book.rejection(0, 65536).1;
        let b = book.rejection(1, 65536).1;
        assert!(a / 1. > b / 10. && b < 1.);
    }

    #[test]
    fn stale_observations_after_tightening() {
        let ledger = Ledger::default();
        let id = ConditionId(0);
        let path = Path::from(scandal::FieldOrdinal(0));
        ledger.filtered((id, 1), 100, 100, 100);
        ledger.filtered((id, 0), 100, 0, 100);
        ledger.observed((id, 1), &path, Kind::Dictionary, 100, 100);
        ledger.observed((id, 0), &path, Kind::Dictionary, 100, 0);
        assert_eq!(ledger.0.lock().filters[&id].rows, 100);
        assert_eq!(ledger.expected(id, Kind::Dictionary), 0.625);
    }
}
