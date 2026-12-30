//! The host counts feature and the scheduler tests opt into work records.
use super::*;
#[cfg(any(test, feature = "counters"))]
pub(crate) type Counts = Arc<[AtomicU64; 7]>;
#[cfg(not(any(test, feature = "counters")))]
pub(crate) type Counts = ();
pub(crate) fn add(_c: &Counts, _i: usize, _n: u64) {
    #[cfg(any(test, feature = "counters"))]
    _c[_i].fetch_add(_n, Relaxed);
}
#[derive(Default)]
pub(crate) struct Records {
    pub(crate) traffic: Arc<crate::reads::Traffic>,
    pub(super) files: AtomicU64,
    // The first stretch has a single decision owner. Sample its actual
    // choices, including changes after each test, without tracing the scan.
    pub(super) order: Vec<AtomicUsize>,
    pages_decoded: AtomicU64,
    #[cfg(any(test, feature = "counters"))]
    pages: Vec<Counts>,
    #[cfg(any(test, feature = "counters"))]
    work: [AtomicU64; 9],
}
impl Records {
    pub(super) fn new(_n: usize, tests: usize) -> Self {
        Self {
            order: (0..tests).map(|_| AtomicUsize::default()).collect(),
            #[cfg(any(test, feature = "counters"))]
            pages: (0.._n).map(|_| Arc::default()).collect(),
            ..Self::default()
        }
    }
    pub(crate) fn column(&self, _i: usize) -> Counts {
        #[cfg(any(test, feature = "counters"))]
        {
            self.pages[_i].clone()
        }
    }
    pub(super) fn file(&self) {
        self.files.fetch_add(1, Relaxed);
    }
    pub(super) fn late_rejections(&self, rows: u64) {
        self.sample(2, rows);
    }
    pub(super) fn late(&self, _seat: &Seat) {
        #[cfg(any(test, feature = "counters"))]
        if let Some(&(_, n, _, _, _, ns)) = _seat.2.last() {
            self.sample(7, n);
            self.sample(8, ns)
        }
    }
    pub(super) fn group(&self, n: usize, ns: u64) {
        self.sample(3, 1);
        self.sample(4, n as u64);
        self.sample(5, ns)
    }
    pub(super) fn handoff(&self, ns: u64) {
        self.sample(6, ns)
    }
    fn sample(&self, _i: usize, _n: u64) {
        #[cfg(any(test, feature = "counters"))]
        self.work[_i].fetch_add(_n, Relaxed);
    }
    pub(super) fn page(
        &self,
        _l: &Program,
        _col: usize,
        _rows: u64,
        _value: &Decoded,
        _elapsed: u64,
    ) {
        self.pages_decoded.fetch_add(1, Relaxed);
        #[cfg(any(test, feature = "counters"))]
        {
            self.sample(
                _l.query
                    .conditions
                    .iter()
                    .any(|c| c.is_advice() && c.is_usable()) as usize,
                _rows,
            );
            let c = &self.pages[_col];
            add(c, 0, 1);
            add(c, 1, _rows);
            add(c, 2, _value.lock().as_ref().unwrap().array.nbytes());
            add(c, 6, _elapsed);
        }
    }
    pub(super) fn snapshot(&self) -> Stats {
        let stats = Stats {
            pages_decoded: self.pages_decoded.load(Relaxed),
            filter_order: self
                .order
                .iter()
                .rev()
                .map(|id| id.load(Relaxed))
                .filter(|&id| id != 0)
                .collect(),
            files_visited: self.files.load(Relaxed),
            ..self.traffic.snapshot()
        };
        #[cfg(not(any(test, feature = "counters")))]
        return stats;
        #[cfg(any(test, feature = "counters"))]
        {
            let n = |i: usize| self.work[i].load(Relaxed);
            Stats {
                rows_decoded: [n(0), n(1)],
                late_rejections: n(2),

                late_tests: [n(7), n(8)],
                aggregate_work: std::array::from_fn(|i| n(3 + i)),

                max_pages_per_column: self
                    .pages
                    .iter()
                    .map(|c| c[0].load(Relaxed))
                    .max()
                    .unwrap_or(0),
                column_work: self
                    .pages
                    .iter()
                    .map(|c| std::array::from_fn(|i| c[i].load(Relaxed)))
                    .collect(),
                ..stats
            }
        }
    }
}
