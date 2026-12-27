//! The host counts feature and the device tests opt into work records.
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
    /// Reads and bytes of the scan, for the host's metrics.
    issued: [AtomicU64; 3],
    pub(super) flying: AtomicUsize,
    pub(super) overlap: AtomicU64,
    pub(super) withdrawn: AtomicU64,
    pub(super) abandoned: AtomicU64,
    files: AtomicU64,
    pages_decoded: AtomicU64,
    #[cfg(any(test, feature = "counters"))]
    pages: Vec<Counts>,
    #[cfg(any(test, feature = "counters"))]
    work: [AtomicU64; 12],
}
impl Records {
    pub(super) fn new(_n: usize) -> Self {
        Self {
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
    pub(super) fn late(&self, _seat: &Seat) {
        #[cfg(any(test, feature = "counters"))]
        if let Some(&(_, n, cut, ns)) = _seat.2.last() {
            self.sample(4, cut);
            self.sample(10, n);
            self.sample(11, ns)
        }
    }
    pub(super) fn issue(&self, bytes: u64, bridged: u64) {
        if bridged > 0 {
            self.issued[2].fetch_add(bridged, Relaxed);
        }
        self.issued[1].fetch_add(bytes, Relaxed);
        self.issued[0].fetch_add(1, Relaxed);
    }
    pub(super) fn group(&self, n: usize, ns: u64) {
        self.sample(6, 1);
        self.sample(7, n as u64);
        self.sample(8, ns)
    }
    pub(super) fn handoff(&self, ns: u64) {
        self.sample(9, ns)
    }
    fn sample(&self, _i: usize, _n: u64) {
        #[cfg(any(test, feature = "counters"))]
        self.work[_i].fetch_add(_n, Relaxed);
    }
    pub(super) fn page(
        &self,
        _l: &Lattice,
        _col: usize,
        _rows: u64,
        _value: &Decoded,
        _elapsed: u64,
    ) {
        self.pages_decoded.fetch_add(1, Relaxed);
        #[cfg(any(test, feature = "counters"))]
        {
            self.sample(
                2 + _l
                    .query
                    .conditions
                    .iter()
                    .any(|c| c.is_advice() && c.is_usable()) as usize,
                _rows,
            );
            let c = &self.pages[_col];
            #[cfg(feature = "counters")]
            crate::counters::recipe();
            add(c, 0, 1);
            add(c, 1, _rows);
            add(c, 2, _value.lock().as_ref().unwrap().1.nbytes());
            add(c, 6, _elapsed);
        }
    }
    pub(super) fn snapshot(&self) -> Stats {
        let [reads, bytes_read, bytes_bridged] = self.issued.each_ref().map(|n| n.load(Relaxed));
        let stats = Stats {
            pages_decoded: self.pages_decoded.load(Relaxed),
            files_visited: self.files.load(Relaxed),
            bytes_in_flight: self.flying.load(Relaxed),
            bytes_overlapping: self.overlap.load(Relaxed),
            needs_withdrawn: self.withdrawn.load(Relaxed),
            bytes_abandoned: self.abandoned.load(Relaxed),
            reads,
            bytes_read,
            bytes_bridged,
            ..Stats::default()
        };
        #[cfg(not(any(test, feature = "counters")))]
        return stats;
        #[cfg(any(test, feature = "counters"))]
        {
            let n = |i: usize| self.work[i].load(Relaxed);
            Stats {
                reads,
                bytes_read,
                bytes_bridged,
                cursor_decoded: [n(2), n(3)],
                cursor_late: n(4),

                cursor_rechecks: [n(10), n(11)],
                cursor_folds: std::array::from_fn(|i| n(6 + i)),

                cursor_max_pages: self
                    .pages
                    .iter()
                    .map(|c| c[0].load(Relaxed))
                    .max()
                    .unwrap_or(0),
                cursor_columns: self
                    .pages
                    .iter()
                    .map(|c| std::array::from_fn(|i| c[i].load(Relaxed)))
                    .collect(),
                ..stats
            }
        }
    }
}
