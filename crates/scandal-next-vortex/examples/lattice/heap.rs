//! Requested live Rust allocation sizes during a scan.
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[derive(Default)]
pub(super) struct Meter {
    live: AtomicUsize,
    peak: AtomicUsize,
}

pub(super) static HEAP: Meter = Meter { live: AtomicUsize::new(0), peak: AtomicUsize::new(0) };

impl Meter {
    pub(super) fn begin(&self) -> usize {
        let base = self.live.load(Relaxed);
        self.peak.store(base,Relaxed);
        base
    }

    pub(super) fn peak(&self,base:usize) -> usize {
        self.peak.load(Relaxed).saturating_sub(base)
    }

    pub(super) fn add(&self,n:usize) {
        let current = self.live.fetch_add(n,Relaxed) + n;
        self.peak.fetch_max(current,Relaxed);
    }

    pub(super) fn release(&self,n:usize) {
        self.live.fetch_sub(n,Relaxed);
    }
}

#[test]
fn excludes_setup_and_resets_after_a_larger_scan() {
    let meter = Meter::default();
    meter.add(100);
    let base = meter.begin();
    meter.add(25);
    meter.release(20);
    meter.add(35);
    meter.release(40);
    assert_eq!(meter.peak(base),40);
    let base = meter.begin();
    meter.add(1);
    assert_eq!(meter.peak(base),1);
}
