//! One bank for the scans of a process or of a query, and the one place where a host says its
//! limit.

use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use scandal_next_core as core;
use scandal_next_core::seam;

use super::owner::Owner;
use crate::recipes::Engine;

/// Memory and reads at a time for every scan that is opened with it, and the device that does
/// their reads. A scan names its objects as this device opens them ([`super::Config::objects`]) and
/// steps on the device's clock. No step of such a scan hands reads to its host.
///
/// Credit that one scan gives back may be what another waits for, so each scan tells all of them
/// after it has worked. The device does the same after a landing, with [`Bank::wake`].
pub struct Bank {
    pub(super) budget: core::Budget<Engine>,
    scans: Mutex<Arc<Vec<Weak<Owner>>>>,
}

impl Bank {
    /// `device` starts the reads it is given and returns at once. It completes each of them from
    /// any thread, or drops it, and then calls [`Bank::wake`].
    pub fn new(memory: usize, reads: usize, device: impl Fn(Vec<seam::Read<Engine>>) + Send + Sync + 'static) -> Arc<Self> {
        let budget = Arc::new(std::sync::Mutex::new(core::Bank::new(memory, reads.max(1), device)));
        Arc::new(Self { budget, scans: Mutex::default() })
    }

    /// For a device's own tests of the core. A host opens its scans with [`super::Config::bank`].
    pub fn budget(&self) -> &core::Budget<Engine> { &self.budget }

    /// Something came back to the bank: every scan whose worker the core chose, or that has
    /// output, notifies its host.
    pub fn wake(&self) {
        let scans = Arc::clone(&self.scans.lock());
        for scan in scans.iter().filter_map(Weak::upgrade) { scan.heard() }
    }

    pub(super) fn join(&self, scan: &Arc<Owner>) {
        let mut scans = self.scans.lock();
        let mut live: Vec<_> = scans.iter().filter(|scan| scan.strong_count() > 0).cloned().collect();
        live.push(Arc::downgrade(scan));
        *scans = Arc::new(live);
    }
}
