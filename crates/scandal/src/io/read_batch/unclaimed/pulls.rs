//! An unordered scan can share its set of parked consumers across the batches
//! present at registration. A batch keeps its own denial watermark.
//! The group is a leaf lock. Never acquire a wave or wake a
//! consumer while holding the group lock.

use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use smallvec::SmallVec;

use super::{InputWait, PullSnapshot};

#[derive(Debug)]
pub(crate) struct ParkedPulls(Mutex<Group>);

#[derive(Debug)]
struct Group {
    sealed: bool,
    waits: SmallVec<[Weak<InputWait>; 1]>,
}

impl ParkedPulls {
    pub(crate) fn new(wait: &Arc<InputWait>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Group {
            sealed: false,
            waits: smallvec::smallvec![Arc::downgrade(wait)],
        })))
    }

    pub(crate) fn join(&self, wait: &Arc<InputWait>) -> bool {
        let mut group = self.0.lock();
        if group.sealed {
            return false;
        }
        group.waits.retain(|w| pending(w, |_| true));
        group.waits.push(Arc::downgrade(wait));
        true
    }
}

fn pending(wait: &Weak<InputWait>, accept: impl Fn(&InputWait) -> bool) -> bool {
    wait.upgrade().is_some_and(|w| w.pending() && accept(&w))
}

impl Group {
    // Epoch invalidation is permanent. After a broadcast the first wave
    // removes the expired prefix once on behalf of every sibling. Both
    // pending() and protect_progress() can fail only for an expired pull.
    fn first(&mut self, protect: bool) -> Option<&Weak<InputWait>> {
        let expired = self
            .waits
            .iter()
            .take_while(|w| !pending(w, |wait| !protect || wait.protect_progress()))
            .count();
        if expired != 0 {
            self.waits.drain(..expired);
        }
        self.waits.first()
    }
}

pub(super) enum PullDependency {
    One(PullSnapshot),
    Shared {
        group: Arc<ParkedPulls>,
        yielded: u64,
    },
}

impl PullDependency {
    pub(super) fn new(
        wait: &Arc<InputWait>,
        group: Option<&Arc<ParkedPulls>>,
        yielded: u64,
    ) -> Self {
        match group {
            None => Self::One(PullSnapshot {
                wait: Arc::downgrade(wait),
                yielded,
            }),
            Some(group) => Self::Shared {
                group: Arc::clone(group),
                yielded,
            },
        }
    }

    pub(super) fn seal(&self) {
        if let Self::Shared { group, .. } = self {
            group.0.lock().sealed = true;
        }
    }

    pub(super) fn retain_active(&self) -> bool {
        match self {
            Self::One(pull) => pending(&pull.wait, |_| true),
            Self::Shared { group, .. } => group.0.lock().first(false).is_some(),
        }
    }

    pub(super) fn first_pending(&self) -> Option<PullSnapshot> {
        match self {
            Self::One(pull) => pending(&pull.wait, |_| true).then(|| pull.clone()),
            Self::Shared { group, yielded } => Some(PullSnapshot {
                wait: group.0.lock().first(false)?.clone(),
                yielded: *yielded,
            }),
        }
    }

    pub(super) fn protect_progress(&self) -> bool {
        match self {
            Self::One(pull) => pending(&pull.wait, InputWait::protect_progress),
            Self::Shared { group, .. } => group.0.lock().first(true).is_some(),
        }
    }
}
