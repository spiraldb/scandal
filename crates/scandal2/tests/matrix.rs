//! The same scheduler and result oracle run in both threading models.
#![allow(
    clippy::tests_outside_test_module,
    clippy::unwrap_used,
    clippy::expect_used
)]
mod support {
    pub mod drivers;
    pub mod layout;
    pub mod vector;
}

use parking_lot::{Condvar, Mutex};
use scandal2::{Action, Completion, Compute, Error, Kind, Read, Scheduler};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use support::drivers::{Host, asynchronous, threaded};
use support::layout::Table;
use support::vector::Vector;

const ROWS: usize = 1024;
struct Fixture {
    buffers: Mutex<hashbrown::HashMap<u64, [u8; 8]>>,
    core: Mutex<Scheduler>,
    vector: Vector,
    checksum: AtomicU64,
    limit: bool,
    output: (Mutex<bool>, Condvar),
}

impl Fixture {
    fn new(table: Arc<Table>, limit: bool) -> Self {
        Self {
            buffers: Default::default(),
            core: Mutex::new(Scheduler::new(table, 4, 4 * 65536).unwrap()),
            vector: Vector::new(),
            checksum: AtomicU64::new(0),
            limit,
            output: Default::default(),
        }
    }
}

impl Host for Fixture {
    fn next(&self) -> Action {
        self.core.lock().poll()
    }

    fn complete(&self, event: Completion) {
        let hit = self.limit && matches!(event, Completion::Computed(1));
        let mut core = self.core.lock();
        core.complete(event).unwrap();
        if hit {
            core.cancel();
            *self.output.0.lock() = true;
            self.output.1.notify_all();
        }
        self.buffers.lock().retain(|k, _| core.retains(*k));
    }

    fn read(&self, read: Read) -> Completion {
        let ordinal = read.ordinal;
        if self.limit && ordinal != 1 {
            let mut guard = self.output.0.lock();
            self.output
                .1
                .wait_while_for(&mut guard, |output| !*output, Duration::from_secs(5));
            assert!(*guard, "other reads waited for a stalled request");
        }
        match read.kind {
            Kind::Metadata => Completion::Metadata {
                ordinal,
                keep: true,
            },
            Kind::Payload => {
                self.buffers
                    .lock()
                    .insert(ordinal, (ordinal * ROWS as u64).to_le_bytes());
                Completion::Payload(ordinal)
            }
        }
    }

    fn compute(&self, task: Compute) -> Completion {
        let start = u64::from_le_bytes(self.buffers.lock().remove(&task.ordinal).unwrap());
        let value = self
            .vector
            .checksum(start, if self.limit { 1 } else { ROWS });
        self.checksum.fetch_add(value, Ordering::Relaxed);
        Completion::Computed(task.ordinal)
    }
}

fn exercise(run: fn(Arc<Fixture>, usize), workers: usize) {
    for lazy in [false, true] {
        for limit in [false, true] {
            let groups = if limit { 1_000_000 } else { 300 };
            let table = if lazy {
                Table::lazy(groups)
            } else {
                Table::flat(groups)
            };
            let table = Arc::new(table.limit_visits(if limit { 4 } else { 300 }));
            let host = Arc::new(Fixture::new(Arc::clone(&table), limit));
            run(Arc::clone(&host), workers);
            let core = host.core.lock();
            assert_eq!(core.error(), None);
            assert!(host.buffers.lock().is_empty());
            let m = core.metrics();
            let n = groups * ROWS as u64;
            assert_eq!(
                host.checksum.load(Ordering::Relaxed),
                if limit {
                    ROWS as u64 + 1
                } else {
                    n * (n + 1) / 2
                }
            );
            assert_eq!(m.retained, 0);
            assert!(m.peak_regions <= 4 && m.peak_bytes <= 4 * 65536);
            assert_eq!(table.visits() as u64, m.claimed);
            assert_eq!(
                table.pages(),
                if lazy { if limit { 1 } else { 2 } } else { 0 }
            );
            assert_eq!(m.computed, if limit { 1 } else { groups });
        }
    }
}

#[test]
fn fixed_workers() {
    for workers in [1, 4] {
        exercise(threaded, workers);
    }
}

#[test]
fn tokio_workers() {
    for workers in [1, 4] {
        exercise(asynchronous, workers);
    }
}

#[test]
fn prune_refill_and_failure_drain() {
    let mut core = Scheduler::new(Arc::new(Table::lazy(100)), 4, 65536).unwrap();
    for ordinal in 0..8 {
        assert_eq!(
            core.poll(),
            Action::Read(Read {
                ordinal,
                kind: Kind::Metadata
            })
        );
        if ordinal == 0 {
            assert_eq!(core.poll(), Action::Wait);
        }
        core.complete(Completion::Metadata {
            ordinal,
            keep: false,
        })
        .unwrap();
    }
    for _ in 0..3 {
        assert!(matches!(core.poll(), Action::Read(_)));
    }
    assert_eq!(
        core.complete(Completion::Computed(8)),
        Err(Error::UnexpectedCompletion(8))
    );
    core.complete(Completion::ReadFailed(Read {
        ordinal: 9,
        kind: Kind::Metadata,
    }))
    .unwrap();
    assert_eq!(core.poll(), Action::Wait);
    for ordinal in [10, 8] {
        core.complete(Completion::Metadata {
            ordinal,
            keep: true,
        })
        .unwrap();
    }
    assert_eq!(core.poll(), Action::Done);
    assert_eq!(core.error(), Some(Error::Failed(9)));
    assert_eq!(core.metrics().retained, 0);
    assert_eq!(core.metrics().pruned, 8);
}

#[test]
fn runnable_batch_preempts_discovery_even_when_the_tail_prunes_immediately() {
    let mut s =
        Scheduler::new(Arc::new(Table::lazy(1_000_000).limit_visits(1)), 2, 131072).unwrap();
    assert!(matches!(s.poll(), Action::Read(_)));
    s.complete(Completion::Metadata {
        ordinal: 0,
        keep: true,
    })
    .unwrap();
    assert!(matches!(s.poll(), Action::Read(_)));
    assert_eq!(
        s.complete(Completion::ReadFailed(Read {
            ordinal: 0,
            kind: Kind::Metadata
        })),
        Err(Error::UnexpectedCompletion(0))
    );
    s.complete(Completion::Payload(0)).unwrap();
    assert_eq!(s.poll(), Action::Compute(Compute { ordinal: 0 }));
    s.cancel();
    assert!(s.retains(0));
    s.complete(Completion::Computed(0)).unwrap();
    assert_eq!(s.poll(), Action::Done);
}

#[test]
fn optional_evidence_can_save_a_read_but_cannot_stall_the_transport() {
    for early in [true, false] {
        let mut core = Scheduler::new(Arc::new(Table::lazy(2)), 2, 131072).unwrap();
        assert_eq!(core.poll_with_capacity(0, 1), Action::Wait);
        assert_eq!(core.metrics().claimed, 0);
        assert_eq!(
            core.poll(),
            Action::Read(Read {
                ordinal: 0,
                kind: Kind::Metadata
            })
        );
        core.complete(Completion::MayPrune(0)).unwrap();
        assert_eq!(
            core.poll(),
            Action::Read(Read {
                ordinal: 1,
                kind: Kind::Metadata
            })
        );
        if early {
            assert!(core.prove_empty(0));
        }
        core.complete(Completion::Metadata {
            ordinal: 1,
            keep: false,
        })
        .unwrap();
        if !early {
            assert_eq!(
                core.poll(),
                Action::Read(Read {
                    ordinal: 0,
                    kind: Kind::Payload
                })
            );
            assert!(!core.prove_empty(0));
            core.complete(Completion::Payload(0)).unwrap();
            assert_eq!(core.poll_with_capacity(1, 0), Action::Wait);
            assert_eq!(
                core.poll_with_capacity(0, 1),
                Action::Compute(Compute { ordinal: 0 })
            );
            core.complete(Completion::Computed(0)).unwrap();
        }
        assert_eq!(core.poll(), Action::Done);
        assert_eq!(core.metrics().avoided_payloads, u64::from(early));
        assert_eq!(core.metrics().speculative_payloads, u64::from(!early));
        assert_eq!(core.metrics().retained, 0);
    }
}

#[test]
fn immediate_pruning_does_not_starve_a_deferred_payload() {
    let mut core =
        Scheduler::new(Arc::new(Table::lazy(1_000_000).limit_visits(2)), 2, 131072).unwrap();
    assert!(matches!(core.poll(), Action::Read(_)));
    core.complete(Completion::MayPrune(0)).unwrap();
    assert!(matches!(core.poll(), Action::Read(_)));
    core.complete(Completion::Metadata {
        ordinal: 1,
        keep: false,
    })
    .unwrap();
    assert_eq!(
        core.poll(),
        Action::Read(Read {
            ordinal: 0,
            kind: Kind::Payload
        })
    );
}
