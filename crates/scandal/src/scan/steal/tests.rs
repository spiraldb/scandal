use std::sync::Arc;
use std::task::{Wake, Waker};

use super::{DequeSummary, DequeTotals, MIN_PENDING_BYTES, StealPool, StealableTask, TaskWeight};

fn rescan(weights: &[TaskWeight]) -> DequeSummary {
    let mut summary = DequeSummary::default();
    for weight in weights {
        match *weight {
            TaskWeight::Pending(bytes) => {
                summary.pending_count += 1;
                summary.pending_bytes = summary
                    .pending_bytes
                    .saturating_add(bytes.max(MIN_PENDING_BYTES));
            }
            TaskWeight::Emit(bytes) | TaskWeight::Unlock(bytes) => {
                summary.ready_count += 1;
                summary.ready_bytes = summary.ready_bytes.saturating_add(bytes);
                summary.has_ready_emit |= matches!(weight, TaskWeight::Emit(_));
                summary.has_ready_unlock |= matches!(weight, TaskWeight::Unlock(_));
            }
        }
    }
    summary
}

#[test]
fn mixed_slot_removals_undo_saturation_and_clear_only_the_last_ready_flag() {
    let mut totals = DequeTotals::default();
    let mut slots = Vec::new();
    for bytes in [0, 1, 4095, 4096, 4097, usize::MAX, usize::MAX, 73] {
        for make in [TaskWeight::Pending, TaskWeight::Unlock, TaskWeight::Emit] {
            totals.add(make(bytes));
            slots.push(make(bytes));
            assert_eq!(totals.summary(), rescan(&slots));
        }
    }
    while !slots.is_empty() {
        totals.remove(slots.remove(slots.len() * 3 / 4));
        assert_eq!(totals.summary(), rescan(&slots));
    }
}

#[test]
fn owner_pops_peer_thefts_and_handoffs_match_fifo_rescan() {
    let pool = StealPool::new(false, None);
    let owner = pool.register();
    let peer = pool.register();
    let mut hint = 0;
    let mut slots = Vec::new();
    for wave in 0..16 {
        for estimated_bytes in [usize::MAX, wave, 0, 1000] {
            owner.push_back(StealableTask::BenchDummy { estimated_bytes });
            slots.push(TaskWeight::Emit(estimated_bytes));
            assert_eq!(owner.summary(), rescan(&slots));
        }
        assert!(pool.try_steal(&peer, &mut hint).is_some());
        slots.remove(0);
        assert_eq!(owner.summary(), rescan(&slots));
        assert!(owner.pop_bench_ready());
        slots.remove(0);
        assert_eq!(owner.summary(), rescan(&slots));
        if wave % 4 == 3 {
            assert_eq!(owner.drain_all().len(), slots.len());
            slots.clear();
            assert_eq!(owner.summary(), rescan(&slots));
        }
        assert_eq!(pool.total_len(), slots.len());
    }
    pool.unregister(&owner);
    pool.unregister(&peer);
}

#[test]
fn idle_probe_recovers_missed_work_without_another_notification() {
    let pool = StealPool::new(false, None);
    let workers: Vec<_> = (0..9).map(|_| pool.register()).collect();
    let thief = &workers[0];
    let victim = &workers[8];
    victim.push_back(StealableTask::BenchDummy {
        estimated_bytes: 17,
    });
    let epoch = pool.epoch();
    let mut hint = 0;

    // The victim is outside the first window. The next probe reaches it
    // while another reader holds the deque lock. Neither miss creates a wake.
    assert!(pool.try_steal(thief, &mut hint).is_none());
    assert!(pool.ready_peer(thief, &mut hint));
    assert_eq!(hint, 8);
    {
        let _reader = victim.state.lock();
        assert!(pool.try_steal(thief, &mut hint).is_none());
    }
    assert!(!pool.waiter_at(epoch).has_advanced());
    assert!(pool.ready_peer(thief, &mut hint));
    assert!(pool.try_steal(thief, &mut hint).is_some());
    assert!(!pool.ready_peer(thief, &mut hint));
    assert!(pool.waiter_at(epoch).has_advanced());
    for worker in workers {
        pool.unregister(&worker);
    }
}

struct RetireOnWake(Arc<StealPool>);

impl Wake for RetireOnWake {
    fn wake(self: Arc<Self>) {
        assert!(
            self.0.registry.try_write().is_some(),
            "worker retirement would deadlock"
        );
        assert_eq!(self.0.total_len(), 0);
    }
}

#[test]
fn final_steal_can_wake_a_retiring_worker() {
    let pool = StealPool::new(false, None);
    let owner = pool.register();
    let peer = pool.register();
    owner.push_back(StealableTask::BenchDummy { estimated_bytes: 1 });
    let waiter = pool.waiter_at(pool.epoch());
    let _subscription = waiter
        .register_scoped(Waker::from(Arc::new(RetireOnWake(pool.clone()))))
        .expect("park");
    assert!(pool.try_steal(&peer, &mut 0).is_some());
    assert!(waiter.has_advanced());
    pool.unregister(&owner);
    pool.unregister(&peer);
}
