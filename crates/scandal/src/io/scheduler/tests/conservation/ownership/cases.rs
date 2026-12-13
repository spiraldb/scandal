use super::*;

const LEFT: Key = Key {
    scheduler: 0,
    object: 0,
};
const RIGHT: Key = Key {
    scheduler: 0,
    object: 1,
};
const PEER: Key = Key {
    scheduler: 1,
    object: 0,
};

#[test]
fn two_consumers_one_grant_until_the_last_view() {
    for retained in [false, true] {
        for copy in [false, true] {
            let mut run = Run::new(if copy { 128 } else { 64 });
            run.subscribe(0, LEFT, false);
            run.subscribe(1, LEFT, retained);
            run.issue(0);
            run.withdraw(0);
            run.settle(LEFT, true);
            run.take(1, 0);
            run.slice(0, 1);
            run.slice(0, 2);
            if copy {
                run.copy(0, 3);
                run.slice(3, 4);
                run.release(3);
            }
            run.release(0);
            run.release(1);
            if retained {
                run.clear(1);
            }
            run.release(2);
            if copy {
                run.release(4);
            }
            run.finish();
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Leave {
    Queued,
    Issued,
    Unpolled,
    Take,
}

#[test]
fn withdrawal_matrix() {
    let stages = [Leave::Queued, Leave::Issued, Leave::Unpolled, Leave::Take];
    for first in stages {
        for second in stages {
            for success in [false, true] {
                for rejoin in [false, true] {
                    if [first, second] == [Leave::Queued; 2] && (rejoin || !success) {
                        continue;
                    }
                    shared([first, second], success, rejoin);
                }
            }
        }
    }
}

fn shared(leave: [Leave; 2], success: bool, rejoin: bool) {
    let mut run = Run::new(64);
    for id in 0..2 {
        run.subscribe(id, LEFT, false);
    }
    for stage in [Leave::Queued, Leave::Issued] {
        for (id, when) in leave.iter().enumerate() {
            if *when == stage {
                run.withdraw(id);
            }
        }
        if stage == Leave::Queued {
            run.issue(0);
        }
    }
    if leave == [Leave::Queued; 2] {
        run.finish();
        return;
    }
    if rejoin {
        run.subscribe(2, LEFT, false);
        run.issue(0); // An issued transfer already covers the new subscriber.
    }
    run.settle(LEFT, success);
    for (id, when) in leave
        .into_iter()
        .chain(rejoin.then_some(Leave::Take))
        .enumerate()
    {
        match when {
            Leave::Unpolled => run.withdraw(id),
            Leave::Take => {
                run.take(id, id);
                if success {
                    run.release(id);
                }
            }
            Leave::Queued | Leave::Issued => {}
        }
    }
    run.finish();
}

#[test]
fn independent_requests_settle_in_any_order() {
    for other in [RIGHT, PEER] {
        for order in [[LEFT, other], [other, LEFT]] {
            let mut run = Run::new(128);
            run.subscribe(0, LEFT, false);
            run.subscribe(1, other, false);
            run.issue(0);
            if other == PEER {
                run.issue(1);
            }
            run.settle(order[0], true);
            run.settle(order[1], true);
            run.take(0, 0);
            run.take(1, 1);
            run.release(1);
            run.release(0);
            run.finish();
        }
    }
}

#[test]
fn wrong_delivery_with_identical_counts_and_credit_is_detected() {
    let mut run = Run::new(128);
    run.subscribe(0, LEFT, false);
    run.subscribe(1, RIGHT, false);
    run.issue(0);
    run.settle(LEFT, true);
    run.settle(RIGHT, true);
    run.take(0, 0);
    run.take(1, 1);
    let mut swapped = run.views.clone();
    run.views.insert(0, swapped.remove(&1).unwrap());
    run.views.insert(1, swapped.remove(&0).unwrap());
    assert_eq!(run.ledger.charged(), 128);
    assert_eq!(run.wrong_owner(), Some(0));
    drop(run);
}

#[test]
fn each_scope_owns_retention_independently_of_its_batch() {
    for first in [0, 1] {
        let mut run = Run::new(64);
        run.subscribe(0, LEFT, true);
        run.subscribe(1, LEFT, true);
        run.issue(0);
        run.settle(LEFT, true);
        run.withdraw(0);
        run.withdraw(1);
        run.clear(first);
        run.clear(1 - first);
        run.finish();
    }
}

struct CreditWake(AtomicUsize);

impl Wake for CreditWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct ReleaseOnWake(Mutex<Option<ByteBuffer>>, SegmentBudget);

impl Wake for ReleaseOnWake {
    fn wake(self: Arc<Self>) {
        let view = self.0.lock().take();
        if let Some(view) = view {
            // Publication itself wakes the original peer. Re-arm here to
            // isolate the release notification from that earlier callback.
            let release = Arc::new(CreditWake(AtomicUsize::new(0)));
            let _guard = self
                .1
                .waiter()
                .register_scoped(Waker::from(release.clone()))
                .unwrap();
            drop(view);
            assert!(
                release.0.load(Ordering::SeqCst) > 0,
                "last alias release must notify"
            );
        }
    }
}

#[test]
fn synchronous_last_alias_release_unblocks_a_peer() {
    let mut run = Run::new(128);
    run.subscribe(0, LEFT, true);
    run.subscribe(1, RIGHT, false);
    run.issue(0);
    run.settle(LEFT, true);
    run.take(0, 0);
    run.clear(0);
    run.subscribe(2, PEER, false);
    // The unacknowledged producer makes this a retryable wait. After it
    // publishes, the full waiting slot still owns its half of the pool.
    let available = run.pool.waiter();
    assert_eq!(run.io[1].issue_owned_reads(None, 1).len(), 0);
    run.check();
    let credit = Arc::new(CreditWake(AtomicUsize::new(0)));
    let _blocked = available
        .register_scoped(Waker::from(credit.clone()))
        .expect("pressure must park the peer");
    let listener = Arc::new(ReleaseOnWake(
        Mutex::new(run.views.remove(&0)),
        run.pool.clone(),
    ));
    let _registration = run.batches[&1]
        .waiter()
        .unwrap()
        .register_scoped(Waker::from(listener.clone()))
        .unwrap();
    run.model.views.remove(&0).unwrap();
    run.settle(RIGHT, true);
    assert!(listener.0.lock().is_none());
    assert!(credit.0.load(Ordering::SeqCst) > 0);
    assert!(
        available.has_advanced(),
        "blocked scheduler received no credit notification"
    );
    run.issue(1);
    run.withdraw(1);
    run.settle(PEER, true);
    run.take(2, 2);
    run.release(2);
    run.finish();
}
