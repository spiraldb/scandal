//! Independent schedulers may have identical local object IDs. Optional
//! retention and exported aliases have different effects on the same pool.
use super::*;
use crate::budget::{BudgetAcquire, BudgetIntent};

fn retained(
    io: &Arc<IoScheduler>,
    ledger: &Arc<Ledger>,
) -> (crate::io::IoScope, Vec<BufferHandle>) {
    let object = io.register(ObjectSpec::nvme("same-key", Some(64)));
    let scope = io.scope();
    let mut requests = ReadBatchBuilder::default();
    requests.add_fetch_retained(ReadTarget::new(object, ByteRead::range(0, 64)), true);
    let batch = scope.submit_batch(&mut scope.session(), requests, Priority::Demand);
    io.issue_reads(None, 1)
        .next()
        .unwrap()
        .1
        .complete(Ok(ledger.read(64)));
    let ReadBatchStep::Ready(Ok(handles)) = batch.poll() else {
        panic!("missing delivery")
    };
    assert_eq!(io.admission().retained_bytes, 64);
    (scope, handles)
}

#[test]
fn shared_pool_reclaims_across_schedulers_and_skips_an_exported_alias() {
    for direct in [false, true] {
        let ledger = Ledger::new(128);
        let pool = SegmentBudget::new(256).with_accountant(ledger.clone());
        let [first, second, driver] = std::array::from_fn(|_| {
            Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())))
        });
        let (_scope_a, exported) = retained(&first, &ledger);
        let (_scope_b, other) = retained(&second, &ledger);
        drop(other);
        assert_eq!(ledger.charged(), 128);
        if direct {
            let BudgetAcquire::Granted(grant) = pool
                .try_acquire_for_checked(64, MemoryPlacement::Host, BudgetIntent::BackgroundDemand)
                .unwrap()
            else {
                panic!("reclaimable peer")
            };
            assert_eq!(ledger.charged(), 128);
            drop(grant);
        } else {
            let target = ReadTarget::new(
                driver.register(ObjectSpec::nvme("same-key", Some(64))),
                ByteRead::range(0, 64),
            );
            let scope = driver.scope();
            let mut session = scope.session();
            let _ = session.submit(target, IoIntent::Fetch(Priority::Demand));
            scope.flush(&mut session);
            let (_, ack) = driver
                .issue_reads(None, 1)
                .next()
                .expect("second cache is evictable");
            assert_eq!(ledger.charged(), 128);
            drop(ack);
        }
        assert_eq!(first.admission().retained_bytes, 0);
        assert_eq!(second.admission().retained_bytes, 0);
        assert_eq!(ledger.charged(), 64);
        assert_eq!(exported[0].as_host().as_slice(), &[5; 64]);
        drop(exported);
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn replacing_the_accountant_never_reclaims_the_original_pools_cache() {
    let ledger = Ledger::new(128);
    let original = SegmentBudget::new(128).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(original.clone()),
    ));
    let (scope, handles) = retained(&io, &ledger);
    drop(handles);
    let other = original.clone().with_accountant(Ledger::new(32));
    assert!(other.try_force_acquire(64).is_err());
    assert_eq!(io.admission().retained_bytes, 64);
    assert_eq!(ledger.charged(), 64);
    let grant = original.try_force_acquire(128).unwrap();
    assert_eq!(io.admission().retained_bytes, 0);
    drop((grant, scope));
    assert_eq!(ledger.charged(), 0);
}
