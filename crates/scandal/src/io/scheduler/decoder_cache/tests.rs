use std::future::pending;
use std::sync::Arc;

use futures::poll;

use super::super::tests::Host;
use super::{DecoderCache, IoScheduler};
use crate::budget::{BudgetAcquire, BudgetIntent, SegmentBudget};
use crate::io::IoLimits;

type Cache = DecoderCache<u32, Arc<u32>>;

#[test]
fn decoder_backends_share_capacity_across_calls_and_respect_budgets() {
    let scheduler = IoScheduler::new(IoLimits::unlimited(), Some(SegmentBudget::new(usize::MAX)))
        .with_decoder_cache_bytes(4096);
    let first = scheduler.decoder_cache(|cache: Cache| cache.capacity_bytes());
    let second = scheduler.decoder_cache::<u32, Arc<u32>, usize>(|_| unreachable!());
    assert_eq!(first.as_deref(), Some(&4096));
    assert!(first.zip(second).is_some_and(|(a, b)| Arc::ptr_eq(&a, &b)));

    // Same return type, distinct key schema. A second backend must initialize.
    let other = scheduler.decoder_cache(|_: DecoderCache<u64, Arc<u32>>| 7_usize);
    assert_eq!(other.as_deref(), Some(&7));

    for disabled in [
        scheduler.with_decoder_cache_bytes(0),
        IoScheduler::new(
            IoLimits::unlimited(),
            Some(SegmentBudget::new(usize::MAX).with_accountant(Arc::new(Host::default()))),
        ),
    ] {
        assert!(disabled.decoder_cache(|cache: Cache| cache).is_none());
    }
}

#[test]
fn demand_reclaims_optional_retention_and_blocks_readmission() {
    let pool = SegmentBudget::new(4096);
    let scheduler = IoScheduler::new(IoLimits::unlimited(), Some(pool.clone()));
    let Some(cache) = scheduler.decoder_cache(|cache: Cache| cache) else {
        unreachable!()
    };
    assert_eq!(cache.capacity_bytes(), 1024);
    cache.insert(1, Arc::new(17), 2048);
    assert_eq!(pool.resident_bytes(), 0);
    cache.insert(2, Arc::new(42), 512);
    let active = cache.get(&2);
    assert!(pool.resident_bytes() >= 512);
    assert_eq!(pool.resident_bytes(), cache.resident_bytes());
    let demand = pool.try_acquire(4096, BudgetIntent::UnrankedDemand);
    assert!(matches!(demand, BudgetAcquire::Granted(_)));
    assert_eq!(pool.resident_bytes(), 0);
    assert_eq!(active.as_deref(), Some(&42));
    assert!(!cache.contains(&2));
    cache.insert(3, Arc::new(7), 128);
    assert_eq!(cache.resident_count(), 0);
    drop(demand);
    cache.insert(3, Arc::new(7), 128);
    assert_eq!(cache.resident_count(), 1);
    cache.clear();
    assert_eq!(pool.resident_bytes(), 0);
}

#[tokio::test]
async fn followers_retry_after_cancellation_and_error_and_share_an_oversize_result() {
    let cache = Cache::new(1024, None);
    let mut cancelled = Box::pin(cache.get_or_insert::<()>(1, pending()));
    let mut failing = Box::pin(cache.get_or_insert(1, async { Err("retry") }));
    let mut retry = Box::pin(cache.get_or_insert::<()>(1, async { Ok((Arc::new(42), 2048)) }));
    let mut follower = Box::pin(cache.get_or_insert::<()>(1, async { unreachable!() }));
    assert!(poll!(&mut cancelled).is_pending());
    assert!(poll!(&mut failing).is_pending());
    assert!(poll!(&mut retry).is_pending());
    assert!(poll!(&mut follower).is_pending());
    drop(cancelled);
    assert_eq!(failing.await, Err("retry"));
    assert_eq!(retry.await, Ok((Arc::new(42), false)));
    assert_eq!(follower.await, Ok((Arc::new(42), true)));
    assert!(!cache.contains(&1));
    assert!(
        cache
            .flights
            .get()
            .is_some_and(|flights| flights.is_empty())
    );
}
