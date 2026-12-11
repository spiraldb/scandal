// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use super::ObjectStoreKvCache;
use crate::cache::{CacheKey, CacheNamespace, KvCache};
use crate::host::kv_cache::entry::NowSecs;

const DAY: u64 = 86_400;

fn key(ns: CacheNamespace, seed: u8) -> CacheKey {
    CacheKey::new(ns, [seed; 32])
}

fn value() -> ByteBuffer {
    ByteBuffer::from(vec![3u8; 48])
}

fn wall_clock_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after epoch")
        .as_secs()
}

/// A clock starting at the real time, so it agrees with the store's `last_modified`.
fn manual_clock() -> (Arc<AtomicU64>, NowSecs) {
    let now = Arc::new(AtomicU64::new(wall_clock_now()));
    let reader = Arc::clone(&now);
    (now, Arc::new(move || reader.load(Ordering::Relaxed)))
}

async fn object_count(store: &InMemory) -> usize {
    store
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .expect("list")
        .len()
}

#[tokio::test]
async fn round_trips_under_a_namespaced_layout() -> VortexResult<()> {
    let store = Arc::new(InMemory::new());
    let cache = ObjectStoreKvCache::new(
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        "org-a/cache",
        DAY,
    )?;
    let k = key(CacheNamespace::PredicateBitmap, 1);
    cache.put(k, value(), None, 0).await?;

    assert_eq!(cache.get(k).await?.map(|v| v.len()), Some(48));
    assert!(
        cache
            .get(key(CacheNamespace::PredicateBitmap, 2))
            .await?
            .is_none()
    );
    let path = cache.path_for(k).to_string();
    assert!(
        path.starts_with("org-a/cache/scandal-kv-v1/predicate_bitmap/"),
        "{path}"
    );
    Ok(())
}

#[tokio::test]
async fn every_entry_expires_by_the_tier_maximum() -> VortexResult<()> {
    let store = Arc::new(InMemory::new());
    let (now, clock) = manual_clock();
    let cache = ObjectStoreKvCache::with_clock(
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        "cache",
        3_600,
        clock,
    )?;
    let forever = key(CacheNamespace::ScanResult, 1);
    let short = key(CacheNamespace::ScanResult, 2);
    let unspecified = key(CacheNamespace::ScanResult, 3);
    cache.put(forever, value(), Some(365 * DAY), 0).await?;
    cache.put(short, value(), Some(60), 0).await?;
    cache.put(unspecified, value(), None, 0).await?;

    now.fetch_add(60, Ordering::Relaxed);
    assert!(
        cache.get(short).await?.is_none(),
        "a shorter requested TTL is honoured"
    );
    assert!(cache.get(forever).await?.is_some());

    now.fetch_add(3_600, Ordering::Relaxed);
    assert!(
        cache.get(forever).await?.is_none(),
        "a longer request is capped"
    );
    assert!(
        cache.get(unspecified).await?.is_none(),
        "no request gets the maximum"
    );
    assert_eq!(cache.stats().expired, 3);
    assert_eq!(
        object_count(&store).await,
        0,
        "expired objects are deleted on read"
    );
    Ok(())
}

#[tokio::test]
async fn sweeping_deletes_objects_older_than_the_maximum_ttl() -> VortexResult<()> {
    let store = Arc::new(InMemory::new());
    let (now, clock) = manual_clock();
    let cache = ObjectStoreKvCache::with_clock(
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        "cache",
        3_600,
        clock,
    )?;
    for seed in 1..=3 {
        cache
            .put(key(CacheNamespace::Block, seed), value(), None, 0)
            .await?;
    }
    // Something outside the tier's root is never touched.
    store
        .put(&"elsewhere/data".into(), PutPayload::from_static(b"keep"))
        .await
        .expect("put");

    let fresh = cache.sweep_expired(u64::MAX).await?;
    assert_eq!((fresh.listed, fresh.deleted), (3, 0));

    now.fetch_add(3_601, Ordering::Relaxed);
    let first = cache.sweep_expired(2).await?;
    assert_eq!((first.deleted, first.is_truncated), (2, true));
    let second = cache.sweep_expired(2).await?;
    assert_eq!((second.deleted, second.is_truncated), (1, false));
    assert_eq!(cache.stats().swept, 3);
    assert_eq!(object_count(&store).await, 1);
    Ok(())
}

#[tokio::test]
async fn corrupt_objects_and_foreign_keys_are_never_served() -> VortexResult<()> {
    let store = Arc::new(InMemory::new());
    let cache = ObjectStoreKvCache::new(Arc::clone(&store) as Arc<dyn ObjectStore>, "cache", DAY)?;
    let k = key(CacheNamespace::Metadata, 1);
    let other = key(CacheNamespace::Metadata, 2);
    cache.put(other, value(), None, 0).await?;

    // Another key's record copied to this key's path fails the key check.
    let record = store
        .get(&cache.path_for(other))
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    store
        .put(&cache.path_for(k), PutPayload::from(record))
        .await
        .expect("put");
    assert!(cache.get(k).await?.is_none());

    store
        .put(&cache.path_for(k), PutPayload::from_static(b"garbage"))
        .await
        .expect("put");
    assert!(cache.get(k).await?.is_none());
    assert_eq!(cache.stats().corrupt, 2);
    assert!(cache.get(other).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn prefixes_isolate_tenants_sharing_a_bucket() -> VortexResult<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let org_a = ObjectStoreKvCache::new(Arc::clone(&store), "org-a", DAY)?;
    let org_b = ObjectStoreKvCache::new(Arc::clone(&store), "org-b", DAY)?;
    let k = key(CacheNamespace::AggregatePartial, 1);
    org_a.put(k, value(), None, 0).await?;
    assert!(org_a.get(k).await?.is_some());
    assert!(org_b.get(k).await?.is_none());
    Ok(())
}

#[test]
fn lifecycle_rules_round_the_maximum_ttl_up_to_days() -> VortexResult<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let days = |ttl| {
        ObjectStoreKvCache::new(Arc::clone(&store), "c", ttl).map(|c| c.lifecycle_expiration_days())
    };
    assert_eq!(days(3_600)?, 1);
    assert_eq!(days(DAY)?, 1);
    assert_eq!(days(DAY + 1)?, 2);
    assert!(ObjectStoreKvCache::new(store, "c", 0).is_err());
    Ok(())
}
