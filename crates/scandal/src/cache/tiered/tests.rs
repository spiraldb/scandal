// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::Arc;

use futures::future::{BoxFuture, ready};
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use super::{NamespaceSet, TierSpec, TieredKvCache};
use crate::cache::{CacheKey, CacheNamespace, KvCache, MemoryKvCache};

/// Records every write's TTL; optionally fails every call.
#[derive(Debug, Default)]
struct RecordingKv {
    entries: Mutex<FxHashMap<CacheKey, (ByteBuffer, Option<u64>)>>,
    is_failing: bool,
}

impl RecordingKv {
    fn failing() -> Self {
        Self {
            is_failing: true,
            ..Self::default()
        }
    }

    fn ttl_of(&self, key: CacheKey) -> Option<Option<u64>> {
        self.entries.lock().get(&key).map(|(_, ttl)| *ttl)
    }

    fn holds(&self, key: CacheKey) -> bool {
        self.entries.lock().contains_key(&key)
    }
}

impl KvCache for RecordingKv {
    fn get(&self, key: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>> {
        let out = if self.is_failing {
            Err(vortex_err!("tier down"))
        } else {
            Ok(self.entries.lock().get(&key).map(|(v, _)| v.clone()))
        };
        Box::pin(ready(out))
    }

    fn put(
        &self,
        key: CacheKey,
        value: ByteBuffer,
        ttl_secs: Option<u64>,
        _priority: u8,
    ) -> BoxFuture<'_, VortexResult<()>> {
        let out = if self.is_failing {
            Err(vortex_err!("tier down"))
        } else {
            self.entries.lock().insert(key, (value, ttl_secs));
            Ok(())
        };
        Box::pin(ready(out))
    }
}

fn key(ns: CacheNamespace, seed: u8) -> CacheKey {
    CacheKey::new(ns, [seed; 32])
}

fn bytes(len: usize) -> ByteBuffer {
    ByteBuffer::from(vec![7u8; len])
}

fn tiered(tiers: Vec<(TierSpec, Arc<RecordingKv>)>) -> TieredKvCache {
    TieredKvCache::new(
        tiers
            .into_iter()
            .map(|(spec, kv)| (spec, kv as Arc<dyn KvCache>))
            .collect(),
    )
    .expect("valid tiers")
}

#[tokio::test]
async fn writes_route_by_namespace_size_and_ttl() -> VortexResult<()> {
    let fast = Arc::new(RecordingKv::default());
    let shared = Arc::new(RecordingKv::default());
    let cache = tiered(vec![
        (
            TierSpec::new("fast").with_max_entry_bytes(16),
            Arc::clone(&fast),
        ),
        (
            TierSpec::new("shared")
                .with_namespaces(NamespaceSet::DERIVED)
                .with_ttl_secs(3_600),
            Arc::clone(&shared),
        ),
    ]);

    let block = key(CacheNamespace::Block, 1);
    let bitmap = key(CacheNamespace::PredicateBitmap, 2);
    let big_bitmap = key(CacheNamespace::PredicateBitmap, 3);
    cache.put(block, bytes(8), None, 0).await?;
    cache.put(bitmap, bytes(8), Some(86_400), 0).await?;
    cache.put(big_bitmap, bytes(64), None, 0).await?;

    // Raw bytes never reach a derived-only tier.
    assert!(fast.holds(block) && !shared.holds(block));
    // A requested TTL is capped by the tier; a tier without a cap keeps the request.
    assert_eq!(shared.ttl_of(bitmap), Some(Some(3_600)));
    assert_eq!(fast.ttl_of(bitmap), Some(Some(86_400)));
    // No requested TTL takes the tier's cap as its default.
    assert_eq!(shared.ttl_of(big_bitmap), Some(Some(3_600)));
    // Oversized values skip only the tier that limits size.
    assert!(!fast.holds(big_bitmap));
    Ok(())
}

#[tokio::test]
async fn slow_tier_hits_promote_into_faster_tiers_that_accept_them() -> VortexResult<()> {
    let memory = Arc::new(RecordingKv::default());
    let disk = Arc::new(RecordingKv::default());
    let remote = Arc::new(RecordingKv::default());
    let cache = tiered(vec![
        (
            TierSpec::new("memory").with_ttl_secs(60),
            Arc::clone(&memory),
        ),
        (
            TierSpec::new("disk").with_promote_on_hit(false),
            Arc::clone(&disk),
        ),
        (TierSpec::new("remote"), Arc::clone(&remote)),
    ]);
    let k = key(CacheNamespace::AggregatePartial, 9);
    remote.put(k, bytes(4), Some(600), 0).await?;

    assert_eq!(cache.get(k).await?.map(|v| v.len()), Some(4));
    assert_eq!(memory.ttl_of(k), Some(Some(60)));
    assert!(!disk.holds(k), "tier opted out of promotion");

    let stats = cache.tier_stats();
    assert_eq!((stats[0].misses, stats[0].promotions), (1, 1));
    assert_eq!((stats[1].misses, stats[2].hits), (1, 1));

    // The next lookup stops at the fastest tier.
    assert!(cache.get(k).await?.is_some());
    assert_eq!(cache.tier_stats()[0].hits, 1);
    assert_eq!(cache.tier_stats()[2].hits, 1);
    Ok(())
}

#[tokio::test]
async fn a_failing_tier_degrades_to_a_miss_and_never_loses_other_writes() -> VortexResult<()> {
    let down = Arc::new(RecordingKv::failing());
    let up = Arc::new(RecordingKv::default());
    let cache = tiered(vec![
        (TierSpec::new("down"), Arc::clone(&down)),
        (
            TierSpec::new("up").with_promote_on_hit(false),
            Arc::clone(&up),
        ),
    ]);
    let k = key(CacheNamespace::ScanResult, 4);

    cache.put(k, bytes(4), None, 0).await?;
    assert!(up.holds(k));
    assert!(cache.get(k).await?.is_some());
    // One failed write, one failed lookup, and one failed promotion of the hit from "up".
    let stats = cache.tier_stats();
    assert_eq!((stats[0].errors, stats[0].write_errors), (1, 2));

    let all_down = tiered(vec![(
        TierSpec::new("down"),
        Arc::new(RecordingKv::failing()),
    )]);
    assert!(all_down.put(k, bytes(4), None, 0).await.is_err());
    assert!(all_down.get(k).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn memory_tier_composes_as_a_tier() -> VortexResult<()> {
    let cache = TieredKvCache::new(vec![(
        TierSpec::new("memory"),
        Arc::new(MemoryKvCache::new(1 << 20)) as Arc<dyn KvCache>,
    )])?;
    let k = key(CacheNamespace::Metadata, 5);
    cache.put(k, bytes(32), None, 0).await?;
    assert_eq!(cache.get(k).await?.map(|v| v.len()), Some(32));
    Ok(())
}

#[test]
fn rejects_empty_and_duplicate_tiers() {
    assert!(TieredKvCache::new(vec![]).is_err());
    let kv = || Arc::new(RecordingKv::default()) as Arc<dyn KvCache>;
    assert!(
        TieredKvCache::new(vec![(TierSpec::new("a"), kv()), (TierSpec::new("a"), kv())]).is_err()
    );
}

#[test]
fn namespace_sets_partition_raw_and_derived() {
    for ns in (1..=5).filter_map(CacheNamespace::from_u8) {
        assert!(NamespaceSet::ALL.contains(ns));
        assert_ne!(
            NamespaceSet::RAW.contains(ns),
            NamespaceSet::DERIVED.contains(ns)
        );
    }
    assert_eq!(
        NamespaceSet::RAW.union(NamespaceSet::DERIVED),
        NamespaceSet::ALL
    );
    assert!(!NamespaceSet::NONE.contains(CacheNamespace::Block));
}
