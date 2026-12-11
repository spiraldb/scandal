// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::Arc;

use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use super::{KvCacheConfig, TierBackend, TierConfig};
use crate::cache::{
    AlwaysStorePolicy, CacheKey, CacheNamespace, CacheStoreCandidate, CacheWritePayload, KvCache,
    MemoryKvCache, NamespaceSet,
};

fn candidate(key: CacheKey) -> CacheStoreCandidate {
    CacheStoreCandidate {
        namespace: key.namespace,
        key,
        object_rtt_ns: 50_000_000,
        storage_bytes_read: 1 << 20,
        rows_scanned: 1_000,
        rows_output: 10,
        estimated_bytes: 64,
        has_version_token: true,
    }
}

#[test]
fn caching_is_off_without_tiers_or_namespaces() -> VortexResult<()> {
    assert!(KvCacheConfig::disabled().build_scan_cache()?.is_none());
    let holds_nothing = KvCacheConfig::new(vec![
        TierConfig::new(
            "memory",
            TierBackend::Memory {
                capacity_bytes: 1 << 20,
            },
        )
        .with_namespaces(NamespaceSet::NONE),
    ]);
    assert!(holds_nothing.build_scan_cache()?.is_none());
    Ok(())
}

#[test]
fn misconfigured_tiers_fail_at_build_time() {
    let zero = KvCacheConfig::memory(0);
    assert!(zero.build_scan_cache().is_err());
    let duplicate = KvCacheConfig::memory(1 << 20).with_tier(TierConfig::new(
        "memory",
        TierBackend::Memory {
            capacity_bytes: 1 << 20,
        },
    ));
    assert!(duplicate.build_scan_cache().is_err());
}

/// A write admitted through the scan handle lands in every tier that holds its namespace, and a
/// later lookup finds it.
#[tokio::test]
async fn configured_tiers_serve_scan_writes_and_lookups() -> VortexResult<()> {
    let shared = Arc::new(MemoryKvCache::new(1 << 20));
    let config = KvCacheConfig::memory(1 << 20)
        .with_tier(
            TierConfig::new(
                "shared",
                TierBackend::Custom(Arc::clone(&shared) as Arc<dyn KvCache>),
            )
            .with_namespaces(NamespaceSet::DERIVED)
            .with_ttl_secs(600),
        )
        .with_policy(Arc::new(AlwaysStorePolicy::new()));
    let cache = config.build_scan_cache()?.expect("caching is on");

    let bitmap = CacheKey::new(CacheNamespace::AggregatePartial, [3; 32]);
    let block = CacheKey::new(CacheNamespace::Block, [4; 32]);
    for key in [bitmap, block] {
        assert!(cache.maybe_enqueue_write(&candidate(key), || {
            CacheWritePayload::Raw(ByteBuffer::from(vec![1u8; 64]))
        }));
    }
    cache.drain_writes_for_test().await;

    assert!(cache.get_single_flight(bitmap).await.is_some());
    assert!(cache.get_single_flight(block).await.is_some());
    assert!(shared.get(bitmap).await?.is_some());
    assert!(
        shared.get(block).await?.is_none(),
        "raw bytes stay out of the derived tier"
    );
    Ok(())
}

/// After a restart the memory tier is empty; the disk tier still serves the entry and copies it
/// back into memory.
#[tokio::test]
async fn disk_tier_refills_memory_after_a_restart() -> VortexResult<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let config = || {
        KvCacheConfig::memory(1 << 20).with_tier(TierConfig::new(
            "disk",
            TierBackend::LocalDisk {
                path: dir.path().to_path_buf(),
                capacity_bytes: 1 << 20,
            },
        ))
    };
    let key = CacheKey::new(CacheNamespace::Metadata, [8; 32]);
    {
        let backend = config().build_backend()?;
        backend
            .put(key, ByteBuffer::from(vec![5u8; 32]), None, 0)
            .await?;
    }

    let backend = config().build_backend()?;
    assert!(backend.get(key).await?.is_some());
    assert!(backend.get(key).await?.is_some());
    let stats = backend.tier_stats();
    assert_eq!(
        (stats[0].misses, stats[0].promotions, stats[0].hits),
        (1, 1, 1)
    );
    assert_eq!(stats[1].hits, 1);
    Ok(())
}
