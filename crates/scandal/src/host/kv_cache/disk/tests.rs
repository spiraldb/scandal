// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use super::LocalDiskKvCache;
use crate::cache::{CacheKey, CacheNamespace, KvCache};
use crate::host::kv_cache::entry::{HEADER_LEN, NowSecs};

fn key(seed: u8) -> CacheKey {
    CacheKey::new(CacheNamespace::PredicateBitmap, [seed; 32])
}

fn value(len: usize) -> ByteBuffer {
    ByteBuffer::from(vec![9u8; len])
}

fn manual_clock(start: u64) -> (Arc<AtomicU64>, NowSecs) {
    let now = Arc::new(AtomicU64::new(start));
    let reader = Arc::clone(&now);
    (now, Arc::new(move || reader.load(Ordering::Relaxed)))
}

#[tokio::test]
async fn entries_survive_a_restart() -> VortexResult<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let cache = LocalDiskKvCache::open(dir.path(), 1 << 20)?;
        cache.put(key(1), value(100), None, 0).await?;
    }
    let reopened = LocalDiskKvCache::open(dir.path(), 1 << 20)?;
    assert_eq!(reopened.get(key(1)).await?.map(|v| v.len()), Some(100));
    assert_eq!(reopened.stats().entries, 1);
    Ok(())
}

#[tokio::test]
async fn expired_entries_miss_and_leave_the_disk() -> VortexResult<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let (now, clock) = manual_clock(1_000);
    let cache = LocalDiskKvCache::open_with_clock(dir.path(), 1 << 20, Arc::clone(&clock))?;
    cache.put(key(1), value(10), Some(60), 0).await?;
    cache.put(key(2), value(10), Some(600), 0).await?;

    now.store(1_059, Ordering::Relaxed);
    assert!(cache.get(key(1)).await?.is_some(), "still within its TTL");
    now.store(1_060, Ordering::Relaxed);
    assert!(cache.get(key(1)).await?.is_none());
    assert!(!cache.path_for(key(1)).exists());
    assert_eq!(cache.stats().expired, 1);

    // An entry that expires while the process is down is dropped on open.
    drop(cache);
    now.store(1_600, Ordering::Relaxed);
    let reopened = LocalDiskKvCache::open_with_clock(dir.path(), 1 << 20, clock)?;
    assert_eq!(reopened.stats().entries, 0);
    assert!(!reopened.path_for(key(2)).exists());
    Ok(())
}

#[tokio::test]
async fn capacity_evicts_the_least_recently_used_entry() -> VortexResult<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let record = (HEADER_LEN + 100) as u64;
    let cache = LocalDiskKvCache::open(dir.path(), 3 * record)?;
    for seed in 1..=3 {
        cache.put(key(seed), value(100), None, 0).await?;
    }
    assert!(
        cache.get(key(1)).await?.is_some(),
        "touch 1 so 2 is the oldest"
    );
    cache.put(key(4), value(100), None, 0).await?;

    assert!(cache.get(key(2)).await?.is_none());
    assert!(!cache.path_for(key(2)).exists());
    for seed in [1, 3, 4] {
        assert!(cache.get(key(seed)).await?.is_some(), "{seed}");
    }
    let stats = cache.stats();
    assert_eq!(
        (stats.entries, stats.used_bytes, stats.evicted),
        (3, 3 * record, 1)
    );

    // A value larger than the whole tier is skipped, not stored.
    cache
        .put(key(5), value(4 * record as usize), None, 0)
        .await?;
    assert!(cache.get(key(5)).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn corrupt_and_half_written_files_are_never_served() -> VortexResult<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache = LocalDiskKvCache::open(dir.path(), 1 << 20)?;
    cache.put(key(1), value(64), None, 0).await?;
    let path = cache.path_for(key(1));
    let mut bytes = fs::read(&path).expect("entry file");
    *bytes.last_mut().expect("non-empty") ^= 0xFF;
    fs::write(&path, &bytes).expect("corrupt");

    assert!(cache.get(key(1)).await?.is_none());
    assert!(!path.exists());
    assert_eq!(cache.stats().corrupt, 1);

    // A truncated entry and a leftover temporary file are both cleaned up on open.
    cache.put(key(2), value(64), None, 0).await?;
    let truncated = cache.path_for(key(2));
    let leftover = truncated.with_file_name(".7.tmp");
    drop(cache);
    let bytes = fs::read(&truncated).expect("entry file");
    fs::write(&truncated, &bytes[..bytes.len() - 1]).expect("truncate");
    fs::write(&leftover, b"partial").expect("leftover");

    let reopened = LocalDiskKvCache::open(dir.path(), 1 << 20)?;
    assert_eq!(reopened.stats().entries, 0);
    assert!(!truncated.exists() && !leftover.exists());
    Ok(())
}

#[test]
fn one_process_owns_a_directory() -> VortexResult<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let first = LocalDiskKvCache::open(dir.path(), 1 << 20)?;
    assert!(LocalDiskKvCache::open(dir.path(), 1 << 20).is_err());
    drop(first);
    assert!(LocalDiskKvCache::open(dir.path(), 1 << 20).is_ok());
    assert!(LocalDiskKvCache::open(dir.path(), 0).is_err());
    Ok(())
}
