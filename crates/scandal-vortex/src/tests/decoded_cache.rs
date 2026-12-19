//! Concurrency tests for [`DecodedSegmentCache`]: decode runs outside the shard lock, and
//! concurrent misses on one segment decode it exactly once.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_error::{VortexResult, vortex_err};

use crate::DecodedSegmentCache;

/// Mirrors `DecodedSegmentCache::shard_idx` for `ObjectId(0)`.
fn shard0_ids(n: usize) -> Vec<u32> {
    (0_u32..)
        .filter(|id| (id.wrapping_mul(0x9E37_79B9) >> 27) == 0)
        .take(n)
        .collect()
}

const WAIT: Duration = Duration::from_secs(10);

#[test]
fn same_shard_segments_decode_concurrently_and_same_segment_decodes_once() -> VortexResult<()> {
    let cache = Arc::new(DecodedSegmentCache::new());
    let ids = shard0_ids(2);
    let (slow_id, fast_id) = (ids[0], ids[1]);
    let slow_decodes = Arc::new(AtomicUsize::new(0));

    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    // Leader: holds `slow_id`'s decode open until the main thread has decoded `fast_id`, which
    // hashes to the same shard. Under the old decode-under-shard-lock design this never returns.
    let leader = {
        let cache = Arc::clone(&cache);
        let slow_decodes = Arc::clone(&slow_decodes);
        thread::spawn(move || {
            cache.get_or_try_insert_with(slow_id, || {
                slow_decodes.fetch_add(1, Ordering::SeqCst);
                started_tx.send(()).map_err(|e| vortex_err!("{e}"))?;
                release_rx
                    .recv_timeout(WAIT)
                    .map_err(|_| vortex_err!("same-shard decode blocked behind shard lock"))?;
                Ok(PrimitiveArray::from_iter([1_i32; 8]).into_array())
            })
        })
    };
    started_rx
        .recv_timeout(WAIT)
        .map_err(|e| vortex_err!("leader never started: {e}"))?;

    // Follower on the same segment: must wait for the leader's result, never decode itself.
    let follower = {
        let cache = Arc::clone(&cache);
        let slow_decodes = Arc::clone(&slow_decodes);
        thread::spawn(move || {
            cache.get_or_try_insert_with(slow_id, || {
                slow_decodes.fetch_add(1, Ordering::SeqCst);
                Ok(PrimitiveArray::from_iter([2_i32; 8]).into_array())
            })
        })
    };

    cache.get_or_try_insert_with(fast_id, || {
        Ok(PrimitiveArray::from_iter([3_i32; 8]).into_array())
    })?;
    release_tx.send(()).map_err(|e| vortex_err!("{e}"))?;

    let lead = leader
        .join()
        .map_err(|_| vortex_err!("leader panicked"))??;
    let follow = follower
        .join()
        .map_err(|_| vortex_err!("follower panicked"))??;
    assert_eq!(slow_decodes.load(Ordering::SeqCst), 1);
    assert_eq!((lead.len(), follow.len()), (8, 8));
    assert!(cache.get(slow_id).is_some());
    assert!(cache.get(fast_id).is_some());
    Ok(())
}

#[test]
fn failed_decode_lets_the_next_caller_retry() -> VortexResult<()> {
    let cache = DecodedSegmentCache::new();
    let err = cache.get_or_try_insert_with(7, || Err(vortex_err!("transient decode failure")));
    assert!(err.is_err());
    let ok = cache
        .get_or_try_insert_with(7, || Ok(PrimitiveArray::from_iter([4_i32; 2]).into_array()))?;
    assert_eq!(ok.len(), 2);
    assert!(cache.get(7).is_some());
    Ok(())
}

#[test]
fn transient_dict_values_stay_bounded_and_never_enter_pinned_tier() -> VortexResult<()> {
    use scandal::io::ObjectId;

    // Tiny transient budget (128 bytes) and generous pinned budget (16 MiB).
    let cache = DecodedSegmentCache::with_budgets(128, 16 * 1024 * 1024);
    for seg_id in 0_u32..8 {
        let arr = cache.decode_segment(ObjectId(1), seg_id, false, 64, || {
            Ok(PrimitiveArray::from_iter([seg_id as i32; 16]).into_array())
        })?;
        assert_eq!(arr.len(), 16);
    }
    assert_eq!(cache.pinned_len(), 0);
    assert_eq!(cache.pinned_bytes(), 0);
    assert!(cache.transient_bytes() <= 128);
    assert!(cache.transient_len() <= 2);
    // Most recent segment is still warm; earliest was evicted.
    assert!(cache.get_for_object(ObjectId(1), 7).is_some());
    assert!(cache.get_for_object(ObjectId(1), 0).is_none());
    Ok(())
}
