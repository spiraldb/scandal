//! Concurrency tests for [`DecodedSegmentCache`]: decode runs outside the shard lock, and
//! concurrent misses on one segment decode it exactly once.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES, DecodedSegmentCache, SegmentCacheTier};
use scandal::io::ObjectId;
use scandal::kernel::RowSet;

fn shard_ids(shard: usize) -> impl Iterator<Item = u32> {
    (0_u32..).filter(move |&id| DecodedSegmentCache::shard_idx((ObjectId(0), id)) == shard)
}

const WAIT: Duration = Duration::from_secs(10);

#[test]
fn same_shard_segments_decode_concurrently_and_same_segment_decodes_once() -> VortexResult<()> {
    let cache = Arc::new(DecodedSegmentCache::new());
    let ids: Vec<_> = shard_ids(0).take(2).collect();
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
    // Tiny transient budget (128 bytes) and generous pinned budget (16 MiB).
    let cache = DecodedSegmentCache::with_budgets(128, 16 * 1024 * 1024);
    for seg_id in 0_u32..8 {
        let arr = cache.decode_segment(ObjectId(1), seg_id, false, 64, || {
            Ok(PrimitiveArray::from_iter([seg_id; 16]).into_array())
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

#[test]
fn a_small_view_cannot_hide_its_segment_from_either_tier() -> VortexResult<()> {
    let cache = DecodedSegmentCache::with_budgets(1024, 1024);
    let data = PrimitiveArray::from_iter(0..4096_i64).into_array();
    for pin in [true, false] {
        let view = cache.decode_segment(ObjectId(1), 42, pin, 32768, || data.slice(0..16))?;
        assert_eq!(view.len(), 16);
        assert!(cache.get_for_object(ObjectId(1), 42).is_none());
    }
    Ok(())
}

#[test]
fn decoded_segment_cache_evicts_lru_pinned_entries_within_budget() -> VortexResult<()> {
    // Each 128-element i64 PrimitiveArray weighs 1,024 bytes.
    // Pinned budget = 2,500 bytes (fits at most 2 pinned entries = 2,048 bytes).
    let cache = DecodedSegmentCache::with_budgets(2_500, 2_500);
    for seg in 0..5_u32 {
        let base = i64::from(seg) * 1_000;
        let _ = cache.get_or_try_insert_for_object_opts(ObjectId(1), seg, true, || {
            Ok(PrimitiveArray::from_iter(base..(base + 128)).into_array())
        })?;
    }

    assert!(
        cache.pinned_bytes() <= cache.pinned_budget_bytes(),
        "pinned_bytes {} exceeded pinned_budget_bytes {}",
        cache.pinned_bytes(),
        cache.pinned_budget_bytes()
    );
    assert_eq!(cache.pinned_len(), 2);
    // Oldest pinned entries (0..3) were LRU-evicted so later files' segments (3, 4)
    // are admitted into the pinned tier without starvation.
    assert!(cache.get_pinned_for_object(ObjectId(1), 0).is_none());
    assert_eq!(cache.try_contains_for_object(ObjectId(1), 3), Some(true));
    assert_eq!(cache.try_contains_for_object(ObjectId(1), 4), Some(true));

    // Touching segment 3 refreshes its LRU rank so inserting segment 5 evicts 4, not 3.
    assert!(cache.get_pinned_for_object(ObjectId(1), 3).is_some());
    let _ = cache.get_or_try_insert_for_object_opts(ObjectId(1), 5, true, || {
        Ok(PrimitiveArray::from_iter(5_000..5_128_i64).into_array())
    })?;
    assert_eq!(cache.pinned_len(), 2);
    assert!(cache.get_pinned_for_object(ObjectId(1), 3).is_some());
    assert!(cache.get_pinned_for_object(ObjectId(1), 5).is_some());
    assert!(cache.get_pinned_for_object(ObjectId(1), 4).is_none());

    // Oversized single entry falls back to transient if it fits there.
    let oversize = DecodedSegmentCache::with_budgets(2_500, 512);
    let _ = oversize.get_or_try_insert_for_object_opts(ObjectId(1), 9, true, || {
        Ok(PrimitiveArray::from_iter(0..128_i64).into_array())
    })?;
    assert_eq!(oversize.pinned_len(), 0);
    assert_eq!(oversize.transient_len(), 1);
    assert!(oversize.get_for_object(ObjectId(1), 9).is_some());

    // ObjectId isolation: segment 3 on ObjectId(2) must NOT collide with ObjectId(1).
    assert!(cache.get_for_object(ObjectId(2), 3).is_none());
    Ok(())
}

#[test]
fn decoded_segment_cache_evicts_transient_entries_and_retains_pinned() -> VortexResult<()> {
    // 1. Default 64 MiB byte-budgeted cache retains > 128 transient entries simultaneously
    //    (e.g. `18 workers * 12 list subfields = 216` active segments on `tpch-nested Q1`)
    //    without thrashing on a 4-per-shard entry cap!
    let default_cache = DecodedSegmentCache::new();
    assert_eq!(
        default_cache.transient_budget_bytes(),
        DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES
    );
    for seg_id in 0..256_u32 {
        default_cache.get_or_try_insert_with(seg_id, || {
            Ok(PrimitiveArray::from_iter([i32::try_from(seg_id).unwrap_or(0); 16]).into_array())
        })?;
    }
    assert_eq!(default_cache.transient_len(), 256);
    assert!(default_cache.transient_bytes() <= default_cache.transient_budget_bytes());
    for seg_id in 0..256_u32 {
        assert!(
            default_cache.get(seg_id).is_some(),
            "transient segment {seg_id} should not thrash under 64 MiB budget"
        );
    }

    // 2. Byte-budgeted LRU eviction (64-byte budget = four 16-byte `[i32; 4]` arrays):
    //    preserves pinned entries, evicts oldest transient entry within/across shards,
    //    subtracts exact bytes on `transient -> pinned` promotion, and bypasses oversized entries.
    let cache = DecodedSegmentCache::with_transient_budget_bytes(64);
    let shard0_ids: Vec<_> = shard_ids(0).take(6).collect();
    let shard1_id = shard_ids(1).next().expect("shard 1 id");

    let pinned_id = shard0_ids[0];
    cache.get_or_try_insert_opts(pinned_id, true, || {
        Ok(PrimitiveArray::from_iter([99_i32; 4]).into_array())
    })?;
    assert_eq!(cache.transient_bytes(), 0);

    for &seg_id in &shard0_ids[1..6] {
        let v = i32::try_from(seg_id).unwrap_or(0);
        cache.get_or_try_insert_with(seg_id, || {
            Ok(PrimitiveArray::from_iter([v; 4]).into_array())
        })?;
    }
    assert_eq!(cache.transient_len(), 4);
    assert_eq!(cache.transient_bytes(), 64);
    assert!(cache.get_pinned(pinned_id).is_some());
    assert!(cache.get(shard0_ids[1]).is_none());
    for &seg_id in &shard0_ids[2..6] {
        assert!(cache.get(seg_id).is_some());
        assert!(cache.get_pinned(seg_id).is_none());
    }

    // Cross-shard overflow eviction: inserting 16 bytes into shard 1 evicts from shard 0 so
    // total `transient_bytes` across all shards stays <= 64.
    cache.get_or_try_insert_with(shard1_id, || {
        Ok(PrimitiveArray::from_iter([77_i32; 4]).into_array())
    })?;
    assert_eq!(cache.transient_len(), 4);
    assert_eq!(cache.transient_bytes(), 64);
    assert!(cache.get(shard1_id).is_some());
    assert!(cache.get(shard0_ids[2]).is_none());

    // Promoting an existing transient entry (`shard0_ids[3]`) to `pinned` subtracts its 16 bytes.
    cache.get_or_try_insert_opts(shard0_ids[3], true, || {
        vortex_bail!("already cached; decode_fn must not run on promotion")
    })?;
    assert!(cache.get_pinned(shard0_ids[3]).is_some());
    assert_eq!(cache.transient_len(), 3);
    assert_eq!(cache.transient_bytes(), 48);

    // Oversized transient entry (`128 bytes > 64-byte budget`) returns decoded array cleanly
    // without exceeding `transient_budget_bytes`.
    let oversized_id = 999_999_u32;
    let oversized = cache.get_or_try_insert_with(oversized_id, || {
        Ok(PrimitiveArray::from_iter([5_i32; 32]).into_array())
    })?;
    assert_eq!(oversized.len(), 32);
    assert!(cache.get(oversized_id).is_none());
    assert!(cache.transient_bytes() <= cache.transient_budget_bytes());
    Ok(())
}

#[test]
fn partial_selection_requires_physical_reuse() {
    let tier = SegmentCacheTier::None;
    let partial = RowSet::from_range(1..4);
    let rows = Some(&partial);
    assert!(!tier.should_cache(65_537, 65_537, rows, false, false));
    assert!(!tier.should_cache(65_536, 65_536, rows, false, true));
    assert!(tier.should_cache(65_537, 65_537, rows, false, true));
    assert!(!tier.should_cache(65_537, 65_537, Some(&RowSet::empty()), false, true));
    assert!(!tier.should_cache(
        65_537,
        65_537,
        Some(&RowSet::from_range(0..65_537)),
        false,
        true
    ));
    assert!(tier.should_cache(10, 10, rows, true, false));
    assert!(tier.should_cache(10, 5, None, false, false));
}

#[test]
fn global_overflow_evicts_stale_other_shards_without_nuking_hot_local_shard() -> VortexResult<()> {
    // Budget fits 4 entries of 64 bytes each (256 bytes total).
    let cache = DecodedSegmentCache::with_budgets(256, 256);
    assert!(cache.is_empty());

    let shard0: Vec<_> = shard_ids(0).take(3).collect();
    let shard1: Vec<_> = shard_ids(1).take(3).collect();

    // Populate shard 1 with 3 older entries (192 bytes).
    for &id in &shard1 {
        cache.get_or_try_insert_for_object_opts(ObjectId(1), id, true, || {
            Ok(PrimitiveArray::from_iter([id; 16]).into_array())
        })?;
    }
    assert!(!cache.is_empty());

    // Now insert 3 hot entries into shard 0 (exceeding 256 bytes on the 2nd & 3rd).
    // Old local-shard nuke would wipe shard 0 while leaving stale shard 1 untouched.
    // Global cross-shard eviction must keep ALL 3 fresh shard 0 entries and evict oldest shard 1 entries.
    for &id in &shard0 {
        cache.get_or_try_insert_for_object_opts(ObjectId(1), id, true, || {
            Ok(PrimitiveArray::from_iter([id; 16]).into_array())
        })?;
    }

    assert!(cache.pinned_bytes() <= cache.pinned_budget_bytes());
    for &id in &shard0 {
        assert!(
            cache.get_pinned_for_object(ObjectId(1), id).is_some(),
            "fresh hot entry {id} in shard 0 must not be nuked by global overflow"
        );
    }
    // Oldest entries in shard 1 were evicted.
    assert!(
        cache
            .get_pinned_for_object(ObjectId(1), shard1[0])
            .is_none()
    );
    assert!(
        cache
            .get_pinned_for_object(ObjectId(1), shard1[1])
            .is_none()
    );
    Ok(())
}
