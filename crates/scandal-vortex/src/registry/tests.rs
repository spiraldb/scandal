use std::sync::Arc;

use vortex_array::ArrayContext;
use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::segments::SegmentId;
use vortex_session::registry::ReadContext;

use scandal::io::ObjectId;
use scandal::plan::{PinnedArcKey, Plan, ShareId};

use super::{DecodedSegmentCache, DictCacheKey, VortexSharedState};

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
    assert!(cache.get_pinned_for_object(ObjectId(1), 3).is_some());
    assert!(cache.get_pinned_for_object(ObjectId(1), 4).is_some());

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
fn dict_cache_key_isolates_object_ids_and_pins_layout_arc() -> VortexResult<()> {
    let state = VortexSharedState::new();
    let dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let dummy = || Arc::new(Plan::Empty { dtype: dt.clone() });

    let (s1, _) = state.get_or_try_insert_dict(DictCacheKey::Segment(ObjectId(1), 7), || {
        Ok((ShareId(11), dummy()))
    })?;
    let (s2, _) = state.get_or_try_insert_dict(DictCacheKey::Segment(ObjectId(2), 7), || {
        Ok((ShareId(22), dummy()))
    })?;
    assert_eq!(s1, ShareId(11));
    assert_eq!(s2, ShareId(22));

    let read_ctx = ReadContext::new(ArrayContext::empty().to_ids());
    let layout: LayoutRef =
        FlatLayout::new(4, dt.clone(), SegmentId::from(0_u32), read_ctx).into_layout();
    let weak = Arc::downgrade(&layout);
    let key = DictCacheKey::Layout(ObjectId(3), PinnedArcKey::new(layout));
    let (s3, _) = state.get_or_try_insert_dict(key, || Ok((ShareId(33), dummy())))?;
    assert_eq!(s3, ShareId(33));
    assert!(
        weak.upgrade().is_some(),
        "DictCacheKey::Layout must keep LayoutRef pinned inside VortexSharedState"
    );
    Ok(())
}
