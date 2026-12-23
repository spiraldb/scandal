use std::sync::Arc;

use vortex_array::ArrayContext;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::segments::SegmentId;
use vortex_session::registry::ReadContext;

use scandal::io::ObjectId;
use scandal::plan::{PinnedArcKey, Plan, ShareId};

use super::{DictCacheKey, VortexSharedState};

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
