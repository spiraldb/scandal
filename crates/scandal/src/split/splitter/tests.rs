use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_error::{VortexResult, vortex_bail};

use super::{FrontierSlot, PlanSegment, Splitter, SplitterStats};
use crate::kernel::RowSet;
use crate::plan::{DeleteSource, IoCx, Plan, RowIdLeaf};
use crate::split::SplitProgress;

#[derive(Debug)]
struct Positions(RowSet);

impl DeleteSource for Positions {
    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move { Ok(surviving.intersect(&self.0)) })
    }
}

#[test]
fn zoned_runs_rebase_pending_deletes_before_combining_nested_masks() -> VortexResult<()> {
    let plan = Arc::new(Plan::Leaf(Arc::new(RowIdLeaf::new(0, 10))));
    let seg = PlanSegment {
        global_range: 20..30,
        source_range: 0..10,
        source_id: None,
        plan: Arc::clone(&plan),
        pending_deletes: Some(Arc::new(Positions(RowSet::from_ranges([4..5, 9..10])))),
        deleted: None,
        estimated_rows: 10,
    };
    let mut slots = Vec::new();
    Splitter::finish_zoned_segment(
        seg,
        plan,
        Some(vec![3..6, 7..10]),
        &mut slots,
        &mut SplitterStats::default(),
    )?;
    assert_eq!(slots.len(), 2);
    for (slot, expected) in slots.into_iter().zip([23..26, 27..30]) {
        let FrontierSlot::Unresolved(seg) = slot else {
            vortex_bail!("expected a surviving zone")
        };
        assert_eq!(seg.global_range, expected);
        let data = Arc::new(Plan::Deleted {
            data: seg.plan,
            deletes: Arc::new(Positions(RowSet::from_range(0..1))),
        });
        let root = Arc::new(Plan::Deleted {
            data,
            deletes: seg
                .pending_deletes
                .ok_or_else(|| vortex_error::vortex_err!("lost outer delete"))?,
        });
        let SplitProgress::Done(splits) = Splitter::new(root, 1).step()? else {
            vortex_bail!("unexpected I/O")
        };
        assert_eq!(
            splits.iter().map(|split| split.estimated_rows).sum::<u64>(),
            1
        );
    }
    Ok(())
}
