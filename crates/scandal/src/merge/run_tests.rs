use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::io::{IoLimits, IoScheduler};
use crate::kernel::{MergePolicy, SortOrder, ZoneKeySpan};
use crate::plan::combinators::ConstantLeaf;
use crate::plan::{ColMask, DeleteSource, FieldId, IoCx, Plan, RowSet};

use super::plan_io::MergePlanIo;
use super::{Merge, MergeProgress};

#[test]
fn incomplete_or_overlapping_metadata_preserves_every_physical_row_once() {
    let plan = ConstantLeaf::new(Scalar::from(7_i64), 3).into_plan();
    let span = ZoneKeySpan::Bounded {
        min: 7_i64,
        max: 7,
        has_nulls: false,
    };
    for ranges in [
        std::iter::once(0..2).collect(),
        std::iter::once(1..3).collect(),
        vec![0..1, 2..3],
        vec![0..2, 1..3],
        vec![1..3, 0..1],
        vec![0..1, 1..4],
    ] {
        let spans = ranges.into_iter().map(|r| (r, span.clone())).collect();
        let zones = MergePlanIo::build_run_zones(&plan, Some(spans));
        assert_eq!(zones, [(0..3, None)]);
    }
    let spans = vec![(0..1, span.clone()), (1..3, span.clone())];
    assert_eq!(
        MergePlanIo::build_run_zones(&plan, Some(spans)),
        [(0..1, Some(span.clone())), (1..3, Some(span))]
    );
}

#[derive(Debug)]
struct DeleteAll;

impl DeleteSource for DeleteAll {
    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        async move { Ok(surviving.clone()) }.boxed()
    }
}

#[test]
fn unresolved_delete_cannot_supersede_an_older_key() -> VortexResult<()> {
    let older = ConstantLeaf::new(Scalar::from(7_i64), 1).into_plan();
    let newer = Arc::new(Plan::Deleted {
        data: Arc::clone(&older),
        deletes: Arc::new(DeleteAll),
    });
    let mut merge = Merge::<i64>::open_runs(
        vec![(older, None), (newer, None)],
        FieldId(0),
        ColMask::all(),
        SortOrder::ascending_sql(),
        MergePolicy::LastWriteWins,
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
    );
    assert!(matches!(
        merge.step_io(),
        Err(error) if error.to_string().contains("preloaded deletes")
    ));
    assert!(matches!(merge.step_io()?, MergeProgress::Done));
    Ok(())
}
