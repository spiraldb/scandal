use std::ops::Range;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::io::{IoLimits, IoScheduler};
use crate::kernel::{MergePolicy, SortOrder, ZoneKeySpan};
use crate::plan::combinators::ConstantLeaf;
use crate::plan::{
    ColMask, DeleteSource, FieldId, IoCx, PartitionIndex, PartitionSource, Plan, RowSet, ScanQuery,
};
use crate::scan::worker::WORKER_SESSION;
use crate::split::ResolvedDeleteSource;

use super::plan_io::MergePlanIo;
use super::{Merge, MergeProgress};

#[test]
fn incomplete_or_overlapping_metadata_preserves_every_physical_row_once() -> VortexResult<()> {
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
        let zones = MergePlanIo::build_run_zones(&plan, Some(spans))?;
        assert_eq!(zones, [(0..3, None)]);
    }
    let spans = vec![(0..1, span.clone()), (1..3, span.clone())];
    assert_eq!(
        MergePlanIo::build_run_zones(&plan, Some(spans))?,
        [(0..1, Some(span.clone())), (1..3, Some(span))]
    );
    Ok(())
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

#[test]
fn disjoint_prefixes_pass_through_before_overlapping_keys_merge() -> VortexResult<()> {
    let span = |min, max| ZoneKeySpan::Bounded {
        min,
        max,
        has_nulls: false,
    };
    let run = |keys: [i64; 4]| {
        let children = keys
            .into_iter()
            .map(|key| ConstantLeaf::new(Scalar::from(key), 1).into_plan())
            .collect();
        let plan = Plan::from_partitions(
            DType::Primitive(PType::I64, Nullability::NonNullable),
            children,
        );
        let zones = vec![
            (0..1, span(keys[0], keys[0])),
            (1..4, span(keys[1], keys[3])),
        ];
        (plan, Some(zones))
    };
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for (policy, expected) in [
        (MergePolicy::KeepAll, vec![1_i64, 2, 3, 3, 4, 5]),
        (MergePolicy::LastWriteWins, vec![1_i64, 2, 3, 4, 5]),
    ] {
        let mut merge = Merge::open_runs(
            vec![run([0, 1, 3, 5]), run([-1, 2, 3, 4])],
            FieldId(0),
            ColMask::all(),
            SortOrder::ascending_sql(),
            policy,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        );
        for source in [1, 0] {
            assert!(matches!(
                merge.step_io()?,
                MergeProgress::PassthroughZone { source_idx, row_range, .. }
                    if source_idx == source && row_range == (0..1)
            ));
        }
        let MergeProgress::Batch(batch) = merge.step_io()? else {
            vortex_error::vortex_bail!("Expected merged keys after disjoint prefixes");
        };
        assert_eq!(
            batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>(),
            expected
        );
        assert!(matches!(merge.step_io()?, MergeProgress::Done));
    }
    Ok(())
}

#[derive(Debug)]
struct PrunedRun;

impl PartitionSource for PrunedRun {
    fn region_count(&self) -> usize {
        3
    }

    fn positions(&self) -> Option<&dyn PartitionIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        static DTYPE: DType = DType::Primitive(PType::I64, Nullability::NonNullable);
        &DTYPE
    }

    fn materialize(&self, idx: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        if idx == 1 {
            return Ok(Arc::new(Plan::Empty {
                dtype: self.dtype().clone(),
            }));
        }
        let children = [[0_i64, 1], [2, 3], [4, 5]][idx]
            .into_iter()
            .map(|key| ConstantLeaf::new(Scalar::from(key), 1).into_plan())
            .collect();
        Ok(Plan::from_partitions(self.dtype().clone(), children))
    }
}

impl PartitionIndex for PrunedRun {
    fn row_count(&self) -> u64 {
        6
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        let start = idx as u64 * 2;
        start..start + 2
    }
}

#[test]
fn sparse_merge_preserves_physical_deletes_across_pruned_partitions() -> VortexResult<()> {
    let run = Arc::new(Plan::Deleted {
        data: Plan::from_partition_source(Arc::new(PrunedRun)),
        deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_indices(vec![0, 4]))),
    });
    let other = ConstantLeaf::new(Scalar::from(3_i64), 1).into_plan();
    let mut merge = Merge::<i64>::open_runs(
        vec![(run, None), (other, None)],
        FieldId(0),
        ColMask::all(),
        SortOrder::ascending_sql(),
        MergePolicy::KeepAll,
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
    );
    let MergeProgress::Batch(batch) = merge.step_io()? else {
        vortex_error::vortex_bail!("Expected merged keys across pruned partitions");
    };
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    assert_eq!(
        batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>(),
        &[1, 3, 5]
    );
    assert!(matches!(merge.step_io()?, MergeProgress::Done));
    Ok(())
}
