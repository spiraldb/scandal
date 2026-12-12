use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::ExecutionCtx;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use crate::io::{IoLimits, IoScheduler};
use crate::kernel::{CompositeKeySpec, MergePolicy, SortKeyColumn, SortOrder};
use crate::plan::combinators::ConstantLeaf;
use crate::plan::{ColMask, FieldId, PartitionIndex, PartitionSource, Plan, ScanQuery};
use crate::scan::worker::WORKER_SESSION;

use super::run_tests::nullable_pair;
use super::{Merge, MergeProgress};

const PAGE: usize = 7;

#[derive(Debug, Default)]
struct InterleavedRun {
    parity: i64,
    // Multiple phases may visit a child. Measure the physical extent touched.
    extent: AtomicUsize,
}

impl PartitionSource for InterleavedRun {
    fn region_count(&self) -> usize {
        1_000_000_000
    }

    fn positions(&self) -> Option<&dyn PartitionIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        static DTYPE: DType = DType::Primitive(PType::I64, Nullability::NonNullable);
        &DTYPE
    }

    fn materialize(&self, idx: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        self.extent.fetch_max(idx + 1, Ordering::Relaxed);
        if idx >= PAGE {
            vortex_bail!("poisoned merge tail at {idx}");
        }
        let key = 2 * idx as i64 + self.parity;
        Ok(ConstantLeaf::new(Scalar::from(key), 1).into_plan())
    }
}

impl PartitionIndex for InterleavedRun {
    fn row_count(&self) -> u64 {
        self.region_count() as u64
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        idx as u64..idx as u64 + 1
    }
}

fn open(plans: &[Arc<Plan>], policy: MergePolicy, rows: usize) -> Merge<i64> {
    Merge::open_runs(
        plans.iter().map(|plan| (Arc::clone(plan), None)).collect(),
        FieldId(0),
        ColMask::all(),
        SortOrder::ascending_sql(),
        policy,
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
    )
    .with_window_rows(rows)
}

#[test]
fn billion_partition_runs_touch_the_poisoned_tail_only_on_demand() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for cancel in [true, false] {
        let sources = [0, 1].map(|parity| {
            Arc::new(InterleavedRun {
                parity,
                ..Default::default()
            })
        });
        let plans = sources
            .clone()
            .map(|source| Plan::from_partition_source(source));
        let extents = || sources.each_ref().map(|s| s.extent.load(Ordering::Relaxed));
        let mut merge = open(&plans, MergePolicy::KeepAll, PAGE);
        assert_eq!(extents(), [0, 0]);
        let MergeProgress::Batch(first) = merge.step_io()? else {
            vortex_bail!("expected a bounded prefix from resident keys");
        };
        let first = first.execute::<PrimitiveArray>(&mut ctx)?;
        let keys = first.as_slice::<i64>();
        assert!((1..=2 * PAGE).contains(&keys.len()));
        assert!(keys.iter().copied().eq(0..keys.len() as i64));
        assert!(extents().into_iter().all(|n| (1..=PAGE).contains(&n)));
        assert!((1..=2 * PAGE).contains(&merge.stats().peak_buffered_rows));
        if cancel {
            let before = extents();
            drop(merge);
            assert_eq!(extents(), before);
            continue;
        }
        let mut emitted = keys.len();
        loop {
            match merge.step_io() {
                Ok(MergeProgress::Batch(batch)) => {
                    assert!((1..=2 * PAGE).contains(&batch.len()));
                    emitted += batch.len();
                    assert!(emitted <= 2 * PAGE);
                }
                Err(error) => {
                    assert!(error.to_string().contains("poisoned merge tail"), "{error}");
                    break;
                }
                Ok(other) => vortex_bail!("expected the next page or its error, got {other:?}"),
            }
        }
        assert!(extents().into_iter().any(|n| n > PAGE));
        assert!(matches!(merge.step_io()?, MergeProgress::Done));
    }
    Ok(())
}

fn check_cuts(runs: &[&[i64]], policy: MergePolicy) -> VortexResult<()> {
    // Tag every row so unstable ties, stale page offsets and wrong winners
    // remain observable even when every key in the current page is identical.
    let mut sorted = Vec::new();
    let mut plans = Vec::new();
    for keys in runs {
        let mut children = Vec::new();
        for &key in *keys {
            let tag = sorted.len() as i64 + 1;
            sorted.push((key, tag));
            children.push(nullable_pair([key, tag], true));
        }
        plans.push(Plan::from_partitions(children[0].dtype().clone(), children));
    }
    sorted.sort_by_key(|&(key, _)| key);
    let mut expected = Vec::new();
    for group in sorted.chunk_by(|a, b| a.0 == b.0) {
        match policy {
            MergePolicy::KeepAll => expected.extend_from_slice(group),
            MergePolicy::LastWriteWins => expected.push(group[group.len() - 1]),
            MergePolicy::Combine => expected.push((group[0].0, group.iter().map(|r| r.1).sum())),
        }
    }

    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for cut in [1, 2, 3, 5, 8, 32] {
        let mut merge = open(&plans, policy, cut);
        let mut actual = Vec::new();
        loop {
            match merge.step_io()? {
                MergeProgress::Done => break,
                MergeProgress::Batch(batch) => {
                    assert!((1..=cut * runs.len()).contains(&batch.len()));
                    let rows = batch.execute::<StructArray>(&mut ctx)?;
                    let mut column = |idx| {
                        rows.unmasked_field(idx)
                            .clone()
                            .execute::<PrimitiveArray>(&mut ctx)
                    };
                    let keys = column(0)?;
                    let tags = column(1)?;
                    actual.extend(
                        keys.as_slice::<i64>()
                            .iter()
                            .copied()
                            .zip(tags.as_slice::<i64>().iter().copied()),
                    );
                    assert!(actual.len() <= expected.len());
                }
                other => vortex_bail!("unexpected resident merge progress {other:?}"),
            }
        }
        assert_eq!(actual, expected, "{policy:?}, page size {cut}");
        let stats = merge.stats();
        assert!((1..=cut * runs.len()).contains(&stats.peak_buffered_rows));
        assert!(stats.key_pages >= runs.iter().map(|r| r.len().div_ceil(cut)).sum::<usize>());
    }
    Ok(())
}

#[test]
fn equal_keys_keep_source_and_row_order_across_refills() -> VortexResult<()> {
    check_cuts(
        &[
            &[-1, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 9],
            &[4, 4, 4, 5],
            &[0, 1, 2, 3, 4, 4, 4, 4, 4, 10],
        ],
        MergePolicy::KeepAll,
    )
}

#[test]
fn page_boundaries_preserve_newest_winners_and_complete_combine_groups() -> VortexResult<()> {
    for policy in [MergePolicy::LastWriteWins, MergePolicy::Combine] {
        check_cuts(
            &[
                &[-4, 1, 3, 6, 8, 10, 17, 18, 24, 30],
                &[1, 6, 17, 30],
                &[-4, -2, 0, 1, 6, 7, 8, 9, 11, 17, 25],
            ],
            policy,
        )?;
    }
    Ok(())
}

#[test]
fn composite_pages_compare_complete_descending_suffixes_and_null_parents() -> VortexResult<()> {
    let spec = CompositeKeySpec::try_new([
        SortKeyColumn::ascending(FieldId(0)),
        SortKeyColumn::descending(FieldId(1)),
    ])?;
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let plans = [[9, 6, 5, 3], [8, 7, 6, 2]].map(|suffixes| {
        let mut children: Vec<_> = suffixes
            .into_iter()
            .map(|v| nullable_pair([1, v], true))
            .collect();
        children.push(nullable_pair([0, 99], false));
        Plan::from_partitions(children[0].dtype().clone(), children)
    });
    for cut in [1, 2, 3, 5] {
        let mut merge = Merge::open_composite_runs(
            plans.iter().map(|p| (Arc::clone(p), None)).collect(),
            spec.clone(),
            ColMask::all(),
            MergePolicy::LastWriteWins,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        )
        .with_window_rows(cut);
        let mut values = Vec::new();
        loop {
            match merge.step_io()? {
                MergeProgress::Done => break,
                MergeProgress::Batch(batch) => {
                    let valid = batch.validity()?.execute_mask(batch.len(), &mut ctx)?;
                    let rows = batch.execute::<StructArray>(&mut ctx)?;
                    let col = rows
                        .unmasked_field(1)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    values.extend(
                        col.as_slice::<i64>()
                            .iter()
                            .enumerate()
                            .map(|(i, &v)| valid.value(i).then_some(v)),
                    );
                }
                other => vortex_bail!("unexpected progress {other:?}"),
            }
        }
        assert_eq!(
            values,
            [
                Some(9),
                Some(8),
                Some(7),
                Some(6),
                Some(5),
                Some(3),
                Some(2),
                None
            ]
        );
    }
    Ok(())
}
