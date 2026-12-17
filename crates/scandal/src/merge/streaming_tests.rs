use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::ExecutionCtx;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use crate::format::SubtreeDemand;
use crate::io::{IoLimits, IoScheduler};
use crate::kernel::{CompositeKeySpec, DuplicateKeyPolicy, SortKeyColumn, SortOrder, ZoneKeySpan};
use crate::plan::combinators::ConstantLeaf;
use crate::plan::test_rows::{read_tags, tagged_run};
use crate::plan::{ColumnSelection, FieldOrdinal, PartitionRowIndex, PartitionSource, Plan};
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
    fn partition_count(&self) -> usize {
        1_000_000_000
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        static DTYPE: DType = DType::Primitive(PType::I64, Nullability::NonNullable);
        &DTYPE
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        self.extent.fetch_max(idx + 1, Ordering::Relaxed);
        if idx >= PAGE {
            vortex_bail!("poisoned merge tail at {idx}");
        }
        let key = 2 * idx as i64 + self.parity;
        Ok(ConstantLeaf::new(Scalar::from(key), 1).into_plan())
    }
}

impl PartitionRowIndex for InterleavedRun {
    fn row_count(&self) -> u64 {
        self.partition_count() as u64
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        idx as u64..idx as u64 + 1
    }
}

fn open(plans: &[Arc<Plan>], duplicate_key_policy: DuplicateKeyPolicy, rows: usize) -> Merge<i64> {
    Merge::builder(
        plans.iter().map(|plan| (Arc::clone(plan), None)).collect(),
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        duplicate_key_policy,
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
    )
    .with_window_rows(rows)
    .start()
    .expect("valid sorted runs")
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
        let mut merge = open(&plans, DuplicateKeyPolicy::KeepAll, PAGE);
        assert_eq!(extents(), [0, 0]);
        let MergeProgress::Batch(first) = merge.step_inline()? else {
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
            match merge.step_inline() {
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
        assert!(matches!(merge.step()?, MergeProgress::Done));
    }
    Ok(())
}

fn check_cuts(runs: &[&[i64]], duplicate_key_policy: DuplicateKeyPolicy) -> VortexResult<()> {
    // Tag every row so unstable ties, stale page offsets and wrong winners
    // remain observable even when every key in the current page is identical.
    let mut sorted = Vec::new();
    let mut plans = Vec::new();
    for keys in runs {
        let mut children = Vec::new();
        for &key in *keys {
            let tag = sorted.len() as i64 + 1;
            sorted.push((key, Some(tag)));
            children.push(nullable_pair([key, tag], true));
        }
        plans.push(Plan::from_partitions(children[0].dtype().clone(), children));
    }
    let counts: Vec<_> = runs.iter().map(|r| r.len()).collect();
    check_pages(&plans, sorted, duplicate_key_policy, &counts)
}

fn check_pages(
    plans: &[Arc<Plan>],
    mut sorted: Vec<(i64, Option<i64>)>,
    duplicate_key_policy: DuplicateKeyPolicy,
    live_counts: &[usize],
) -> VortexResult<()> {
    sorted.sort_by_key(|&(key, _)| key);
    let mut expected = Vec::new();
    for group in sorted.chunk_by(|a, b| a.0 == b.0) {
        match duplicate_key_policy {
            DuplicateKeyPolicy::KeepAll => expected.extend_from_slice(group),
            DuplicateKeyPolicy::LastWriteWins => expected.push(group[group.len() - 1]),
            DuplicateKeyPolicy::Combine => {
                let sum = group.iter().filter_map(|r| r.1).reduce(|a, b| a + b);
                expected.push((group[0].0, sum));
            }
        }
    }

    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for cut in [1, 2, 3, 5, 8, 32] {
        let scalar = open(plans, duplicate_key_policy, cut);
        let encoded = Merge::builder_composite_runs(
            plans.iter().map(|plan| (Arc::clone(plan), None)).collect(),
            CompositeKeySpec::single(FieldOrdinal(0), SortOrder::ascending_sql()),
            ColumnSelection::all(),
            duplicate_key_policy,
            Arc::new(IoScheduler::default()),
        )
        .with_window_rows(cut)
        .start()?;
        check_output(scalar, &expected, plans.len(), live_counts, cut, &mut ctx)?;
        check_output(encoded, &expected, plans.len(), live_counts, cut, &mut ctx)?;
    }
    Ok(())
}

fn check_output<K: super::MergeKey>(
    mut merge: Merge<K>,
    expected: &[(i64, Option<i64>)],
    runs: usize,
    live_counts: &[usize],
    cut: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<()> {
    let mut actual = Vec::new();
    let mut steps = 0;
    loop {
        steps += 1;
        assert!(steps < 1024, "merge stalled: cut={cut}");
        match merge.step_inline()? {
            MergeProgress::Done => break,
            MergeProgress::Batch(batch) => {
                assert!((1..=cut * runs).contains(&batch.len()));
                actual.extend(read_tags(batch, ctx)?);
                assert!(actual.len() <= expected.len());
            }
            MergeProgress::Yield => continue,
            other => vortex_bail!("unexpected resident merge progress {other:?}"),
        }
    }
    assert_eq!(actual, expected, "page size {cut}");
    let stats = merge.stats();
    assert!((1..=cut * runs).contains(&stats.peak_buffered_rows));
    let min_pages: usize = live_counts.iter().map(|n| n.div_ceil(cut)).sum();
    assert!(stats.key_pages >= min_pages);
    Ok(())
}

#[test]
fn deleted_winners_and_null_payloads_across_page_cuts() -> VortexResult<()> {
    // Every run has unique keys. Only live rows can contribute to a group,
    // including when the newest live payload is null or every payload is null.
    let runs: &[&[(i64, Option<i64>)]] = &[
        &[(0, Some(2)), (1, Some(3)), (2, None), (4, Some(5))],
        &[],
        &[(0, Some(7)), (1, None), (2, None), (3, Some(11))],
        &[(0, Some(13)), (1, Some(17)), (2, None), (4, None)],
    ];
    for mask in 0..16 {
        let mut plans = Vec::new();
        let mut live = Vec::new();
        let mut counts = Vec::new();
        for (source, &run) in runs.iter().enumerate() {
            let mut deleted = Vec::new();
            for (i, &row) in run.iter().enumerate() {
                if source == 3 && mask & (1 << i) != 0 {
                    deleted.push(i as u64);
                } else {
                    live.push(row);
                }
            }
            counts.push(run.len() - deleted.len());
            plans.push(tagged_run(run, deleted));
        }
        for duplicate_key_policy in [
            DuplicateKeyPolicy::KeepAll,
            DuplicateKeyPolicy::LastWriteWins,
            DuplicateKeyPolicy::Combine,
        ] {
            check_pages(&plans, live.clone(), duplicate_key_policy, &counts)?;
        }
    }
    Ok(())
}

#[test]
fn sparse_clusters_preserve_source_order_when_the_newest_run_enters_first() -> VortexResult<()> {
    // Source 2 enters both clusters before source 0. A third, unrelated
    // source between them must retain its public ordinal for passthrough.
    let run = |keys: &[i64], tag, spans: &[(i64, i64)]| {
        let rows = keys.iter().map(|&k| (k, Some(tag))).collect::<Vec<_>>();
        let bounds = spans
            .iter()
            .zip(0_u64..)
            .map(|(&(min, max), i)| {
                (
                    2 * i..2 * i + 2,
                    ZoneKeySpan::Bounded {
                        min,
                        max,
                        has_nulls: false,
                    },
                )
            })
            .collect();
        (tagged_run(&rows, vec![]), Some(bounds))
    };
    let runs = vec![
        run(&[2, 3, 8, 9], 10, &[(2, 3), (8, 9)]),
        run(&[4, 5], 20, &[(4, 5)]),
        run(&[1, 2, 7, 8], 30, &[(1, 2), (7, 8)]),
    ];
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for (policy, tags) in [
        (DuplicateKeyPolicy::KeepAll, vec![10, 30]),
        (DuplicateKeyPolicy::LastWriteWins, vec![30]),
        (DuplicateKeyPolicy::Combine, vec![40]),
    ] {
        let mut merge = Merge::builder(
            runs.clone(),
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            policy,
            Arc::new(IoScheduler::default()),
        )
        .with_window_rows(1)
        .start()?;
        let mut output = Vec::new();
        loop {
            match merge.step_inline()? {
                MergeProgress::Done => break,
                MergeProgress::Batch(batch) => output.extend(read_tags(batch, &mut ctx)?),
                MergeProgress::PassthroughZone {
                    source_idx,
                    plan,
                    source_row_range,
                } => {
                    assert_eq!(source_idx, 1);
                    assert!(Arc::ptr_eq(&plan, &runs[1].0));
                    assert_eq!(source_row_range, 0..2);
                    output.extend([(4, Some(20)), (5, Some(20))]);
                }
                MergeProgress::Yield => continue,
                other => vortex_bail!("unexpected merge progress {other:?}"),
            }
        }
        let tied = |key| tags.iter().map(move |&tag| (key, Some(tag)));
        let expected = [(1, Some(30))]
            .into_iter()
            .chain(tied(2))
            .chain([(3, Some(10)), (4, Some(20)), (5, Some(20)), (7, Some(30))])
            .chain(tied(8))
            .chain([(9, Some(10))])
            .collect::<Vec<_>>();
        assert_eq!(output, expected);
        assert_eq!(merge.stats().passthrough_zones, 1);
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
        DuplicateKeyPolicy::KeepAll,
    )
}

#[test]
fn page_boundaries_preserve_newest_winners_and_complete_combine_groups() -> VortexResult<()> {
    for duplicate_key_policy in [
        DuplicateKeyPolicy::LastWriteWins,
        DuplicateKeyPolicy::Combine,
    ] {
        check_cuts(
            &[
                &[-4, 1, 3, 6, 8, 10, 17, 18, 24, 30],
                &[1, 6, 17, 30],
                &[-4, -2, 0, 1, 6, 7, 8, 9, 11, 17, 25],
            ],
            duplicate_key_policy,
        )?;
    }
    Ok(())
}

#[test]
fn composite_pages_compare_complete_descending_suffixes_and_null_parents() -> VortexResult<()> {
    let spec = CompositeKeySpec::try_new([
        SortKeyColumn::ascending(FieldOrdinal(0)),
        SortKeyColumn::descending(FieldOrdinal(1)),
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
        let mut merge = Merge::builder_composite_runs(
            plans.iter().map(|p| (Arc::clone(p), None)).collect(),
            spec.clone(),
            ColumnSelection::all(),
            DuplicateKeyPolicy::LastWriteWins,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        )
        .with_window_rows(cut)
        .start()?;
        let mut values = Vec::new();
        loop {
            match merge.step_inline()? {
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

#[test]
fn only_returned_results_advance_keys_and_publish_batches() -> VortexResult<()> {
    let plans = [nullable_pair([1, 10], true), nullable_pair([1, 20], true)];
    let mut merge = open(&plans, DuplicateKeyPolicy::LastWriteWins, 1);
    let mut other = open(&plans, DuplicateKeyPolicy::KeepAll, 1);
    let MergeProgress::Compute(window) = merge.step()? else {
        vortex_bail!("expected window planning");
    };
    merge.complete(window.execute())?;
    let MergeProgress::Compute(keys) = merge.step()? else {
        vortex_bail!("expected key computation");
    };
    let MergeProgress::Blocked(waiter) = merge.step()? else {
        vortex_bail!("keys pending");
    };
    let MergeProgress::Compute(foreign) = other.step()? else {
        vortex_bail!("expected second key computation");
    };
    assert!(merge.complete(foreign.execute()).is_err());
    assert!(other.step().is_err());
    let result = keys.execute();
    assert!(!waiter.has_advanced());
    assert!(matches!(merge.step()?, MergeProgress::Blocked(_)));
    assert_eq!(merge.stats().superseded_rows, 0);
    merge.complete(result)?;
    assert!(waiter.has_advanced());

    let MergeProgress::Compute(payload) = merge.step()? else {
        vortex_bail!("expected payload computation");
    };
    assert_eq!(merge.stats().superseded_rows, 1);
    merge.complete(payload.execute())?;
    assert_eq!(merge.stats().rows_emitted, 0);
    let MergeProgress::Batch(batch) = merge.step()? else {
        vortex_bail!("expected assembled batch");
    };
    assert_eq!(batch.len(), 1);
    assert_eq!(merge.stats().rows_emitted, 1);
    assert!(matches!(merge.step()?, MergeProgress::Done));
    Ok(())
}
