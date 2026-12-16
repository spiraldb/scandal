use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use futures::future::BoxFuture;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};
use vortex_temporal::datetime::{Date, TimeUnit};

use super::{SortedLeaf, TwoColTable, drive_probe};
use crate::format::SubtreeDemand;
use crate::host::MemoryObjectDriver;
use crate::io::{IoLimits, IoScheduler};
use crate::kernel::{SortOrder, ZoneKeySpan};
use crate::plan::{
    ColumnSelection, ConstantLeaf, DeleteSource, FieldOrdinal, IoContext, PartitionRowIndex,
    PartitionSource, Plan, RowSet, ShareId,
};
use crate::probe::sorted::{MatchMode, SortedProbe, SortedProbeOrderMode, SortedProbeProgress};
use crate::scan::worker::WORKER_SESSION;
use crate::split::window::ResolvedKeepDeleteSource;
use crate::split::{ResolvedDeleteSource, WindowedPlan};

pub(super) static DTYPE: DType = DType::Primitive(PType::I64, Nullability::NonNullable);

pub(super) fn leaf(keys: &[i64]) -> Arc<Plan> {
    Arc::new(Plan::Leaf(Arc::new(SortedLeaf::in_mem(
        DTYPE.clone(),
        keys.to_vec(),
    ))))
}

/// Each partition covers two physical rows. Empty plans indicate pruning,
/// while a missing entry simulates a format failing to open a partition.
#[derive(Debug)]
struct Pairs(Vec<Option<Arc<Plan>>>);

impl Pairs {
    fn into_plan(self) -> Arc<Plan> {
        Plan::from_partition_source(Arc::new(self))
    }
}

impl PartitionSource for Pairs {
    fn partition_count(&self) -> usize {
        self.0.len()
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        self.0[idx]
            .as_ref()
            .map(Arc::clone)
            .ok_or_else(|| vortex_err!("failed to open partition {idx}"))
    }
}

impl PartitionRowIndex for Pairs {
    fn row_count(&self) -> u64 {
        self.partition_count() as u64 * 2
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        let start = idx as u64 * 2;
        start..start + 2
    }
}

#[test]
fn pruned_partitions_preserve_physical_deletes_and_zone_bounds() -> VortexResult<()> {
    let empty = Arc::new(Plan::Empty {
        dtype: DTYPE.clone(),
    });
    let data = Pairs(vec![
        Some(Arc::clone(&empty)),
        Some(leaf(&[2, 3])),
        Some(empty),
        Some(leaf(&[6, 7])),
        Some(leaf(&[8, 9])),
    ])
    .into_plan();
    let masks: [Arc<dyn DeleteSource>; 2] = [
        Arc::new(ResolvedDeleteSource::new(
            RowSet::from_indices(vec![2, 6, 7]).unwrap(),
        )),
        Arc::new(ResolvedKeepDeleteSource::new(
            RowSet::from_indices(vec![3, 8, 9]).unwrap(),
        )),
    ];
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for deletes in masks {
        let plan = Arc::new(Plan::Selected {
            data: Arc::new(Plan::Deleted {
                data: Arc::clone(&data),
                deletes,
            }),
            restriction: crate::RowRestriction::Exclude(RowSet::from_range(8..9)),
        });
        for (mode, expected) in [(MatchMode::Include, vec![3]), (MatchMode::Exclude, vec![9])] {
            let spans = [2_u32, 6, 8]
                .into_iter()
                .map(|start| {
                    (
                        u64::from(start)..u64::from(start) + 2,
                        ZoneKeySpan::Bounded {
                            min: i64::from(start),
                            max: i64::from(start) + 1,
                            has_nulls: false,
                        },
                    )
                })
                .collect();
            let mut probe = SortedProbe::<i64>::builder_default(Arc::clone(&plan))
                .with_match_mode(mode)
                .with_zone_spans(spans)
                .start();
            let scheduler = Arc::clone(probe.scheduler());
            probe.push_input(&[2, 3, 8])?;
            probe.finish_input();
            let mut actual = Vec::new();
            for batch in drive_probe(&mut probe, &scheduler, &MemoryObjectDriver::new())? {
                let values = batch.execute::<PrimitiveArray>(&mut ctx)?;
                actual.extend_from_slice(values.as_slice::<i64>());
            }
            assert_eq!(actual, expected);
            assert_eq!(probe.stats().zones_probed, 2);
        }
    }
    Ok(())
}

#[derive(Debug)]
struct Unresolved;

impl DeleteSource for Unresolved {
    fn fetch_deleted<'a>(
        &'a self,
        _: &'a RowSet,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        unreachable!("opening a sorted probe cannot issue delete I/O")
    }
}

#[test]
fn invalid_partition_fails_before_emitting_any_run() -> VortexResult<()> {
    let unresolved = Arc::new(Plan::Deleted {
        data: leaf(&[2, 3]),
        deletes: Arc::new(Unresolved),
    });
    for invalid in [None, Some(leaf(&[2])), Some(unresolved)] {
        let plan = Pairs(vec![Some(leaf(&[0, 1])), invalid]).into_plan();
        for mode in [MatchMode::Include, MatchMode::Exclude] {
            let mut probe = SortedProbe::<i64>::builder_default(Arc::clone(&plan))
                .with_match_mode(mode)
                .start();
            probe.push_input(&[0, 2])?;
            probe.finish_input();
            assert!(probe.step_inline().is_err());
            assert!(matches!(probe.step_inline()?, SortedProbeProgress::Done));
        }
    }
    Ok(())
}

#[test]
fn pruned_column_cannot_supply_positional_rows() -> VortexResult<()> {
    let pruned = Pairs(vec![
        Some(leaf(&[0, 1])),
        Some(Arc::new(Plan::Empty {
            dtype: DTYPE.clone(),
        })),
    ])
    .into_plan();
    for (key, payload) in [
        (Arc::clone(&pruned), leaf(&[10, 11, 12, 13])),
        (leaf(&[0, 1, 2, 3]), pruned),
    ] {
        let plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(TwoColTable {
                dtype: DType::Struct(
                    StructFields::new(FieldNames::from(["k", "v"]), vec![DTYPE.clone(); 2]),
                    Nullability::NonNullable,
                ),
                key,
                payload,
            }),
        });
        for mode in [MatchMode::Include, MatchMode::Exclude] {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let mut probe = SortedProbe::<i64>::builder(
                Arc::clone(&plan),
                FieldOrdinal(0),
                ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
                SortOrder::ascending_sql(),
                SortedProbeOrderMode::Unordered,
                Arc::clone(&scheduler),
            )
            .with_match_mode(mode)
            .start();
            // Both the matches and their complement need a row from each pair.
            probe.push_input(&[0, 2])?;
            probe.finish_input();
            let err = drive_probe(&mut probe, &scheduler, &MemoryObjectDriver::new())
                .expect_err("a pruned column cannot preserve positional alignment");
            assert!(err.to_string().contains("pruned partition 1"), "{err}");
        }
    }
    Ok(())
}

#[test]
fn wide_keys_probe_narrow_dictionary_without_truncating() -> VortexResult<()> {
    let plan = Arc::new(Plan::dict(
        ConstantLeaf::new(Scalar::from(0_u32), 4).into_plan(),
        ConstantLeaf::new(Scalar::from(7_i32), 1).into_plan(),
        true,
        ShareId(0),
    ));
    // An empty UTF-8 key encodes to four zero bytes. Those bytes
    // must never be interpreted as an integer probe.
    let mut wrong = SortedProbe::<String>::new(Arc::clone(&plan));
    wrong.push_input(&[String::new()])?;
    wrong.finish_input();
    assert!(wrong.step_inline().is_err());

    let outside = (1_i64 << 32) + 7;
    for (keys, expected) in [(vec![outside], 0), (vec![i64::MIN, 7, outside], 4)] {
        let mut probe = SortedProbe::<i64>::new(Arc::clone(&plan));
        let scheduler = Arc::clone(probe.scheduler());
        probe.push_input(&keys)?;
        probe.finish_input();
        let batches = drive_probe(&mut probe, &scheduler, &MemoryObjectDriver::new())?;
        assert_eq!(
            batches.iter().map(|batch| batch.len()).sum::<usize>(),
            expected
        );
    }
    Ok(())
}

#[test]
fn ordered_anti_merge_waits_for_survivors_in_open_runs() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for high in [10, i64::from(i32::MAX) + 1] {
        let runs = if high == 10 {
            let bounded = |min, max, len| {
                Some(vec![(
                    0..len,
                    ZoneKeySpan::Bounded {
                        min,
                        max,
                        has_nulls: false,
                    },
                )])
            };
            vec![
                (leaf(&[5]), bounded(5, 5, 1)),
                (leaf(&[1, high]), bounded(1, 10, 2)),
            ]
        } else {
            // No i32 bound can describe the largest i64 survivor.
            vec![(leaf(&[5]), None), (leaf(&[1, high]), None)]
        };
        let mut probe = SortedProbe::<i32>::builder_runs(
            runs,
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::KeyOrdered,
            Arc::clone(&scheduler),
        )
        .with_match_mode(MatchMode::Exclude)
        .with_max_wave_keys(1)
        .start();
        probe.push_input(&[6, 11])?;
        probe.finish_input();
        let mut result = Vec::new();
        for batch in drive_probe(&mut probe, &scheduler, &MemoryObjectDriver::new())? {
            let values = batch.execute::<PrimitiveArray>(&mut ctx)?;
            result.extend_from_slice(values.as_slice::<i64>());
        }
        assert_eq!(result, [1, 5, high]);
    }
    Ok(())
}

#[test]
fn ordered_projection_merges_mixed_width_keys_before_stripping_them() -> VortexResult<()> {
    let run = |key: Scalar, value| {
        Arc::new(Plan::Struct {
            row_count: 1,
            fields: Arc::new(TwoColTable {
                dtype: DType::Struct(
                    StructFields::new(
                        FieldNames::from(["k", "v"]),
                        vec![key.dtype().clone(), DTYPE.clone()],
                    ),
                    Nullability::NonNullable,
                ),
                key: ConstantLeaf::new(key, 1).into_plan(),
                payload: leaf(&[value]),
            }),
        })
    };
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for (mode, keys) in [
        (MatchMode::Include, &[1_i64, 2][..]),
        (MatchMode::Exclude, &[][..]),
    ] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let mut probe = SortedProbe::<i64>::builder_runs(
            vec![
                (run(Scalar::from(2_i32), 20), None),
                (run(Scalar::from(1_i64), 10), None),
            ],
            FieldOrdinal(0),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::KeyOrdered,
            Arc::clone(&scheduler),
        )
        .with_match_mode(mode)
        .with_max_wave_keys(2)
        .start();
        probe.push_input(keys)?;
        probe.finish_input();
        let mut payloads = Vec::new();
        for batch in drive_probe(&mut probe, &scheduler, &MemoryObjectDriver::new())? {
            let st = batch
                .as_opt::<vortex_array::arrays::Struct>()
                .expect("projected StructArray");
            assert_eq!(st.names(), &FieldNames::from(["v"]));
            let values = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            payloads.extend_from_slice(values.as_slice::<i64>());
        }
        assert_eq!(payloads, [10, 20], "{mode:?}");
    }
    Ok(())
}

#[test]
fn ordered_runs_compare_dates_by_days() -> VortexResult<()> {
    let day = |n: i32| Scalar::extension::<Date>(TimeUnit::Days, Scalar::from(n));
    let runs = [5, -2].map(|n| (ConstantLeaf::new(day(n), 1).into_plan(), None));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let mut probe = SortedProbe::<i32>::open_runs(
        runs.into(),
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        Arc::clone(&scheduler),
    );
    probe.push_input(&[-2, 5])?;
    probe.finish_input();
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let mut result = Vec::new();
    for batch in drive_probe(&mut probe, &scheduler, &MemoryObjectDriver::new())? {
        for i in 0..batch.len() {
            result.push(batch.execute_scalar(i, &mut ctx)?);
        }
    }
    assert_eq!(result, [day(-2), day(5)]);
    Ok(())
}

#[test]
fn seek_row_hints_track_physical_cuts_through_gaps() -> VortexResult<()> {
    let mut probe = SortedProbe::<i64>::new(leaf(&[1, 3, 9]));
    probe.push_input(&[3, 4])?;
    assert!(matches!(
        probe.step_inline()?,
        SortedProbeProgress::Batch(_)
    ));
    assert!(matches!(
        probe.step_inline()?,
        SortedProbeProgress::NeedInput
    ));
    assert_eq!(probe.cursor().seek_row_hint, 2);
    probe.push_input(&[6])?;
    assert!(matches!(
        probe.step_inline()?,
        SortedProbeProgress::NeedInput
    ));
    assert_eq!(probe.cursor().seek_row_hint, 2);

    let data = Pairs(vec![Some(leaf(&[1, 2])), Some(leaf(&[8, 9]))]).into_plan();
    let mut probe = SortedProbe::<i64>::builder_default(data)
        .with_match_mode(MatchMode::Exclude)
        .with_zone_spans(vec![
            (
                0..2,
                ZoneKeySpan::Bounded {
                    min: 1,
                    max: 2,
                    has_nulls: false,
                },
            ),
            (
                2..4,
                ZoneKeySpan::Bounded {
                    min: 8,
                    max: 9,
                    has_nulls: false,
                },
            ),
        ])
        .start();
    probe.push_input(&[4, 5])?;
    let SortedProbeProgress::Batch(rows) = probe.step_inline()? else {
        return Err(vortex_err!("a gap should seal the earlier zone"));
    };
    assert_eq!(rows.len(), 2);
    assert!(matches!(
        probe.step_inline()?,
        SortedProbeProgress::NeedInput
    ));
    assert_eq!(probe.cursor().seek_row_hint, 2);
    assert_eq!(probe.seek_key_hint(), Some(&8));
    Ok(())
}

#[test]
fn exact_match_retires_unindexed_chunks_after_split_duplicate_run() -> VortexResult<()> {
    let data = Pairs(vec![Some(leaf(&[1, 2])), Some(leaf(&[2, 9]))]).into_plan();
    let mut probe = SortedProbe::<i64>::new(data);
    probe.push_input(&[2])?;
    assert!(matches!(
        probe.step_inline()?,
        SortedProbeProgress::NeedInput
    ));
    probe.push_input(&[2, 9])?;
    for _ in 0..2 {
        assert!(matches!(
            probe.step_inline()?,
            SortedProbeProgress::Batch(_)
        ));
    }
    assert_eq!(probe.cursor().zone_idx, 1);
    probe.finish_input();
    assert!(matches!(
        probe.step_inline()?,
        SortedProbeProgress::Batch(_)
    ));
    assert_eq!(probe.cursor().zone_idx, 2);
    assert!(matches!(probe.step_inline()?, SortedProbeProgress::Done));
    Ok(())
}

#[test]
fn partitioned_key_lifts_both_halves_of_a_duplicate_run() -> VortexResult<()> {
    let keys =
        [[1, 2], [2, 9]].map(|values| Arc::new(SortedLeaf::in_mem(DTYPE.clone(), values.to_vec())));
    let key = Pairs(
        keys.iter()
            .map(|k| Some(Arc::new(Plan::Leaf(k.clone()))))
            .collect(),
    )
    .into_plan();
    let plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(TwoColTable {
            dtype: DType::Struct(
                StructFields::new(FieldNames::from(["k", "v"]), vec![DTYPE.clone(); 2]),
                Nullability::NonNullable,
            ),
            key,
            payload: leaf(&[10, 11, 12, 13]),
        }),
    });
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let mut probe = SortedProbe::<i64>::open(
        plan,
        FieldOrdinal(0),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::Unordered,
        Arc::clone(&scheduler),
    );
    probe.push_input(&[2])?;
    probe.finish_input();
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let mut actual = Vec::new();
    for batch in drive_probe(&mut probe, &scheduler, &MemoryObjectDriver::new())? {
        let st = batch.execute::<StructArray>(&mut ctx)?;
        let values = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        actual.extend_from_slice(values.as_slice::<i64>());
    }
    assert_eq!(actual, [11, 12]);
    for key in keys {
        assert_eq!(key.probe_calls.load(Ordering::Relaxed), 1);
    }
    Ok(())
}

#[test]
fn sortedness_is_local_to_the_window() -> VortexResult<()> {
    let plan = WindowedPlan::slice(&leaf(&[99, 1, 2, 0]), 1..3)?;
    let mut probe = SortedProbe::<i64>::new(plan);
    probe.push_input(&[1])?;
    probe.finish_input();
    let io = probe.scheduler().clone();
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let batches = drive_probe(&mut probe, &io, &MemoryObjectDriver::new())?;
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0]
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        [1]
    );
    Ok(())
}

#[test]
fn failed_key_input_cannot_seal_a_complement() -> VortexResult<()> {
    let mut probe = SortedProbe::<i64>::builder_default(leaf(&[1, 2, 3]))
        .with_match_mode(MatchMode::Exclude)
        .start();
    probe.push_input(&[1])?;
    let before = probe.stats();
    assert!(before.total_zones > 0);
    assert!(probe.push_input(&[3, 2]).is_err());
    assert_eq!(probe.stats(), before, "unvisited zones were never skipped");
    assert!(probe.push_input(&[4]).is_err());
    probe.finish_input();
    assert!(matches!(probe.step_inline()?, SortedProbeProgress::Done));
    assert_eq!(
        probe.stats(),
        before,
        "a terminal poll must preserve the failure"
    );

    let mut missing = SortedProbe::<i64>::builder(
        leaf(&[1, 2, 3]),
        FieldOrdinal(9),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::Unordered,
        probe.scheduler().clone(),
    )
    .with_match_mode(MatchMode::Exclude)
    .start();
    missing.finish_input();
    assert!(missing.step_inline().is_err());
    Ok(())
}
