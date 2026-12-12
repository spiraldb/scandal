use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};
use vortex_temporal::datetime::{Date, TimeUnit};

use super::{SortedLeaf, TwoColTable, drive_probe};
use crate::host::MemoryObjectDriver;
use crate::io::{IoLimits, IoScheduler};
use crate::kernel::{SortOrder, ZoneKeySpan};
use crate::plan::{
    ColMask, ConstantLeaf, DeleteSource, FieldId, IoCx, PartitionIndex, PartitionSource, Plan,
    RowSet, ScanQuery, ShareId,
};
use crate::probe::sorted::{MatchMode, SortedProbe, SortedProbeOrderMode, SortedProbeProgress};
use crate::scan::worker::WORKER_SESSION;
use crate::split::ResolvedDeleteSource;
use crate::split::window::ResolvedKeepDeleteSource;

static DTYPE: DType = DType::Primitive(PType::I64, Nullability::NonNullable);

fn leaf(keys: &[i64]) -> Arc<Plan> {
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
    fn region_count(&self) -> usize {
        self.0.len()
    }

    fn positions(&self) -> Option<&dyn PartitionIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }

    fn materialize(&self, idx: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        self.0[idx]
            .as_ref()
            .map(Arc::clone)
            .ok_or_else(|| vortex_err!("failed to open partition {idx}"))
    }
}

impl PartitionIndex for Pairs {
    fn row_count(&self) -> u64 {
        self.region_count() as u64 * 2
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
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
        Arc::new(ResolvedDeleteSource::new(RowSet::from_indices(vec![
            2, 6, 7,
        ]))),
        Arc::new(ResolvedKeepDeleteSource::new(RowSet::from_indices(vec![
            3, 8, 9,
        ]))),
    ];
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for deletes in masks {
        let plan = Arc::new(Plan::Deleted {
            data: Arc::clone(&data),
            deletes,
        });
        for (mode, expected) in [
            (MatchMode::Include, vec![3, 8]),
            (MatchMode::Exclude, vec![9]),
        ] {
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
            let mut probe = SortedProbe::<i64>::new(Arc::clone(&plan))
                .with_match_mode(mode)
                .with_zone_spans(spans);
            let scheduler = Arc::clone(probe.scheduler());
            probe.push_keys(&[2, 3, 8])?;
            probe.finish_keys();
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
        _: &'a mut IoCx<'_>,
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
            let mut probe = SortedProbe::<i64>::new(Arc::clone(&plan)).with_match_mode(mode);
            probe.push_keys(&[0, 2])?;
            probe.finish_keys();
            assert!(probe.step().is_err());
            assert!(matches!(probe.step()?, SortedProbeProgress::Done));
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
    for (key, payload, reason) in [
        (
            Arc::clone(&pruned),
            leaf(&[10, 11, 12, 13]),
            "pruned key partition",
        ),
        (leaf(&[0, 1, 2, 3]), pruned, "selected payload rows"),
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
            let mut probe = SortedProbe::<i64>::open(
                Arc::clone(&plan),
                FieldId(0),
                ColMask::from_indices(vec![FieldId(1)]),
                SortOrder::ascending_sql(),
                SortedProbeOrderMode::Unordered,
                Arc::clone(&scheduler),
            )
            .with_match_mode(mode);
            // Both the matches and their complement need a row from each pair.
            probe.push_keys(&[0, 2])?;
            probe.finish_keys();
            let err = drive_probe(&mut probe, &scheduler, &MemoryObjectDriver::new())
                .expect_err("a pruned column cannot preserve positional alignment");
            assert!(err.to_string().contains(reason), "{err}");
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
    wrong.push_keys(&[String::new()])?;
    wrong.finish_keys();
    assert!(wrong.step().is_err());

    let outside = (1_i64 << 32) + 7;
    for (keys, expected) in [(vec![outside], 0), (vec![i64::MIN, 7, outside], 4)] {
        let mut probe = SortedProbe::<i64>::new(Arc::clone(&plan));
        let scheduler = Arc::clone(probe.scheduler());
        probe.push_keys(&keys)?;
        probe.finish_keys();
        let batches = drive_probe(&mut probe, &scheduler, &MemoryObjectDriver::new())?;
        assert_eq!(
            batches.iter().map(|batch| batch.len()).sum::<usize>(),
            expected
        );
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
        FieldId(0),
        ColMask::all(),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        Arc::clone(&scheduler),
    );
    probe.push_keys(&[-2, 5])?;
    probe.finish_keys();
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
