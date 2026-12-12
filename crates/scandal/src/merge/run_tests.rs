use std::ops::Range;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, FieldPath, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::io::{IoLimits, IoScheduler};
use crate::kernel::{CompositeKeySpec, MergePolicy, SortKeyColumn, SortOrder, ZoneKeySpan};
use crate::plan::combinators::ConstantLeaf;
use crate::plan::{
    ColMask, DeleteSource, FieldId, FieldMask, FieldMaskOps, FieldTable, IoCx, PartitionIndex,
    PartitionSource, Plan, RowSet, ScanQuery,
};
use crate::scan::worker::WORKER_SESSION;
use crate::split::ResolvedDeleteSource;

use super::plan_io::MergePlanIo;
use super::{Merge, MergeProgress, MergeStats};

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
        let zones = MergePlanIo::build_run_zones(&plan, Some(spans), SortOrder::ascending_sql())?;
        assert_eq!(zones, [(0..3, None)]);
    }
    let inverted = ZoneKeySpan::Bounded {
        min: 8_i64,
        max: 6,
        has_nulls: false,
    };
    assert_eq!(
        MergePlanIo::build_run_zones(
            &plan,
            Some(vec![(0..3, inverted)]),
            SortOrder::ascending_sql()
        )?,
        [(0..3, None)]
    );
    let spans = vec![(0..1, span.clone()), (1..3, span.clone())];
    assert_eq!(
        MergePlanIo::build_run_zones(&plan, Some(spans), SortOrder::ascending_sql())?,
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

#[derive(Debug)]
struct TestRow {
    dtype: DType,
    values: Vec<Scalar>,
    valid: Option<bool>,
}

impl FieldTable for TestRow {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        Ok(self
            .valid
            .map(|valid| ConstantLeaf::new(Scalar::from(valid), 1).into_plan()))
    }

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
            .into_iter()
            .map(|idx| {
                (
                    idx,
                    ConstantLeaf::new(self.values[idx].clone(), 1).into_plan(),
                )
            })
            .collect())
    }
}

fn point<K: Clone>(key: K) -> ZoneKeySpan<K> {
    ZoneKeySpan::Bounded {
        min: key.clone(),
        max: key,
        has_nulls: false,
    }
}

#[test]
fn leading_bound_must_include_full_keys_with_the_same_prefix() -> VortexResult<()> {
    let spec = CompositeKeySpec::try_new([
        SortKeyColumn::ascending(FieldId(0)),
        SortKeyColumn::ascending(FieldId(1)),
    ])?;
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let prefix = spec.encode_prefix_scalars(&[Scalar::from(7_i64)], &mut ctx)?;
    for (suffix, policy, expected) in [
        (1_i64, MergePolicy::KeepAll, vec![1_i64, 5, 9]),
        (9, MergePolicy::LastWriteWins, vec![5, 9]),
    ] {
        let full = spec.encode_scalars(&[Scalar::from(7_i64), Scalar::from(suffix)], &mut ctx)?;
        // The merged upper endpoint must retain the entire prefix after
        // taking (7, 1), or (7, 5) will be emitted after (7, 9).
        let middle = spec.encode_scalars(&[Scalar::from(7_i64), Scalar::from(5_i64)], &mut ctx)?;
        let run = |second: i64, bound| {
            let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
            let plan = Arc::new(Plan::Struct {
                row_count: 1,
                fields: Arc::new(TestRow {
                    dtype: DType::Struct(
                        StructFields::new(FieldNames::from(["a", "b"]), vec![dtype; 2]),
                        Nullability::NonNullable,
                    ),
                    values: vec![Scalar::from(7_i64), Scalar::from(second)],
                    valid: None,
                }),
            });
            (plan, Some(vec![(0..1, point(bound))]))
        };
        let mut merge = Merge::open_composite_runs(
            vec![run(9, prefix.clone()), run(suffix, full), run(5, middle)],
            spec.clone(),
            ColMask::all(),
            policy,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        );
        let MergeProgress::Batch(batch) = merge.step_io()? else {
            vortex_error::vortex_bail!("A leading-key tie must compare the full keys");
        };
        let pairs = batch.execute::<StructArray>(&mut ctx)?;
        let suffixes = pairs
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(suffixes.as_slice::<i64>(), expected);
        assert!(matches!(merge.step_io()?, MergeProgress::Done));
    }
    Ok(())
}

pub(super) fn nullable_pair(values: [i64; 2], valid: bool) -> Arc<Plan> {
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    Arc::new(Plan::Struct {
        row_count: 1,
        fields: Arc::new(TestRow {
            dtype: DType::Struct(
                StructFields::new(FieldNames::from(["a", "b"]), vec![dtype; 2]),
                Nullability::Nullable,
            ),
            values: values.into_iter().map(Scalar::from).collect(),
            valid: Some(valid),
        }),
    })
}

#[test]
fn hidden_key_does_not_supersede_visible_key_or_determine_order() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for (policy, order, null_idx) in [
        (MergePolicy::LastWriteWins, SortOrder::ascending_sql(), 1),
        (MergePolicy::KeepAll, SortOrder::ascending_total(), 0),
    ] {
        let mut merge = Merge::<i64>::open_runs(
            vec![
                (nullable_pair([7, 41], true), None),
                (nullable_pair([7, 99], false), None),
            ],
            FieldId(0),
            ColMask::from_paths([FieldPath::from_name("b")]),
            order,
            policy,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        );
        let MergeProgress::Batch(batch) = merge.step_io()? else {
            vortex_error::vortex_bail!("Expected merged nullable pairs");
        };
        assert_eq!(batch.len(), 2);
        let valid = batch.validity()?.execute_mask(batch.len(), &mut ctx)?;
        assert!(!valid.value(null_idx));
        assert!(valid.value(1 - null_idx));
        let pairs = batch.execute::<StructArray>(&mut ctx)?;
        assert_eq!(pairs.names(), &FieldNames::from(["b"]));
        let payload = pairs
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(payload.as_slice::<i64>()[1 - null_idx], 41);
    }
    Ok(())
}

#[test]
fn composite_winners_filter_parent_validity_in_local_coordinates() -> VortexResult<()> {
    let first = nullable_pair([1, 11], true);
    let older = Plan::from_partitions(
        first.dtype().clone(),
        vec![
            first,
            nullable_pair([2, 22], true),
            nullable_pair([0, 3], false),
        ],
    );
    let newer = Plan::from_partitions(
        older.dtype().clone(),
        vec![nullable_pair([1, 11], true), nullable_pair([0, 9], false)],
    );
    let spec = CompositeKeySpec::try_new([
        SortKeyColumn::ascending(FieldId(0)),
        SortKeyColumn::ascending(FieldId(1)),
    ])?;
    let mut merge = Merge::open_composite_runs(
        vec![(older, None), (newer, None)],
        spec,
        ColMask::all(),
        MergePolicy::LastWriteWins,
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
    );
    let MergeProgress::Batch(batch) = merge.step_io()? else {
        vortex_error::vortex_bail!("Expected merged composite keys");
    };
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    assert_eq!(batch.len(), 3);
    let valid = batch.validity()?.execute_mask(batch.len(), &mut ctx)?;
    assert!(valid.value(0) && valid.value(1) && !valid.value(2));
    let pairs = batch.execute::<StructArray>(&mut ctx)?;
    let keys = pairs
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(&keys.as_slice::<i64>()[..2], &[1, 2]);
    assert_eq!(merge.stats().superseded_rows, 2);
    Ok(())
}

fn null_key_row(valid: bool, payload: i64) -> Arc<Plan> {
    let key_type = DType::Primitive(PType::I64, Nullability::Nullable);
    let key = if valid {
        Scalar::null(key_type.clone())
    } else {
        Scalar::from(77_i64).into_nullable()
    };
    let payload = Scalar::from(payload);
    Arc::new(Plan::Struct {
        row_count: 1,
        fields: Arc::new(TestRow {
            dtype: DType::Struct(
                StructFields::new(
                    FieldNames::from(["a", "b", "v"]),
                    vec![key_type.clone(), key_type, payload.dtype().clone()],
                ),
                Nullability::Nullable,
            ),
            values: vec![key.clone(), key, payload],
            valid: Some(valid),
        }),
    })
}

#[test]
fn combine_excludes_hidden_payloads_but_keeps_one_all_null_row() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for composite in [false, true] {
        for visible in [false, true] {
            let runs = [
                null_key_row(false, 1000),
                null_key_row(visible, 2),
                null_key_row(visible, 3),
                null_key_row(false, 100),
            ];
            let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let (progress, stats) = if composite {
                let spec = CompositeKeySpec::try_new([
                    SortKeyColumn::ascending(FieldId(0)),
                    SortKeyColumn::ascending(FieldId(1)),
                ])?;
                let mut merge = Merge::open_composite_runs(
                    runs.into_iter().map(|run| (run, None)).collect(),
                    spec,
                    ColMask::all(),
                    MergePolicy::Combine,
                    scheduler,
                );
                (merge.step_io()?, merge.stats())
            } else {
                let mut merge = Merge::<i64>::open_runs(
                    runs.into_iter().map(|run| (run, None)).collect(),
                    FieldId(0),
                    ColMask::all(),
                    SortOrder::ascending_sql(),
                    MergePolicy::Combine,
                    scheduler,
                );
                (merge.step_io()?, merge.stats())
            };
            let MergeProgress::Batch(batch) = progress else {
                vortex_error::vortex_bail!("Expected combined null keys");
            };
            assert_eq!(batch.len(), 1);
            assert_eq!(
                batch.validity()?.execute_mask(1, &mut ctx)?.value(0),
                visible
            );
            assert_eq!(stats.skipped_payload_runs, if visible { 2 } else { 3 });
            if visible {
                let row = batch.execute::<StructArray>(&mut ctx)?;
                let key = row.unmasked_field(0);
                assert!(key.validity()?.execute_mask(1, &mut ctx)?.all_false());
                let payload = row
                    .unmasked_field(2)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                assert_eq!(payload.as_slice::<i64>(), &[5]);
            }
        }
    }
    Ok(())
}

#[test]
fn incompatible_key_fields_fail_before_passthrough_or_reads() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scalar = ConstantLeaf::new(Scalar::from(1_i64), 1).into_plan();
    let narrow = ConstantLeaf::new(Scalar::from(2_i32), 1).into_plan();
    let null = ConstantLeaf::null(scalar.dtype().clone(), 1).into_plan();
    for bounded in [true, false] {
        let spans = |key: i64| bounded.then(|| vec![(0..1, point(key))]);
        for (field, first, second) in [
            (FieldId(0), Arc::clone(&scalar), Arc::clone(&narrow)),
            (FieldId(0), Arc::clone(&scalar), Arc::clone(&null)),
            (FieldId(1), Arc::clone(&scalar), Arc::clone(&scalar)),
            (
                FieldId(2),
                nullable_pair([1, 2], true),
                nullable_pair([2, 3], true),
            ),
        ] {
            let mut merge = Merge::<i64>::open_runs(
                vec![(first, spans(1)), (second, spans(2))],
                field,
                ColMask::all(),
                SortOrder::ascending_sql(),
                MergePolicy::KeepAll,
                Arc::clone(&scheduler),
            );
            assert!(merge.step_io().is_err());
            assert_eq!(merge.stats().key_io_requests, 0);
            assert!(matches!(merge.step_io()?, MergeProgress::Done));
        }

        let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
        let spec = CompositeKeySpec::try_new([
            SortKeyColumn::ascending(FieldId(0)),
            SortKeyColumn::ascending(FieldId(1)),
        ])?;
        let prefix = spec.encode_prefix_scalars(&[Scalar::from(1_i64)], &mut ctx)?;
        let suffix = spec.encode_prefix_scalars(&[Scalar::from(2_i64)], &mut ctx)?;
        for fields in [
            vec![Scalar::from(2_i64)],
            vec![Scalar::from(2_i64), Scalar::from(3_i32)],
            vec![Scalar::from(2_i64), Scalar::from(3_i64).into_nullable()],
        ] {
            let names = if fields.len() == 1 {
                FieldNames::from(["a"])
            } else {
                FieldNames::from(["a", "b"])
            };
            let second = Arc::new(Plan::Struct {
                row_count: 1,
                fields: Arc::new(TestRow {
                    dtype: DType::Struct(
                        StructFields::new(
                            names,
                            fields.iter().map(|s| s.dtype().clone()).collect(),
                        ),
                        Nullability::NonNullable,
                    ),
                    values: fields,
                    valid: None,
                }),
            });
            // With a single key the incompatible field is a payload. Even a
            // disjoint leading zone must not escape before the error.
            let mut single = Merge::<i64>::open_runs(
                vec![
                    (nullable_pair([1, 2], true), spans(1)),
                    (Arc::clone(&second), spans(2)),
                ],
                FieldId(0),
                ColMask::from_indices(vec![FieldId(1)]),
                SortOrder::ascending_sql(),
                MergePolicy::KeepAll,
                Arc::clone(&scheduler),
            );
            assert!(single.step_io().is_err());
            assert_eq!(single.stats(), MergeStats::default());

            let mut merge = Merge::open_composite_runs(
                vec![
                    (
                        nullable_pair([1, 2], true),
                        bounded.then(|| vec![(0..1, point(prefix.clone()))]),
                    ),
                    (second, bounded.then(|| vec![(0..1, point(suffix.clone()))])),
                ],
                spec.clone(),
                ColMask::all(),
                MergePolicy::KeepAll,
                Arc::clone(&scheduler),
            );
            assert!(merge.step_io().is_err());
            assert_eq!(merge.stats().key_io_requests, 0);
            assert!(matches!(merge.step_io()?, MergeProgress::Done));
        }
    }
    Ok(())
}

#[test]
fn unsupported_merge_projections_fail_before_passthrough() {
    let plan = nullable_pair([1, 2], true);
    for mask in [
        ColMask::from_paths([FieldPath::from_name("b").push("nested")]),
        ColMask::from_paths([FieldPath::from_name("missing")]),
        ColMask::from_indices(vec![FieldId(2)]),
    ] {
        let mut merge = Merge::<i64>::open_runs(
            vec![(Arc::clone(&plan), Some(vec![(0..1, point(1_i64))]))],
            FieldId(0),
            mask,
            SortOrder::ascending_sql(),
            MergePolicy::KeepAll,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        );
        assert!(merge.step_io().is_err());
        assert_eq!(merge.stats(), MergeStats::default());
    }
}

#[test]
fn disjoint_projected_zones_emit_the_projected_schema() -> VortexResult<()> {
    let mut merge = Merge::<i64>::open_runs(
        vec![(
            nullable_pair([1, 42], true),
            Some(vec![(0..1, point(1_i64))]),
        )],
        FieldId(0),
        ColMask::from_paths([FieldPath::from_name("b")]),
        SortOrder::ascending_sql(),
        MergePolicy::KeepAll,
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
    );
    let MergeProgress::Batch(batch) = merge.step_io()? else {
        panic!("projected run bypassed schema binding")
    };
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let row = batch.execute::<StructArray>(&mut ctx)?;
    assert_eq!(row.struct_fields().nfields(), 1);
    assert_eq!(
        row.unmasked_field_by_name("b")?
            .execute_scalar(0, &mut ctx)?,
        Scalar::from(42_i64)
    );
    Ok(())
}
