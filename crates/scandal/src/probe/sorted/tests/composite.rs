use std::ops::Range;
use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, FieldNames, FieldPath, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::partitions::{DTYPE, leaf};
use super::{TwoColTable, drive_probe};
use crate::host::MemoryObjectDriver;
use crate::io::{IoLimits, IoScheduler};
use crate::kernel::{CompositeKeySpec, RowKey, SortKeyColumn, SortOrder, ZoneKeySpan};
use crate::plan::{ColumnSelection, ConstantLeaf, FieldOrdinal, Plan};
use crate::probe::sorted::{MatchMode, SortedProbe, SortedProbeOrderMode};
use crate::scan::worker::WORKER_SESSION;

fn check_matches(
    key: Arc<Plan>,
    payload: Arc<Plan>,
    spec: CompositeKeySpec,
    target: RowKey,
    spans: Vec<(Range<u64>, ZoneKeySpan<RowKey>)>,
    matches: usize,
) -> VortexResult<()> {
    let row_count = key.row_domain().estimated_rows();
    let plan = Arc::new(Plan::Struct {
        row_count,
        fields: Arc::new(TwoColTable {
            dtype: DType::Struct(
                StructFields::new(
                    FieldNames::from(["k", "v"]),
                    vec![key.dtype().clone(), payload.dtype().clone()],
                ),
                Nullability::NonNullable,
            ),
            key,
            payload,
        }),
    });
    for (mode, expected) in [
        (MatchMode::Include, matches),
        (MatchMode::Exclude, row_count as usize - matches),
    ] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let mut probe = SortedProbe::builder_composite(
            Arc::clone(&plan),
            spec.clone(),
            spec.column_selection(),
            SortedProbeOrderMode::Unordered,
            Arc::clone(&scheduler),
        )
        .with_match_mode(mode);
        if !spans.is_empty() {
            probe = probe.with_zone_spans(spans.clone());
        }
        let mut probe = probe.start()?;
        probe.push_input(std::slice::from_ref(&target))?;
        probe.finish_input();
        let batches = drive_probe(&mut probe, &scheduler, &MemoryObjectDriver::new())?;
        assert_eq!(
            batches.iter().map(|b| b.len()).sum::<usize>(),
            expected,
            "{mode:?}"
        );
    }
    Ok(())
}

#[test]
fn mixed_full_and_prefix_bounds_in_one_chunk() -> VortexResult<()> {
    let spec = CompositeKeySpec::try_new([
        SortKeyColumn::ascending(FieldOrdinal(0)),
        SortKeyColumn::ascending(FieldOrdinal(1)),
    ])?;
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let k = Scalar::from(7_i64);
    let first = spec.encode_scalars(&[k.clone(), Scalar::from(1_i64)], &mut ctx)?;
    let prefix = spec.encode_prefix_scalars(std::slice::from_ref(&k), &mut ctx)?;
    let target = spec.encode_scalars(&[k, Scalar::from(9_i64)], &mut ctx)?;
    let point = |min: RowKey| ZoneKeySpan::Bounded {
        max: min.clone(),
        min,
        has_nulls: false,
    };
    check_matches(
        leaf(&[7, 7]),
        leaf(&[1, 9]),
        spec,
        target,
        vec![(0..1, point(first)), (1..2, point(prefix))],
        1,
    )
}

#[test]
fn sql_null_in_suffix_never_matches() -> VortexResult<()> {
    let mut leading = SortKeyColumn::ascending(FieldOrdinal(0));
    leading.order.null_eq = true;
    let spec = CompositeKeySpec::try_new([leading, SortKeyColumn::ascending(FieldOrdinal(1))])?;
    let null = Scalar::null(DTYPE.as_nullable());
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let target = spec.encode_scalars(&[Scalar::from(7_i64), null.clone()], &mut ctx)?;
    check_matches(
        leaf(&[7]),
        ConstantLeaf::new(null, 1).into_plan(),
        spec,
        target,
        vec![],
        0,
    )
}

#[test]
fn null_safe_leading_column_matches_null_only_zone() -> VortexResult<()> {
    let mut leading = SortKeyColumn::ascending(FieldOrdinal(0));
    leading.order.null_eq = true;
    let spec = CompositeKeySpec::try_new([leading, SortKeyColumn::ascending(FieldOrdinal(1))])?;
    let null = Scalar::null(DTYPE.as_nullable());
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let target = spec.encode_scalars(&[null.clone(), Scalar::from(7_i64)], &mut ctx)?;
    check_matches(
        ConstantLeaf::new(null, 1).into_plan(),
        leaf(&[7]),
        spec,
        target,
        vec![(0..1, ZoneKeySpan::NullOnly)],
        1,
    )
}

#[test]
fn composite_float_matches_require_identity_and_nan_permission() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let nan = f64::NAN;
    for (stored, lookup, nan_eq, expected) in [
        (nan, nan, false, 0),
        (nan, nan, true, 1),
        (nan, f64::from_bits(nan.to_bits() + 1), true, 0),
        (-0.0, 0.0, false, 0),
        (-0.0, -0.0, false, 1),
    ] {
        let mut suffix = SortKeyColumn::ascending(FieldOrdinal(1));
        suffix.order.nan_eq = nan_eq;
        let spec = CompositeKeySpec::try_new([SortKeyColumn::ascending(FieldOrdinal(0)), suffix])?;
        let target = spec.encode_scalars(&[Scalar::from(7_i64), Scalar::from(lookup)], &mut ctx)?;
        check_matches(
            leaf(&[7]),
            ConstantLeaf::new(Scalar::from(stored), 1).into_plan(),
            spec,
            target,
            vec![],
            expected,
        )?;
    }
    Ok(())
}

#[test]
fn inconsistent_or_absent_fields_fail_before_pruning() {
    let order = SortOrder {
        null_eq: true,
        ..SortOrder::ascending_sql()
    };
    let left = ConstantLeaf::new(Scalar::from(1_i32), 1).into_plan();
    let right = ConstantLeaf::new(Scalar::null(DTYPE.as_nullable()), 1).into_plan();
    for (field, runs) in [
        (
            FieldOrdinal(0),
            vec![
                (left, None),
                (
                    Arc::clone(&right),
                    Some(vec![(0..1, ZoneKeySpan::NullOnly)]),
                ),
            ],
        ),
        (FieldOrdinal(1), vec![(right, None)]),
    ] {
        let spec = CompositeKeySpec::single(field, order);
        let probe = SortedProbe::open_composite_runs(
            runs,
            spec.clone(),
            spec.column_selection(),
            SortedProbeOrderMode::Unordered,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        );
        assert!(probe.is_err());
    }
}

#[test]
fn duplicate_physical_names_cannot_alias_distinct_key_fields() -> VortexResult<()> {
    let spec = CompositeKeySpec::try_new([
        SortKeyColumn::ascending(FieldOrdinal(0)),
        SortKeyColumn::ascending(FieldOrdinal(1)),
    ])?;
    let plan = Arc::new(Plan::Struct {
        row_count: 1,
        fields: Arc::new(TwoColTable {
            dtype: DType::Struct(
                StructFields::new(FieldNames::from(["k", "k"]), vec![DTYPE.clone(); 2]),
                Nullability::NonNullable,
            ),
            key: leaf(&[1]),
            payload: leaf(&[2]),
        }),
    });
    let scalar = SortedProbe::<i64>::open(
        Arc::clone(&plan),
        FieldOrdinal(1),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::Unordered,
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
    );
    assert!(scalar.is_err());
    let probe = SortedProbe::open_composite(
        plan,
        spec.clone(),
        spec.column_selection(),
        SortedProbeOrderMode::KeyOrdered,
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
    );
    assert!(probe.is_err());
    Ok(())
}

#[test]
fn projected_packed_struct_drops_hidden_constant_children() -> VortexResult<()> {
    let nested = DType::Struct(
        StructFields::new(FieldNames::from(["a", "b"]), vec![DTYPE.clone(); 2]),
        Nullability::NonNullable,
    );
    let outer = |inner| {
        DType::Struct(
            StructFields::new(FieldNames::from(["k"]), vec![inner]),
            Nullability::NonNullable,
        )
    };
    let run = |a: i64, b: i64| {
        let value = Scalar::struct_(
            outer(nested.clone()),
            [Scalar::struct_(
                nested.clone(),
                [Scalar::from(a), Scalar::from(b)],
            )],
        );
        (ConstantLeaf::new(value, 1).into_plan(), None)
    };
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    // The hidden leading field determines the order, opposite to visible b.
    let mut probe = SortedProbe::builder_composite_runs(
        vec![run(9, 2), run(1, 8)],
        CompositeKeySpec::single(FieldOrdinal(0), SortOrder::ascending_sql()),
        ColumnSelection::from_paths([FieldPath::from_name("k").push("b")]),
        SortedProbeOrderMode::KeyOrdered,
        Arc::clone(&scheduler),
    )
    .with_match_mode(MatchMode::Exclude)
    .start()?;
    probe.finish_input();
    let batches = drive_probe(&mut probe, &scheduler, &MemoryObjectDriver::new())?;
    let visible = DType::Struct(
        StructFields::new(FieldNames::from(["b"]), vec![DTYPE.clone()]),
        Nullability::NonNullable,
    );
    let expected = |b: i64| {
        Scalar::struct_(
            outer(visible.clone()),
            [Scalar::struct_(visible.clone(), [Scalar::from(b)])],
        )
    };
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].dtype(), &outer(visible.clone()));
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    assert_eq!(batches[0].execute_scalar(0, &mut ctx)?, expected(8));
    assert_eq!(batches[0].execute_scalar(1, &mut ctx)?, expected(2));
    Ok(())
}
