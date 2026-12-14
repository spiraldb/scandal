use crate::compile::program::PartialMergeStrategy;
use crate::plan::ConjunctSatisfaction;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::{AggregateInputs, GroupRequest, ZoneAggregateCoverage};
use crate::compile::ScanProgram;
use crate::plan::{AggRequest, Emit, RowSet, ZoneBounds, lit, lt, root};

#[test]
fn partial_proofs_and_selections_leave_exact_residuals() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let filter = lt(root(), lit(10_i32)).bind(&dtype)?;
    let program = ScanProgram::compile_aggregates(Some(filter), vec![AggRequest::row_count()]);
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 4,
        row_count: 12,
    };
    let rows = RowSet::from_ranges([0..5, 7..12]);
    let coverage = ZoneAggregateCoverage::selected(&bounds, 12, &rows)
        .unwrap()
        .require_proofs(
            program.residuals(&[ConjunctSatisfaction::Partial(RowSet::from_range(0..8))]),
        );
    assert!(coverage.possible(false));
    assert!(!coverage.possible(true));
    assert!(coverage.eligible_zones().ordinals().eq([0]));
    let counts = coverage.counts(&AggRequest::row_count());
    assert_eq!(counts, [Some(Scalar::from(4_u64))]);
    assert_eq!(
        coverage.residual_rows(&coverage.complete(std::slice::from_ref(&counts))),
        RowSet::from_ranges([4..5, 7..12])
    );
    for missing in [vec![None], vec![Some(Scalar::from(4_u64)); 3]] {
        assert_eq!(
            coverage.residual_rows(&coverage.complete(&[counts.clone(), missing])),
            rows
        );
    }
    Ok(())
}

#[test]
fn constant_keys_require_unambiguous_null_population() -> VortexResult<()> {
    for nullable in [Nullability::Nullable, Nullability::NonNullable] {
        let dtype = DType::Primitive(PType::I32, nullable);
        let program = ScanProgram::compile_emit(
            None,
            Emit::Aggregate {
                keys: vec![root().bind(&dtype)?],
                measures: Vec::new(),
            },
        );
        let group = GroupRequest::new(&program).unwrap();
        let key = Scalar::from(10_i32);
        let prove = |count: Option<u64>| {
            group.constant_key(4, Some(&key), Some(&key), count.map(Scalar::from).as_ref())
        };
        assert_eq!(prove(Some(4)), Some(key.clone()));
        assert!(prove(Some(3)).is_none());
        assert!(prove(Some(0)).is_none());
        assert!(prove(Some(5)).is_none());
        assert_eq!(prove(None).is_some(), !dtype.is_nullable());
        assert_eq!(
            group
                .constant_key(4, None, None, Some(&Scalar::from(0_u64)))
                .is_some_and(|v| v.is_null()),
            dtype.is_nullable()
        );
    }
    Ok(())
}

#[test]
fn coverage_is_local_to_the_slot_and_exact_eligible_zones() {
    let aligned = ZoneBounds::Ragged(vec![0..2, 2..5, 5..9].into());
    let cut = ZoneBounds::Fixed {
        rows_per_zone: 3,
        row_count: 9,
    };
    let rows = RowSet::from_ranges([0..2, 5..9]);
    let mut inputs = AggregateInputs::new(4, &super::ResidualAggregateRows::default(), &rows);
    let exact = ZoneAggregateCoverage::selected(&aligned, 9, &rows).unwrap();
    let partial = ZoneAggregateCoverage::selected(&cut, 9, &rows).unwrap();
    let value = Some(Scalar::from(42_u64));
    inputs.offer(
        0,
        &exact,
        vec![value.clone(), value.clone()],
        PartialMergeStrategy::Ordered,
    );
    inputs.offer(
        1,
        &partial,
        vec![value.clone()],
        PartialMergeStrategy::Ordered,
    );
    inputs.offer(
        2,
        &exact,
        vec![value.clone(), None],
        PartialMergeStrategy::Ordered,
    );
    inputs.offer(3, &exact, vec![value], PartialMergeStrategy::Ordered);
    assert_eq!(
        inputs.partials[0].as_slice(),
        &[Scalar::from(42_u64), Scalar::from(42_u64)]
    );
    assert!(inputs.partials[1..4].iter().all(Vec::is_empty));

    inputs.offer(
        1,
        &partial,
        vec![Some(Scalar::from(42_u64))],
        PartialMergeStrategy::Reorderable,
    );
    assert_eq!(inputs.remaining[1], RowSet::from_ranges([0..2, 5..6]));
    inputs.offer(
        1,
        &exact,
        vec![Some(Scalar::from(5_u64)), Some(Scalar::from(9_u64))],
        PartialMergeStrategy::Reorderable,
    );
    assert_eq!(inputs.remaining[1], RowSet::from_range(5..6));
    assert_eq!(
        inputs.partials[1],
        [Scalar::from(42_u64), Scalar::from(5_u64)]
    );
}
