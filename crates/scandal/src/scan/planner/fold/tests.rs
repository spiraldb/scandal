use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::{AggregateInputs, GroupRequest, ZoneFold};
use crate::compile::Blueprint;
use crate::plan::{AggRequest, Emit, RowSet, ZoneBounds, lit, lt, root};

#[test]
fn partial_proofs_and_selections_leave_exact_residuals() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let filter = lt(root(), lit(10_i32)).bind(&dtype)?;
    let bp = Blueprint::compile_aggregates(Some(filter), vec![AggRequest::row_count()]);
    let bounds = ZoneBounds::Fixed {
        zone_len: 4,
        row_count: 12,
    };
    let rows = RowSet::from_ranges([0..5, 7..12]);
    let fold = ZoneFold::selected(&bounds, 12, &rows)
        .unwrap()
        .require_proofs(
            bp.residuals(&[]),
            &[Some(Mask::from_iter([true, true, false]))],
        );
    assert!(fold.possible(false));
    assert!(!fold.possible(true));
    assert_eq!(fold.mask().live, [true, false, false]);
    let counts = fold.counts(&AggRequest::row_count());
    assert_eq!(counts, [Some(Scalar::from(4_u64)), None, None]);
    assert_eq!(
        fold.residual(&fold.complete(std::slice::from_ref(&counts))),
        RowSet::from_ranges([4..5, 7..12])
    );
    for missing in [vec![None; 3], vec![Some(Scalar::from(4_u64))]] {
        assert_eq!(
            fold.residual(&fold.complete(&[counts.clone(), missing])),
            rows
        );
    }
    Ok(())
}

#[test]
fn constant_keys_require_unambiguous_null_population() -> VortexResult<()> {
    for nullable in [Nullability::Nullable, Nullability::NonNullable] {
        let dtype = DType::Primitive(PType::I32, nullable);
        let bp = Blueprint::compile_emit(
            None,
            Emit::GroupBy {
                keys: vec![root().bind(&dtype)?],
                aggs: Vec::new(),
            },
        );
        let group = GroupRequest::new(&bp).unwrap();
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
fn coverage_is_local_to_the_slot_and_exact_selection() {
    let aligned = ZoneBounds::Ragged(vec![0..2, 2..5, 5..9].into());
    let cut = ZoneBounds::Fixed {
        zone_len: 3,
        row_count: 9,
    };
    let rows = RowSet::from_ranges([0..2, 5..9]);
    let mut inputs = AggregateInputs::new(4);
    let exact = ZoneFold::selected(&aligned, 9, &rows).unwrap();
    let partial = ZoneFold::selected(&cut, 9, &rows).unwrap();
    let value = Some(Scalar::from(42_u64));
    inputs.offer(0, &exact, vec![value.clone(), None, value.clone()]);
    inputs.offer(1, &partial, vec![value.clone(); 3]);
    inputs.offer(2, &exact, vec![value.clone(), None, None]);
    inputs.offer(3, &exact, vec![value]);
    assert_eq!(
        inputs.values(0),
        &[Scalar::from(42_u64), Scalar::from(42_u64)]
    );
    for slot in 1..4 {
        assert!(inputs.values(slot).is_empty());
    }
}
