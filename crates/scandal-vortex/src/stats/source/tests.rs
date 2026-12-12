use std::num::NonZeroUsize;
use std::sync::Arc;

use futures::FutureExt;
use scandal::io::{IoLimits, IoScheduler, ObjectId};
use scandal::plan::{AggRequest, EvidenceSource, FieldId, IoCx, ZoneSelection};
use vortex_array::aggregate_fn::fns::bounded_max::{
    BOUNDED_MAX_BOUND, BOUNDED_MAX_UNKNOWN, BoundedMax, BoundedMaxOptions,
};
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::VortexResult;

use super::VortexZoneSource;
use crate::registry::VortexSharedState;

fn evaluate(
    stored: ArrayRef,
    root: &AggRequest,
    request: &AggRequest,
) -> VortexResult<Vec<Option<Scalar>>> {
    let table = StructArray::from_fields(&[(root.func.to_string().as_str(), stored)])?;
    let source = VortexZoneSource::new(
        4,
        12,
        16,
        root.input_dtype(),
        Arc::from([root.func.clone()]),
        Some(1),
        None,
        Arc::from([]),
        ObjectId(0),
        Arc::new(VortexSharedState::new()),
        crate::tests::make_vortex_session(),
    );
    source.cached_stats_table.set(Some(table)).unwrap();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let selected: ZoneSelection = [true, false, true].into_iter().collect();
    source
        .eval_aggregate(request, &selected, &mut io)
        .now_or_never()
        .expect("resident table")
}

#[test]
fn bounded_max_retains_unknown_when_merging_sparse_zones() -> VortexResult<()> {
    let dtype = DType::Utf8(Nullability::Nullable);
    let req = AggRequest::root(
        dtype.clone(),
        BoundedMax.bind(BoundedMaxOptions {
            max_bytes: NonZeroUsize::new(8).unwrap(),
        }),
    );
    let bounds =
        VarBinArray::from_iter([Some("a"), Some("b"), Some("c"), None], dtype.clone()).into_array();
    let unknown = BoolArray::from_iter([false, false, false, true]).into_array();
    let states = StructArray::try_new(
        [BOUNDED_MAX_BOUND, BOUNDED_MAX_UNKNOWN].into(),
        vec![bounds.clone(), unknown],
        4,
        Validity::AllValid,
    )?
    .into_array();
    let partials = evaluate(states, &req, &req)?;
    let mut accumulator = req.func.accumulator(&dtype)?;
    accumulator.combine_partials(partials[0].as_ref().unwrap())?;
    assert_eq!(
        accumulator.final_scalar()?,
        Scalar::utf8("b", Nullability::Nullable)
    );
    accumulator.combine_partials(partials[1].as_ref().unwrap())?;
    assert!(accumulator.final_scalar()?.is_null());
    // A column containing only finalized bounds has no mergeable state.
    assert_eq!(evaluate(bounds, &req, &req)?, [None, None]);
    Ok(())
}

#[test]
fn root_null_count_does_not_describe_child_or_different_schema() -> VortexResult<()> {
    let child = DType::Utf8(Nullability::Nullable);
    let dtype = DType::struct_([("child", child.clone())], Nullability::Nullable);
    let func = NullCount.bind(EmptyOptions);
    let root = AggRequest::root(dtype.clone(), func.clone());
    let field = AggRequest::top_field(&dtype, FieldId(0), func.clone())?;
    let other = AggRequest::root(child, func);
    let stored = PrimitiveArray::from_iter([0_u64, 1, 2, 3]).into_array();
    assert_eq!(
        evaluate(stored.clone(), &root, &root)?,
        [Some(Scalar::from(1_u64)), Some(Scalar::from(3_u64))]
    );
    assert_eq!(evaluate(stored.clone(), &root, &field)?, [None, None]);
    assert_eq!(evaluate(stored, &root, &other)?, [None, None]);
    Ok(())
}
