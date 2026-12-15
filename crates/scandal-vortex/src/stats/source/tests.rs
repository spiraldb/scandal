use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use futures::FutureExt;
use scandal::compile::EvidenceEvaluator;
use scandal::io::{IoLimits, IoScheduler, ObjectId};
use scandal::plan::{
    AggRequest, FieldId, IntegerSum, IoCx, MetadataRequest, SumWidth, ZoneSelection, ZoneSource,
};
use vortex_array::aggregate_fn::fns::bounded_max::{
    BOUNDED_MAX_BOUND, BOUNDED_MAX_UNKNOWN, BoundedMax, BoundedMaxOptions,
};
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_array::stats::Stat;
use vortex_array::validity::Validity;
use vortex_array::{ArrayContext, ArrayRef, IntoArray, VortexSessionExecute};
use vortex_error::VortexResult;
use vortex_expr::bound::{lit, lt};
use vortex_expr::stats::rewrite::helpers::max;
use vortex_functions::expr::bound_dynamic;

use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::segments::SegmentId;
use vortex_session::registry::ReadContext;

use super::{VortexZoneSource, ZoneWindow};
use crate::registry::VortexSharedState;

mod batch;

fn evaluate(
    stored: ArrayRef,
    root: &AggRequest,
    request: &AggRequest,
) -> VortexResult<Vec<Option<Scalar>>> {
    let table = StructArray::from_fields(&[(root.func.to_string().as_str(), stored)])?;
    evaluate_table(table, root, request)
}

fn evaluate_table(
    table: StructArray,
    root: &AggRequest,
    request: &AggRequest,
) -> VortexResult<Vec<Option<Scalar>>> {
    let source = Arc::new(with_table(table, root, 4..16));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let selected: ZoneSelection = [true, false, true].into_iter().collect();
    let resident = source
        .clone()
        .resident_aggregates(&[AggRequest::row_count(), request.clone()], &selected)
        .expect("resident table");
    let result = source
        .eval_aggregate(request, &selected, &mut io)
        .now_or_never()
        .expect("resident table")?;
    assert!(
        source
            .shared_state
            .decoded_zone_stats()
            .get(0)
            .unwrap()
            .1
            .is_empty()
    );
    drop(source);
    let columns = resident(&mut EvidenceEvaluator::pruning_execution_ctx())?;
    let count = AggRequest::row_count().try_satisfy_from_zone_stats(None, 4, None);
    assert_eq!(columns, [vec![count.clone(), count], result.clone()]);
    Ok(result)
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

#[test]
fn sparse_integer_sums_distinguish_zero_overflow_and_all_null() -> VortexResult<()> {
    let sum = Stat::Sum.aggregate_fn().unwrap();
    let stored =
        PrimitiveArray::from_option_iter([Some(11_i64), Some(0), Some(8), None]).into_array();
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let root = AggRequest::root(dtype.clone(), sum.clone());
    let wide = IntegerSum.bind(SumWidth::Wide);
    let req = AggRequest::root(dtype.clone(), wide.clone());
    let partials = evaluate(stored.clone(), &root, &req)?;
    assert_eq!(
        IntegerSum::wide_value(partials[0].as_ref().unwrap())?,
        Some(0)
    );
    assert_eq!(partials[1], None);

    let root = AggRequest::root(dtype.as_nullable(), sum.clone());
    let req = AggRequest::root(dtype.as_nullable(), wide);
    assert_eq!(evaluate(stored.clone(), &root, &req)?, [None, None]);
    let counts = PrimitiveArray::from_iter([0_u64, 4, 0, 0]).into_array();
    let table = StructArray::from_fields(&[
        (sum.to_string().as_str(), stored),
        (Stat::NullCount.name(), counts),
    ])?;
    let partials = evaluate_table(table, &root, &req)?;
    assert!(partials[0].as_ref().unwrap().is_null());
    assert_eq!(partials[1], None);
    Ok(())
}

fn with_table(table: StructArray, root: &AggRequest, rows: Range<u64>) -> VortexZoneSource {
    let shared_state = Arc::new(VortexSharedState::new());
    let read_ctx = ReadContext::new(ArrayContext::empty().to_ids());
    let stats_layout =
        FlatLayout::new(4, table.dtype().clone(), SegmentId::from(0_u32), read_ctx).into_layout();
    shared_state
        .decoded_zone_stats()
        .insert(0, table, Arc::from([]));
    VortexZoneSource {
        window: ZoneWindow::new(4, 16, rows).unwrap(),
        col_dtype: root.input_dtype(),
        aggregate_fns: Arc::from([root.func.clone()]),
        stats_layout,
        segment_id: 0,
        segment_map: Arc::from([]),
        object_id: ObjectId(0),
        shared_state,
        session: crate::tests::make_vortex_session(),
    }
}

#[test]
fn clipped_counts_use_identical_coordinates_for_proofs_ranking_and_partials() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
    let counts = AggRequest::root(dtype, NullCount.bind(EmptyOptions));
    let ranking = MetadataRequest::Exact(counts.clone());
    let stored = PrimitiveArray::from_iter([3_u64, 1, 0, 2]).into_array();
    let table = StructArray::from_fields(&[(counts.func.to_string().as_str(), stored)])?;
    let root = with_table(table, &counts, 0..16);
    let parent = root.window(4..16).unwrap();
    assert!(parent.window(1..13).is_none());
    let source = parent.window(1..11).unwrap();
    let bounds = source.zone_bounds();
    assert_eq!(bounds.zone_row_range(0), Some(0..3));
    assert_eq!(bounds.zone_row_range(1), Some(3..7));
    assert_eq!(bounds.zone_row_range(2), Some(7..10));
    assert!(source.zone_ranking_hints(&ranking, &[0]).is_none());

    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let live = ZoneSelection::all(3);
    let exact = [None, Some(Scalar::from(0_u64)), None];
    let partials = source
        .eval_aggregate(&counts, &live, &mut io)
        .now_or_never()
        .unwrap()?;
    assert_eq!(partials, exact);
    let facts = source.resident_zone_facts(counts.input.as_ref())?.unwrap();
    assert_eq!(facts.partials(&counts, &live), exact);
    assert_eq!(
        source.zone_ranking_hints(&ranking, &[1, 0, 2, 3]).unwrap(),
        [Some(Scalar::from(0_u64)), None, None, None],
    );
    let bound = source
        .bind_zone_stat(
            counts.input.as_ref().unwrap(),
            &counts.func,
            &counts.partial_dtype().unwrap(),
            &mut io,
        )
        .now_or_never()
        .unwrap()?
        .unwrap();
    let mut ctx = root.session.create_execution_ctx();
    assert!(bound.execute_scalar(0, &mut ctx)?.is_null());
    assert_eq!(u64::try_from(&bound.execute_scalar(1, &mut ctx)?)?, 0);
    assert!(bound.execute_scalar(2, &mut ctx)?.is_null());

    // The parent with the same zone count must see the original counts.
    assert_eq!(
        parent.zone_ranking_hints(&ranking, &[0, 2]).unwrap(),
        [Some(Scalar::from(1_u64)), Some(Scalar::from(2_u64))],
    );
    Ok(())
}

#[test]
fn static_proof_slices_and_dynamic_cutoffs_use_physical_maxima() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let request = AggRequest::root(dtype.clone(), Stat::Max.aggregate_fn().unwrap());
    let maxima = PrimitiveArray::from_iter([3_i64, 7, 11, 15]).into_array();
    let table = StructArray::from_fields(&[(request.func.to_string().as_str(), maxima)])?;
    let root = with_table(table, &request, 0..16);
    let view = root.window(5..15).unwrap();
    let bounds = view.zone_bounds();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let maximum = max(
        request.input.as_ref().unwrap(),
        EvidenceEvaluator::default_session(),
    )
    .unwrap();
    let fixed = lt(maximum.clone(), lit(8_i64));
    let cutoff = Arc::new(AtomicI64::new(8));
    let current = Arc::clone(&cutoff);
    let dynamic = bound_dynamic(
        CompareOperator::Lt,
        move || Scalar::from(current.load(Ordering::Relaxed)).into_value(),
        dtype,
        false,
        maximum,
    );

    // A resident split evaluation now seeds the full-file physical cache.
    let mask = EvidenceEvaluator::eval_proof_now(&fixed, view.as_ref(), &bounds, &mut io, &mut ctx)
        .unwrap()?;
    assert_eq!(std::array::from_fn(|z| mask.value(z)), [true, false, false]);
    assert!(root.try_cached_proof(&fixed, &root.zone_bounds()).is_some());
    EvidenceEvaluator::eval_proof_now(&fixed, &root, &root.zone_bounds(), &mut io, &mut ctx)
        .unwrap()?;
    let cached = view.try_cached_proof(&fixed, &bounds).unwrap();
    assert_eq!(
        std::array::from_fn(|z| cached.value(z)),
        [true, false, false]
    );
    for (value, expected) in [(8, [true, false, false]), (12, [true, true, false])] {
        cutoff.store(value, Ordering::Relaxed);
        let mask =
            EvidenceEvaluator::eval_proof_now(&dynamic, view.as_ref(), &bounds, &mut io, &mut ctx)
                .unwrap()?;
        assert_eq!(std::array::from_fn(|z| mask.value(z)), expected);
        assert!(view.try_cached_proof(&dynamic, &bounds).is_none());
    }
    Ok(())
}

#[test]
fn split_morsel_seeds_full_file_proof_cache_when_resident() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let request = AggRequest::root(dtype, Stat::Max.aggregate_fn().unwrap());
    let maxima = PrimitiveArray::from_iter([3_i64, 7, 11, 15]).into_array();
    let table = StructArray::from_fields(&[(request.func.to_string().as_str(), maxima)])?;
    let root = with_table(table, &request, 0..16);
    let first_split = root.window(0..8).unwrap();
    let second_split = root.window(8..16).unwrap();

    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let maximum = max(
        request.input.as_ref().unwrap(),
        EvidenceEvaluator::default_session(),
    )
    .unwrap();
    let fixed = lt(maximum, lit(8_i64));

    // Evaluating on the first split when resident seeds the full-file proof cache.
    let first_mask = EvidenceEvaluator::eval_proof_now(
        &fixed,
        first_split.as_ref(),
        &first_split.zone_bounds(),
        &mut io,
        &mut ctx,
    )
    .unwrap()?;
    assert_eq!(first_mask.len(), 2);
    assert!(first_mask.value(0));
    assert!(first_mask.value(1));

    // Both the root and the second split now hit the full-file proof cache.
    assert!(root.try_cached_proof(&fixed, &root.zone_bounds()).is_some());
    let second_cached = second_split
        .try_cached_proof(&fixed, &second_split.zone_bounds())
        .expect("second split must hit full-file proof cache");
    assert_eq!(second_cached.len(), 2);
    assert!(!second_cached.value(0));
    assert!(!second_cached.value(1));
    Ok(())
}
