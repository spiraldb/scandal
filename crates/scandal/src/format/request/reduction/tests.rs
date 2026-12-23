use std::num::NonZeroUsize;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_error::VortexResult;

use super::ExpansionRequest;
use crate::operator::scan::ScanRequest;
use crate::plan::{AggRequest, IoContext, LazyNode, MetadataRequest, Plan, RowDomain};
use crate::scan::{Scan, ScanOrder};

const INT: DType = DType::Primitive(PType::I32, Nullability::Nullable);

#[derive(Debug)]
struct File {
    extent: RowDomain,
    maximum: Option<i32>,
}

impl LazyNode for File {
    fn row_domain(&self) -> RowDomain {
        self.extent
    }

    fn dtype(&self) -> &DType {
        const { &INT }
    }

    fn metadata_query(
        &self,
        request: &MetadataRequest,
        max_summaries: Option<usize>,
    ) -> Option<Scalar> {
        let MetadataRequest::Exact(request) = request else {
            panic!("an ordering hint is not an exact extremum")
        };
        max_summaries?;
        assert_eq!(request.input_dtype(), INT);
        let n = if request.func().is::<Min>() {
            -5
        } else if request.func().is::<Max>() {
            self.maximum?
        } else {
            return None;
        };
        Some(Scalar::from(n))
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        panic!("choosing merge order must not expand a file")
    }
}

fn mixed_sum() -> VortexResult<ScanRequest> {
    let double = DType::Primitive(PType::F64, Nullability::Nullable);
    let expression = BoundExpression::try_new(Cast.bind(double), [BoundExpression::new_root(INT)])?;
    let sum = SumV2.bind(NumericalAggregateOpts::default());
    Ok(ScanRequest::new(
        None,
        crate::plan::Emit::scalar_aggregate(vec![
            AggRequest::root(INT, sum.clone()),
            AggRequest::expr(expression, sum),
        ]),
    ))
}

#[test]
fn a_new_root_rechecks_both_the_extent_and_the_value_domain() -> VortexResult<()> {
    let request = mixed_sum()?;
    let mut expansion = request.for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let root = |extent, maximum| Arc::new(Plan::Lazy(Arc::new(File { extent, maximum })));
    let extent = RowDomain::Exact(10_000_000);
    let narrow = root(extent, Some(249));
    expansion.bound_merge_strategies = request.program.bind_reduction(&narrow, narrow.row_domain());
    assert!(expansion.can_reorder_all());
    let window = NonZeroUsize::new(1024).unwrap();
    Scan::builder(narrow, request.clone(), ScanOrder::Unordered)?.start_partials(window)?;

    for plan in [
        root(extent, Some(i32::MAX)),
        root(extent, None),
        root(RowDomain::Estimated(1), Some(249)),
    ] {
        assert!(
            Scan::builder(plan.clone(), request.clone(), ScanOrder::Unordered)?
                .start_partials(window)
                .is_err()
        );
        let mut other = expansion.clone();
        other.bound_merge_strategies = request.program.bind_reduction(&plan, plan.row_domain());
        assert_eq!(
            other.can_reorder_slot(0),
            plan.row_domain().exact_rows().is_some()
        );
        assert!(!other.can_reorder_slot(1));
        assert!(other.requires_ordered_reduction());
    }
    assert!(expansion.can_reorder_all());
    let original = request.for_expansion(crate::compile::EvidenceEvaluator::default_session());
    assert!(!original.can_reorder_slot(0));
    assert!(!original.can_reorder_slot(1));
    Ok(())
}

#[test]
fn a_compiled_cast_does_not_prove_a_wider_input_exact() -> VortexResult<()> {
    let cast = BoundExpression::try_new(
        Cast.bind(DType::Primitive(PType::F64, Nullability::Nullable)),
        [BoundExpression::new_root(DType::Primitive(
            PType::I8,
            Nullability::Nullable,
        ))],
    )?;
    let sum = AggRequest::expr(cast, SumV2.bind(NumericalAggregateOpts::default()));
    let request = ScanRequest::new(None, crate::plan::Emit::scalar_aggregate(vec![sum]));
    let wider = Arc::new(Plan::Lazy(Arc::new(File {
        extent: RowDomain::Exact(10_000_000),
        maximum: None,
    })));
    assert!(
        Scan::builder(wider, request, ScanOrder::Unordered)?
            .start_partials(NonZeroUsize::new(1).unwrap())
            .is_err()
    );
    Ok(())
}

#[test]
fn relaxing_partial_order_on_one_clone_leaves_the_original_contract_intact() -> VortexResult<()> {
    let strict = mixed_sum()?;
    let clone = strict.clone();
    assert!(Arc::ptr_eq(&strict.program, &clone.program));
    let flexible = clone.with_reorderable_aggregates(|_| true);
    let root = Arc::new(Plan::Lazy(Arc::new(File {
        extent: RowDomain::Estimated(1),
        maximum: None,
    })));
    let window = NonZeroUsize::new(32).unwrap();
    Scan::builder(root.clone(), flexible, ScanOrder::Unordered)?.start_partials(window)?;
    assert!(
        Scan::builder(root, strict, ScanOrder::Unordered)?
            .start_partials(window)
            .is_err()
    );
    Ok(())
}
