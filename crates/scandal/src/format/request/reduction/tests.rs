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

use super::ScanRequest;
use crate::compile::Blueprint;
use crate::format::ScanSpec;
use crate::plan::{AggRequest, IoCx, LazyLayout, LazyNode, MetadataRequest, Plan, RowDomain};
use crate::scan::{OrderMode, Scan};

const INT: DType = DType::Primitive(PType::I32, Nullability::Nullable);

#[derive(Debug)]
struct File {
    extent: RowDomain,
    maximum: Option<i32>,
}

impl LazyNode for File {
    fn layout(&self) -> LazyLayout<'_> {
        LazyLayout::Opaque
    }

    fn row_count(&self) -> u64 {
        self.extent.estimate()
    }

    fn has_exact_row_count(&self) -> bool {
        self.extent.exact_count().is_some()
    }

    fn dtype(&self) -> &DType {
        const { &INT }
    }

    fn exact_summary_with_budget(&self, request: &AggRequest, _: usize) -> Option<Scalar> {
        assert_eq!(request.input_dtype(), INT);
        let n = if request.func.is::<Min>() {
            -5
        } else if request.func.is::<Max>() {
            self.maximum?
        } else {
            return None;
        };
        Some(Scalar::from(n))
    }

    fn ranking_hint(&self, _: &MetadataRequest, _: usize) -> Option<Scalar> {
        panic!("an ordering hint is not an exact extremum")
    }

    fn expand<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        panic!("choosing merge order must not expand a file")
    }
}

fn mixed_sum() -> VortexResult<ScanSpec> {
    let double = DType::Primitive(PType::F64, Nullability::Nullable);
    let expression = BoundExpression::try_new(Cast.bind(double), [BoundExpression::new_root(INT)])?;
    let sum = SumV2.bind(NumericalAggregateOpts::default());
    Ok(ScanSpec::new(Arc::new(Blueprint::compile_aggregates(
        None,
        vec![
            AggRequest::root(INT, sum.clone()),
            AggRequest::expr(expression, sum),
        ],
    ))))
}

#[test]
fn a_new_root_rechecks_both_the_extent_and_the_value_domain() -> VortexResult<()> {
    let spec = mixed_sum()?;
    let mut request = spec
        .clone()
        .into_request(crate::compile::EvidenceEvaluator::default_session());
    let root = |extent, maximum| Arc::new(Plan::Lazy(Arc::new(File { extent, maximum })));
    let extent = RowDomain::Exact(10_000_000);
    let narrow = root(extent, Some(249));
    request.bind_reduction(&narrow);
    assert!(request.can_reorder_all());
    let window = NonZeroUsize::new(1024).unwrap();
    Scan::builder(narrow, spec.clone(), OrderMode::Unordered)?.start_partials(window)?;

    for plan in [
        root(extent, Some(i32::MAX)),
        root(extent, None),
        root(RowDomain::Estimated(1), Some(249)),
    ] {
        assert!(
            Scan::builder(plan.clone(), spec.clone(), OrderMode::Unordered)?
                .start_partials(window)
                .is_err()
        );
        let mut other = request.clone();
        other.bind_reduction(&plan);
        assert_eq!(other.can_reorder_slot(0), plan.has_exact_row_count());
        assert!(!other.can_reorder_slot(1));
        assert!(other.requires_ordered_reduction());
    }
    assert!(request.can_reorder_all());
    let original = spec.into_request(crate::compile::EvidenceEvaluator::default_session());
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
    let request = ScanSpec::new(Arc::new(Blueprint::compile_aggregates(None, vec![sum])));
    let wider = Arc::new(Plan::Lazy(Arc::new(File {
        extent: RowDomain::Exact(10_000_000),
        maximum: None,
    })));
    assert!(
        Scan::builder(wider, request, OrderMode::Unordered)?
            .start_partials(NonZeroUsize::new(1).unwrap())
            .is_err()
    );
    Ok(())
}
