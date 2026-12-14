use crate::plan::{
    BoundExpression, DynamicExpression, DynamicExpressionOptions, DynamicExpressionSource,
};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use vortex_expr::ScalarFnExprExt;

use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_error::VortexResult;
use vortex_expr::bound::{col, lit};

use super::{OpenSnapshot, ScanNeeds, ScanSpec, ScanTuning};
use crate::compile::Blueprint;
use crate::plan::{
    AggRequest, ColMask, ConjunctSatisfaction, Emit, FieldId, FieldMask, FieldPath, RowSet,
};
use crate::split::ResolvedDeleteSource;

#[test]
fn only_file_relative_deletes_allow_pruning_whole_zones() {
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let request = ScanSpec::new(Arc::new(Blueprint::project_all(&dtype, Some(lit(false)))))
        .with_tuning(ScanTuning {
            random_access: true,
            coarse_morsels: true,
            ..ScanTuning::default()
        });
    let base = request
        .for_expansion(crate::compile::EvidenceEvaluator::default_session())
        .demand_for(&dtype);
    let file = request
        .clone()
        .with_deletes(Arc::new(ResolvedDeleteSource::new(RowSet::from_range(
            2..4,
        ))));
    let file = file.for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let demand = file.demand_for(&dtype);
    assert!(file.allows_open_pruning());
    assert!(demand.has_opaque_filters() && !demand.compaction_allowed());
    assert_eq!(demand.row_predicates(), base.row_predicates());
    assert!(base.compaction_allowed());

    // The parent retains the mask. Its child cannot renumber any rows.
    let child = OpenSnapshot::snapshot(&file, &dtype)
        .residual(
            &file.spec.blueprint.residuals(&[ConjunctSatisfaction::All]),
            true,
        )
        .into_expansion_request()
        .after_file_expansion();
    assert!(child.open_conjuncts().is_empty());
    assert!(child.spec.deletes.is_none());
    assert!(child.demand_for(&dtype).has_opaque_filters());
    assert!(!child.allows_open_pruning());

    let addressed = request.with_needs(ScanNeeds {
        row_address: true,
        ..ScanNeeds::default()
    });
    let addressed = addressed.for_expansion(crate::compile::EvidenceEvaluator::default_session());
    assert!(!addressed.allows_open_pruning());
    let demand = addressed.demand_for(&dtype);
    assert!(!demand.compaction_allowed());
    assert!(!demand.has_opaque_filters());
}

#[test]
fn whole_node_summary_requires_proof_for_every_row() {
    let request = ScanSpec::new(Arc::new(Blueprint::compile_aggregates(
        Some(lit(false)),
        vec![AggRequest::row_count()],
    )))
    .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let bp = Arc::clone(&request.spec.blueprint);
    let partial = [ConjunctSatisfaction::Partial(RowSet::from_range(0..1))];
    let all = [ConjunctSatisfaction::All];
    assert!(request.summary_requests(bp.residuals(&[]), false).is_none());
    assert!(
        request
            .summary_requests(bp.residuals(&partial), false)
            .is_none()
    );
    assert!(request.summary_requests(bp.residuals(&all), true).is_none());
    assert!(
        request
            .summary_requests(bp.residuals(&all), false)
            .is_some()
    );

    let base = OpenSnapshot::snapshot(&request, &DType::Null);
    let resolved = base
        .residual(&bp.residuals(&[]), false)
        .into_expansion_request();
    assert!(
        resolved
            .summary_requests(bp.residuals(&all), false)
            .is_some()
    );
    assert!(
        resolved
            .summary_requests(bp.residuals(&partial), false)
            .is_none()
    );
    let child = base
        .residual(&bp.residuals(&all), true)
        .into_expansion_request();
    assert!(child.summary_requests(bp.residuals(&all), false).is_none());
}

#[test]
fn table_projection_and_direct_expansion_share_compiled_dependencies() -> VortexResult<()> {
    let schema = |names: [&str; 2]| {
        DType::Struct(
            StructFields::new(
                FieldNames::from(names),
                vec![DType::Primitive(PType::I64, Nullability::NonNullable); 2],
            ),
            Nullability::NonNullable,
        )
    };
    let table = schema(["a", "b"]);
    let file = schema(["b", "a"]);
    let rows_only = ScanSpec::new(Arc::new(Blueprint::compile_masks(&table, None, &[])?))
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    assert!(rows_only.demand_for(&table).field_masks().is_empty());
    assert!(rows_only.physical_columns().is_empty());
    let bp = Blueprint::compile(&table, None, ColMask::from_indices(vec![FieldId(1)]))?;
    let request = ScanSpec::new(Arc::new(bp))
        .with_table_dtype(table.clone())
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let expected = vec![FieldMask::Exact(FieldPath::from_name("b"))];
    assert_eq!(request.demand_for(&file).field_masks(), expected);
    let host = ScanSpec::new(Arc::new(Blueprint::compile_emit(
        None,
        Emit::Project(col("b", table.clone())),
    )))
    .with_table_dtype(table.clone());
    let direct = host.for_expansion(crate::compile::EvidenceEvaluator::default_session());
    assert_eq!(direct.demand_for(&file).field_masks(), expected);
    let restarted = host.for_expansion(direct.session());
    assert_eq!(direct.demand_for(&file), restarted.demand_for(&file));
    Ok(())
}

#[derive(Debug, Default)]
struct ChangingPredicate(AtomicU64);

impl fmt::Display for ChangingPredicate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("changing predicate")
    }
}

impl DynamicExpressionSource for ChangingPredicate {
    fn generation(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    fn current(&self, _: &DType) -> VortexResult<BoundExpression> {
        if self.generation() == 1 {
            vortex_error::vortex_bail!("predicate unavailable");
        }
        Ok(lit(false))
    }
}

#[test]
fn failed_snapshot_keeps_the_residual_without_publishing_a_live_filter() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let source = Arc::new(ChangingPredicate::default());
    let expr = DynamicExpression.try_new_bound_expr(
        DynamicExpressionOptions::new(source.clone()),
        [BoundExpression::new_root(dtype.clone())],
    )?;
    let request = ScanSpec::new(Arc::new(Blueprint::project_all(&dtype, Some(expr))));
    source.0.store(1, Ordering::Release);
    let session = crate::compile::EvidenceEvaluator::default_session();
    let frozen = request.for_expansion(session);
    source.0.store(2, Ordering::Release);
    assert_eq!(frozen.open_conjuncts()[0].eval, lit(true));
    assert!(frozen.open_conjuncts()[0].satisfy_proof.is_none());
    assert!(frozen.static_conjuncts().is_empty());
    assert_eq!(
        frozen.demand_for(&dtype).row_predicates()[0].expression,
        lit(true)
    );
    assert_eq!(
        request.for_expansion(session).open_conjuncts()[0].eval,
        lit(false)
    );
    Ok(())
}
