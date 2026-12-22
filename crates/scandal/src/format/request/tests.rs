use crate::plan::{
    BoundExpression, CompareOperator, DynamicExpression, DynamicExpressionOptions,
    DynamicExpressionSource, and, dynamic, get_item, gt_eq, lt_eq,
};
use futures::FutureExt;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use vortex_expr::ScalarFnExprExt;

use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_expr::bound::{col, lit};

use super::{OpenSnapshot, OrderedScanRequirement, ScanHints, ScanRequest, ScanRequirements};
use crate::compile::ScanProgram;
use crate::io::{IoLimits, IoScheduler};
use crate::plan::IoContext;
use crate::plan::{
    AggRequest, ColumnSelection, ConjunctSatisfaction, Emit, FieldMask, FieldOrdinal, FieldPath,
    RowSet,
};
use crate::split::ResolvedDeleteSource;

#[test]
fn only_file_relative_deletes_allow_pruning_whole_zones() {
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let request = ScanRequest::new(Some(lit(false)), crate::plan::Emit::project_all(&dtype))
        .with_hints(ScanHints {
            random_access: true,
            ..ScanHints::default()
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
            &file.request.program.residuals(&[ConjunctSatisfaction::All]),
            true,
        )
        .into_expansion_request()
        .after_file_expansion();
    assert!(child.open_conjuncts().is_empty());
    assert!(child.request.deletes.is_none());
    assert!(child.demand_for(&dtype).has_opaque_filters());
    assert!(!child.allows_open_pruning());

    let addressed = request.with_requirements(ScanRequirements {
        row_address: true,
        ..ScanRequirements::default()
    });
    let addressed = addressed.for_expansion(crate::compile::EvidenceEvaluator::default_session());
    assert!(!addressed.allows_open_pruning());
    let demand = addressed.demand_for(&dtype);
    assert!(!demand.compaction_allowed());
    assert!(!demand.has_opaque_filters());
}

#[test]
fn whole_node_summary_requires_proof_for_every_row() {
    let request = ScanRequest::new(
        Some(lit(false)),
        crate::plan::Emit::scalar_aggregate(vec![AggRequest::row_count()]),
    )
    .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let program = Arc::clone(request.program());
    let partial = [ConjunctSatisfaction::Partial(RowSet::from_range(0..1))];
    let all = [ConjunctSatisfaction::All];
    assert!(
        request
            .summary_requests(program.residuals(&[]), false)
            .is_none()
    );
    assert!(
        request
            .summary_requests(program.residuals(&partial), false)
            .is_none()
    );
    assert!(
        request
            .summary_requests(program.residuals(&all), true)
            .is_none()
    );
    assert!(
        request
            .summary_requests(program.residuals(&all), false)
            .is_some()
    );

    let base = OpenSnapshot::snapshot(&request, &DType::Null);
    let resolved = base
        .residual(&program.residuals(&[]), false)
        .into_expansion_request();
    assert!(
        resolved
            .summary_requests(program.residuals(&all), false)
            .is_some()
    );
    assert!(
        resolved
            .summary_requests(program.residuals(&partial), false)
            .is_none()
    );
    let child = base
        .residual(&program.residuals(&all), true)
        .into_expansion_request();
    assert!(
        child
            .summary_requests(program.residuals(&all), false)
            .is_none()
    );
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
    let rows_only = ScanRequest::project_masks(&table, None, &[])?
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    assert!(rows_only.demand_for(&table).field_masks().is_empty());
    assert!(rows_only.physical_columns().is_empty());
    let program = ScanProgram::compile(
        &table,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let request = ScanRequest::from_program(Arc::new(program))
        .with_table_dtype(table.clone())
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let expected = vec![FieldMask::Exact(FieldPath::from_name("b"))];
    assert_eq!(request.demand_for(&file).field_masks(), expected);
    let host = ScanRequest::new(None, Emit::Project(col("b", table.clone())))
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
    let request = ScanRequest::new(Some(expr), Emit::project_all(&dtype));
    source.0.store(1, Ordering::Release);
    let session = crate::compile::EvidenceEvaluator::default_session();
    let frozen = request.for_expansion(session);
    source.0.store(2, Ordering::Release);
    assert_eq!(frozen.open_conjuncts()[0].eval, lit(true));
    assert!(frozen.open_conjuncts()[0].satisfy_proof.is_none());
    assert!(frozen.static_conjuncts().next().is_none());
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

#[test]
fn nested_dynamic_inputs_are_required_unless_explicitly_advisory() -> VortexResult<()> {
    let key = DType::Primitive(PType::I64, Nullability::NonNullable);
    let nested = DType::Struct(
        StructFields::new(FieldNames::from(["key"]), vec![key.clone()]),
        Nullability::NonNullable,
    );
    let table = DType::Struct(
        StructFields::new(
            FieldNames::from(["value", "nested"]),
            vec![key.clone(), nested],
        ),
        Nullability::NonNullable,
    );
    let predicate = dynamic(
        CompareOperator::Lt,
        || Scalar::from(7_i64).into_value(),
        key,
        true,
        get_item("key", crate::plan::col("nested")),
    )
    .bind(&table)?;
    let explicit = ScanRequest::new_with_advisory_filter(
        Some(predicate.clone()),
        Some(lt_eq(crate::plan::col("value"), crate::plan::lit(5_i64)).bind(&table)?),
        Emit::project_all(&table),
        crate::compile::EvidenceEvaluator::default_session(),
    );
    assert!(!explicit.program.conjuncts()[0].is_advisory());
    assert!(explicit.program.conjuncts()[1].is_advisory());
    assert_eq!(explicit.dynamic_filter_columns(), [FieldOrdinal(1)]);

    let advisory = ScanRequest::new_with_advisory_filter(
        None,
        Some(predicate),
        Emit::Project(col("value", table)),
        crate::compile::EvidenceEvaluator::default_session(),
    );
    assert!(advisory.program.conjuncts()[0].is_advisory());
    assert_eq!(advisory.dynamic_filter_columns(), [FieldOrdinal(1)]);
    Ok(())
}

#[test]
fn duplicate_bounds_stay_required_and_advisory_bounds_cannot_cross_aggregation() -> VortexResult<()>
{
    let dtype = DType::Struct(
        StructFields::new(
            ["a"].into(),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let lower = gt_eq(crate::plan::col("a"), crate::plan::lit(2_i64));
    let upper = lt_eq(crate::plan::col("a"), crate::plan::lit(9_i64));
    let required = lower.clone().bind(&dtype)?;
    let advisory = and(lower, upper.clone()).bind(&dtype)?;
    let request = |emit| {
        ScanRequest::new_with_advisory_filter(
            Some(required.clone()),
            Some(advisory.clone()),
            emit,
            crate::compile::EvidenceEvaluator::default_session(),
        )
    };
    let projection = request(Emit::project_all(&dtype));
    let terms = projection.program.conjuncts();
    assert_eq!(terms.len(), 2);
    assert_eq!(terms[0].eval, required);
    assert!(!terms[0].is_advisory());
    assert_eq!(terms[1].eval, upper.bind(&dtype)?);
    assert!(terms[1].is_advisory());

    let aggregate = request(Emit::scalar_aggregate(vec![AggRequest::row_count()]));
    assert_eq!(aggregate.program.conjuncts().len(), 2);
    for term in aggregate.program.conjuncts() {
        assert!(!term.is_advisory());
    }
    Ok(())
}

#[test]
fn residual_demand_releases_only_the_proven_filter_input() -> VortexResult<()> {
    let table = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b", "out"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable); 3],
        ),
        Nullability::NonNullable,
    );
    let filter = and(
        gt_eq(crate::plan::col("a"), crate::plan::lit(2_i64)),
        lt_eq(crate::plan::col("b"), crate::plan::lit(9_i64)),
    )
    .bind(&table)?;
    let request = ScanRequest::new(Some(filter), Emit::Project(col("out", table.clone())))
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let view = OpenSnapshot::snapshot(&request, &table);
    let residual = view
        .residual(
            &request
                .request
                .program
                .residuals(&[ConjunctSatisfaction::All]),
            false,
        )
        .into_expansion_request();
    assert_eq!(residual.open_conjuncts().len(), 1);
    let columns = residual.physical_columns();
    assert!(!columns.contains_field(FieldOrdinal(0), &table));
    assert!(columns.contains_field(FieldOrdinal(1), &table));
    assert!(columns.contains_field(FieldOrdinal(2), &table));
    assert!(
        request
            .physical_columns()
            .contains_field(FieldOrdinal(0), &table)
    );

    // A proof releases the filter dependency, but ordering can still
    // require the same descriptor without projecting that field.
    let scope = Arc::new(IoScheduler::new(IoLimits::unlimited(), None)).scope();
    let mut session = scope.session();
    let io = IoContext::new(&scope, &mut session);
    let mut ordered = residual;
    for (key, expected) in [(0, vec![0, 1, 2]), (1, vec![1, 2])] {
        ordered.request.requirements.ordered = Some(OrderedScanRequirement {
            column: FieldOrdinal(key),
            descending: false,
            verify_within_zones: true,
            fine_zones: false,
        });
        let mut fields = ordered
            .descriptor_columns(&table, &io)
            .now_or_never()
            .expect("standalone compute runs inline")?
            .to_vec();
        fields.sort_unstable();
        assert_eq!(fields, expected);
    }
    Ok(())
}

#[test]
fn scan_extension_is_shared_within_scan_and_isolated_across_scans() {
    #[derive(Debug, Default)]
    struct TestExt(AtomicU64);

    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let session = crate::compile::EvidenceEvaluator::default_session();
    let host = ScanRequest::new(None, Emit::project_all(&dtype));

    let scan_a = host.for_expansion(session);
    let scan_a_file2 = scan_a.clone();
    let ext_a1 = scan_a.scan_extension::<TestExt>();
    let ext_a2 = scan_a_file2.scan_extension::<TestExt>();
    assert!(Arc::ptr_eq(&ext_a1, &ext_a2));
    ext_a1.0.store(7, Ordering::Release);
    assert_eq!(ext_a2.0.load(Ordering::Acquire), 7);

    // Subtree expansion clones still share the same scan extension.
    let snapshot = OpenSnapshot::snapshot(&scan_a, &dtype);
    let residual = snapshot
        .residual(&scan_a.request.program.residuals(&[]), false)
        .into_expansion_request();
    assert!(Arc::ptr_eq(&ext_a1, &residual.scan_extension::<TestExt>()));

    // A separate scan gets a completely distinct instance.
    let scan_b = host.for_expansion(session);
    let ext_b = scan_b.scan_extension::<TestExt>();
    assert!(!Arc::ptr_eq(&ext_a1, &ext_b));
    assert_eq!(ext_b.0.load(Ordering::Acquire), 0);
}
