use std::sync::Arc;

use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_error::VortexResult;
use vortex_expr::bound::{col, lit};

use super::{Expansion, ScanNeeds, ScanSpec, ScanTuning};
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
        .clone()
        .into_request(crate::compile::EvidenceEvaluator::default_session())
        .query_for(&dtype);
    let file = request
        .clone()
        .with_deletes(Arc::new(ResolvedDeleteSource::new(RowSet::from_range(
            2..4,
        ))));
    let file = file.into_request(crate::compile::EvidenceEvaluator::default_session());
    let query = file.query_for(&dtype);
    assert!(file.allows_open_pruning());
    assert!(query.has_opaque_filters() && !query.compaction_allowed());
    assert_eq!(query.row_predicates(), base.row_predicates());
    assert!(base.compaction_allowed());

    // The parent retains the mask. Its child cannot renumber any rows.
    let child = Expansion::snapshot(&file, &dtype)
        .residual(
            &file.spec.blueprint.residuals(&[ConjunctSatisfaction::All]),
            true,
        )
        .into_request()
        .after_file_expansion();
    assert!(child.open_conjuncts().is_empty());
    assert!(child.spec.deletes.is_none());
    assert!(child.query_for(&dtype).has_opaque_filters());
    assert!(!child.allows_open_pruning());

    let addressed = request.with_needs(ScanNeeds {
        row_address: true,
        ..ScanNeeds::default()
    });
    let addressed = addressed.into_request(crate::compile::EvidenceEvaluator::default_session());
    assert!(!addressed.allows_open_pruning());
    let query = addressed.query_for(&dtype);
    assert!(!query.compaction_allowed());
    assert!(!query.has_opaque_filters());
}

#[test]
fn whole_node_summary_requires_proof_for_every_row() {
    let request = ScanSpec::new(Arc::new(Blueprint::compile_aggregates(
        Some(lit(false)),
        vec![AggRequest::row_count()],
    )))
    .into_request(crate::compile::EvidenceEvaluator::default_session());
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

    let base = Expansion::snapshot(&request, &DType::Null);
    let resolved = base.residual(&bp.residuals(&[]), false).into_request();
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
    let child = base.residual(&bp.residuals(&all), true).into_request();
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
        .into_request(crate::compile::EvidenceEvaluator::default_session());
    assert!(rows_only.query_for(&table).field_masks().is_empty());
    assert!(rows_only.blueprint().masks().total_cols.is_empty());
    let bp = Blueprint::compile(&table, None, ColMask::from_indices(vec![FieldId(1)]))?;
    let request = ScanSpec::new(Arc::new(bp))
        .with_table_dtype(table.clone())
        .into_request(crate::compile::EvidenceEvaluator::default_session());
    let expected = vec![FieldMask::Exact(FieldPath::from_name("b"))];
    assert_eq!(request.query_for(&file).field_masks(), expected);
    let direct = ScanSpec::new(Arc::new(Blueprint::compile_emit(
        None,
        Emit::Project(col("b", table.clone())),
    )))
    .with_table_dtype(table.clone())
    .into_request(crate::compile::EvidenceEvaluator::default_session());
    assert_eq!(direct.query_for(&file).field_masks(), expected);
    let restarted = direct.spec.clone().into_request(direct.session());
    assert_eq!(direct.query_for(&file), restarted.query_for(&file));
    Ok(())
}
