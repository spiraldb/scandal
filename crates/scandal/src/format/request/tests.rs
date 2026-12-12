use std::sync::Arc;

use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_error::VortexResult;
use vortex_expr::bound::{col, lit};

use super::{ScanNeeds, ScanRequest, ScanTuning};
use crate::compile::Blueprint;
use crate::plan::{
    AggRequest, ColMask, ConjunctSatisfaction, Emit, FieldId, FieldMask, FieldPath, RowSet,
    ScanQuery,
};
use crate::split::ResolvedDeleteSource;

#[test]
fn only_file_relative_deletes_allow_pruning_whole_zones() {
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let request = ScanRequest::new(Arc::new(Blueprint::project_all(&dtype, Some(lit(false)))))
        .with_tuning(ScanTuning {
            random_access: true,
            coarse_morsels: true,
            ..ScanTuning::default()
        });
    let base = request.query_for(&dtype);
    let file = request
        .with_region(Arc::clone(&base))
        .with_deletes(Arc::new(ResolvedDeleteSource::new(RowSet::from_range(
            2..4,
        ))));
    let query = file.query_for(&dtype);
    assert!(file.allows_open_pruning());
    assert!(query.has_opaque_filters && !query.compaction_allowed());
    assert_eq!(query.filters, base.filters);
    assert!(base.compaction_allowed());

    // The parent retains the mask. Its child cannot renumber any rows.
    let mut refreshed = base.as_ref().clone().with_filters(Vec::new());
    refreshed.inherit_restrictions(&query);
    assert!(refreshed.filters.is_empty());
    let child = file.below(Arc::new(refreshed));
    assert!(child.deletes.is_none());
    assert!(child.query_for(&dtype).has_opaque_filters);
    assert!(!child.allows_open_pruning());

    let addressed = file.below(base).with_needs(ScanNeeds {
        row_address: true,
        ..ScanNeeds::default()
    });
    assert!(!addressed.allows_open_pruning());
    let query = addressed.query_for(&dtype);
    assert!(!query.compaction_allowed());
    assert!(!query.has_opaque_filters);
}

#[test]
fn whole_node_summary_requires_proof_for_every_row() {
    let request = ScanRequest::new(Arc::new(Blueprint::compile_aggregates(
        Some(lit(false)),
        vec![AggRequest::row_count()],
    )));
    let bp = Arc::clone(&request.blueprint);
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

    let query = request.query_for(&DType::Null);
    let resolved = request.clone().with_region(Arc::clone(&query));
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
    let restricted = Arc::unwrap_or_clone(query)
        .with_filters(Vec::new())
        .with_row_restriction();
    let child = request.below(Arc::new(restricted));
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
    let bp = Blueprint::compile(&table, None, ColMask::from_indices(vec![FieldId(1)]))?;
    let request = ScanRequest::new(Arc::new(bp)).with_table_dtype(table.clone());
    let expected = vec![FieldMask::Exact(FieldPath::from_name("b"))];
    assert_eq!(request.query_for(&file).field_masks, expected);

    let query = ScanQuery::new(
        vec![],
        Some(Emit::Project(col("b", table.clone()))),
        vec![FieldMask::Exact(FieldPath::from_name("a"))],
    );
    let direct = ScanRequest::from_query(&table, query)?;
    assert_eq!(direct.query_for(&file).field_masks, expected);
    let restarted = direct.spec.clone().bind();
    assert_eq!(direct.query_for(&file), restarted.query_for(&file));
    Ok(())
}
