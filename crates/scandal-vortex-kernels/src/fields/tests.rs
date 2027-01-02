use crate::AggRequest;
use crate::{BoundFieldExt, FieldOrdinal};
use vortex_array::dtype::DType;
use vortex_array::dtype::{FieldPath, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

#[test]
fn a_whole_struct_cannot_use_its_first_columns_zones() -> VortexResult<()> {
    let nn = Nullability::NonNullable;
    let scalar = DType::Bool(nn);
    let schema = DType::struct_([("flag", scalar.clone())], nn);
    assert_eq!(
        BoundExpression::new_root(schema.clone()).top_field_ordinal(),
        None
    );
    assert_eq!(
        FieldOrdinal(0).bind_input(&schema)?.top_field_ordinal(),
        Some(FieldOrdinal(0))
    );
    assert_eq!(
        BoundExpression::new_root(scalar).top_field_ordinal(),
        Some(FieldOrdinal(0))
    );
    Ok(())
}

#[test]
fn aggregate_paths_require_unambiguous_struct_fields() {
    let nn = Nullability::NonNullable;
    let scalar = DType::Bool(nn);
    let item = DType::struct_([("price", scalar.clone())], nn);
    let schema = DType::struct_([("item", item)], nn);
    let field = FieldPath::from_name("item");
    let column = |path: &FieldPath| {
        AggRequest::column(&schema, path, AggRequest::row_count().func().clone())
    };
    assert!(column(&FieldPath::from_name("typo")).is_err());
    assert!(column(&field.clone().push("prcie")).is_err());
    assert!(column(&field.push("price")).is_ok());
    let dup = DType::struct_([("x", scalar.clone()), ("x", scalar.clone())], nn);
    assert!(FieldOrdinal(1).bind_input(&dup).is_err());
    assert!(FieldOrdinal(1).bind_input(&scalar).is_err());
}
