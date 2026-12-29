use super::*;
use arrow_schema::{DataType, Schema};
use vortex_array::arrays::{PrimitiveArray, StructArray as VxStructArray, VarBinArray};
use vortex_array::dtype::FieldNames;
use vortex_array::validity::Validity;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_arrow::CompactBuffers;
use vortex_buffer::Buffer;

#[test]
fn row_export_nullable_all_valid_to_non_nullable_and_rejects_actual_nulls()
-> Result<(), Box<dyn std::error::Error>> {
    let session = crate::default_scandal_session();
    let schema = Arc::new(Schema::new(vec![
        ArrowField::new("id", DataType::Int64, false),
        ArrowField::new("name", DataType::Utf8View, false),
    ]));
    let export = ArrowBatchExport::identity(Arc::clone(&schema), &session);
    let opts = ArrowExportOptions::default().with(CompactBuffers(false));
    let mut ctx = session.create_execution_ctx();

    // Nullable Vortex arrays with zero actual nulls export directly to non-nullable Arrow
    // schema (including VarBin -> Utf8View) on the fast path.
    let ids_valid =
        PrimitiveArray::new(Buffer::from_iter([1_i64, 2, 3]), Validity::AllValid).into_array();
    let names_valid = VarBinArray::from_iter(
        [Some("alpha"), Some("beta"), Some("gamma")],
        DType::Utf8(vortex_array::dtype::Nullability::Nullable),
    )
    .into_array();
    let batch_valid = VxStructArray::try_new(
        FieldNames::from(["id", "name"]),
        vec![ids_valid, names_valid],
        3,
        Validity::NonNullable,
    )?
    .into_array();
    let exported = export.export(batch_valid, &opts, &mut ctx)?;
    assert_eq!(exported.schema(), schema);
    assert_eq!(exported.column(1).data_type(), &DataType::Utf8View);
    assert_eq!(exported.num_rows(), 3);

    // A nullable Vortex array containing an actual null MUST fail export to a non-nullable field.
    let ids_null = PrimitiveArray::from_option_iter([Some(1_i64), None, Some(3)]).into_array();
    let names_valid2 = VarBinArray::from_iter(
        [Some("a"), Some("b"), Some("c")],
        DType::Utf8(vortex_array::dtype::Nullability::Nullable),
    )
    .into_array();
    let batch_with_null = VxStructArray::try_new(
        FieldNames::from(["id", "name"]),
        vec![ids_null, names_valid2],
        3,
        Validity::NonNullable,
    )?
    .into_array();
    assert!(
        export.export(batch_with_null, &opts, &mut ctx).is_err(),
        "must reject actual null in non-nullable Arrow field"
    );
    Ok(())
}
