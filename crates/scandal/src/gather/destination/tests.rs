use super::*;
#[cfg(feature = "arrow")]
use vortex_array::arrays::ChunkedArray;
use vortex_array::arrays::{DictArray, FilterArray, PrimitiveArray};
use vortex_array::{ExecutionCtx, IntoArray};

#[test]
fn dictionary_selection_requires_the_whole_code_stream() -> VortexResult<()> {
    let ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let codes = PrimitiveArray::from_iter([0u32, 1]).into_array();
    let filter = FilterArray::new(codes, Mask::from_indices(3, [0, 2]));
    let entries = PrimitiveArray::from_iter([3i64, 5]).into_array();
    let array = DictArray::try_new(filter.into_array(), entries)?.into_array();
    assert!(Column(&array, &ctx).native().unwrap().is_err());
    Ok(())
}

#[test]
fn unvisited_rows_cannot_publish_a_short_output() -> VortexResult<()> {
    let rows = Mask::from_indices(4, [1, 3]);
    let mut out = BufferMut::<u32>::empty();
    let mut sink = Destination::new(&mut out, &rows);
    sink.repeat(2, || Some(7))?;
    assert!(sink.finish().is_err());

    let mut out = BufferMut::<u32>::empty();
    let mut sink = Destination::new(&mut out, &rows);
    // An unselected row may hold any code, but a selected one may not.
    sink.append(&[9, 1], |i| (i < 4).then_some(i))?;
    assert!(sink.append(&[0, 9], |i| (i < 4).then_some(i)).is_err());
    Ok(())
}

#[cfg(feature = "arrow")]
#[test]
fn mixed_decimals_match_canonical_output_at_each_width() -> VortexResult<()> {
    use crate::kernel::arrow::ScanArrowExt;
    use vortex_array::arrays::{DecimalArray, StructArray};
    use vortex_array::dtype::DecimalDType;
    use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, ExecuteArrowExt};

    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let opts = ArrowExportOptions::default();
    for precision in [2, 4, 9, 15, 38] {
        let ty = DecimalDType::new(precision, 2);
        let entries = DecimalArray::from_iter([-17i64, 0, 5], ty).into_array();
        let codes = FilterArray::new(
            PrimitiveArray::from_iter([2u32, 3, 1, 0]).into_array(),
            Mask::from_iter([true, false, true, true]),
        );
        let dict = DictArray::try_new(codes.into_array(), entries.clone())?.into_array();
        let mixed =
            ChunkedArray::try_new([dict, entries.clone()], entries.dtype().clone())?.into_array();
        let actual = StructArray::from_fields(&[("x", mixed)])?.into_array();
        let plain = DecimalArray::from_iter([5i64, 0, -17, -17, 0, 5], ty).into_array();
        let rows = StructArray::from_fields(&[("x", plain)])?.into_array();
        let field = session.arrow().default_arrow_export_field(rows.dtype())?;
        let expected = rows.execute_arrow_with_options(Some(&field), &opts, &mut ctx)?;
        let actual = actual.export_struct(&field, &opts, &mut ctx)?;
        assert_eq!(actual.to_data(), expected.to_data());
    }
    Ok(())
}
