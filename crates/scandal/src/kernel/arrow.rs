//! Export a projected struct into the host's Arrow fields.
use crate::destination::Column;
use std::sync::Arc;

use arrow_array::{
    ArrayRef as ArrowArray, BinaryViewArray, Decimal128Array, StringViewArray, StructArray,
};
use arrow_schema::{DataType, Field};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Chunked, Dict, Struct};
use vortex_array::dtype::{DType, DecimalType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_arrow::{ArrowExportOptions, CompactBuffers, ExecuteArrowExt};
use vortex_buffer::{Buffer, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_temporal::datetime::{AnyTemporal, TemporalMetadata, TimeUnit};

/// Arrow retains the owners of borrowed inputs and foreign conversions.
/// Arrow hosts supply the physical schema, including the requested decimal widths.
pub trait ScanArrowExt {
    fn export_struct(
        self,
        target: &Field,
        options: &ArrowExportOptions,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrowArray>;
}

impl ScanArrowExt for ArrayRef {
    fn export_struct(
        self,
        target: &Field,
        options: &ArrowExportOptions,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrowArray> {
        let DataType::Struct(fields) = target.data_type() else {
            return self.execute_arrow_with_options(Some(target), options, ctx);
        };
        let rows = match self.try_downcast::<Struct>() {
            Ok(rows) => rows,
            Err(array) => return array.execute_arrow_with_options(Some(target), options, ctx),
        };
        if target.extension_type_name().is_some()
            || !matches!(
                rows.struct_validity(),
                Validity::AllValid | Validity::NonNullable
            )
        {
            return rows
                .into_array()
                .execute_arrow_with_options(Some(target), options, ctx);
        }
        let len = rows.len();
        let inputs = rows.into_data_parts().fields;
        vortex_ensure!(fields.len() == inputs.len(), "wrong Arrow field count");
        let mut columns = Vec::with_capacity(fields.len());
        for (array, field) in inputs.into_iter().zip(fields) {
            let column = match direct(&array, field, options, ctx) {
                Some(values) => values?,
                None => array.execute_arrow_with_options(Some(field), options, ctx)?,
            };
            vortex_ensure!(
                field.is_nullable() || column.null_count() == 0,
                "nulls in {}",
                field.name()
            );
            columns.push(column);
        }
        Ok(Arc::new(StructArray::try_new_with_length(
            fields.clone(),
            columns,
            None,
            len,
        )?))
    }
}

/// Join plain and dictionary pages at the output width. Check every page
/// before allocating: a late null or cast needs the session exporter.
fn direct(
    array: &ArrayRef,
    field: &Field,
    options: &ArrowExportOptions,
    ctx: &ExecutionCtx,
) -> Option<VortexResult<ArrowArray>> {
    if field.extension_type_name().is_some() {
        return None;
    }
    match (array.dtype(), field.data_type()) {
        (DType::Decimal(dtype, _), DataType::Decimal128(precision, scale))
            if (dtype.precision(), dtype.scale()) == (*precision, *scale) =>
        {
            let column = Column(array, ctx);
            let out = match dtype.canonical_values_type() {
                DecimalType::I8 => column.decimal::<i8, _>(i128::from)?,
                DecimalType::I16 => column.decimal::<i16, _>(i128::from)?,
                DecimalType::I32 => column.decimal::<i32, _>(i128::from)?,
                DecimalType::I64 => column.decimal::<i64, _>(i128::from)?,
                _ => return None,
            };
            Some(out.and_then(|out| {
                Decimal128Array::new(out.into_arrow_scalar_buffer(), None)
                    .with_precision_and_scale(*precision, *scale)
                    .map(|values| Arc::new(values) as ArrowArray)
                    .map_err(Into::into)
            }))
        }
        (ty, dt) if array.is::<Chunked>() || array.is::<Dict>() => {
            macro_rules! primitive {
                ($t:ty, $array:ty) => {{
                    let out = Column(array, ctx).primitive::<$t>()?;
                    Some(out.map(|out| {
                        Arc::new(<$array>::new(out.into_arrow_scalar_buffer(), None)) as ArrowArray
                    }))
                }};
            }
            let compact_buffers = options.get_or_default::<CompactBuffers>().0;
            let p = match (ty, dt) {
                (DType::Utf8(_), DataType::Utf8View) if !compact_buffers => {
                    let out = Column(array, ctx).varbinview()?;
                    return Some(out.map(|(views, buffers)| {
                        let views = Buffer::<u128>::from_byte_buffer(views.into_byte_buffer())
                            .into_arrow_scalar_buffer();
                        let buffers: Vec<_> = buffers
                            .into_iter()
                            .map(ByteBuffer::into_arrow_buffer)
                            .collect();
                        // SAFETY: Every view and backing buffer originates from validated all-valid
                        // Vortex `VarBinViewArray`s with `DType::Utf8`, and non-inlined
                        // `buffer_index` values were offset by the exact number of preceding buffers.
                        Arc::new(unsafe {
                            StringViewArray::new_unchecked(views, buffers.into(), None)
                        }) as ArrowArray
                    }));
                }
                (DType::Binary(_), DataType::BinaryView) if !compact_buffers => {
                    let out = Column(array, ctx).varbinview()?;
                    return Some(out.map(|(views, buffers)| {
                        let views = Buffer::<u128>::from_byte_buffer(views.into_byte_buffer())
                            .into_arrow_scalar_buffer();
                        let buffers: Vec<_> = buffers
                            .into_iter()
                            .map(ByteBuffer::into_arrow_buffer)
                            .collect();
                        // SAFETY: Every view and backing buffer originates from validated all-valid
                        // Vortex `VarBinViewArray`s, and non-inlined `buffer_index` values were
                        // offset by the exact number of preceding buffers.
                        Arc::new(unsafe {
                            BinaryViewArray::new_unchecked(views, buffers.into(), None)
                        }) as ArrowArray
                    }));
                }
                (DType::Extension(t), DataType::Date32)
                    if matches!(
                        t.metadata_opt::<AnyTemporal>(),
                        Some(TemporalMetadata::Date(TimeUnit::Days))
                    ) =>
                {
                    return primitive!(i32, arrow_array::Date32Array);
                }
                (DType::Primitive(p, _), _) => p,
                _ => return None,
            };
            match (p, dt) {
                (PType::I64, DataType::Int64) => primitive!(i64, arrow_array::Int64Array),
                (PType::I32, DataType::Int32) => primitive!(i32, arrow_array::Int32Array),
                (PType::U64, DataType::UInt64) => primitive!(u64, arrow_array::UInt64Array),
                (PType::U32, DataType::UInt32) => primitive!(u32, arrow_array::UInt32Array),
                (PType::F64, DataType::Float64) => primitive!(f64, arrow_array::Float64Array),
                (PType::F32, DataType::Float32) => primitive!(f32, arrow_array::Float32Array),
                _ => None,
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::new_scan_session;
    use vortex_array::IntoArray;
    use vortex_array::arrays::{
        ChunkedArray, DecimalArray, DictArray, ExtensionArray, PrimitiveArray, StructArray as Rows,
        VarBinViewArray,
    };
    use vortex_array::dtype::{DecimalDType, Nullability};
    use vortex_arrow::ArrowSessionExt;
    use vortex_mask::Mask;
    use vortex_temporal::datetime::Date;

    #[test]
    fn filtered_date_codes_gather_at_the_requested_width() -> VortexResult<()> {
        let session = new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let opts = ArrowExportOptions::default();
        let date = Date::new(TimeUnit::Days, Nullability::NonNullable).erased();
        let entries =
            ExtensionArray::try_new(date, PrimitiveArray::from_iter([-3i32, 87, 5]).into_array())?;
        let codes = PrimitiveArray::from_iter((0..131u32).map(|i| i % 3)).into_array();
        let selected = codes.filter(Mask::from_indices(131, [0, 2, 63, 65, 130]))?;
        let column = DictArray::try_new(selected, entries.into_array())?.into_array();
        let rows = Rows::from_fields(&[("day", column.clone())])?.into_array();
        let field = session.arrow().default_arrow_export_field(rows.dtype())?;
        let expected = rows
            .clone()
            .execute_arrow_with_options(Some(&field), &opts, &mut ctx)?;
        let actual = rows.export_struct(&field, &opts, &mut ctx)?;
        assert_eq!(actual.to_data(), expected.to_data());
        assert_eq!(
            Column(&column, &ctx)
                .primitive::<i32>()
                .unwrap()?
                .as_slice(),
            &[-3, 5, -3, 5, 87]
        );
        Ok(())
    }

    #[test]
    fn mixed_decimal_pages_match_arrow_including_null_fallback() -> VortexResult<()> {
        let session = new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let opts = ArrowExportOptions::default();
        for precision in [2, 4, 9, 15, 38] {
            let ty = DecimalDType::new(precision, 2);
            let values = DecimalArray::from_iter([-17i64, 0, 5], ty).into_array();
            let dict = DictArray::try_new(
                PrimitiveArray::from_iter([2u32, 0, 0, 1]).into_array(),
                values.clone(),
            )?
            .into_array();
            let chunks =
                ChunkedArray::try_new([dict, values.clone()], values.dtype().clone())?.into_array();
            let nulls =
                DecimalArray::from_option_iter([Some(-1i64), None, Some(0)], ty).into_array();
            let prefix = DecimalArray::from_option_iter([Some(7i64); 4], ty).into_array();
            let nullable =
                ChunkedArray::try_new([prefix, nulls.clone()], nulls.dtype().clone())?.into_array();
            let ints = PrimitiveArray::from_iter([-41_i64, 7, i64::MAX]).into_array();
            let keys = DictArray::try_new(
                PrimitiveArray::from_iter([1u32, 2, 2, 0]).into_array(),
                ints.clone(),
            )?
            .into_array();
            let mixed =
                ChunkedArray::try_new([keys, ints.clone()], ints.dtype().clone())?.into_array();
            let rows =
                Rows::from_fields(&[("mixed", chunks), ("nullable", nullable), ("ints", mixed)])?
                    .into_array();
            let target = session.arrow().default_arrow_export_field(rows.dtype())?;
            let expected =
                rows.clone()
                    .execute_arrow_with_options(Some(&target), &opts, &mut ctx)?;
            let actual = rows.export_struct(&target, &opts, &mut ctx)?;
            assert_eq!(actual.to_data(), expected.to_data());
        }
        Ok(())
    }

    #[test]
    fn varbinview_dict_and_chunked_match_arrow() -> VortexResult<()> {
        let session = new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let opts = ArrowExportOptions::default().with(CompactBuffers(false));

        let dict_vals_a = VarBinViewArray::from_iter_str([
            "tiny",
            "outlined string from first buffer",
            "12bytesexact",
        ])
        .into_array();
        let dict_a = DictArray::try_new(
            PrimitiveArray::from_iter([1u32, 0, 2, 1, 0, 2]).into_array(),
            dict_vals_a.clone(),
        )?
        .into_array();

        let plain_b = VarBinViewArray::from_iter_str([
            "ok",
            "second buffer outlined string value",
            "another long string in buffer two",
        ])
        .into_array();

        let dict_vals_c = VarBinViewArray::from_iter_str([
            "third buffer outlined string value",
            "mid",
        ])
        .into_array();
        let dict_c = DictArray::try_new(
            PrimitiveArray::from_iter([0u32, 1, 0, 0, 1]).into_array(),
            dict_vals_c,
        )?
        .into_array();

        let mixed_utf8 = ChunkedArray::try_new(
            [dict_a, plain_b, dict_c],
            dict_vals_a.dtype().clone(),
        )?
        .into_array();

        let bin_vals = VarBinViewArray::from_iter_bin([
            b"abc".as_slice(),
            b"binary payload longer than twelve bytes".as_slice(),
        ])
        .into_array();
        let dict_bin = DictArray::try_new(
            PrimitiveArray::from_iter([1u32, 0, 1, 1, 0, 0, 1, 0, 1, 0, 1, 0, 1, 0]).into_array(),
            bin_vals,
        )?
        .into_array();

        let rows = Rows::from_fields(&[
            ("mixed_utf8", mixed_utf8),
            ("dict_bin", dict_bin),
        ])?
        .into_array();
        let target = session.arrow().default_arrow_export_field(rows.dtype())?;
        let expected = rows
            .clone()
            .execute_arrow_with_options(Some(&target), &opts, &mut ctx)?;
        let actual = rows.export_struct(&target, &opts, &mut ctx)?;
        assert_eq!(actual.to_data(), expected.to_data());
        Ok(())
    }

    #[test]
    fn varbinview_compact_buffers_option_is_honored() -> VortexResult<()> {
        let session = new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let compact_opts = ArrowExportOptions::default().with(CompactBuffers(true));

        let big_unused = "x".repeat(4096);
        let dict_vals = VarBinViewArray::from_iter_str([
            big_unused.as_str(),
            "kept outlined string payload",
        ])
        .into_array();
        let dict = DictArray::try_new(
            PrimitiveArray::from_iter([1u32, 1, 1]).into_array(),
            dict_vals,
        )?
        .into_array();
        let rows = Rows::from_fields(&[("s", dict)])?.into_array();
        let target = session.arrow().default_arrow_export_field(rows.dtype())?;
        let expected = rows
            .clone()
            .execute_arrow_with_options(Some(&target), &compact_opts, &mut ctx)?;
        let actual = rows.export_struct(&target, &compact_opts, &mut ctx)?;
        assert_eq!(actual.to_data(), expected.to_data());

        let struct_arr = actual
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| vortex_error::vortex_err!("expected StructArray"))?;
        let view_arr = struct_arr
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .ok_or_else(|| vortex_error::vortex_err!("expected StringViewArray"))?;
        let total_bytes: usize = view_arr.data_buffers().iter().map(|b| b.len()).sum();
        assert!(total_bytes < 4096);
        Ok(())
    }
}
