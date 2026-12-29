//! Export a projected struct into the host's Arrow fields.
use crate::destination::{Column, Packed};
use arrow_array::make_array;
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_data::ArrayData;
use smallvec::SmallVec;
use std::sync::Arc;

use arrow_array::{ArrayRef as ArrowArray, Decimal128Array, StructArray};
use arrow_schema::{DataType, Field};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Chunked, Dict, Struct};
use vortex_array::dtype::{DType, DecimalType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_arrow::{ArrowExportOptions, ExecuteArrowExt};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_temporal::datetime::{AnyTemporal, TemporalMetadata, TimeUnit};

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
            return export(self, target, options, ctx);
        };
        let rows = match self.try_downcast::<Struct>() {
            Ok(rows) => rows,
            Err(array) => return export(array, target, options, ctx),
        };
        if target.extension_type_name().is_some()
            || !matches!(
                rows.struct_validity(),
                Validity::AllValid | Validity::NonNullable
            )
        {
            return export(rows.into_array(), target, options, ctx);
        }
        let len = rows.len();
        let inputs = rows.into_data_parts().fields;
        vortex_ensure!(fields.len() == inputs.len(), "wrong Arrow field count");
        let mut columns = Vec::with_capacity(fields.len());
        for (array, field) in inputs.into_iter().zip(fields) {
            let column = match direct(&array, field, ctx.allocator()) {
                Some(values) => values?,
                None => export(array, field, options, ctx)?,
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

/// Vortex can delegate conversions to Arrow kernels without an allocator
/// hook. Keep borrowed input slices and transfer only the new buffers.
fn export(
    array: ArrayRef,
    field: &Field,
    options: &ArrowExportOptions,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrowArray> {
    if ctx.allocator().ptr_eq(BufferAllocatorRef::static_ref()) {
        return array.execute_arrow_with_options(Some(field), options, ctx);
    }
    let output = array
        .clone()
        .execute_arrow_with_options(Some(field), options, ctx)?;
    let mut inputs = SmallVec::<[_; 4]>::new();
    crate::decode::backing::visit(&array, true, &mut |b| {
        inputs.push(b.as_slice().as_ptr_range())
    });
    let mut changed = false;
    let data = transfer(output.to_data(), &mut |buf| {
        let range = buf.as_slice().as_ptr_range();
        if buf.is_empty()
            || inputs
                .iter()
                .any(|i| i.start <= range.start && range.end <= i.end)
        {
            return buf.clone();
        }
        changed = true;
        ctx.allocator()
            .copy_from(buf.as_slice())
            .freeze()
            .into_arrow_buffer()
    });
    Ok(if changed { make_array(data) } else { output })
}

fn transfer(data: ArrayData, copy: &mut impl FnMut(&Buffer) -> Buffer) -> ArrayData {
    let buffers = data.buffers().iter().map(&mut *copy).collect();
    let children = data
        .child_data()
        .iter()
        .map(|child| transfer(child.clone(), copy))
        .collect();
    let nulls = data.nulls().map(|n| {
        let bits = BooleanBuffer::new(copy(n.buffer()), n.offset(), n.len());
        // SAFETY: copying the bytes preserves the number of nulls.
        unsafe { NullBuffer::new_unchecked(bits, n.null_count()) }
    });
    // SAFETY: the new buffers have the same contents and preserve Arrow alignment.
    unsafe {
        data.into_builder()
            .buffers(buffers)
            .child_data(children)
            .nulls(nulls)
            .build_unchecked()
    }
}

/// Join plain and dictionary pages at the output width. Check every page
/// before allocating: a late null or cast needs the session exporter.
fn direct(
    array: &ArrayRef,
    field: &Field,
    alloc: &BufferAllocatorRef,
) -> Option<VortexResult<ArrowArray>> {
    if field.extension_type_name().is_some() {
        return None;
    }
    match (array.dtype(), field.data_type()) {
        (DType::Decimal(dtype, _), DataType::Decimal128(precision, scale))
            if (dtype.precision(), dtype.scale()) == (*precision, *scale) =>
        {
            let column = Column(array, alloc);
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
        (ty, dt) if array.is::<Chunked>() || array.is::<Packed>() || array.is::<Dict>() => {
            macro_rules! primitive {
                ($t:ty, $array:ty) => {{
                    let out = Column(array, alloc).primitive::<$t>()?;
                    Some(out.map(|out| {
                        Arc::new(<$array>::new(out.into_arrow_scalar_buffer(), None)) as ArrowArray
                    }))
                }};
            }
            let p = match (ty, dt) {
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
            Column(&column, ctx.allocator())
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
}
