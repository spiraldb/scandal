//! Export a projected struct into the host's Arrow fields.
use crate::destination::{Packed, PackedData};
use std::sync::Arc;

use arrow_array::{ArrayRef as ArrowArray, Decimal128Array, StructArray};
use arrow_schema::{DataType, Field};
use smallvec::{SmallVec, smallvec};
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Chunked, Decimal, Dict, Primitive, Struct};
use vortex_array::dtype::{DType, DecimalType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowExportOptions, ExecuteArrowExt};
use vortex_buffer::{Buffer, BufferAllocatorRef};
use vortex_error::{VortexResult, vortex_ensure};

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
            return rows.execute_arrow_with_options(Some(target), options, ctx);
        }
        let len = rows.len();
        let inputs = rows.into_data_parts().fields;
        vortex_ensure!(fields.len() == inputs.len(), "wrong Arrow field count");
        let mut columns = Vec::with_capacity(fields.len());
        for (array, field) in inputs.into_iter().zip(fields) {
            let column = match direct(&array, field, ctx.allocator()) {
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
    alloc: &BufferAllocatorRef,
) -> Option<VortexResult<ArrowArray>> {
    if field.extension_type_name().is_some() {
        return None;
    }
    match (array.dtype(), field.data_type()) {
        (DType::Decimal(dtype, _), DataType::Decimal128(precision, scale))
            if (dtype.precision(), dtype.scale()) == (*precision, *scale) =>
        {
            macro_rules! widen {
                ($t:ty) => {
                    collect(
                        array,
                        alloc,
                        |a| {
                            let values = a.as_opt::<Decimal>()?;
                            values
                                .buffer_handle()
                                .is_on_host()
                                .then(|| values.buffer::<$t>())
                        },
                        i128::from,
                    )?
                };
            }
            let out = match dtype.canonical_values_type() {
                DecimalType::I8 => widen!(i8),
                DecimalType::I16 => widen!(i16),
                DecimalType::I32 => widen!(i32),
                DecimalType::I64 => widen!(i64),
                _ => return None,
            };
            Some(out.and_then(|out| {
                Decimal128Array::new(out.into_arrow_scalar_buffer(), None)
                    .with_precision_and_scale(*precision, *scale)
                    .map(|values| Arc::new(values) as ArrowArray)
                    .map_err(Into::into)
            }))
        }
        (DType::Primitive(p, _), dt) if array.is::<Chunked>() || array.is::<Packed>() => {
            macro_rules! primitive {
                ($t:ty, $array:ty) => {{
                    let out = collect(
                        array,
                        alloc,
                        |a| {
                            let values = a.as_opt::<Primitive>()?;
                            values
                                .buffer_handle()
                                .is_on_host()
                                .then(|| values.to_buffer::<$t>())
                        },
                        std::convert::identity,
                    )?;
                    Some(out.map(|out| {
                        Arc::new(<$array>::new(out.into_arrow_scalar_buffer(), None)) as ArrowArray
                    }))
                }};
            }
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

enum Indices {
    Expanded(Buffer<u32>),
    Packed(PackedData),
}

fn collect<T: Copy, U: Copy + 'static>(
    array: &ArrayRef,
    alloc: &BufferAllocatorRef,
    buffer: impl Fn(&ArrayRef) -> Option<Buffer<T>>,
    convert: impl Fn(T) -> U + Copy,
) -> Option<VortexResult<Buffer<U>>> {
    let page = |part: &ArrayRef| {
        if let Some(packed) = part.as_opt::<Packed>()
            && let [Some(entries)] = part.slots()
        {
            return Some((
                buffer(entries)?,
                Some(Indices::Packed(packed.data().clone())),
            ));
        }
        let (values, codes) = if let Some(d) = part.as_opt::<Dict>() {
            let codes = d.codes().as_opt::<Primitive>()?;
            if codes.ptype() != PType::U32
                || !codes.buffer_handle().is_on_host()
                || !all_valid(d.codes())
            {
                return None;
            }
            if !all_valid(d.values()) {
                return None;
            }
            (
                buffer(d.values())?,
                Some(Indices::Expanded(codes.to_buffer::<u32>())),
            )
        } else {
            if !all_valid(part) {
                return None;
            }
            (buffer(part)?, None)
        };
        Some((values, codes))
    };
    let pages: SmallVec<[_; 1]> = if let Some(parts) = array.as_opt::<Chunked>() {
        parts.iter_chunks().map(page).collect::<Option<_>>()?
    } else {
        smallvec![page(array)?]
    };
    let mut out = alloc.with_capacity(array.len());
    for (entries, codes) in pages {
        let values = entries.as_slice();
        if let Some(Indices::Packed(packed)) = codes {
            if let Err(error) = packed.append(&mut out, |idx| {
                values.get(idx as usize).copied().map(convert)
            }) {
                return Some(Err(error));
            }
        } else if let Some(Indices::Expanded(codes)) = codes {
            if out
                .try_extend_trusted(
                    codes
                        .as_slice()
                        .iter()
                        .map(|&index| values.get(index as usize).copied().map(convert).ok_or(())),
                )
                .is_err()
            {
                return Some(Err(vortex_error::vortex_err!(
                    "dictionary index out of bounds"
                )));
            }
        } else {
            out.extend_trusted(values.iter().copied().map(convert));
        }
    }
    Some(Ok(out.freeze()))
}

fn all_valid(array: &ArrayRef) -> bool {
    matches!(
        array.validity(),
        Ok(Validity::NonNullable | Validity::AllValid)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::new_scan_session;
    use vortex_array::IntoArray;
    use vortex_array::arrays::{
        ChunkedArray, DecimalArray, DictArray, PrimitiveArray, StructArray as Rows,
    };
    use vortex_array::dtype::DecimalDType;
    use vortex_arrow::ArrowSessionExt;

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
