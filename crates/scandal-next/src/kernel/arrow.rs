//! Export a projected struct into the host's Arrow fields.
use std::sync::Arc;

use arrow_array::{ArrayRef as ArrowArray, Decimal128Array, StructArray};
use arrow_schema::{DataType, Field};
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Chunked, Decimal, Dict, Primitive, Struct};
use vortex_array::dtype::{DecimalType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowExportOptions, ExecuteArrowExt};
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
        let (Some(rows), DataType::Struct(fields)) = (self.as_opt::<Struct>(), target.data_type())
        else {
            return self.execute_arrow_with_options(Some(target), options, ctx);
        };
        if target.extension_type_name().is_some()
            || !matches!(
                rows.struct_validity(),
                Validity::AllValid | Validity::NonNullable
            )
            || !fields
                .iter()
                .any(|f| matches!(f.data_type(), DataType::Decimal128(..)))
        {
            return self.execute_arrow_with_options(Some(target), options, ctx);
        }
        vortex_ensure!(
            fields.len() == rows.iter_unmasked_fields().len(),
            "wrong Arrow field count"
        );
        let mut columns = Vec::with_capacity(fields.len());
        for (array, field) in rows.iter_unmasked_fields().zip(fields) {
            let column = match decimal(array, field) {
                Some(values) => values?,
                None => array
                    .clone()
                    .execute_arrow_with_options(Some(field), options, ctx)?,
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
            self.len(),
        )?))
    }
}

/// Gather and widen into a single final buffer, including a column that
/// changes encoding between pages. Nulls and casts use the session exporter.
fn decimal(array: &ArrayRef, field: &Field) -> Option<VortexResult<ArrowArray>> {
    let DataType::Decimal128(precision, scale) = *field.data_type() else {
        return None;
    };
    let dtype = array.dtype().as_decimal_opt()?;
    if field.extension_type_name().is_some()
        || (dtype.precision(), dtype.scale()) != (precision, scale)
        || !matches!(
            dtype.canonical_values_type(),
            DecimalType::I8 | DecimalType::I16 | DecimalType::I32 | DecimalType::I64
        )
    {
        return None;
    }
    let mut out = Vec::new();
    append(array, array.len(), &mut out)?;
    Some(
        Decimal128Array::from(out)
            .with_precision_and_scale(precision, scale)
            .map(|values| Arc::new(values) as ArrowArray)
            .map_err(Into::into),
    )
}

fn append(array: &ArrayRef, len: usize, out: &mut Vec<i128>) -> Option<()> {
    if let Some(parts) = array.as_opt::<Chunked>() {
        return parts
            .iter_chunks()
            .try_for_each(|part| append(part, len, out));
    }
    let dict = array.as_opt::<Dict>();
    let (entries, codes) = if let Some(d) = &dict {
        let codes = d.codes().as_opt::<Primitive>()?;
        if codes.ptype() != PType::U32
            || !matches!(
                d.codes().validity().ok()?,
                Validity::NonNullable | Validity::AllValid
            )
        {
            return None;
        }
        (d.values(), Some(codes))
    } else {
        (array, None)
    };
    let values = entries.as_opt::<Decimal>()?;
    if !matches!(
        values.validity().ok()?,
        Validity::NonNullable | Validity::AllValid
    ) {
        return None;
    }
    if out.is_empty() {
        out.reserve_exact(len);
    }
    macro_rules! widen {
        ($t:ty) => {{
            let buffer = values.buffer::<$t>();
            let slice = buffer.as_slice();
            if let Some(codes) = codes {
                for &index in codes.as_slice::<u32>() {
                    out.push(i128::from(*slice.get(index as usize)?));
                }
            } else {
                out.extend(slice.iter().copied().map(i128::from));
            }
        }};
    }
    match values.values_type() {
        DecimalType::I8 => widen!(i8),
        DecimalType::I16 => widen!(i16),
        DecimalType::I32 => widen!(i32),
        DecimalType::I64 => widen!(i64),
        _ => return None,
    }
    Some(())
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
            let nullable = DictArray::try_new(
                PrimitiveArray::from_iter([0u32, 1, 2, 1, 0, 2, 1]).into_array(),
                nulls,
            )?
            .into_array();
            let rows =
                Rows::from_fields(&[("mixed", chunks), ("nullable", nullable)])?.into_array();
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
