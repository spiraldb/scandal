//! Page byte encoding and conversions between values, arrays and scalars.

use scandal::plan::IntegerSum;
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_err};

use super::super::operation::Answer;
use super::super::{Float, Type, Value};

pub(super) const INDEX: DType = DType::Primitive(PType::U32, Nullability::NonNullable);

/// `None` is the non-nullable ordinal field, stored as `Value::I32`.
pub(super) type Field = Option<Type>;

pub(super) fn dtype(field: Field) -> DType {
    match field {
        None => INDEX,
        Some(Type::I32) => DType::Primitive(PType::I32, Nullability::Nullable),
        Some(Type::F64) => DType::Primitive(PType::F64, Nullability::Nullable),
        Some(Type::Utf8) => DType::Utf8(Nullability::Nullable),
    }
}

pub(super) fn name(column: usize) -> String {
    format!("c{column}")
}

/// One byte of validity, then little-endian bits or a length-prefixed string.
pub(super) fn encode(out: &mut Vec<u8>, value: Option<&Value>) {
    out.push(u8::from(value.is_some()));
    match value {
        None => {}
        Some(Value::I32(x)) => out.extend(x.to_le_bytes()),
        Some(Value::F64(Float(x))) => out.extend(x.to_le_bytes()),
        Some(Value::Utf8(s)) => {
            out.push(u8::try_from(s.len()).expect("short string"));
            out.extend(s.as_bytes());
        }
    }
}

pub(super) fn take<'b>(bytes: &mut &'b [u8], n: usize) -> VortexResult<&'b [u8]> {
    let (head, rest) = bytes
        .split_at_checked(n)
        .ok_or_else(|| vortex_err!("short page"))?;
    *bytes = rest;
    Ok(head)
}

pub(super) fn word<const N: usize>(bytes: &mut &[u8]) -> VortexResult<[u8; N]> {
    take(bytes, N)?
        .try_into()
        .map_err(|_| vortex_err!("short value"))
}

pub(super) fn parse(field: Field, mut bytes: &[u8]) -> VortexResult<Vec<Option<Value>>> {
    let mut cells = Vec::new();
    while let [valid, ..] = *bytes {
        let b = &mut bytes;
        take(b, 1)?;
        cells.push(match (valid, field) {
            (0, _) => None,
            (_, None | Some(Type::I32)) => Some(Value::I32(i32::from_le_bytes(word(b)?))),
            (_, Some(Type::F64)) => Some(Value::F64(Float(f64::from_le_bytes(word(b)?)))),
            (_, Some(Type::Utf8)) => {
                let len = usize::from(take(b, 1)?[0]);
                let text = String::from_utf8(take(b, len)?.to_vec());
                Some(Value::Utf8(text.map_err(|e| vortex_err!("{e}"))?))
            }
        });
    }
    Ok(cells)
}

pub(super) fn array(field: Field, cells: Vec<Option<Value>>) -> ArrayRef {
    let i32s = |v: Option<Value>| match v {
        Some(Value::I32(x)) => Some(x),
        _ => None,
    };
    match field {
        None => PrimitiveArray::from_iter(cells.into_iter().map(|v| i32s(v).unwrap_or(-1) as u32))
            .into_array(),
        Some(Type::I32) => {
            PrimitiveArray::from_option_iter(cells.into_iter().map(i32s)).into_array()
        }
        Some(Type::F64) => PrimitiveArray::from_option_iter(cells.into_iter().map(|v| match v {
            Some(Value::F64(Float(x))) => Some(x),
            _ => None,
        }))
        .into_array(),
        Some(Type::Utf8) => {
            VarBinViewArray::from_iter_nullable_str(cells.into_iter().map(|v| match v {
                Some(Value::Utf8(s)) => Some(s),
                _ => None,
            }))
            .into_array()
        }
    }
}

pub(in super::super) fn scalar(value: &Value) -> Scalar {
    match value {
        Value::I32(x) => Scalar::from(*x),
        Value::F64(Float(x)) => Scalar::from(*x),
        Value::Utf8(s) => Scalar::from(s.as_str()),
    }
}

pub(super) fn value(s: &Scalar) -> Option<Value> {
    if s.is_null() {
        return None;
    }
    Some(match s.dtype() {
        DType::Utf8(_) => Value::Utf8(s.as_utf8().value()?.as_str().to_owned()),
        DType::Primitive(PType::F64, _) => {
            Value::F64(Float(s.as_primitive().typed_value::<f64>()?))
        }
        DType::Primitive(PType::U32, _) => {
            Value::I32(s.as_primitive().typed_value::<u32>()? as i32)
        }
        DType::Primitive(PType::U64, _) => {
            Value::I32(i32::try_from(s.as_primitive().typed_value::<u64>()?).ok()?)
        }
        _ => Value::I32(s.as_primitive().typed_value::<i32>()?),
    })
}

/// Finalized aggregates: counts are u64, integer sums i64, min/max keep the column type.
pub(in super::super) fn answer(s: &Scalar) -> VortexResult<Option<Answer>> {
    if s.is_null() {
        return Ok(None);
    }
    let missing = || vortex_err!("aggregate {s} has no value");
    Ok(Some(match s.dtype() {
        DType::Utf8(_) => Answer::Text(s.as_utf8().value().ok_or_else(missing)?.as_str().into()),
        DType::Primitive(PType::F64, _) => Answer::Float(Float(
            s.as_primitive().typed_value::<f64>().ok_or_else(missing)?,
        )),
        DType::Primitive(..) => Answer::Int(i128::from(
            s.as_primitive().as_::<i64>().ok_or_else(missing)?,
        )),
        DType::Decimal(..) => Answer::Int(IntegerSum::wide_value(s)?.ok_or_else(missing)?),
        other => return Err(vortex_err!("unexpected aggregate type {other}")),
    }))
}
