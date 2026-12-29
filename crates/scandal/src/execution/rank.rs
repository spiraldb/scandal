//! Monotone prefixes suffice for scheduling. A tie is broken by row.
use vortex_array::scalar::{Scalar, ScalarValue};

pub(super) fn encode(value: &Scalar) -> Option<u64> {
    let prefix = |bytes: &[u8]| {
        let mut key = [0; 8];
        let n = bytes.len().min(8);
        key[..n].copy_from_slice(&bytes[..n]);
        u64::from_be_bytes(key)
    };
    const SIGN: u64 = 1 << 63;
    if let Some(ext) = value.as_extension_opt() {
        return encode(&ext.to_storage_scalar());
    }
    Some(match value.value()? {
        ScalarValue::Bool(b) => u64::from(*b),
        ScalarValue::Utf8(s) => prefix(s.as_bytes()),
        ScalarValue::Binary(b) => prefix(b),
        _ if value.dtype().is_decimal() => {
            value.as_decimal().decimal_value()?.cast::<i64>()? as u64 ^ SIGN
        }
        ScalarValue::Primitive(_) if value.dtype().is_unsigned_int() => {
            value.as_primitive().as_::<u64>()?
        }
        ScalarValue::Primitive(_) if value.dtype().is_signed_int() => {
            value.as_primitive().as_::<i64>()? as u64 ^ SIGN
        }
        ScalarValue::Primitive(_) => {
            let bits = value.as_primitive().as_::<f64>()?.to_bits();
            if bits & SIGN == 0 { bits ^ SIGN } else { !bits }
        }
        _ => return None,
    })
}
