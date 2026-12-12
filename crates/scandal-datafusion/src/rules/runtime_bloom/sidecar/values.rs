//! SBBF key encodings must agree between Arrow construction and Vortex probes.
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, StringArray, StringViewArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_schema::DataType;
use parquet::bloom_filter::Sbbf;
use scandal::plan::FloatOrder;
use vortex_array::scalar::{PValue, Scalar};

/// Visit non-null values with one downcast per array. An unsupported
/// representation must disable the zone's filter, even if it has no values.
fn visit<'a, A: Array + 'static, V>(array: &'a dyn Array, push: impl FnMut(V)) -> bool
where
    &'a A: IntoIterator<Item = Option<V>>,
{
    let Some(typed) = array.as_any().downcast_ref::<A>() else {
        return false;
    };
    typed.into_iter().flatten().for_each(push);
    true
}

pub(super) fn populate_sbbf_from_arrow(arr: &dyn Array, sbbf: &mut Sbbf) -> bool {
    match arr.data_type() {
        DataType::Boolean => visit::<BooleanArray, _>(arr, |v| sbbf.insert(&v)),
        DataType::Int8 => visit::<Int8Array, _>(arr, |v| sbbf.insert(&i32::from(v))),
        DataType::Int16 => visit::<Int16Array, _>(arr, |v| sbbf.insert(&i32::from(v))),
        DataType::Int32 => visit::<Int32Array, _>(arr, |v| sbbf.insert(&v)),
        DataType::Int64 => visit::<Int64Array, _>(arr, |v| sbbf.insert(&v)),
        DataType::UInt8 => visit::<UInt8Array, _>(arr, |v| sbbf.insert(&i32::from(v))),
        DataType::UInt16 => visit::<UInt16Array, _>(arr, |v| sbbf.insert(&i32::from(v))),
        DataType::UInt32 => {
            visit::<UInt32Array, _>(arr, |v| sbbf.insert(&i32::from_ne_bytes(v.to_ne_bytes())))
        }
        DataType::UInt64 => {
            visit::<UInt64Array, _>(arr, |v| sbbf.insert(&i64::from_ne_bytes(v.to_ne_bytes())))
        }
        DataType::Float32 => visit::<Float32Array, _>(arr, |v| {
            if !v.is_nan() {
                sbbf.insert(&v)
            }
        }),
        DataType::Float64 => visit::<Float64Array, _>(arr, |v| {
            if !v.is_nan() {
                sbbf.insert(&v)
            }
        }),
        DataType::Utf8 => visit::<StringArray, _>(arr, |v| sbbf.insert(v.as_bytes())),
        DataType::LargeUtf8 => visit::<LargeStringArray, _>(arr, |v| sbbf.insert(v.as_bytes())),
        DataType::Utf8View => visit::<StringViewArray, _>(arr, |v| sbbf.insert(v.as_bytes())),
        DataType::Binary => visit::<BinaryArray, _>(arr, |v| sbbf.insert(v)),
        DataType::LargeBinary => visit::<LargeBinaryArray, _>(arr, |v| sbbf.insert(v)),
        DataType::BinaryView => visit::<BinaryViewArray, _>(arr, |v| sbbf.insert(v)),
        DataType::FixedSizeBinary(_) => visit::<FixedSizeBinaryArray, _>(arr, |v| sbbf.insert(v)),
        _ => false,
    }
}

pub(super) fn all_vortex_scalars_absent(
    sbbf: &Sbbf,
    literals: &[Scalar],
    float_order: FloatOrder,
) -> bool {
    if literals.is_empty() {
        return false;
    }
    for lit_sc in literals {
        if lit_sc.is_null() {
            return false;
        }
        let Some(might_contain) = probe_vortex_scalar(sbbf, lit_sc, float_order) else {
            return false;
        };
        if might_contain {
            return false;
        }
    }
    true
}

fn probe_vortex_scalar(sbbf: &Sbbf, scalar: &Scalar, float_order: FloatOrder) -> Option<bool> {
    let storage = match scalar.as_extension_opt() {
        Some(ext) => ext.to_storage_scalar(),
        None => scalar.clone(),
    };
    if let Some(b) = storage.as_bool_opt() {
        let v = b.value()?;
        return Some(sbbf.check(&v));
    }
    if let Some(p) = storage.as_primitive_opt() {
        return match p.pvalue()? {
            PValue::I8(v) => Some(sbbf.check(&i32::from(v))),
            PValue::I16(v) => Some(sbbf.check(&i32::from(v))),
            PValue::I32(v) => Some(sbbf.check(&v)),
            PValue::I64(v) => Some(sbbf.check(&v)),
            PValue::U8(v) => {
                let u = u32::from(v);
                Some(sbbf.check(&i32::from_ne_bytes(u.to_ne_bytes())))
            }
            PValue::U16(v) => {
                let u = u32::from(v);
                Some(sbbf.check(&i32::from_ne_bytes(u.to_ne_bytes())))
            }
            PValue::U32(v) => Some(sbbf.check(&i32::from_ne_bytes(v.to_ne_bytes()))),
            PValue::U64(v) => Some(sbbf.check(&i64::from_ne_bytes(v.to_ne_bytes()))),
            PValue::F16(_) => None,
            PValue::F32(v) => {
                if v.is_nan() {
                    return None;
                }
                if float_order != FloatOrder::TotalOrder && v == 0.0 {
                    Some(sbbf.check(&0.0_f32) || sbbf.check(&(-0.0_f32)))
                } else {
                    Some(sbbf.check(&v))
                }
            }
            PValue::F64(v) => {
                if v.is_nan() {
                    return None;
                }
                if float_order != FloatOrder::TotalOrder && v == 0.0 {
                    Some(sbbf.check(&0.0_f64) || sbbf.check(&(-0.0_f64)))
                } else {
                    Some(sbbf.check(&v))
                }
            }
        };
    }
    if let Some(u) = storage.as_utf8_opt() {
        let val = u.value()?;
        return Some(sbbf.check(val.as_bytes()));
    }
    if let Some(b) = storage.as_binary_opt() {
        let val = b.value()?;
        return Some(sbbf.check(val.as_slice()));
    }
    if let Some(bytes) = extract_fixed_u8_list_bytes(&storage) {
        return Some(sbbf.check(bytes.as_slice()));
    }
    None
}

fn extract_fixed_u8_list_bytes(storage: &Scalar) -> Option<Vec<u8>> {
    if !storage.dtype().is_fixed_size_list() {
        return None;
    }
    let elems = storage.as_list_opt()?.elements()?;
    let mut bytes = Vec::with_capacity(elems.len());
    for elem in elems {
        let PValue::U8(b) = elem.as_primitive_opt()?.pvalue()? else {
            return None;
        };
        bytes.push(b);
    }
    Some(bytes)
}
