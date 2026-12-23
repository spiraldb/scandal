//! Encode membership literals using the physical bytes hashed by Parquet writers.

use parquet::basic::{LogicalType, Type as PhysicalType};
use parquet::bloom_filter::Sbbf;
use parquet::data_type::AsBytes;
use parquet::schema::types::ColumnDescriptor;
use vortex_array::scalar::{DecimalValue, PValue, Scalar};

use scandal::plan::FloatOrder;

use super::ParquetBloomStore;

impl ParquetBloomStore {
    /// Pre-encodes every literal in `literals` into its physical Parquet SBBF byte representation
    /// (including both `+0.0` and `-0.0` when `float_order != TotalOrder`) so repeated probes across
    /// windows never re-extract or re-encode `Scalar`s!
    pub(super) fn encode_literals_bytes(
        col_descr: &ColumnDescriptor,
        literals: &[Scalar],
        float_order: FloatOrder,
    ) -> Option<Vec<Vec<u8>>> {
        if literals.is_empty() {
            return None;
        }
        let mut out = Vec::with_capacity(literals.len());
        for lit in literals {
            if lit.is_null() {
                return None;
            }
            let mut collected = false;
            Self::visit_bytes(col_descr, lit, float_order, |bytes| {
                out.push(bytes.to_vec());
                collected = true;
                // Return `false` so `visit_bytes` visits BOTH `+0.0` and `-0.0` on IEEE zero!
                false
            })?;
            if !collected {
                return None;
            }
        }
        Some(out)
    }

    pub(super) fn all_encoded_absent(sbbf: &Sbbf, encoded_literals: &[Vec<u8>]) -> bool {
        if encoded_literals.is_empty() {
            return false;
        }
        !encoded_literals
            .iter()
            .any(|bytes| sbbf.check(bytes.as_slice()))
    }

    pub(super) fn all_literals_absent(
        sbbf: &Sbbf,
        col_descr: &ColumnDescriptor,
        literals: &[Scalar],
        float_order: FloatOrder,
    ) -> bool {
        if literals.is_empty() {
            return false;
        }
        for lit in literals {
            if lit.is_null() {
                return false;
            }
            let Some(might_contain) = Self::probe_scalar(sbbf, col_descr, lit, float_order) else {
                return false;
            };
            if might_contain {
                return false;
            }
        }
        true
    }

    /// Check the same conversion when discovering an offer and when using
    /// a decoded filter. Missing or inexact conversions give no proof.
    pub(super) fn probe_scalar(
        sbbf: &Sbbf,
        col_descr: &ColumnDescriptor,
        scalar: &Scalar,
        float_order: FloatOrder,
    ) -> Option<bool> {
        Self::visit_bytes(col_descr, scalar, float_order, |bytes| sbbf.check(bytes))
    }

    pub(super) fn visit_bytes(
        col_descr: &ColumnDescriptor,
        scalar: &Scalar,
        float_order: FloatOrder,
        mut check: impl FnMut(&[u8]) -> bool,
    ) -> Option<bool> {
        let storage = match scalar.as_extension_opt() {
            Some(ext) => ext.to_storage_scalar(),
            None => scalar.clone(),
        };

        match col_descr.physical_type() {
            PhysicalType::BOOLEAN => {
                let v = storage.as_bool_opt()?.value()?;
                Some(check(v.as_bytes()))
            }
            PhysicalType::INT32 => {
                let phys_i32 = Self::scalar_to_parquet_i32(&storage, col_descr)?;
                Some(check(phys_i32.as_bytes()))
            }
            PhysicalType::INT64 => {
                let phys_i64 = Self::scalar_to_parquet_i64(&storage, col_descr)?;
                Some(check(phys_i64.as_bytes()))
            }
            PhysicalType::FLOAT => {
                let v = Self::scalar_as_f32(&storage)?;
                if v.is_nan() {
                    return None;
                }
                if float_order != FloatOrder::TotalOrder && v == 0.0 {
                    // xxHash64 hashes `+0.0` and `-0.0` differently; check both whenever `-0.0 == +0.0`!
                    Some(check(0.0_f32.as_bytes()) || check((-0.0_f32).as_bytes()))
                } else {
                    Some(check(v.as_bytes()))
                }
            }
            PhysicalType::DOUBLE => {
                let v = Self::scalar_as_f64(&storage)?;
                if v.is_nan() {
                    return None;
                }
                if float_order != FloatOrder::TotalOrder && v == 0.0 {
                    Some(check(0.0_f64.as_bytes()) || check((-0.0_f64).as_bytes()))
                } else {
                    Some(check(v.as_bytes()))
                }
            }
            PhysicalType::BYTE_ARRAY => {
                if let Some(s) = storage.as_utf8_opt() {
                    let val = s.value()?;
                    return Some(check(val.as_bytes()));
                }
                if let Some(b) = storage.as_binary_opt() {
                    let val = b.value()?;
                    return Some(check(val.as_slice()));
                }
                None
            }
            PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                let type_len = usize::try_from(col_descr.type_length()).ok()?;
                if let Some(b) = storage.as_binary_opt() {
                    let val = b.value()?;
                    if val.len() != type_len {
                        return None;
                    }
                    return Some(check(val.as_slice()));
                }
                if storage.dtype().is_fixed_size_list()
                    && let Some(elems) = storage.as_list_opt().and_then(|l| l.elements())
                    && elems.len() == type_len
                {
                    let mut bytes = Vec::with_capacity(type_len);
                    for elem in elems {
                        let PValue::U8(b) = elem.as_primitive_opt()?.pvalue()? else {
                            return None;
                        };
                        bytes.push(b);
                    }
                    return Some(check(bytes.as_slice()));
                }
                if let Some(dec) = storage.as_decimal_opt() {
                    let v = Self::decimal_to_i128(dec.decimal_value()?)?;
                    let bytes = Self::encode_be_decimal(v, type_len)?;
                    return Some(check(bytes.as_slice()));
                }
                None
            }
            PhysicalType::INT96 => None,
        }
    }

    fn scalar_to_parquet_i32(scalar: &Scalar, col_descr: &ColumnDescriptor) -> Option<i32> {
        if let Some(dec) = scalar.as_decimal_opt() {
            let v = Self::decimal_to_i128(dec.decimal_value()?)?;
            return i32::try_from(v).ok();
        }
        let is_unsigned = matches!(
            col_descr.logical_type_ref(),
            Some(LogicalType::Integer(int_ty)) if !int_ty.is_signed
        );
        let pval = scalar.as_primitive_opt()?.pvalue()?;
        if is_unsigned {
            let u: u32 = match pval {
                PValue::U8(v) => u32::from(v),
                PValue::U16(v) => u32::from(v),
                PValue::U32(v) => v,
                PValue::U64(v) => u32::try_from(v).ok()?,
                PValue::I8(v) => u32::try_from(v).ok()?,
                PValue::I16(v) => u32::try_from(v).ok()?,
                PValue::I32(v) => u32::try_from(v).ok()?,
                PValue::I64(v) => u32::try_from(v).ok()?,
                _ => return None,
            };
            Some(i32::from_ne_bytes(u.to_ne_bytes()))
        } else {
            match pval {
                PValue::I8(v) => Some(i32::from(v)),
                PValue::I16(v) => Some(i32::from(v)),
                PValue::I32(v) => Some(v),
                PValue::I64(v) => i32::try_from(v).ok(),
                PValue::U8(v) => Some(i32::from(v)),
                PValue::U16(v) => Some(i32::from(v)),
                PValue::U32(v) => i32::try_from(v).ok(),
                PValue::U64(v) => i32::try_from(v).ok(),
                _ => None,
            }
        }
    }

    fn scalar_to_parquet_i64(scalar: &Scalar, col_descr: &ColumnDescriptor) -> Option<i64> {
        if let Some(dec) = scalar.as_decimal_opt() {
            let v = Self::decimal_to_i128(dec.decimal_value()?)?;
            return i64::try_from(v).ok();
        }
        let is_unsigned = matches!(
            col_descr.logical_type_ref(),
            Some(LogicalType::Integer(int_ty)) if !int_ty.is_signed
        );
        let pval = scalar.as_primitive_opt()?.pvalue()?;
        if is_unsigned {
            // Reinterpret unsigned bits (`u64 -> i64`) so upper-half `u64` values probe SBBF cleanly!
            let u: u64 = match pval {
                PValue::U8(v) => u64::from(v),
                PValue::U16(v) => u64::from(v),
                PValue::U32(v) => u64::from(v),
                PValue::U64(v) => v,
                PValue::I8(v) => u64::try_from(v).ok()?,
                PValue::I16(v) => u64::try_from(v).ok()?,
                PValue::I32(v) => u64::try_from(v).ok()?,
                PValue::I64(v) => u64::try_from(v).ok()?,
                _ => return None,
            };
            Some(i64::from_ne_bytes(u.to_ne_bytes()))
        } else {
            match pval {
                PValue::I8(v) => Some(i64::from(v)),
                PValue::I16(v) => Some(i64::from(v)),
                PValue::I32(v) => Some(i64::from(v)),
                PValue::I64(v) => Some(v),
                PValue::U8(v) => Some(i64::from(v)),
                PValue::U16(v) => Some(i64::from(v)),
                PValue::U32(v) => Some(i64::from(v)),
                PValue::U64(v) => i64::try_from(v).ok(),
                _ => None,
            }
        }
    }

    fn decimal_to_i128(dec: DecimalValue) -> Option<i128> {
        match dec {
            DecimalValue::I8(x) => Some(i128::from(x)),
            DecimalValue::I16(x) => Some(i128::from(x)),
            DecimalValue::I32(x) => Some(i128::from(x)),
            DecimalValue::I64(x) => Some(i128::from(x)),
            DecimalValue::I128(x) => Some(x),
            DecimalValue::I256(_) => None,
        }
    }

    fn encode_be_decimal(val: i128, byte_len: usize) -> Option<Vec<u8>> {
        if byte_len == 0 || byte_len > 16 {
            return None;
        }
        let full = val.to_be_bytes();
        let prefix = &full[..16 - byte_len];
        let sign_byte = if val < 0 { 0xFF_u8 } else { 0x00_u8 };
        if prefix.iter().any(|&b| b != sign_byte) {
            return None;
        }
        Some(full[16 - byte_len..].to_vec())
    }

    fn scalar_as_f32(scalar: &Scalar) -> Option<f32> {
        match scalar.as_primitive_opt()?.pvalue()? {
            PValue::F16(v) => Some(v.to_f32()),
            PValue::F32(v) => Some(v),
            _ => None,
        }
    }

    fn scalar_as_f64(scalar: &Scalar) -> Option<f64> {
        match scalar.as_primitive_opt()?.pvalue()? {
            PValue::F16(v) => Some(f64::from(v.to_f32())),
            PValue::F32(v) => Some(f64::from(v)),
            PValue::F64(v) => Some(v),
            _ => None,
        }
    }
}
