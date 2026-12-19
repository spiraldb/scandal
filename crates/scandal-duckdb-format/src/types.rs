//! DuckDB `LogicalType`, `CompressionType`, `BaseStatistics`, and Vortex `DType` / `ZoneStats` mapping.

use std::sync::Arc;

use vortex_array::dtype::extension::ExtDType;
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_temporal::datetime::{Date, Time, TimeUnit, Timestamp, TimestampOptions};

use scandal::compile::ZoneStats;

use super::deser::{BinaryDeserializer, MESSAGE_TERMINATOR_FIELD_ID, MetaReadError, MetaResult};

/// DuckDB `CompressionType` (`duckdb/common/enums/compression_type.hpp`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum DuckDbCompression {
    Auto,
    Uncompressed,
    Constant,
    Rle,
    Dictionary,
    PforDelta,
    BitPacking,
    Fsst,
    Chimp,
    Patas,
    Alp,
    AlpRd,
    Zstd,
    Roaring,
    Empty,
    DictFsst,
}

impl DuckDbCompression {
    /// Decodes a `u8` compression code from DuckDB metadata.
    pub fn from_u8(code: u8) -> VortexResult<Self> {
        Ok(match code {
            0 => Self::Auto,
            1 => Self::Uncompressed,
            2 => Self::Constant,
            3 => Self::Rle,
            4 => Self::Dictionary,
            5 => Self::PforDelta,
            6 => Self::BitPacking,
            7 => Self::Fsst,
            8 => Self::Chimp,
            9 => Self::Patas,
            10 => Self::Alp,
            11 => Self::AlpRd,
            12 => Self::Zstd,
            13 => Self::Roaring,
            14 => Self::Empty,
            15 => Self::DictFsst,
            other => vortex_bail!("Unknown DuckDB CompressionType code {other}"),
        })
    }
}

/// DuckDB `LogicalType` supported on persistent tables.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DuckDbType {
    Boolean,
    TinyInt,
    SmallInt,
    Integer,
    BigInt,
    HugeInt,
    UTinyInt,
    USmallInt,
    UInteger,
    UBigInt,
    UHugeInt,
    Float,
    Double,
    Decimal { width: u8, scale: u8 },
    Date,
    Time,
    TimeNs,
    TimestampSec,
    TimestampMs,
    TimestampUs,
    TimestampNs,
    TimestampTz,
    Varchar,
    Blob,
    Uuid,
    Validity,
}

impl DuckDbType {
    /// Physical storage byte width for fixed-size types (`None` for variable-width `Varchar`/`Blob` and bit-packed `Validity`).
    #[inline]
    #[must_use]
    pub const fn fixed_byte_width(&self) -> Option<usize> {
        match self {
            Self::Boolean | Self::TinyInt | Self::UTinyInt => Some(1),
            Self::SmallInt | Self::USmallInt => Some(2),
            Self::Integer | Self::UInteger | Self::Date | Self::Float => Some(4),
            Self::BigInt
            | Self::UBigInt
            | Self::Time
            | Self::TimeNs
            | Self::TimestampSec
            | Self::TimestampMs
            | Self::TimestampUs
            | Self::TimestampNs
            | Self::TimestampTz
            | Self::Double => Some(8),
            Self::HugeInt | Self::UHugeInt | Self::Uuid => Some(16),
            Self::Decimal { width, .. } => Some(Self::decimal_physical_bytes(*width)),
            Self::Varchar | Self::Blob | Self::Validity => None,
        }
    }

    /// Physical integer width (`2`, `4`, `8`, or `16` bytes) used by DuckDB for `DECIMAL(width, scale)`.
    #[inline]
    #[must_use]
    pub const fn decimal_physical_bytes(width: u8) -> usize {
        if width <= 4 {
            2
        } else if width <= 9 {
            4
        } else if width <= 18 {
            8
        } else {
            16
        }
    }

    /// Maps this `DuckDbType` to its canonical Vortex [`DType`].
    pub fn to_vortex_dtype(&self, nullability: Nullability) -> VortexResult<DType> {
        Ok(match self {
            Self::Boolean => DType::Bool(nullability),
            Self::TinyInt => DType::Primitive(PType::I8, nullability),
            Self::SmallInt => DType::Primitive(PType::I16, nullability),
            Self::Integer => DType::Primitive(PType::I32, nullability),
            Self::BigInt => DType::Primitive(PType::I64, nullability),
            Self::UTinyInt => DType::Primitive(PType::U8, nullability),
            Self::USmallInt => DType::Primitive(PType::U16, nullability),
            Self::UInteger => DType::Primitive(PType::U32, nullability),
            Self::UBigInt => DType::Primitive(PType::U64, nullability),
            Self::Float => DType::Primitive(PType::F32, nullability),
            Self::Double => DType::Primitive(PType::F64, nullability),
            Self::Decimal { width, scale } => {
                let s = i8::try_from(*scale)
                    .map_err(|e| vortex_err!("Invalid DECIMAL scale {scale}: {e}"))?;
                DType::Decimal(DecimalDType::try_new(*width, s)?, nullability)
            }
            Self::HugeInt => DType::Decimal(DecimalDType::try_new(38, 0)?, nullability),
            Self::Date => {
                DType::Extension(ExtDType::<Date>::try_new(TimeUnit::Days, nullability)?.erased())
            }
            Self::Time => DType::Extension(
                ExtDType::<Time>::try_new(TimeUnit::Microseconds, nullability)?.erased(),
            ),
            Self::TimeNs => DType::Extension(
                ExtDType::<Time>::try_new(TimeUnit::Nanoseconds, nullability)?.erased(),
            ),
            Self::TimestampSec => DType::Extension(
                ExtDType::<Timestamp>::try_new(
                    TimestampOptions {
                        unit: TimeUnit::Seconds,
                        tz: None,
                    },
                    nullability,
                )?
                .erased(),
            ),
            Self::TimestampMs => DType::Extension(
                ExtDType::<Timestamp>::try_new(
                    TimestampOptions {
                        unit: TimeUnit::Milliseconds,
                        tz: None,
                    },
                    nullability,
                )?
                .erased(),
            ),
            Self::TimestampUs => DType::Extension(
                ExtDType::<Timestamp>::try_new(
                    TimestampOptions {
                        unit: TimeUnit::Microseconds,
                        tz: None,
                    },
                    nullability,
                )?
                .erased(),
            ),
            Self::TimestampNs => DType::Extension(
                ExtDType::<Timestamp>::try_new(
                    TimestampOptions {
                        unit: TimeUnit::Nanoseconds,
                        tz: None,
                    },
                    nullability,
                )?
                .erased(),
            ),
            Self::TimestampTz => DType::Extension(
                ExtDType::<Timestamp>::try_new(
                    TimestampOptions {
                        unit: TimeUnit::Microseconds,
                        tz: Some(Arc::from("UTC")),
                    },
                    nullability,
                )?
                .erased(),
            ),
            Self::Varchar => DType::Utf8(nullability),
            Self::Blob | Self::Uuid | Self::UHugeInt => DType::Binary(nullability),
            Self::Validity => DType::Bool(Nullability::NonNullable),
        })
    }

    /// Deserializes a `LogicalType` object from `de` (`src/common/types.cpp:1443`).
    pub fn deserialize(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<Self> {
        de.expect_field(100, "id")?;
        let id = de.read_u8()?;
        let mut dec_width = 18u8;
        let mut dec_scale = 0u8;

        if de.try_consume_field(101)? && de.read_bool()? {
            de.expect_field(100, "type_info.type")?;
            let info_type = de.read_u8()?;
            while de.peek_field()? < 200 && de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                match de.next_field()? {
                    101 => {
                        let _alias = de.read_string()?;
                    }
                    102 => {
                        let n = de.read_list_len()?;
                        for _ in 0..n {
                            skip_duckdb_value(de)?;
                        }
                    }
                    103 => {
                        if de.read_bool()? {
                            skip_extension_type_info(de)?;
                        }
                    }
                    other => {
                        return Err(MetaReadError::Corrupt(vortex_err!(
                            "Unexpected LogicalTypeInfo base field {other}"
                        )));
                    }
                }
            }
            match info_type {
                0 | 1 => {} // INVALID / GENERIC
                2 => {
                    // DECIMAL_TYPE_INFO
                    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                        match de.next_field()? {
                            200 => dec_width = de.read_u8()?,
                            201 => dec_scale = de.read_u8()?,
                            other => {
                                return Err(MetaReadError::Corrupt(vortex_err!(
                                    "Unexpected DecimalTypeInfo field {other}"
                                )));
                            }
                        }
                    }
                }
                3 => {
                    // STRING_TYPE_INFO (collation)
                    if de.try_consume_field(200)? {
                        let _collation = de.read_string()?;
                    }
                }
                other => {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unsupported DuckDB LogicalTypeInfoType {other}"
                    )));
                }
            }
            de.end_object()?;
        }
        de.end_object()?;

        Ok(match id {
            10 => Self::Boolean,
            11 => Self::TinyInt,
            12 => Self::SmallInt,
            13 => Self::Integer,
            14 => Self::BigInt,
            15 => Self::Date,
            16 => Self::Time,
            17 => Self::TimestampSec,
            18 => Self::TimestampMs,
            19 => Self::TimestampUs,
            20 => Self::TimestampNs,
            21 => Self::Decimal {
                width: dec_width,
                scale: dec_scale,
            },
            22 => Self::Float,
            23 => Self::Double,
            24 | 25 => Self::Varchar,
            26 => Self::Blob,
            28 => Self::UTinyInt,
            29 => Self::USmallInt,
            30 => Self::UInteger,
            31 => Self::UBigInt,
            32 => Self::TimestampTz,
            35 => Self::TimeNs,
            49 => Self::UHugeInt,
            50 => Self::HugeInt,
            53 => Self::Validity,
            54 => Self::Uuid,
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unsupported DuckDB LogicalTypeId {other}"
                )));
            }
        })
    }
}

/// Raw segment-level or column-level statistics decoded from DuckDB `BaseStatistics`.
#[derive(Clone, Debug, PartialEq)]
pub struct DuckDbStats {
    pub has_null: bool,
    pub has_no_null: bool,
    pub distinct_count: u64,
    pub min_val: Option<DuckDbStatValue>,
    pub max_val: Option<DuckDbStatValue>,
    pub min_is_exact: bool,
    pub max_is_exact: bool,
    pub max_string_length: Option<u32>,
}

/// Typed min/max value carried in [`DuckDbStats`].
#[derive(Clone, Debug, PartialEq)]
pub enum DuckDbStatValue {
    Bool(bool),
    I8(i8),
    I16(i16),
    I32(i32),
    I64(i64),
    I128(i128),
    U8(u8),
    U16(u16),
    U32(u32),
    U64(u64),
    U128(u128),
    F32(f32),
    F64(f64),
    Bytes(Vec<u8>),
}

impl DuckDbStatValue {
    /// Converts this DuckDB stat value into a nullable Vortex [`Scalar`] matching `vortex_dtype.as_nullable()`
    /// (`None` on invalid UTF-8 or NaN).
    pub fn to_vortex_scalar(&self, vortex_dtype: &DType) -> Option<Scalar> {
        self.to_vortex_scalar_exact(&vortex_dtype.as_nullable())
    }

    fn to_vortex_scalar_exact(&self, target_dtype: &DType) -> Option<Scalar> {
        let nullability = target_dtype.nullability();
        if let DType::Extension(ext) = target_dtype {
            let storage = self.to_vortex_scalar_exact(ext.storage_dtype())?;
            return (storage.dtype() == ext.storage_dtype())
                .then(|| Scalar::extension_ref(ext.clone(), storage));
        }
        if let DType::Decimal(dec_dt, _) = target_dtype {
            let v128 = match self {
                Self::I16(v) => i128::from(*v),
                Self::I32(v) => i128::from(*v),
                Self::I64(v) => i128::from(*v),
                Self::I128(v) => *v,
                _ => return None,
            };
            let dv = match dec_dt.precision() {
                0..=2 => DecimalValue::I8(i8::try_from(v128).ok()?),
                3..=4 => DecimalValue::I16(i16::try_from(v128).ok()?),
                5..=9 => DecimalValue::I32(i32::try_from(v128).ok()?),
                10..=18 => DecimalValue::I64(i64::try_from(v128).ok()?),
                _ => DecimalValue::I128(v128),
            };
            return Some(Scalar::decimal(dv, *dec_dt, nullability));
        }

        match self {
            Self::Bool(v) => Some(Scalar::bool(*v, nullability)),
            Self::I8(v) => Some(Scalar::primitive(*v, nullability)),
            Self::I16(v) => Some(Scalar::primitive(*v, nullability)),
            Self::I32(v) => Some(Scalar::primitive(*v, nullability)),
            Self::I64(v) => Some(Scalar::primitive(*v, nullability)),
            Self::U8(v) => Some(Scalar::primitive(*v, nullability)),
            Self::U16(v) => Some(Scalar::primitive(*v, nullability)),
            Self::U32(v) => Some(Scalar::primitive(*v, nullability)),
            Self::U64(v) => Some(Scalar::primitive(*v, nullability)),
            Self::F32(v) if !v.is_nan() => Some(Scalar::primitive(*v, nullability)),
            Self::F64(v) if !v.is_nan() => Some(Scalar::primitive(*v, nullability)),
            Self::I128(v) if target_dtype.as_nonnullable().is_binary() => {
                // DuckDB stores UUIDs as signed `hugeint_t` with sign bit flipped for ordered
                // comparisons; unflipping and encoding big-endian matches `decode_fixed_16_binary`
                // and preserves lexicographic byte ordering.
                let unflipped = u128::from_ne_bytes(v.to_ne_bytes()) ^ (1u128 << 127);
                Some(Scalar::binary(
                    unflipped.to_be_bytes().to_vec(),
                    nullability,
                ))
            }
            Self::Bytes(b) => {
                if target_dtype.as_nonnullable().is_utf8() {
                    let s = std::str::from_utf8(b).ok()?;
                    Some(Scalar::utf8(s, nullability))
                } else {
                    Some(Scalar::binary(b.clone(), nullability))
                }
            }
            _ => None,
        }
    }
}

impl DuckDbStats {
    /// Deserializes `BaseStatistics` (`src/storage/statistics/base_statistics.cpp:428`) for `col_type`.
    pub fn deserialize(
        de: &mut BinaryDeserializer<'_, '_>,
        col_type: &DuckDbType,
    ) -> MetaResult<Self> {
        de.expect_field(100, "has_null")?;
        let has_null = de.read_bool()?;
        de.expect_field(101, "has_no_null")?;
        let has_no_null = de.read_bool()?;
        de.expect_field(102, "distinct_count")?;
        let distinct_count = de.read_u64()?;

        let mut stats = Self {
            has_null,
            has_no_null,
            distinct_count,
            min_val: None,
            max_val: None,
            min_is_exact: true,
            max_is_exact: true,
            max_string_length: None,
        };

        de.expect_field(103, "type_stats")?;
        match col_type {
            DuckDbType::Validity => {
                if de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                    let fid = de.next_field()?;
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unexpected field {fid} in VALIDITY type_stats"
                    )));
                }
            }
            DuckDbType::Varchar | DuckDbType::Blob => {
                deserialize_string_stats(de, &mut stats)?;
            }
            _ => {
                deserialize_numeric_stats(de, col_type, &mut stats)?;
            }
        }
        de.end_object()?; // end type_stats
        de.end_object()?; // end BaseStatistics
        Ok(stats)
    }

    /// Merges all segment `DuckDbStats` for a column within a row group (plus optional `validity_segments`)
    /// into a hardened Scandal [`ZoneStats`] (`±0.0` widened, `NaN` rejected, truncated string upper bounds incremented!).
    #[must_use]
    pub fn merge_row_group_zone_stats(
        data_segments: &[Self],
        validity_segments: &[Self],
        row_count: u64,
        vortex_dtype: &DType,
        has_deletes: bool,
    ) -> Option<ZoneStats> {
        if data_segments.is_empty() || row_count == 0 {
            return None;
        }
        let any_null = if validity_segments.is_empty() {
            data_segments.iter().any(|s| s.has_null)
        } else {
            validity_segments.iter().any(|s| s.has_null) || data_segments.iter().any(|s| s.has_null)
        };
        let any_valid = data_segments.iter().any(|s| s.has_no_null)
            || validity_segments.iter().any(|s| s.has_no_null);

        let null_count = if has_deletes {
            if !any_null { Some(0) } else { None }
        } else if !any_null {
            Some(0)
        } else if !any_valid {
            Some(row_count)
        } else {
            None
        };

        if !any_valid {
            // An all-null RowGroup contains 0 NaNs even on float columns!
            return Some(ZoneStats {
                min: None,
                max: None,
                null_count,
                nan_count: Some(0),
                is_exact: !has_deletes,
            });
        }

        let mut min_sc: Option<Scalar> = None;
        let mut max_sc: Option<Scalar> = None;
        let mut max_unbounded = false;
        let mut exact = !has_deletes;

        for seg in data_segments {
            let seg_has_valid = seg.has_no_null;
            if !seg_has_valid {
                continue;
            }
            if !seg.min_is_exact || !seg.max_is_exact {
                exact = false;
            }
            let Some(lo_raw) = seg.min_val.as_ref() else {
                return Some(ZoneStats {
                    min: None,
                    max: None,
                    null_count,
                    nan_count: (!vortex_dtype.is_float()).then_some(0),
                    is_exact: false,
                });
            };
            let Some(hi_raw) = seg.max_val.as_ref() else {
                return Some(ZoneStats {
                    min: None,
                    max: None,
                    null_count,
                    nan_count: (!vortex_dtype.is_float()).then_some(0),
                    is_exact: false,
                });
            };

            // In DuckDB `NumericStats`, `NaN` orders above `+Inf`, so any segment containing at
            // least one `NaN` has `NaN` in `max_val` (or `min_val` if all-NaN), which
            // `to_vortex_scalar` rejects by returning `None`. Suppressing `min`/`max` and leaving
            // `nan_count = None` keeps `FloatOrder::Ieee754` and `FloatOrder::Canonical` pruning sound!
            let seg_lo_opt = if !seg.min_is_exact
                && let DuckDbStatValue::Bytes(prefix) = lo_raw
            {
                truncated_utf8_or_binary_lower_bound(prefix, vortex_dtype)
            } else {
                lo_raw.to_vortex_scalar(vortex_dtype)
            };
            let Some(seg_lo) = seg_lo_opt else {
                return Some(ZoneStats {
                    min: None,
                    max: None,
                    null_count,
                    nan_count: (!vortex_dtype.is_float()).then_some(0),
                    is_exact: false,
                });
            };
            min_sc = Some(match min_sc {
                None => seg_lo,
                Some(cur) => {
                    if seg_lo < cur {
                        seg_lo
                    } else {
                        cur
                    }
                }
            });

            if !max_unbounded {
                let seg_hi_opt = if !seg.max_is_exact
                    && let DuckDbStatValue::Bytes(prefix) = hi_raw
                {
                    // Truncated DuckDB 8B/12B string upper bound: increment byte prefix (`"abc" -> "abd"`)
                    // so `max` is a strictly sound upper bound for Scandal's `ZoneStats`!
                    increment_utf8_or_binary_upper_bound(prefix, vortex_dtype)
                } else {
                    hi_raw.to_vortex_scalar(vortex_dtype)
                };

                match seg_hi_opt {
                    Some(seg_hi) => {
                        max_sc = Some(match max_sc {
                            None => seg_hi,
                            Some(cur) => {
                                if seg_hi > cur {
                                    seg_hi
                                } else {
                                    cur
                                }
                            }
                        });
                    }
                    None if vortex_dtype.is_float() => {
                        // `hi_raw` was `NaN`: suppress both `min` and `max` and leave `nan_count: None`.
                        return Some(ZoneStats {
                            min: None,
                            max: None,
                            null_count,
                            nan_count: None,
                            is_exact: false,
                        });
                    }
                    None => {
                        max_unbounded = true;
                        max_sc = None;
                        exact = false;
                    }
                }
            }
        }

        // Every valid segment had present, non-`NaN` `min_val` and `max_val`. Because DuckDB orders
        // `NaN > +Inf` in `NumericStats`, zero valid segments contained `NaN` -> `nan_count = Some(0)`!
        let nan_count = Some(0);
        let widened_min = min_sc.as_ref().map(ZoneStats::widen_min_zero);
        let widened_max = (!max_unbounded)
            .then_some(max_sc.as_ref())
            .flatten()
            .map(ZoneStats::widen_max_zero);
        if vortex_dtype.is_float()
            && (widened_min != min_sc || (!max_unbounded && widened_max != max_sc))
        {
            exact = false;
        }

        Some(ZoneStats {
            min: widened_min,
            max: widened_max,
            null_count,
            nan_count,
            is_exact: exact,
        })
    }
}

fn truncated_utf8_or_binary_lower_bound(prefix: &[u8], vortex_dtype: &DType) -> Option<Scalar> {
    if vortex_dtype.as_nonnullable().is_utf8() {
        let s = match std::str::from_utf8(prefix) {
            Ok(valid) => valid,
            Err(e) => std::str::from_utf8(&prefix[..e.valid_up_to()]).ok()?,
        };
        Some(Scalar::utf8(s, Nullability::Nullable))
    } else {
        Some(Scalar::binary(prefix.to_vec(), Nullability::Nullable))
    }
}

fn increment_utf8_or_binary_upper_bound(prefix: &[u8], vortex_dtype: &DType) -> Option<Scalar> {
    if vortex_dtype.as_nonnullable().is_utf8() {
        // Walk backwards over valid UTF-8 chars (trimming any trailing split multi-byte char first)
        // to find an incrementable scalar codepoint (`valid_prefix_inc > valid_prefix || tail`).
        let s = match std::str::from_utf8(prefix) {
            Ok(valid) => valid,
            Err(e) => std::str::from_utf8(&prefix[..e.valid_up_to()]).ok()?,
        };
        let mut chars: Vec<char> = s.chars().collect();
        while let Some(last) = chars.pop() {
            let code = u32::from(last);
            let next_char = if code < 0xD7FF {
                char::from_u32(code + 1)
            } else if code == 0xD7FF {
                char::from_u32(0xE000)
            } else if code < 0x10FFFF {
                char::from_u32(code + 1)
            } else {
                None
            };
            if let Some(nc) = next_char {
                chars.push(nc);
                let out: String = chars.into_iter().collect();
                return Some(Scalar::utf8(out, Nullability::Nullable));
            }
        }
        None
    } else {
        let mut b = prefix.to_vec();
        while let Some(last) = b.pop() {
            if last < 0xFF {
                b.push(last + 1);
                return Some(Scalar::binary(b, Nullability::Nullable));
            }
        }
        None
    }
}

fn deserialize_numeric_stats(
    de: &mut BinaryDeserializer<'_, '_>,
    col_type: &DuckDbType,
    out: &mut DuckDbStats,
) -> MetaResult<()> {
    if de.peek_field()? == MESSAGE_TERMINATOR_FIELD_ID {
        return Ok(());
    }
    de.expect_field(200, "min")?;
    out.min_val = deserialize_numeric_stat_value(de, col_type)?;
    de.expect_field(201, "max")?;
    out.max_val = deserialize_numeric_stat_value(de, col_type)?;
    Ok(())
}

fn deserialize_numeric_stat_value(
    de: &mut BinaryDeserializer<'_, '_>,
    col_type: &DuckDbType,
) -> MetaResult<Option<DuckDbStatValue>> {
    de.expect_field(100, "has_value")?;
    let has_value = de.read_bool()?;
    if !has_value {
        de.end_object()?;
        return Ok(None);
    }
    de.expect_field(101, "value")?;
    let val = match col_type {
        DuckDbType::Boolean => DuckDbStatValue::Bool(de.read_bool()?),
        DuckDbType::TinyInt => DuckDbStatValue::I8(de.read_i8()?),
        DuckDbType::SmallInt => DuckDbStatValue::I16(de.read_i16()?),
        DuckDbType::Integer | DuckDbType::Date => DuckDbStatValue::I32(de.read_i32()?),
        DuckDbType::BigInt
        | DuckDbType::Time
        | DuckDbType::TimeNs
        | DuckDbType::TimestampSec
        | DuckDbType::TimestampMs
        | DuckDbType::TimestampUs
        | DuckDbType::TimestampNs
        | DuckDbType::TimestampTz => DuckDbStatValue::I64(de.read_i64()?),
        DuckDbType::HugeInt | DuckDbType::Uuid => DuckDbStatValue::I128(de.read_i128()?),
        DuckDbType::UTinyInt => DuckDbStatValue::U8(de.read_u8()?),
        DuckDbType::USmallInt => DuckDbStatValue::U16(de.read_u16()?),
        DuckDbType::UInteger => DuckDbStatValue::U32(de.read_u32()?),
        DuckDbType::UBigInt => DuckDbStatValue::U64(de.read_u64()?),
        DuckDbType::UHugeInt => DuckDbStatValue::U128(de.read_u128()?),
        DuckDbType::Float => DuckDbStatValue::F32(de.read_f32()?),
        DuckDbType::Double => DuckDbStatValue::F64(de.read_f64()?),
        DuckDbType::Decimal { width, .. } => match DuckDbType::decimal_physical_bytes(*width) {
            2 => DuckDbStatValue::I16(de.read_i16()?),
            4 => DuckDbStatValue::I32(de.read_i32()?),
            8 => DuckDbStatValue::I64(de.read_i64()?),
            _ => DuckDbStatValue::I128(de.read_i128()?),
        },
        DuckDbType::Varchar | DuckDbType::Blob | DuckDbType::Validity => {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "Unexpected non-numeric type {col_type:?} in NumericStats"
            )));
        }
    };
    de.end_object()?;
    Ok(Some(val))
}

fn deserialize_string_stats(
    de: &mut BinaryDeserializer<'_, '_>,
    out: &mut DuckDbStats,
) -> MetaResult<()> {
    // Legacy v1.5.2 format writes fields 200..=204 (`8B` min, `8B` max, `has_unicode`, `has_max_string_length`, `max_string_length`).
    // Newer v2.0.0 format writes optional `204`, optional `205` (`24B` min_max), `206` (`packed_field`), optional `207`.
    if de.try_consume_field(200)? {
        let min_raw = de.read_bytes()?;
        de.expect_field(201, "max")?;
        let max_raw = de.read_bytes()?;
        de.expect_field(202, "has_unicode")?;
        let _has_unicode = de.read_bool()?;
        de.expect_field(203, "has_max_string_length")?;
        let has_max_len = de.read_bool()?;
        de.expect_field(204, "max_string_length")?;
        let max_len = de.read_u32()?;
        if has_max_len {
            out.max_string_length = Some(max_len);
        }
        if min_raw.len() == 8 && max_raw.len() == 8 {
            if min_raw > max_raw {
                // EMPTY_STATS (`0xFF..` > `0x00..`)
                out.min_val = None;
                out.max_val = None;
            } else if min_raw.iter().all(|&b| b == 0) && max_raw.iter().all(|&b| b == 0xFF) {
                // NO_STATS
                out.min_val = None;
                out.max_val = None;
                out.min_is_exact = false;
                out.max_is_exact = false;
            } else {
                let trim_trailing_nul = |b: &[u8]| -> Vec<u8> {
                    let mut end = b.len();
                    while end > 0 && b[end - 1] == 0 {
                        end -= 1;
                    }
                    b[..end].to_vec()
                };
                let is_exact = has_max_len
                    && max_len <= 8
                    && (max_len == 0
                        || (min_raw[max_len as usize - 1] != 0
                            && max_raw[max_len as usize - 1] != 0));
                out.min_val = Some(DuckDbStatValue::Bytes(trim_trailing_nul(&min_raw)));
                out.max_val = Some(DuckDbStatValue::Bytes(trim_trailing_nul(&max_raw)));
                out.min_is_exact = is_exact;
                out.max_is_exact = is_exact;
            }
        }
        return Ok(());
    }

    // V2.0 packed string stats
    if de.try_consume_field(204)? {
        let max_len = de.read_u32()?;
        if max_len != u32::MAX {
            out.max_string_length = Some(max_len);
        }
    }
    let min_max_blob = if de.try_consume_field(205)? {
        Some(de.read_bytes()?)
    } else {
        None
    };
    de.expect_field(206, "packed_field")?;
    let packed = de.read_u32()?;
    if de.try_consume_field(207)? {
        let _total_len = de.read_u64()?;
    }
    if let Some(blob) = min_max_blob
        && blob.len() == 24
    {
        let min_len = ((packed >> 3) & 0xF) as usize;
        let max_len = ((packed >> 7) & 0xF) as usize;
        if min_len <= 12 && max_len <= 12 {
            out.min_val = Some(DuckDbStatValue::Bytes(blob[..min_len].to_vec()));
            out.max_val = Some(DuckDbStatValue::Bytes(blob[12..12 + max_len].to_vec()));
            out.min_is_exact = (packed & (1 << 1)) != 0;
            out.max_is_exact = (packed & (1 << 2)) != 0;
        }
    }
    Ok(())
}

/// Skips a serialized `ExtensionTypeInfo` object (`100: modifiers`, `101: properties`).
pub(crate) fn skip_extension_type_info(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<()> {
    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
        match de.next_field()? {
            100 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    // LogicalTypeModifier: 100 value, 101 label
                    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                        match de.next_field()? {
                            100 => skip_duckdb_value(de)?,
                            101 => de.skip_bytes_blob()?,
                            other => {
                                return Err(MetaReadError::Corrupt(vortex_err!(
                                    "Unexpected LogicalTypeModifier field {other}"
                                )));
                            }
                        }
                    }
                    de.end_object()?;
                }
            }
            101 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                        match de.next_field()? {
                            0 => de.skip_bytes_blob()?,
                            1 => skip_duckdb_value(de)?,
                            other => {
                                return Err(MetaReadError::Corrupt(vortex_err!(
                                    "Unexpected ExtensionTypeInfo map field {other}"
                                )));
                            }
                        }
                    }
                    de.end_object()?;
                }
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected ExtensionTypeInfo field {other}"
                )));
            }
        }
    }
    de.end_object()
}

/// Skips a serialized DuckDB `Value` object (`100: LogicalType`, `101: is_null`, `102: value`).
pub(crate) fn skip_duckdb_value(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<()> {
    let mut ty: Option<DuckDbType> = None;
    if de.try_consume_field(100)? {
        ty = Some(DuckDbType::deserialize(de)?);
    }
    de.expect_field(101, "Value.is_null")?;
    let is_null = de.read_bool()?;
    if !is_null && de.try_consume_field(102)? {
        match ty {
            Some(DuckDbType::Boolean) => {
                let _ = de.read_bool()?;
            }
            Some(DuckDbType::Float) => {
                let _ = de.read_f32()?;
            }
            Some(DuckDbType::Double) => {
                let _ = de.read_f64()?;
            }
            Some(DuckDbType::Varchar | DuckDbType::Blob) => {
                de.skip_bytes_blob()?;
            }
            Some(
                DuckDbType::HugeInt
                | DuckDbType::UHugeInt
                | DuckDbType::Uuid
                | DuckDbType::Decimal { width: 19..=38, .. },
            ) => {
                let _ = de.read_u128()?;
            }
            Some(_) => {
                let _ = de.read_u64()?;
            }
            None => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Untyped non-null DuckDB Value encountered"
                )));
            }
        }
    }
    de.end_object()
}
