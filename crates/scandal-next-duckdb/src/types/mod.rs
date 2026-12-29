//! DuckDB `LogicalType`, `CompressionType`, `BaseStatistics`, and Vortex `DType` / `ZoneStats` mapping.

use std::sync::Arc;

use vortex_array::dtype::extension::ExtDType;
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_temporal::datetime::{Date, Time, TimeUnit, Timestamp, TimestampOptions};

use crate::deser::{BinaryDeserializer, MESSAGE_TERMINATOR_FIELD_ID, MetaReadError, MetaResult};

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
mod stats;

pub use self::stats::{DuckDbStatValue, DuckDbStats};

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
