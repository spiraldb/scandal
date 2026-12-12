//! The stripe's column descriptors and the byte codec of its `StripeFooter` and `IndexStreams`.

use vortex_array::dtype::extension::ExtDType;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexExpect, VortexResult, vortex_bail, vortex_err};
use vortex_temporal::datetime::{Date, TimeUnit};

/// A column's physical type in a stripe.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum OrcColumnKind {
    /// 32-bit signed integers.
    Int32 = 1,
    /// 64-bit signed integers.
    Int64 = 2,
    /// 64-bit IEEE 754 floats.
    Float64 = 3,
    /// Days since the Unix epoch, as 32-bit signed integers.
    Date32 = 4,
    /// UTF-8 strings.
    Utf8 = 5,
    /// Booleans.
    Bool = 6,
}

impl OrcColumnKind {
    /// The kind stored under footer tag `tag`.
    pub fn from_tag(tag: u8) -> VortexResult<Self> {
        Ok(match tag {
            1 => Self::Int32,
            2 => Self::Int64,
            3 => Self::Float64,
            4 => Self::Date32,
            5 => Self::Utf8,
            6 => Self::Bool,
            other => vortex_bail!("Unsupported ORC column tag {other}"),
        })
    }

    /// The footer tag of this kind.
    #[must_use]
    pub const fn tag(self) -> u8 {
        self as u8
    }

    /// The Vortex type a scan emits for this kind; dates are Vortex dates in days, stored as
    /// `i32` day numbers.
    #[must_use]
    pub fn dtype(self, nullability: Nullability) -> DType {
        match self {
            Self::Date32 => DType::Extension(
                ExtDType::<Date>::try_new(TimeUnit::Days, nullability)
                    .vortex_expect("days are a date unit")
                    .erased(),
            ),
            Self::Int32 => DType::Primitive(PType::I32, nullability),
            Self::Int64 => DType::Primitive(PType::I64, nullability),
            Self::Float64 => DType::Primitive(PType::F64, nullability),
            Self::Utf8 => DType::Utf8(nullability),
            Self::Bool => DType::Bool(nullability),
        }
    }

    /// Reads a bound: a presence tag, then the value.
    pub(crate) fn decode_stat(self, cur: &mut ByteCursor<'_>) -> VortexResult<Option<Scalar>> {
        if cur.u8()? == 0 {
            return Ok(None);
        }
        Ok(Some(match self {
            Self::Int32 => Scalar::from(i32::from_le_bytes(cur.array()?)),
            Self::Date32 => {
                let DType::Extension(ext) = self.dtype(Nullability::NonNullable) else {
                    vortex_bail!("ORC dates are an extension type");
                };
                Scalar::extension_ref(ext, Scalar::from(i32::from_le_bytes(cur.array()?)))
            }
            Self::Int64 => Scalar::from(i64::from_le_bytes(cur.array()?)),
            Self::Float64 => Scalar::from(f64::from_le_bytes(cur.array()?)),
            Self::Bool => Scalar::from(cur.u8()? != 0),
            Self::Utf8 => {
                let len = cur.len_u32()?;
                let raw = cur.bytes(len)?;
                Scalar::from(std::str::from_utf8(raw).map_err(|e| vortex_err!("{e}"))?)
            }
        }))
    }
}

/// One column of a stripe, as its `StripeFooter` describes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrcColumn {
    /// The column's name.
    pub name: String,
    /// The column's physical type.
    pub kind: OrcColumnKind,
    /// Whether the column may hold nulls.
    pub nullable: bool,
    /// Byte offset of the column's data stream in the file.
    pub(crate) stream_offset: u64,
    /// Byte length of the column's data stream.
    pub(crate) stream_len: u32,
}

impl OrcColumn {
    /// The Vortex type a scan emits for this column.
    #[must_use]
    pub fn dtype(&self) -> DType {
        self.kind.dtype(self.nullable.into())
    }

    /// Reads a `StripeFooter` entry: the name, kind tag, nullability, then stream offset and length.
    pub(crate) fn decode(cur: &mut ByteCursor<'_>) -> VortexResult<Self> {
        let name_len = cur.len_u32()?;
        let name = std::str::from_utf8(cur.bytes(name_len)?)
            .map_err(|e| vortex_err!("{e}"))?
            .to_owned();
        let kind = OrcColumnKind::from_tag(cur.u8()?)?;
        let nullable = cur.u8()? != 0;
        Ok(Self {
            name,
            kind,
            nullable,
            stream_offset: u64::from_le_bytes(cur.array()?),
            stream_len: u32::from_le_bytes(cur.array()?),
        })
    }
}

/// A bounds-checked little-endian reader over a metadata section.
#[derive(Debug)]
pub(crate) struct ByteCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ByteCursor<'a> {
    pub(crate) const fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(crate) fn bytes(&mut self, len: usize) -> VortexResult<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .filter(|&end| end <= self.buf.len())
            .ok_or_else(|| vortex_err!("Truncated ORC metadata at byte {}", self.pos))?;
        let out = &self.buf[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    pub(crate) fn array<const N: usize>(&mut self) -> VortexResult<[u8; N]> {
        let mut out = [0_u8; N];
        out.copy_from_slice(self.bytes(N)?);
        Ok(out)
    }

    pub(crate) fn u8(&mut self) -> VortexResult<u8> {
        Ok(self.array::<1>()?[0])
    }

    /// A `u32` length or count, as a `usize`.
    pub(crate) fn len_u32(&mut self) -> VortexResult<usize> {
        usize::try_from(u32::from_le_bytes(self.array()?)).map_err(|e| vortex_err!("{e}"))
    }
}
