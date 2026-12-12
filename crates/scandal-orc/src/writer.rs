//! Test support: writes columns as a single-stripe ORC file that [`crate::OrcFormat`] reads, with
//! exact 10,000-row `RowIndex` statistics (a float stride holding a `NaN` keeps no bounds).

use bytes::Bytes;
use scandal::compile::ZoneStats;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::ORC_ROW_INDEX_STRIDE;
use crate::format::read::POSTSCRIPT_MAGIC;
use crate::format::{OrcColumn, OrcColumnKind};

/// One column's values, `None` for null.
#[derive(Clone, Debug, PartialEq)]
pub enum OrcValues {
    /// [`OrcColumnKind::Int32`].
    Int32(Vec<Option<i32>>),
    /// [`OrcColumnKind::Int64`].
    Int64(Vec<Option<i64>>),
    /// [`OrcColumnKind::Float64`].
    Float64(Vec<Option<f64>>),
    /// [`OrcColumnKind::Date32`], as days since the Unix epoch.
    Date32(Vec<Option<i32>>),
    /// [`OrcColumnKind::Utf8`].
    Utf8(Vec<Option<String>>),
    /// [`OrcColumnKind::Bool`].
    Bool(Vec<Option<bool>>),
}

impl OrcValues {
    /// The number of rows.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Int32(v) | Self::Date32(v) => v.len(),
            Self::Int64(v) => v.len(),
            Self::Float64(v) => v.len(),
            Self::Utf8(v) => v.len(),
            Self::Bool(v) => v.len(),
        }
    }

    /// Whether there are no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    const fn kind(&self) -> OrcColumnKind {
        match self {
            Self::Int32(_) => OrcColumnKind::Int32,
            Self::Int64(_) => OrcColumnKind::Int64,
            Self::Float64(_) => OrcColumnKind::Float64,
            Self::Date32(_) => OrcColumnKind::Date32,
            Self::Utf8(_) => OrcColumnKind::Utf8,
            Self::Bool(_) => OrcColumnKind::Bool,
        }
    }

    fn is_valid(&self, row: usize) -> bool {
        match self {
            Self::Int32(v) | Self::Date32(v) => v[row].is_some(),
            Self::Int64(v) => v[row].is_some(),
            Self::Float64(v) => v[row].is_some(),
            Self::Utf8(v) => v[row].is_some(),
            Self::Bool(v) => v[row].is_some(),
        }
    }

    /// Writes the payload after the validity bitmap; nulls write a zero value.
    fn encode_payload(&self, out: &mut Vec<u8>) -> VortexResult<()> {
        match self {
            Self::Int32(v) | Self::Date32(v) => {
                v.iter()
                    .for_each(|x| out.extend_from_slice(&x.unwrap_or(0).to_le_bytes()));
            }
            Self::Int64(v) => {
                v.iter()
                    .for_each(|x| out.extend_from_slice(&x.unwrap_or(0).to_le_bytes()));
            }
            Self::Float64(v) => {
                v.iter()
                    .for_each(|x| out.extend_from_slice(&x.unwrap_or(0.0).to_le_bytes()));
            }
            Self::Bool(v) => out.extend_from_slice(&bitmap(v.iter().map(|x| *x == Some(true)))),
            Self::Utf8(v) => {
                let mut data = Vec::new();
                out.extend_from_slice(&0_u32.to_le_bytes());
                for s in v {
                    data.extend_from_slice(s.as_deref().unwrap_or("").as_bytes());
                    out.extend_from_slice(&len_u32(data.len())?.to_le_bytes());
                }
                out.extend_from_slice(&data);
            }
        }
        Ok(())
    }

    /// Exact statistics of `rows`.
    fn stride_stats(&self, rows: std::ops::Range<usize>) -> ZoneStats {
        fn extrema<T: PartialOrd + Copy>(v: impl Iterator<Item = T>) -> Option<(T, T)> {
            v.fold(None, |acc, x| match acc {
                None => Some((x, x)),
                Some((lo, hi)) => Some((if x < lo { x } else { lo }, if x > hi { x } else { hi })),
            })
        }
        fn scalars<T: Into<Scalar>>(e: Option<(T, T)>) -> (Option<Scalar>, Option<Scalar>) {
            e.map_or((None, None), |(lo, hi)| (Some(lo.into()), Some(hi.into())))
        }
        let (min, max) = match self {
            Self::Int32(v) | Self::Date32(v) => {
                scalars(extrema(v[rows.clone()].iter().flatten().copied()))
            }
            Self::Int64(v) => scalars(extrema(v[rows.clone()].iter().flatten().copied())),
            Self::Bool(v) => scalars(extrema(v[rows.clone()].iter().flatten().copied())),
            Self::Utf8(v) => scalars(extrema(
                v[rows.clone()].iter().flatten().map(String::as_str),
            )),
            Self::Float64(v) => {
                let mut values = v[rows.clone()].iter().flatten().copied();
                if values.clone().any(f64::is_nan) {
                    (None, None)
                } else {
                    scalars(extrema(&mut values))
                }
            }
        };
        let nulls = rows.filter(|&row| !self.is_valid(row)).count();
        ZoneStats {
            is_exact: min.is_some(),
            min,
            max,
            null_count: Some(u64::try_from(nulls).unwrap_or(u64::MAX)),
            nan_count: None,
        }
    }
}

/// A named column to write.
#[derive(Clone, Debug, PartialEq)]
pub struct OrcWriteColumn {
    /// The column's name.
    pub name: String,
    /// Whether the column may hold nulls; a non-nullable column must hold none.
    pub nullable: bool,
    /// The column's values.
    pub values: OrcValues,
}

/// Encodes `columns`, which must all have the same length, as a single-stripe ORC file.
pub fn encode_orc_stripe(columns: &[OrcWriteColumn]) -> VortexResult<Bytes> {
    let rows = columns.first().map_or(0, |c| c.values.len());
    vortex_ensure!(
        columns.iter().all(|c| c.values.len() == rows),
        "ORC columns differ in length"
    );
    let stride = usize::try_from(ORC_ROW_INDEX_STRIDE).unwrap_or(usize::MAX);
    let strides: Vec<_> = (0..rows.div_ceil(stride))
        .map(|z| z * stride..((z + 1) * stride).min(rows))
        .collect();

    let mut out = Vec::new();
    let mut descs = Vec::with_capacity(columns.len());
    for column in columns {
        let stream_offset = out.len() as u64;
        out.extend_from_slice(&bitmap((0..rows).map(|row| column.values.is_valid(row))));
        column.values.encode_payload(&mut out)?;
        descs.push(OrcColumn {
            name: column.name.clone(),
            kind: column.values.kind(),
            nullable: column.nullable,
            stream_offset,
            stream_len: len_u32(out.len() - usize::try_from(stream_offset).unwrap_or(0))?,
        });
    }

    let index_offset = out.len();
    out.extend_from_slice(&len_u32(columns.len())?.to_le_bytes());
    out.extend_from_slice(&len_u32(strides.len())?.to_le_bytes());
    for (column, desc) in columns.iter().zip(&descs) {
        for window in &strides {
            let stats = column.values.stride_stats(window.clone());
            out.extend_from_slice(&stats.null_count.unwrap_or(0).to_le_bytes());
            desc.kind.encode_stat(stats.min.as_ref(), &mut out);
            desc.kind.encode_stat(stats.max.as_ref(), &mut out);
        }
    }
    let index_len = len_u32(out.len() - index_offset)?;

    let footer_offset = out.len();
    out.extend_from_slice(&len_u32(descs.len())?.to_le_bytes());
    for desc in &descs {
        desc.encode(&mut out)?;
    }
    let footer_len = len_u32(out.len() - footer_offset)?;

    out.extend_from_slice(POSTSCRIPT_MAGIC);
    out.extend_from_slice(&(rows as u64).to_le_bytes());
    out.extend_from_slice(&(index_offset as u64).to_le_bytes());
    out.extend_from_slice(&index_len.to_le_bytes());
    out.extend_from_slice(&footer_len.to_le_bytes());
    Ok(Bytes::from(out))
}

/// A little-endian bitmap of `bits`.
fn bitmap(bits: impl Iterator<Item = bool>) -> Vec<u8> {
    let mut out = Vec::new();
    for (i, b) in bits.enumerate() {
        if i % 8 == 0 {
            out.push(0);
        }
        if b && let Some(last) = out.last_mut() {
            *last |= 1 << (i % 8);
        }
    }
    out
}

impl OrcColumnKind {
    /// Writes an optional statistics bound: a presence tag, then the value.
    fn encode_stat(self, stat: Option<&Scalar>, out: &mut Vec<u8>) {
        let mut put = |bytes: &[u8]| {
            out.push(1);
            out.extend_from_slice(bytes);
        };
        let written = stat.is_some_and(|s| match self {
            Self::Int32 | Self::Date32 => i32::try_from(s).map(|v| put(&v.to_le_bytes())).is_ok(),
            Self::Int64 => i64::try_from(s).map(|v| put(&v.to_le_bytes())).is_ok(),
            Self::Float64 => f64::try_from(s).map(|v| put(&v.to_le_bytes())).is_ok(),
            Self::Bool => bool::try_from(s).map(|v| put(&[u8::from(v)])).is_ok(),
            Self::Utf8 => s.as_utf8_opt().and_then(|v| v.value()).is_some_and(|v| {
                let bytes = v.as_bytes();
                let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
                let mut buf = len.to_le_bytes().to_vec();
                buf.extend_from_slice(bytes);
                put(&buf);
                true
            }),
        });
        if !written {
            out.push(0);
        }
    }
}

impl OrcColumn {
    /// Writes this column's `StripeFooter` entry.
    fn encode(&self, out: &mut Vec<u8>) -> VortexResult<()> {
        let name = self.name.as_bytes();
        out.extend_from_slice(&len_u32(name.len())?.to_le_bytes());
        out.extend_from_slice(name);
        out.push(self.kind.tag());
        out.push(u8::from(self.nullable));
        out.extend_from_slice(&self.stream_offset.to_le_bytes());
        out.extend_from_slice(&self.stream_len.to_le_bytes());
        Ok(())
    }
}

/// `len` as a `u32` length prefix.
fn len_u32(len: usize) -> VortexResult<u32> {
    u32::try_from(len).map_err(|_| vortex_err!("ORC section of {len} bytes exceeds u32"))
}
