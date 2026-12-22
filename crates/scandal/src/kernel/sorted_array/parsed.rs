//! Parse one key batch for use across many ordered pages or segments.
use std::ops::Range;

use vortex_array::arrays::{Primitive, VarBinView};
use vortex_array::dtype::{DType, PType};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_bail};
use vortex_mask::Mask;

use super::view_bytes;
use crate::kernel::{CompressedProbe, SortOrder};
use crate::plan::KeySlice;

/// Storage-domain targets. Numeric keys retain their full range even when
/// they are wider than the column. Byte strings borrow the input batch.
#[derive(Debug)]
pub enum ParsedProbeKeys<'a> {
    Signed(Vec<i64>),
    Unsigned(Vec<u64>),
    Float(Vec<f64>),
    Bytes(Vec<&'a [u8]>),
}

impl<'a> ParsedProbeKeys<'a> {
    /// Formats resolve extensions before checking the supported storage types.
    #[must_use]
    pub fn supports(dtype: &DType) -> bool {
        matches!(dtype, DType::Primitive(p, _) if p.is_int() || matches!(p, PType::F32 | PType::F64))
            || matches!(dtype, DType::Utf8(_) | DType::Binary(_))
    }

    /// Decode any supported width within the column's numeric domain. The
    /// canonical array API uses the exact column width instead.
    pub fn parse(dtype: &DType, keys: &KeySlice<'a>) -> VortexResult<Self> {
        let width = keys.data.len().checked_div(keys.len).unwrap_or(0);
        match dtype {
            DType::Primitive(PType::I8 | PType::I16 | PType::I32 | PType::I64, _) => {
                Ok(Self::Signed(match width {
                    1 => keys.decode_fixed(|b| i64::from(i8::from_le_bytes(b)))?,
                    2 => keys.decode_fixed(|b| i64::from(i16::from_le_bytes(b)))?,
                    4 => keys.decode_fixed(|b| i64::from(i32::from_le_bytes(b)))?,
                    8 => keys.decode_fixed(i64::from_le_bytes)?,
                    _ if keys.len == 0 && keys.data.is_empty() => Vec::new(),
                    _ => vortex_bail!("Unsupported signed integer KeySlice width {width}"),
                }))
            }
            DType::Primitive(PType::U8 | PType::U16 | PType::U32 | PType::U64, _) => {
                Ok(Self::Unsigned(match width {
                    1 => keys.decode_fixed(|b| u64::from(u8::from_le_bytes(b)))?,
                    2 => keys.decode_fixed(|b| u64::from(u16::from_le_bytes(b)))?,
                    4 => keys.decode_fixed(|b| u64::from(u32::from_le_bytes(b)))?,
                    8 => keys.decode_fixed(u64::from_le_bytes)?,
                    _ if keys.len == 0 && keys.data.is_empty() => Vec::new(),
                    _ => vortex_bail!("Unsupported unsigned integer KeySlice width {width}"),
                }))
            }
            DType::Primitive(PType::F32 | PType::F64, _) => Ok(Self::Float(match width {
                4 => keys.decode_fixed(|b| f64::from(f32::from_le_bytes(b)))?,
                8 => keys.decode_fixed(f64::from_le_bytes)?,
                _ if keys.len == 0 && keys.data.is_empty() => Vec::new(),
                _ => vortex_bail!("Unsupported float KeySlice width {width}"),
            })),
            DType::Utf8(_) | DType::Binary(_) => Ok(Self::Bytes(keys.decode_bytes()?)),
            _ => vortex_bail!("Unsupported sorted probe storage type {dtype}"),
        }
    }

    /// Search non-null rows of a primitive or view array via a logical
    /// index. Dictionary codes must already be checked against array length.
    pub fn probe_present(
        &self,
        array: &ArrayRef,
        len: usize,
        index: impl Fn(usize) -> usize,
        order: SortOrder,
    ) -> VortexResult<Vec<Range<u64>>> {
        self.probe_range(array, 0..len, index, order)
    }

    pub(super) fn probe_range(
        &self,
        array: &ArrayRef,
        rows: Range<usize>,
        index: impl Fn(usize) -> usize,
        order: SortOrder,
    ) -> VortexResult<Vec<Range<u64>>> {
        if let (Self::Bytes(keys), Some(views)) = (self, array.as_opt::<VarBinView>()) {
            return Ok(CompressedProbe::gallop_ord(
                rows,
                |i| view_bytes(&views, index(i)),
                keys,
                order,
            ));
        }
        let Some(prim) = array.as_opt::<Primitive>() else {
            vortex_bail!(
                "Expected primitive or view probe array, got {}",
                array.dtype()
            );
        };
        macro_rules! probe {
            ($ty:ty, $keys:expr, $kernel:ident) => {{
                let values = prim.as_slice::<$ty>();
                CompressedProbe::$kernel(rows, |i| values[index(i)].into(), $keys, order)
            }};
        }
        Ok(match (prim.ptype(), self) {
            (PType::I8, Self::Signed(k)) => probe!(i8, k, gallop_ord),
            (PType::I16, Self::Signed(k)) => probe!(i16, k, gallop_ord),
            (PType::I32, Self::Signed(k)) => probe!(i32, k, gallop_ord),
            (PType::I64, Self::Signed(k)) => probe!(i64, k, gallop_ord),
            (PType::U8, Self::Unsigned(k)) => probe!(u8, k, gallop_ord),
            (PType::U16, Self::Unsigned(k)) => probe!(u16, k, gallop_ord),
            (PType::U32, Self::Unsigned(k)) => probe!(u32, k, gallop_ord),
            (PType::U64, Self::Unsigned(k)) => probe!(u64, k, gallop_ord),
            (PType::F32, Self::Float(k)) => probe!(f32, k, gallop_float),
            (PType::F64, Self::Float(k)) => probe!(f64, k, gallop_float),
            _ => vortex_bail!("Mismatched probe keys and storage type {}", array.dtype()),
        })
    }

    /// Search decoded values, including segments with noncontiguous validity.
    pub fn probe_decoded(
        &self,
        array: ArrayRef,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<Range<u64>>> {
        let array = array.execute::<Canonical>(ctx)?.into_array();
        let mask = array.validity()?.execute_mask(array.len(), ctx)?;
        let Some(base) = mask.first() else {
            return Ok(Vec::new());
        };
        let len = mask.true_count();
        if mask.last() == Some(base + len - 1) {
            let mut runs = self.probe_present(&array, len, |i| base + i, order)?;
            shift(&mut runs, base as u64);
            return Ok(runs);
        }
        let Mask::Values(values) = mask else {
            unreachable!("noncontiguous validity")
        };
        let positions = values.indices();
        let runs = self.probe_present(&array, len, |i| positions[i], order)?;
        Ok(scatter(runs, positions))
    }
}

impl CompressedProbe {
    /// Translate compacted page matches back to logical rows. The input
    /// ranges are ranks among set bits, bounded by the supplied count.
    #[must_use]
    pub fn expand_present(
        mut runs: Vec<Range<u64>>,
        valid: &BitBuffer,
        present: usize,
    ) -> Vec<Range<u64>> {
        if present == 0 || runs.is_empty() || present == valid.len() {
            return runs;
        }
        let base = valid.set_indices().next().unwrap_or(0);
        if valid.last_set_index() == Some(base + present - 1) {
            shift(&mut runs, base as u64);
            return runs;
        }
        scatter(runs, &valid.set_indices().collect::<Vec<_>>())
    }
}

fn shift(runs: &mut [Range<u64>], base: u64) {
    if base != 0 {
        for run in runs {
            run.start += base;
            run.end += base;
        }
    }
}

fn scatter(runs: Vec<Range<u64>>, positions: &[usize]) -> Vec<Range<u64>> {
    let mut out: Vec<Range<u64>> = Vec::new();
    for run in runs {
        let start = usize::try_from(run.start).unwrap_or_else(|_| unreachable!("rank fits usize"));
        let end = usize::try_from(run.end).unwrap_or_else(|_| unreachable!("rank fits usize"));
        for &row in &positions[start..end] {
            let row = row as u64;
            if let Some(last) = out.last_mut()
                && last.end == row
            {
                last.end += 1;
            } else {
                out.push(row..row + 1);
            }
        }
    }
    out
}
