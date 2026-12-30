//! Append the selected rows of consecutive pages into one output.
mod append;
mod inflate;
mod output;

use super::{PageValues, ParquetPageData};
use crate::chunk::uses_dictionary;
use crate::dictionary::CodeRun;
use crate::pages::PlainDecoder;
use crate::pages::array_reader::decode_payload;
use parquet::basic::{Encoding, Type as PhysicalType};
use scandal::kernel::FILTER_SLACK_BYTES;
use std::ops::Range;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, DecimalType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBufferMut, BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageLayout {
    NarrowInt32(PType),
    NarrowInt64(DecimalType),
    Fixed4,
    Fixed8,
    FlbaDecimal { width: usize, target: DecimalType },
    Bool,
    ByteArray { utf8: bool },
}

impl PageLayout {
    pub fn classify(phys: PhysicalType, type_length: i32, dtype: &DType) -> Option<Self> {
        if let DType::Extension(ext) = dtype {
            return Self::classify(phys, type_length, ext.storage_dtype());
        }
        match (phys, dtype) {
            (PhysicalType::BOOLEAN, DType::Bool(_)) => Some(Self::Bool),
            (
                PhysicalType::INT32,
                DType::Primitive(p @ (PType::I8 | PType::I16 | PType::U8 | PType::U16), _),
            ) => Some(Self::NarrowInt32(*p)),
            (PhysicalType::INT32, DType::Primitive(PType::I32 | PType::U32, _))
            | (PhysicalType::FLOAT, DType::Primitive(PType::F32, _)) => Some(Self::Fixed4),
            (PhysicalType::INT64, DType::Primitive(PType::I64 | PType::U64, _))
            | (PhysicalType::DOUBLE, DType::Primitive(PType::F64, _)) => Some(Self::Fixed8),
            (PhysicalType::INT32, DType::Decimal(d, _)) => match d.canonical_values_type() {
                DecimalType::I8 => Some(Self::NarrowInt32(PType::I8)),
                DecimalType::I16 => Some(Self::NarrowInt32(PType::I16)),
                DecimalType::I32 => Some(Self::Fixed4),
                _ => None,
            },
            (PhysicalType::INT64, DType::Decimal(d, _)) => match d.canonical_values_type() {
                t @ (DecimalType::I8 | DecimalType::I16 | DecimalType::I32) => {
                    Some(Self::NarrowInt64(t))
                }
                DecimalType::I64 => Some(Self::Fixed8),
                _ => None,
            },
            (PhysicalType::FIXED_LEN_BYTE_ARRAY, DType::Decimal(d, _))
                if (1..=16).contains(&type_length) =>
            {
                let target = d.canonical_values_type();
                match target {
                    DecimalType::I8
                    | DecimalType::I16
                    | DecimalType::I32
                    | DecimalType::I64
                    | DecimalType::I128 => usize::try_from(type_length)
                        .ok()
                        .map(|width| Self::FlbaDecimal { width, target }),
                    _ => None,
                }
            }
            (PhysicalType::BYTE_ARRAY, DType::Utf8(_)) => Some(Self::ByteArray { utf8: true }),
            (PhysicalType::BYTE_ARRAY, DType::Binary(_)) => Some(Self::ByteArray { utf8: false }),
            _ => None,
        }
    }
}

#[inline]
#[allow(deprecated)]
pub const fn is_supported_encoding(encoding: Encoding) -> bool {
    matches!(
        encoding,
        Encoding::PLAIN | Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
    )
}

/// Converts accumulated validity bits into a Vortex [`Validity`] strictly matching `dtype`'s
/// nullability invariant (rejecting actual nulls in a `NonNullable` column and compacting
/// all-valid bitmaps).
pub fn finalize_validity(validity: Option<BitBufferMut>, dtype: &DType) -> VortexResult<Validity> {
    match validity {
        Some(b) => {
            let bits = b.freeze();
            let all_valid = bits.true_count() == bits.len();
            if dtype.is_nullable() {
                Ok(if all_valid {
                    Validity::AllValid
                } else {
                    Validity::from(bits)
                })
            } else {
                vortex_ensure!(
                    all_valid,
                    "Null value decoded into non-nullable Parquet column {dtype}"
                );
                Ok(Validity::NonNullable)
            }
        }
        None if dtype.is_nullable() => Ok(Validity::AllValid),
        None => Ok(Validity::NonNullable),
    }
}

/// One output allocation for the selected rows of a run of PLAIN pages.
pub struct PageAccumulator {
    allocator: BufferAllocatorRef,
    layout: PageLayout,
    inner: AccumulatorInner,
    validity: Option<BitBufferMut>,
    expected_count: usize,
    rows: usize,
    // Last proven byte prefix across contiguous PLAIN runs. None once
    // a prefix is inconclusive or an append bypasses the check.
    increasing: Option<u64>,
}

enum AccumulatorInner {
    Fixed1(BufferMut<u8>),
    Fixed2(BufferMut<u16>),
    Fixed4(BufferMut<u32>),
    Fixed8(BufferMut<u64>),
    FlbaI128(BufferMut<i128>),
    Bool(BitBufferMut),
    ByteArray {
        views: BufferMut<BinaryView>,
        buffers: Vec<ByteBuffer>,
    },
}

impl PageAccumulator {
    pub fn new(layout: PageLayout, expected_count: usize, allocator: &BufferAllocatorRef) -> Self {
        // A final append_filtered can store one SIMD vector past the selected rows.
        let inner = match layout {
            PageLayout::NarrowInt32(PType::I8 | PType::U8)
            | PageLayout::NarrowInt64(DecimalType::I8)
            | PageLayout::FlbaDecimal {
                target: DecimalType::I8,
                ..
            } => AccumulatorInner::Fixed1(allocator.with_capacity(expected_count)),
            PageLayout::NarrowInt32(PType::I16 | PType::U16)
            | PageLayout::NarrowInt64(DecimalType::I16)
            | PageLayout::FlbaDecimal {
                target: DecimalType::I16,
                ..
            } => AccumulatorInner::Fixed2(allocator.with_capacity(expected_count)),
            PageLayout::Fixed4
            | PageLayout::NarrowInt64(DecimalType::I32)
            | PageLayout::FlbaDecimal {
                target: DecimalType::I32,
                ..
            } => AccumulatorInner::Fixed4(
                allocator.with_capacity(expected_count + FILTER_SLACK_BYTES / size_of::<u32>()),
            ),
            PageLayout::Fixed8
            | PageLayout::FlbaDecimal {
                target: DecimalType::I64,
                ..
            } => AccumulatorInner::Fixed8(
                allocator.with_capacity(expected_count + FILTER_SLACK_BYTES / size_of::<u64>()),
            ),
            PageLayout::FlbaDecimal {
                target: DecimalType::I128,
                ..
            } => AccumulatorInner::FlbaI128(allocator.with_capacity(expected_count)),
            PageLayout::Bool => AccumulatorInner::Bool(BitBufferMut::with_capacity_in(
                expected_count,
                allocator.clone(),
            )),
            PageLayout::ByteArray { .. } => AccumulatorInner::ByteArray {
                views: allocator.with_capacity(expected_count),
                buffers: Vec::new(),
            },
            // Unreachable from `PageLayout::classify`.
            PageLayout::NarrowInt32(_)
            | PageLayout::NarrowInt64(_)
            | PageLayout::FlbaDecimal { .. } => {
                unreachable!("Unsupported narrowed layout {layout:?}")
            }
        };
        Self {
            allocator: allocator.clone(),
            layout,
            inner,
            validity: None,
            expected_count,
            rows: 0,
            increasing: Some(0),
        }
    }
}

impl ParquetPageData {
    pub(super) fn decode(
        &self,
        dtype: &DType,
        rows: Range<usize>,
        mask: Option<&Mask>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let selected = mask.map_or(rows.len(), Mask::true_count);
        if selected == 0 {
            return Ok(Canonical::empty(dtype).into_array());
        }
        let page = self.clone().into_values(rows)?;
        let allocator = ctx.allocator();
        if uses_dictionary(self.encoding) {
            let mut codes = CodeRun::new(selected, false, allocator);
            codes.append(page, mask.cloned().unwrap_or(Mask::AllTrue(selected)))?;
            return codes.finish(dtype);
        }
        if self.encoding == Encoding::PLAIN {
            let layout = PageLayout::classify(
                self.column.physical_type(),
                self.column.type_length(),
                dtype,
            )
            .ok_or_else(|| vortex_err!("Unsupported Parquet page type {dtype}"))?;
            if mask.is_none()
                && let Some(array) = page.try_borrow(allocator, layout, dtype)?
            {
                return Ok(array);
            }
            let mut out = PageAccumulator::new(layout, selected, allocator);
            out.append_page(&page, mask)?;
            return out.finish(dtype);
        }
        // parquet-rs decodes the physical stream of delta and byte-stream-split pages.
        // Only selected rows must satisfy the target nullability.
        let storage = if page.validity.is_all_present() {
            dtype.clone()
        } else {
            dtype.as_nullable()
        };
        let array = decode_payload(&self.column, &storage, self.encoding, page)?;
        let array = if let Some(mask) = mask {
            array.filter(mask.clone())?
        } else {
            array
        };
        let array = if array.dtype() == dtype {
            array
        } else {
            array.cast(dtype.clone())?
        };
        scandal::session::import_array(array, ctx)
    }
}
