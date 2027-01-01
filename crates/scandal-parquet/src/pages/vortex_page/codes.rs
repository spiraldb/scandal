//! A run of dictionary pages with its physical indices still hybrid encoded.
use std::fmt::{self, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::ops::Range;

use scandal::kernel::register_code_histogram;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::arrays::slice::{Slice, SliceReduce, SliceReduceAdaptor};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, NativePType, PType};
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::ScalarFnVTable;
use vortex_array::scalar_fn::builtin::cast::{Cast, CastExecuteAdaptor, CastKernel};
use vortex_array::validity::Validity;
use vortex_array::vtable::{ArrayVTable, OperationsVTable, ValidityVTable};
use vortex_array::{
    Array, ArrayEq, ArrayHash, ArrayId, ArrayParts, ArrayRef, ArrayView, EqMode, ExecutionCtx,
    ExecutionResult, IntoArray,
};
use vortex_buffer::{BitBufferMut, BufferAllocatorRef};
use vortex_error::{VortexExpect, VortexResult, vortex_ensure, vortex_err};
use vortex_session::{VortexSession, registry::CachedId};

use super::PageValues;
use super::decode::finalize_validity;
use crate::dictionary::CodeRun;
use crate::pages::PageValidity;
use crate::pages::hybrid_codes::SelectedCodes;

#[derive(Clone, Debug)]
struct Codes;

#[derive(Clone, Debug)]
pub(crate) struct CodePages {
    pages: Vec<PageValues>,
    allocator: BufferAllocatorRef,
}

pub(super) fn register(session: &VortexSession) {
    register_code_histogram(session, Codes.id(), histogram);
    session.kernels().register_execute(Codes);
    session
        .kernels()
        .register_execute_parent_kernel(Cast.id(), Codes, CastExecuteAdaptor(Codes));
    session
        .kernels()
        .register_reduce_parent_rule(Slice, Codes, &SliceReduceAdaptor(Codes));
}

fn histogram(array: &ArrayRef, counts: &mut [u64], _: &mut ExecutionCtx) -> VortexResult<bool> {
    let Some(array) = array.as_opt::<Codes>() else {
        return Ok(false);
    };
    let (nulls, bins) = counts
        .split_last_mut()
        .ok_or_else(|| vortex_err!("Missing null bin"))?;
    for page in &array.data().pages {
        let rows = match &page.validity {
            PageValidity::Nullable {
                valid,
                present_count,
            } => {
                let rows = &page.rows;
                let physical = if rows.len() == valid.len() {
                    0..*present_count
                } else {
                    let start = valid.count_range(0, rows.start);
                    start..start + valid.count_range(rows.start, rows.end)
                };
                *nulls += (rows.len() - physical.len()) as u64;
                physical
            }
            _ => page.rows.clone(),
        };
        if !rows.is_empty() {
            SelectedCodes::new(&page.bytes, rows.end)?.histogram(rows, bins)?;
        }
    }
    Ok(true)
}

impl CastKernel for Codes {
    fn cast(
        array: ArrayView<'_, Self>,
        dtype: &DType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if array.dtype().nullability() != dtype.nullability() {
            return Ok(None);
        }
        Ok(match dtype {
            DType::Primitive(PType::U8, _) => CodePages::narrow::<u8>(array, ctx),
            DType::Primitive(PType::U16, _) => CodePages::narrow::<u16>(array, ctx),
            _ => None,
        })
    }
}

impl CodePages {
    fn narrow<T: NativePType + TryFrom<u32>>(
        array: ArrayView<'_, Codes>,
        ctx: &mut ExecutionCtx,
    ) -> Option<ArrayRef> {
        // Leave malformed streams and overflow to the ordinary decode and cast
        // so that errors have the same precedence across pages.
        let mut out = ctx.allocator().with_capacity::<T>(0);
        for page in &array.data().pages {
            if !page.validity.is_all_present() || page.rows != (0..page.validity.logical_len()) {
                return None;
            }
            SelectedCodes::new(&page.bytes, page.rows.len())
                .ok()?
                .repeated(|value, n| {
                    let code = T::try_from(value).ok()?;
                    if out.is_empty() {
                        out.reserve(array.len());
                    }
                    out.push_n(code, n);
                    Some(())
                })?;
        }
        let validity = if array.dtype().is_nullable() {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        Some(PrimitiveArray::new(out.freeze(), validity).into_array())
    }

    pub(crate) fn array(
        pages: Vec<PageValues>,
        dtype: &DType,
        allocator: &BufferAllocatorRef,
    ) -> VortexResult<ArrayRef> {
        let len = pages.iter().map(|p| p.rows.len()).sum();
        let data = Self {
            pages,
            allocator: allocator.clone(),
        };
        Ok(Array::try_from_parts(ArrayParts::new(
            Codes,
            dtype.clone(),
            len,
            data,
            Default::default(),
        ))?
        .into_array())
    }

    fn decode(array: ArrayView<'_, Codes>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = CodeRun::new(array.len(), ctx.allocator());
        for page in &array.data().pages {
            out.append(page, None)?;
        }
        out.finish(array.dtype())
    }
}

impl Display for CodePages {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{} Parquet code pages", self.pages.len())
    }
}

impl ArrayHash for CodePages {
    fn array_hash<H: Hasher>(&self, state: &mut H, _: EqMode) {
        for page in &self.pages {
            page.rows.hash(state);
            page.bytes.hash(state);
        }
    }
}

impl ArrayEq for CodePages {
    fn array_eq(&self, other: &Self, _: EqMode) -> bool {
        self.pages == other.pages
    }
}

impl ArrayVTable for Codes {
    type TypedArrayData = CodePages;
    type OperationsVTable = Self;
    type ValidityVTable = Self;

    fn id(&self) -> ArrayId {
        static ID: CachedId = CachedId::new("scandal.parquet_dictionary_codes");
        *ID
    }

    fn validate(
        &self,
        data: &CodePages,
        dtype: &DType,
        len: usize,
        slots: &[Option<ArrayRef>],
    ) -> VortexResult<()> {
        vortex_ensure!(
            slots.is_empty() && matches!(dtype, DType::Primitive(PType::U32, _)),
            "Invalid Parquet codes"
        );
        vortex_ensure!(
            len == data.pages.iter().map(|p| p.rows.len()).sum::<usize>(),
            "Wrong code count"
        );
        Ok(())
    }

    fn nbuffers(array: ArrayView<'_, Self>) -> usize {
        array
            .data()
            .pages
            .iter()
            .map(|p| 1 + usize::from(!p.validity.is_all_present()))
            .sum()
    }

    fn buffer(array: ArrayView<'_, Self>, mut idx: usize) -> BufferHandle {
        for page in &array.data().pages {
            if idx == 0 {
                return BufferHandle::new_host(page.bytes.clone());
            }
            idx -= 1;
            if let PageValidity::Nullable { valid, .. } = &page.validity {
                if idx == 0 {
                    return BufferHandle::new_host(valid.inner().clone());
                }
                idx -= 1;
            }
        }
        unreachable!("invalid page buffer")
    }

    fn buffer_name(_: ArrayView<'_, Self>, _: usize) -> Option<String> {
        None
    }

    fn with_buffers(
        &self,
        array: ArrayView<'_, Self>,
        buffers: &[BufferHandle],
    ) -> VortexResult<ArrayParts<Self>> {
        let mut data = array.data().clone();
        let mut buffers = buffers.iter();
        for page in &mut data.pages {
            page.bytes = buffers
                .next()
                .vortex_expect("one buffer per page and validity bitmap")
                .as_host()
                .clone();
            if let PageValidity::Nullable { valid, .. } = &mut page.validity {
                *valid = vortex_buffer::BitBuffer::new_with_offset(
                    buffers
                        .next()
                        .vortex_expect("one buffer per page and validity bitmap")
                        .as_host()
                        .clone(),
                    valid.len(),
                    valid.offset(),
                );
            }
        }
        Ok(ArrayParts::new(
            Self,
            array.dtype().clone(),
            array.len(),
            data,
            Default::default(),
        ))
    }

    fn slot_name(_: ArrayView<'_, Self>, _: usize) -> String {
        unreachable!("no children")
    }

    fn execute(array: Array<Self>, ctx: &mut ExecutionCtx) -> VortexResult<ExecutionResult> {
        CodePages::decode(array.as_view(), ctx).map(ExecutionResult::done)
    }
}

impl OperationsVTable<Codes> for Codes {
    type ProbeState = ();
    fn scalar_at(
        array: ArrayView<'_, Self>,
        mut index: usize,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Scalar> {
        for page in &array.data().pages {
            if index >= page.rows.len() {
                index -= page.rows.len();
                continue;
            }
            let row = page.rows.start + index;
            let physical = match &page.validity {
                PageValidity::Nullable { valid, .. } => valid.count_range(0, row),
                _ => row,
            };
            let code = SelectedCodes::new(&page.bytes, physical + 1)?.code(physical)?;
            return Ok(Scalar::primitive(code, array.dtype().nullability()));
        }
        unreachable!("index within page run")
    }
}

impl ValidityVTable<Codes> for Codes {
    fn validity(array: ArrayView<'_, Self>) -> VortexResult<Validity> {
        let data = array.data();
        if data.pages.iter().all(|p| p.validity.is_all_present()) {
            return Ok(Validity::AllValid);
        }
        let mut out = BitBufferMut::with_capacity_in(array.len(), data.allocator.clone());
        for page in &data.pages {
            match &page.validity {
                PageValidity::Nullable { valid, .. } => {
                    out.append_buffer(&valid.slice(page.rows.clone()))
                }
                _ => out.append_n(true, page.rows.len()),
            }
        }
        finalize_validity(Some(out), array.dtype())
    }
}

impl SliceReduce for Codes {
    fn slice(array: ArrayView<'_, Self>, range: Range<usize>) -> VortexResult<Option<ArrayRef>> {
        let mut base = 0;
        let mut pages = Vec::new();
        for page in &array.data().pages {
            let end = base + page.rows.len();
            if base >= range.end {
                break;
            }
            if end > range.start {
                let offset = page.rows.start;
                let rows =
                    offset + range.start.saturating_sub(base)..offset + (end.min(range.end) - base);
                pages.push(page.clone().select(rows)?);
            }
            base = end;
        }
        CodePages::array(pages, array.dtype(), &array.data().allocator).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pages::hybrid_codes::UNPACKED;
    use crate::pages::vortex_page::initialize_session;
    use bytes::Bytes;
    use scandal::session::new_scan_session;
    use vortex_array::dtype::Nullability;
    use vortex_buffer::BitBuffer;

    #[test]
    fn histogram_matches_decoded_sliced_nullable_runs() -> VortexResult<()> {
        let session = new_scan_session();
        initialize_session(&session);
        let mut ctx = ExecutionCtx::new(session);
        let dtype = DType::Primitive(PType::U32, Nullability::Nullable);
        // Five twos, eight packed values, then a long run of zeros.
        let bytes = Bytes::from_static(&[2, 10, 2, 3, 0xe4, 0x1b, 200, 1, 0]);
        let required = PageValues::required(bytes.clone(), 113).select(3..110)?;
        let valid = BitBuffer::collect_bool(169, |i| i % 3 != 1);
        let optional = PageValues {
            bytes: bytes.into(),
            validity: PageValidity::from_bits(valid.clone(), valid.true_count()),
            rows: 1..168,
        };
        let nulls = PageValues {
            bytes: Default::default(),
            validity: PageValidity::from_bits(BitBuffer::new_unset(19), 0),
            rows: 2..17,
        };
        let array = CodePages::array(vec![required, nulls, optional], &dtype, ctx.allocator())?;
        let decoded = array.clone().execute::<PrimitiveArray>(&mut ctx)?;
        let valid = decoded.validity()?.execute_mask(decoded.len(), &mut ctx)?;
        for rows in [
            0..array.len(),
            1..10,
            108..119,
            105..138,
            127..array.len() - 3,
        ] {
            let slice = Codes::slice(array.as_opt::<Codes>().unwrap(), rows.clone())?.unwrap();
            let mut expected = [0u64; 5];
            for i in rows {
                let bin = if valid.value(i) {
                    decoded.as_slice::<u32>()[i] as usize
                } else {
                    4
                };
                expected[bin] += 1;
            }
            let mut counts = [0; 5];
            UNPACKED.set(0);
            assert!(histogram(&slice, &mut counts, &mut ctx)?);
            assert_eq!(UNPACKED.get(), 0);
            assert_eq!(counts, expected);
        }
        for bytes in [&[2u8, 2, 3][..], &[2, 3, 3], &[2, 3], &[33], &[]] {
            let page = PageValues::required(Bytes::copy_from_slice(bytes), 1);
            let bad = CodePages::array(vec![page], &dtype, ctx.allocator())?;
            assert!(histogram(&bad, &mut [0; 4], &mut ctx).is_err());
        }
        Ok(())
    }
}
