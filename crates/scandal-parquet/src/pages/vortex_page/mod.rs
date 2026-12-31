//! A flat Parquet data page. Dictionary pages supply values to a separate Vortex Dict.
mod data;
pub mod decode;
pub mod dict_array;
mod fixed;
mod lookup;
mod plain;
mod predicate;
#[cfg(test)]
mod tests;

use std::any::Any;
use std::ops::Range;
use std::sync::{Arc, Once};

use parquet::basic::{Encoding, Type as PhysicalType};
use vortex_array::arrays::filter::{Filter, FilterExecuteAdaptor, FilterKernel};
use vortex_array::arrays::slice::{Slice, SliceReduce, SliceReduceAdaptor};
use vortex_array::arrays::{BoolArray, ChunkedArray, PrimitiveArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::ScalarFnVTable;
use vortex_array::scalar_fn::builtin::cast::{Cast, CastReduce, CastReduceAdaptor};
use vortex_array::validity::Validity;
use vortex_array::vtable::{ArrayVTable, OperationsVTable, ValidityVTable};
use vortex_array::{
    Array, ArrayId, ArrayParts, ArrayRef, ArrayView, ExecutionCtx, ExecutionResult, IntoArray,
};
use vortex_buffer::{BitBuffer, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_functions::byte_length::{ByteLength, ByteLengthExecuteAdaptor, ByteLengthKernel};
use vortex_functions::like::{Like, LikeExecuteAdaptor, LikeKernel, LikeOptions};
use vortex_mask::Mask;
use vortex_session::{SessionExt, SessionVar, VortexSession};

use self::decode::PageLayout;
use crate::chunk::uses_dictionary;
use crate::pages::{PageValidity, PlainDecoder};
pub(crate) use data::PageValues;
pub use data::ParquetPageData;

/// Session marker guaranteeing [`initialize_session`] runs at most once per
/// [`VortexSession`].
#[derive(Clone, Debug, Default)]
struct ParquetSession {
    initialized: Arc<Once>,
}

impl SessionVar for ParquetSession {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// A decompressed data page with shared definition levels.
#[derive(Clone, Debug, Default)]
pub struct ParquetPage;

impl ParquetPage {
    /// Wraps `data` as a Vortex [`ArrayRef`] of logical length `len` and dtype `dtype`.
    pub fn try_new(data: ParquetPageData, dtype: DType, len: usize) -> VortexResult<ArrayRef> {
        let parts = ArrayParts::new(Self, dtype, len, data, Default::default());
        Ok(Array::try_from_parts(parts)?.into_array())
    }

    /// The selected rows of consecutive pages, still encoded.
    pub(crate) fn run(
        pages: impl IntoIterator<Item = VortexResult<(ParquetPageData, Mask)>>,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let mut parts = pages
            .into_iter()
            .map(|page| {
                let (data, rows) = page?;
                let page = Self::try_new(data, dtype.clone(), rows.len())?;
                if rows.all_true() {
                    Ok(page)
                } else {
                    page.filter(rows)
                }
            })
            .collect::<VortexResult<Vec<_>>>()?;
        if parts.len() == 1 {
            return Ok(parts.remove(0));
        }
        Ok(ChunkedArray::try_new(parts, dtype.clone())?.into_array())
    }
}

/// Install Arrow extension types and fused page kernels before looking up a cached footer.
pub fn initialize_session(session: &VortexSession) {
    let marker = session.get::<ParquetSession>();
    marker.initialized.call_once(|| {
        vortex_parquet_variant::initialize(session);
        vortex_uuid::initialize(session);
        lookup::register(session);
        predicate::register(session);
        let kernels = session.kernels();
        kernels.register_execute_parent_kernel(
            Filter.id(),
            ParquetPage,
            FilterExecuteAdaptor(ParquetPage),
        );
        kernels.register_execute_parent_kernel(
            ByteLength.id(),
            ParquetPage,
            ByteLengthExecuteAdaptor(ParquetPage),
        );
        kernels.register_execute_parent_kernel(
            Like.id(),
            ParquetPage,
            LikeExecuteAdaptor(ParquetPage),
        );
        kernels.register_reduce_parent_rule(Cast, ParquetPage, &CastReduceAdaptor(ParquetPage));
        kernels.register_reduce_parent_rule(Slice, ParquetPage, &SliceReduceAdaptor(ParquetPage));
    });
}

impl ArrayVTable for ParquetPage {
    type TypedArrayData = ParquetPageData;
    type OperationsVTable = Self;
    type ValidityVTable = Self;

    fn id(&self) -> ArrayId {
        ArrayId::new_static("scandal.parquet_page")
    }

    fn validate(
        &self,
        data: &Self::TypedArrayData,
        dtype: &DType,
        len: usize,
        slots: &[Option<ArrayRef>],
    ) -> VortexResult<()> {
        vortex_ensure!(
            slots.is_empty(),
            "ParquetPage expects 0 child slots, got {}",
            slots.len()
        );
        vortex_ensure!(
            if uses_dictionary(data.encoding) {
                matches!(dtype, DType::Primitive(PType::U32, _))
            } else {
                PageLayout::classify(
                    data.column.physical_type(),
                    data.column.type_length(),
                    dtype,
                )
                .is_some()
                    && matches!(
                        data.encoding,
                        Encoding::PLAIN
                            | Encoding::RLE
                            | Encoding::DELTA_BINARY_PACKED
                            | Encoding::DELTA_BYTE_ARRAY
                            | Encoding::DELTA_LENGTH_BYTE_ARRAY
                            | Encoding::BYTE_STREAM_SPLIT
                    )
            },
            "Unsupported ParquetPage ({:?}, {:?}, {dtype})",
            data.column.physical_type(),
            data.encoding
        );
        vortex_ensure!(
            data.slice_offset
                .checked_add(len)
                .is_some_and(|end| end <= data.page_rows),
            "ParquetPage slice {}..{} exceeds page_rows {}",
            data.slice_offset,
            data.slice_offset.saturating_add(len),
            data.page_rows
        );
        Ok(())
    }

    fn nbuffers(array: ArrayView<'_, Self>) -> usize {
        1 + usize::from(!array.data().validity.is_all_present())
    }

    fn buffer(array: ArrayView<'_, Self>, idx: usize) -> BufferHandle {
        let data = array.data();
        BufferHandle::new_host(match (idx, &data.validity) {
            (0, _) => ByteBuffer::from(data.payload.clone()),
            (1, PageValidity::Nullable { valid, .. }) => valid.inner().clone(),
            _ => unreachable!("invalid page buffer"),
        })
    }

    fn buffer_name(_array: ArrayView<'_, Self>, idx: usize) -> Option<String> {
        ["payload", "validity"].get(idx).map(|s| s.to_string())
    }

    fn with_buffers(
        &self,
        array: ArrayView<'_, Self>,
        buffers: &[BufferHandle],
    ) -> VortexResult<ArrayParts<Self>> {
        let mut data = array.data().clone();
        data.payload = buffers[0].as_host().clone().into_bytes();
        if let PageValidity::Nullable { valid, .. } = &mut data.validity {
            *valid = BitBuffer::new_with_offset(
                buffers[1].as_host().clone(),
                valid.len(),
                valid.offset(),
            );
        }
        Ok(ArrayParts::new(
            Self,
            array.dtype().clone(),
            array.len(),
            data,
            Default::default(),
        ))
    }

    fn slot_name(_array: ArrayView<'_, Self>, idx: usize) -> String {
        debug_assert!(false, "ParquetPage has no child slots, got index {idx}");
        String::new()
    }

    fn execute(array: Array<Self>, ctx: &mut ExecutionCtx) -> VortexResult<ExecutionResult> {
        let decoded = array
            .data()
            .decode(array.dtype(), 0..array.len(), None, ctx)?;
        Ok(ExecutionResult::done(decoded))
    }
}

impl OperationsVTable<ParquetPage> for ParquetPage {
    type ProbeState = ();

    fn scalar_at(
        array: ArrayView<'_, ParquetPage>,
        index: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Scalar> {
        let decoded = array
            .data()
            .decode(array.dtype(), index..index + 1, None, ctx)?;
        decoded.execute_scalar(0, ctx)
    }
}

impl ValidityVTable<ParquetPage> for ParquetPage {
    fn validity(array: ArrayView<'_, ParquetPage>) -> VortexResult<Validity> {
        array
            .data()
            .values(array.len())?
            .validity(array.dtype().nullability(), None)
    }
}

/// Keep byte kernels available when a listing widens nullability.
impl CastReduce for ParquetPage {
    fn cast(array: ArrayView<'_, Self>, dtype: &DType) -> VortexResult<Option<ArrayRef>> {
        if array.dtype().is_nullable() || array.dtype().as_nullable() != *dtype {
            return Ok(None);
        }
        Self::try_new(array.data().clone(), dtype.clone(), array.len()).map(Some)
    }
}

impl ByteLengthKernel for ParquetPage {
    fn byte_length(
        array: ArrayView<'_, Self>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let data = array.data();
        if data.column.physical_type() != PhysicalType::BYTE_ARRAY
            || data.encoding != Encoding::PLAIN
        {
            return Ok(None);
        }
        let page = data.values(array.len())?;
        let mut lengths = ctx.allocator().with_capacity(array.len());
        PlainDecoder::plain_lengths(&page, array.dtype().is_utf8(), &mut lengths)?;
        let validity = page.validity(array.dtype().nullability(), Some(ctx.allocator()))?;
        Ok(Some(
            PrimitiveArray::new(lengths.freeze(), validity).into_array(),
        ))
    }
}

impl LikeKernel for ParquetPage {
    fn like(
        array: ArrayView<'_, Self>,
        pattern: &ArrayRef,
        options: LikeOptions,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let data = array.data();
        if data.encoding != Encoding::PLAIN || !array.dtype().is_utf8() {
            return Ok(None);
        }
        let Some(pattern_value) = pattern.as_constant() else {
            return Ok(None);
        };
        let Some(text) = pattern_value.as_utf8().value() else {
            return Ok(None);
        };
        let Some(literal) = scandal::expr::like_substring(options, text.as_str()) else {
            return Ok(None);
        };
        let page = data.values(array.len())?;
        let bits =
            PlainDecoder::contains(&page, literal.as_bytes(), options.negated, ctx.allocator())?;
        let nullable = array.dtype().is_nullable() || pattern.dtype().is_nullable();
        let validity = page.validity(Nullability::from(nullable), Some(ctx.allocator()))?;
        Ok(Some(BoolArray::new(bits, validity).into_array()))
    }
}

impl FilterKernel for ParquetPage {
    fn filter(
        array: ArrayView<'_, Self>,
        mask: &Mask,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        array
            .data()
            .decode(
                array.dtype(),
                0..array.len(),
                (!mask.all_true()).then_some(mask),
                ctx,
            )
            .map(Some)
    }
}

impl SliceReduce for ParquetPage {
    fn slice(array: ArrayView<'_, Self>, range: Range<usize>) -> VortexResult<Option<ArrayRef>> {
        ParquetPage::try_new(
            array.data().clone().sliced(range.start),
            array.dtype().clone(),
            range.len(),
        )
        .map(Some)
    }
}
