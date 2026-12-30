//! Borrow aligned PLAIN bytes or wrap the accumulated buffer in its logical type.
use super::{
    AccumulatorInner, PType, PageAccumulator, PageLayout, PageValues, PlainDecoder,
    finalize_validity,
};
use vortex_array::arrays::{BoolArray, ExtensionArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::DType;
use vortex_array::stats::{Precision, Stat};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, match_each_decimal_value_type};
use vortex_buffer::{Alignment, BitBuffer, Buffer, BufferAllocatorRef, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
impl PageValues {
    pub(crate) fn try_borrow(
        &self,
        allocator: &BufferAllocatorRef,
        layout: PageLayout,
        dtype: &DType,
    ) -> VortexResult<Option<ArrayRef>> {
        if !allocator.ptr_eq(BufferAllocatorRef::static_ref()) || !self.validity.is_all_present() {
            return Ok(None);
        }
        let payload = &self.bytes;
        let page_rows = self.validity.logical_len();
        let slice_offset = self.rows.start;
        let slice_len = self.rows.len();
        if layout == PageLayout::Bool {
            let expected = page_rows.div_ceil(8);
            vortex_ensure!(
                payload.len() >= expected,
                "PLAIN BOOLEAN page too short: expected >= {expected}, got {}",
                payload.len()
            );
            let bits = BitBuffer::new(ByteBuffer::from(payload.slice(..expected)), page_rows)
                .slice(slice_offset..slice_offset + slice_len);
            let validity = Validity::from(dtype.nullability());
            let storage = BoolArray::new(bits, validity).into_array();
            return Ok(Some(rewrap_extension(dtype, storage)?));
        }
        if !cfg!(target_endian = "little") {
            return Ok(None);
        }
        let (width, align) = match layout {
            PageLayout::Fixed4 => (4usize, Alignment::of::<u32>()),
            PageLayout::Fixed8 => (8usize, Alignment::of::<u64>()),
            PageLayout::NarrowInt32(_)
            | PageLayout::NarrowInt64(_)
            | PageLayout::FlbaDecimal { .. }
            | PageLayout::Bool
            | PageLayout::ByteArray { .. } => return Ok(None),
        };
        let expected = page_rows
            .checked_mul(width)
            .ok_or_else(|| vortex_err!("PLAIN page byte size overflow"))?;
        vortex_ensure!(
            payload.len() == expected,
            "PLAIN page byte size mismatch: expected {expected}, got {}",
            payload.len()
        );
        let byte_buf = ByteBuffer::from(
            payload.slice(slice_offset * width..(slice_offset + slice_len) * width),
        );
        if !byte_buf.is_aligned(align) {
            return Ok(None);
        }
        let validity = Validity::from(dtype.nullability());
        let storage = wrap_fixed_buffer(byte_buf, unwrap_extension_dtype(dtype), validity)?;
        Ok(Some(rewrap_extension(dtype, storage)?))
    }
}
impl PageAccumulator {
    pub(crate) fn finish(self, dtype: &DType) -> VortexResult<ArrayRef> {
        let validity = finalize_validity(self.validity, dtype)?;
        let storage_dtype = unwrap_extension_dtype(dtype);
        let storage = match self.inner {
            AccumulatorInner::Fixed1(out) => {
                wrap_fixed_buffer(out.freeze().into_byte_buffer(), storage_dtype, validity)?
            }
            AccumulatorInner::Fixed2(out) => {
                wrap_fixed_buffer(out.freeze().into_byte_buffer(), storage_dtype, validity)?
            }
            AccumulatorInner::Fixed4(out) => {
                wrap_fixed_buffer(out.freeze().into_byte_buffer(), storage_dtype, validity)?
            }
            AccumulatorInner::Fixed8(out) => {
                wrap_fixed_buffer(out.freeze().into_byte_buffer(), storage_dtype, validity)?
            }
            AccumulatorInner::FlbaI128(out) => {
                wrap_fixed_buffer(out.freeze().into_byte_buffer(), storage_dtype, validity)?
            }
            AccumulatorInner::Bool(out) => BoolArray::new(out.freeze(), validity).into_array(),
            AccumulatorInner::ByteArray { views, buffers, .. } => {
                let sorted = self.increasing.is_some()
                    && matches!(validity, Validity::NonNullable | Validity::AllValid);
                // SAFETY: Every view's buffer_index, offset, and UTF-8 validity was validated
                // against `buffers` during `append_page`, and `finalize_validity` guaranteed
                // `validity` matches `storage_dtype.nullability()`.
                let array = unsafe {
                    VarBinViewArray::new_unchecked(
                        views.freeze(),
                        buffers.into(),
                        storage_dtype.clone(),
                        validity,
                    )
                }
                .into_array();
                if sorted {
                    array
                        .statistics()
                        .set(Stat::IsSorted, Precision::Exact(true.into()));
                }
                array
            }
        };
        rewrap_extension(dtype, storage)
    }
}

#[inline]
fn unwrap_extension_dtype(mut dtype: &DType) -> &DType {
    while let DType::Extension(ext) = dtype {
        dtype = ext.storage_dtype();
    }
    dtype
}

fn rewrap_extension(dtype: &DType, storage: ArrayRef) -> VortexResult<ArrayRef> {
    if let DType::Extension(ext) = dtype {
        let inner = rewrap_extension(ext.storage_dtype(), storage)?;
        Ok(ExtensionArray::try_new(ext.clone(), inner)?.into_array())
    } else {
        Ok(storage)
    }
}

fn wrap_fixed_buffer(
    bytes: ByteBuffer,
    dtype: &DType,
    validity: Validity,
) -> VortexResult<ArrayRef> {
    match dtype {
        DType::Primitive(PType::I8, _) => {
            Ok(PrimitiveArray::new(Buffer::<i8>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::U8, _) => {
            Ok(PrimitiveArray::new(Buffer::<u8>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::I16, _) => {
            Ok(PrimitiveArray::new(Buffer::<i16>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::U16, _) => {
            Ok(PrimitiveArray::new(Buffer::<u16>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::I32, _) => {
            Ok(PrimitiveArray::new(Buffer::<i32>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::U32, _) => {
            Ok(PrimitiveArray::new(Buffer::<u32>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::F32, _) => {
            Ok(PrimitiveArray::new(Buffer::<f32>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::I64, _) => {
            Ok(PrimitiveArray::new(Buffer::<i64>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::U64, _) => {
            Ok(PrimitiveArray::new(Buffer::<u64>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::F64, _) => {
            Ok(PrimitiveArray::new(Buffer::<f64>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Decimal(dec_dt, _) => {
            let width = dec_dt.canonical_values_type();
            match_each_decimal_value_type!(width, |T| {
                PlainDecoder::checked_decimal(
                    Buffer::<T>::from_byte_buffer(bytes),
                    *dec_dt,
                    validity,
                )
            })
        }
        other => vortex_bail!("Unsupported ParquetPage fixed dtype {other}"),
    }
}
