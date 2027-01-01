//! Owners of the buffers borrowed by scandal_iceblood_view until batch release.
pub(crate) mod dictionary;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    BoolArray, Constant, ExtensionArray, PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex_array::dtype::{DType, NativePType, PType};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::{Buffer, BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_temporal::datetime::{Date, TimeUnit, Timestamp};

pub(super) enum Values {
    Omitted,
    Views(VarBinViewArray, Buffer<u64>, Option<dictionary::Codes>),
    Dictionary(ByteBuffer, Buffer<u64>, dictionary::Codes),
    Int(Buffer<i64>),
    Narrow(u32, ByteBuffer, Option<Buffer<u64>>),
    Nullable(Buffer<i64>, Buffer<u64>),
    UInt(Buffer<u64>),
    Bytes(ByteBuffer, Buffer<u64>),
    NullableBytes(ByteBuffer, Buffer<u64>),
}

pub(super) fn batch<const DIRECT: bool>(
    array: ArrayRef,
    columns: usize,
    dictionaries: bool,
    request: Option<&crate::Builder>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<Values>> {
    let rows = array.execute::<StructArray>(ctx)?;
    if rows.iter_unmasked_fields().len() != columns || !rows.all_valid(ctx)? {
        vortex_bail!("invalid output struct")
    }
    rows.iter_unmasked_fields()
        .enumerate()
        .map(|(i, field)| {
            if dictionaries
                && matches!(field.dtype(), DType::Utf8(_) | DType::Binary(_))
                && let Some(values) = Values::dictionary::<DIRECT>(field, ctx)?
            {
                return Ok(values);
            }
            let wire = request.and_then(|r| r.projections.get(i));
            if wire.is_some_and(|w| w == b"skip") {
                return Ok(Values::Omitted);
            }
            Values::export::<DIRECT>(field.clone(), wire.is_some_and(Vec::is_empty), ctx)
        })
        .collect()
}

impl Values {
    pub(super) fn export<const DIRECT: bool>(
        array: ArrayRef,
        physical: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let scale = match array.dtype() {
            DType::Binary(_) | DType::Utf8(_) => {
                let array = array.execute::<VarBinViewArray>(ctx)?;
                if !array.all_valid(ctx)? {
                    let valid = array.validity()?.execute_mask(array.len(), ctx)?;
                    return Self::pack_rows::<DIRECT>(array, ctx, true, |i| valid.value(i));
                }
                return Self::pack::<DIRECT>(array, ctx);
            }
            DType::Bool(_) => {
                let values = array.execute::<BoolArray>(ctx)?;
                let valid = values.validity()?.execute_mask(values.len(), ctx)?;
                let mut out = BufferMut::with_capacity_in(values.len(), ctx.allocator().clone());
                let bits = values.into_bit_buffer();
                for i in 0..bits.len() {
                    out.push(i64::from(bits.value(i)));
                }
                return Ok(Self::signed(
                    out.freeze(),
                    valid.all_true(),
                    |i| valid.value(i),
                    ctx,
                ));
            }
            DType::Primitive(..) => 1,
            DType::Extension(ext) if ext.metadata_opt::<Date>() == Some(&TimeUnit::Days) => 1,
            DType::Extension(ext) if ext.is::<Timestamp>() => {
                crate::schema::timestamp_scale(array.dtype())
                    .ok_or_else(|| vortex_err!("unsupported timestamp {}", array.dtype()))?
            }
            other => vortex_bail!("unsupported type {other}"),
        };
        // Preserve Constant(Timestamp) and unwrap Timestamp(Constant) before
        // Vortex can materialize either with its static allocator.
        let storage = if matches!(array.dtype(), DType::Extension(_)) && !array.is::<Constant>() {
            array
                .execute::<ExtensionArray>(ctx)?
                .storage_array()
                .clone()
        } else {
            array
        };
        if let Some(constant) = storage.as_opt::<Constant>()
            && matches!(storage.dtype(), DType::Extension(_))
            && constant.scalar().value().is_none()
        {
            return Ok(Self::Nullable(
                Buffer::full_in(0, storage.len(), ctx.allocator().clone()),
                Buffer::full_in(0, storage.len().div_ceil(64), ctx.allocator().clone()),
            ));
        }
        if let Some(constant) = storage.as_opt::<Constant>()
            && matches!(storage.dtype(), DType::Primitive(PType::U64, _))
        {
            let value = constant
                .scalar()
                .value()
                .ok_or_else(|| vortex_err!("null values unsupported"))?
                .as_primitive()
                .cast::<u64>()?;
            return Ok(Self::UInt(Buffer::full_in(
                value,
                storage.len(),
                ctx.allocator().clone(),
            )));
        }
        if let Some(constant) = storage.as_opt::<Constant>()
            && constant.scalar().value().is_some()
            && matches!(
                storage.dtype(),
                DType::Primitive(PType::I64, _) | DType::Extension(_)
            )
        {
            let value = constant
                .scalar()
                .value()
                .ok_or_else(|| vortex_err!("null values unsupported"))?
                .as_primitive()
                .cast::<i64>()?
                .checked_mul(scale)
                .ok_or_else(|| vortex_err!("timestamp overflow"))?;
            return Ok(Self::Int(Buffer::full_in(
                value,
                storage.len(),
                ctx.allocator().clone(),
            )));
        }
        // Constant expansion may use Vortex's static allocator.
        let borrow = physical && !storage.is::<Constant>();
        let values = storage.execute::<PrimitiveArray>(ctx)?;
        let valid = values.validity()?.execute_mask(values.len(), ctx)?;
        if borrow {
            // Private ibq_vectors kinds, in native byte order.
            let narrow = |kind, data| {
                let words = (!valid.all_true())
                    .then(|| Self::validity(valid.len(), |i| valid.value(i), ctx));
                Ok(Self::Narrow(kind, data, words))
            };
            match values.ptype() {
                PType::I8 => return narrow(6, values.into_buffer::<i8>().into_byte_buffer()),
                PType::I16 => return narrow(7, values.into_buffer::<i16>().into_byte_buffer()),
                PType::I32 => return narrow(8, values.into_buffer::<i32>().into_byte_buffer()),
                PType::U8 => return narrow(9, values.into_buffer::<u8>().into_byte_buffer()),
                PType::U16 => return narrow(10, values.into_buffer::<u16>().into_byte_buffer()),
                PType::U32 => return narrow(11, values.into_buffer::<u32>().into_byte_buffer()),
                _ => {}
            }
        }
        let result: VortexResult<Self> = match values.ptype() {
            PType::I8 => Ok(Self::widen::<i8>(&values, ctx)),
            PType::I16 => Ok(Self::widen::<i16>(&values, ctx)),
            PType::I32 => Ok(Self::widen::<i32>(&values, ctx)),
            PType::U8 => Ok(Self::widen::<u8>(&values, ctx)),
            PType::U16 => Ok(Self::widen::<u16>(&values, ctx)),
            PType::U32 => Ok(Self::widen::<u32>(&values, ctx)),
            // Vortex byte_length can materialize a static buffer. Primitive
            // arrays do not expose allocator provenance at this boundary.
            PType::U64 if !ctx.allocator().ptr_eq(BufferAllocatorRef::static_ref()) => {
                let lengths = ctx.allocator().copy_from(values.as_slice::<u64>());
                Ok(Self::UInt(lengths.freeze()))
            }
            PType::U64 => Ok(Self::UInt(values.into_buffer::<u64>())),
            // Scalar kernels (including casts) may allocate outside the session.
            // The host can borrow a physical page, but computed values have no
            // allocator provenance at this boundary.
            PType::I64
                if scale == 1
                    && !physical
                    && !ctx.allocator().ptr_eq(BufferAllocatorRef::static_ref()) =>
            {
                Ok(Self::Int(
                    ctx.allocator().copy_from(values.as_slice::<i64>()).freeze(),
                ))
            }
            PType::I64 if scale == 1 => Ok(Self::Int(values.into_buffer::<i64>())),
            PType::I64 => {
                let mut out = BufferMut::with_capacity_in(values.len(), ctx.allocator().clone());
                for (i, value) in values.as_slice::<i64>().iter().enumerate() {
                    if !valid.value(i) {
                        out.push(0);
                        continue;
                    }
                    out.push(
                        value
                            .checked_mul(scale)
                            .ok_or_else(|| vortex_err!("timestamp overflow"))?,
                    );
                }
                Ok(Self::Int(out.freeze()))
            }
            other => vortex_bail!("unsupported type {other}"),
        };
        let result = result?;
        if valid.all_true() {
            return Ok(result);
        }
        let Self::Int(data) = result else {
            vortex_bail!("null unsigned 64-bit values unsupported");
        };
        Ok(Self::signed(data, false, |i| valid.value(i), ctx))
    }

    fn signed(
        data: Buffer<i64>,
        all_valid: bool,
        valid: impl Fn(usize) -> bool,
        ctx: &ExecutionCtx,
    ) -> Self {
        if all_valid {
            return Self::Int(data);
        }
        let words = Self::validity(data.len(), valid, ctx);
        Self::Nullable(data, words)
    }

    fn validity(len: usize, valid: impl Fn(usize) -> bool, ctx: &ExecutionCtx) -> Buffer<u64> {
        let mut words = BufferMut::with_capacity_in(len.div_ceil(64), ctx.allocator().clone());
        Self::append_validity(&mut words, len, valid);
        words.freeze()
    }

    fn append_validity(words: &mut BufferMut<u64>, len: usize, valid: impl Fn(usize) -> bool) {
        for start in (0..len).step_by(64) {
            let mut word = 0;
            for bit in 0..64.min(len - start) {
                word |= u64::from(valid(start + bit)) << bit;
            }
            words.push(word);
        }
    }

    fn widen<T: NativePType + Into<i64>>(values: &PrimitiveArray, ctx: &ExecutionCtx) -> Self {
        let mut out = BufferMut::with_capacity_in(values.len(), ctx.allocator().clone());
        out.extend_trusted(values.as_slice::<T>().iter().copied().map(Into::into));
        Self::Int(out.freeze())
    }

    fn pack<const DIRECT: bool>(array: VarBinViewArray, ctx: &ExecutionCtx) -> VortexResult<Self> {
        Self::pack_rows::<DIRECT>(array, ctx, false, |_| true)
    }

    fn pack_rows<const DIRECT: bool>(
        array: VarBinViewArray,
        ctx: &ExecutionCtx,
        nullable: bool,
        valid: impl Fn(usize) -> bool,
    ) -> VortexResult<Self> {
        let len = array.len();
        let words = if nullable { len.div_ceil(64) } else { 0 };
        let mut offsets = BufferMut::with_capacity_in(len + 1 + words, ctx.allocator().clone());
        offsets.push(0);
        let mut end = 0usize;
        for (i, view) in array.views().iter().enumerate() {
            if valid(i) {
                end = end
                    .checked_add(view.len() as usize)
                    .ok_or_else(|| vortex_err!("binary offset overflow"))?;
            }
            offsets.push(end as u64);
        }
        if DIRECT && !nullable {
            return Ok(Self::Views(array, offsets.freeze(), None));
        }
        let mut bytes = BufferMut::with_capacity_in(end, ctx.allocator().clone());
        let views = array.resolved_views();
        for row in 0..len {
            if valid(row) {
                bytes.extend_from_slice(views.bytes(row));
            }
        }
        if nullable {
            Self::append_validity(&mut offsets, len, valid);
            Ok(Self::NullableBytes(bytes.freeze(), offsets.freeze()))
        } else {
            Ok(Self::Bytes(bytes.freeze(), offsets.freeze()))
        }
    }
}

#[cfg(test)]
mod tests;
