//! Owners of the buffers borrowed by scandal_iceblood_view until batch release.
pub(crate) mod dictionary;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    Constant, ExtensionArray, PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex_array::dtype::{DType, NativePType, PType};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::{Buffer, BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_temporal::datetime::{TimeUnit, Timestamp};

pub(super) enum Values {
    Omitted,
    Dictionary(ByteBuffer, Buffer<u64>, dictionary::Codes),
    Int(Buffer<i64>),
    Nullable(Buffer<i64>, Buffer<u64>),
    UInt(Buffer<u64>),
    Bytes(ByteBuffer, Buffer<u64>),
}

pub(super) fn batch(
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
                && let Some(values) = Values::dictionary(field, ctx)?
            {
                return Ok(values);
            }
            let wire = request.and_then(|r| r.projections.get(i));
            if wire.is_some_and(|w| w == b"skip") {
                return Ok(Values::Omitted);
            }
            Values::export(field.clone(), wire.is_some_and(Vec::is_empty), ctx)
        })
        .collect()
}

impl Values {
    pub(super) fn export(
        array: ArrayRef,
        physical: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let scale = match array.dtype() {
            DType::Binary(_) | DType::Utf8(_) => {
                let array = array.execute::<VarBinViewArray>(ctx)?;
                if !array.all_valid(ctx)? {
                    vortex_bail!("null values unsupported")
                }
                return Self::pack(array, ctx);
            }
            DType::Primitive(..) => 1,
            DType::Extension(ext) if ext.is::<Timestamp>() => {
                match ext.metadata_opt::<Timestamp>().map(|ts| ts.unit) {
                    Some(TimeUnit::Seconds) => 1_000_000,
                    Some(TimeUnit::Milliseconds) => 1_000,
                    Some(TimeUnit::Microseconds) => 1,
                    _ => vortex_bail!("unsupported timestamp unit"),
                }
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
        let values = storage.execute::<PrimitiveArray>(ctx)?;
        let valid = values.validity()?.execute_mask(values.len(), ctx)?;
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
        let mut words =
            BufferMut::with_capacity_in(data.len().div_ceil(64), ctx.allocator().clone());
        for start in (0..data.len()).step_by(64) {
            let mut word = 0;
            for bit in 0..64.min(data.len() - start) {
                word |= u64::from(valid.value(start + bit)) << bit;
            }
            words.push(word);
        }
        Ok(Self::Nullable(data, words.freeze()))
    }

    fn widen<T: NativePType + Into<i64>>(values: &PrimitiveArray, ctx: &ExecutionCtx) -> Self {
        let mut out = BufferMut::with_capacity_in(values.len(), ctx.allocator().clone());
        out.extend_trusted(values.as_slice::<T>().iter().copied().map(Into::into));
        Self::Int(out.freeze())
    }

    fn pack(array: VarBinViewArray, ctx: &ExecutionCtx) -> VortexResult<Self> {
        let mut offsets = BufferMut::with_capacity_in(array.len() + 1, ctx.allocator().clone());
        offsets.push(0);
        let mut end = 0usize;
        for view in array.views() {
            end = end
                .checked_add(view.len() as usize)
                .ok_or_else(|| vortex_err!("binary offset overflow"))?;
            offsets.push(end as u64);
        }
        let mut bytes = BufferMut::with_capacity_in(end, ctx.allocator().clone());
        let views = array.resolved_views();
        for row in 0..array.len() {
            bytes.extend_from_slice(views.bytes(row));
        }
        Ok(Self::Bytes(bytes.freeze(), offsets.freeze()))
    }
}

#[cfg(test)]
mod tests {
    use super::Values;
    use super::dictionary::scandal_iceblood_codes;
    use crate::vectors::{
        Column, owned, scandal_batch, scandal_iceblood_column, scandal_iceblood_release,
        scandal_iceblood_vectors_export,
    };
    use allocator_api2::alloc::{AllocError, Allocator, Global};
    use scandal::{kernel::RowSet, scan::Batch};
    use std::alloc::Layout;
    use std::ops::Range;
    use std::ptr::NonNull;
    use std::ptr::null_mut;
    use std::sync::{Arc, Mutex};
    use vortex_array::arrays::StructArray;
    use vortex_array::arrays::{
        ConstantArray, DictArray, ExtensionArray, PrimitiveArray, VarBinViewArray,
    };
    use vortex_array::memory::MemorySessionExt;
    use vortex_array::scalar::Scalar;
    use vortex_array::validity::Validity;
    use vortex_array::{IntoArray, VortexSessionExecute};
    use vortex_buffer::BufferAllocatorRef;
    use vortex_expr::{ArrayExprExt, root};
    use vortex_functions::expr::byte_length;
    use vortex_temporal::datetime::{TimeUnit, Timestamp, TimestampOptions};

    #[derive(Clone, Debug, Default)]
    #[allow(
        clippy::disallowed_types,
        reason = "test-only tracking of allocation addresses"
    )]
    struct Tracking(Arc<Mutex<Vec<Range<usize>>>>);

    // SAFETY: all allocation and deallocation requests pass through to Global.
    unsafe impl Allocator for Tracking {
        fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            let bytes = Global.allocate(layout)?;
            let start = bytes.as_ptr().cast::<u8>() as usize;
            self.0.lock().unwrap().push(start..start + bytes.len());
            Ok(bytes)
        }

        unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
            self.0
                .lock()
                .unwrap()
                .retain(|range| range.start != ptr.as_ptr() as usize);
            // SAFETY: ptr and layout came from the corresponding Global allocation.
            unsafe { Global.deallocate(ptr, layout) };
        }
    }

    #[test]
    fn nullable_integer_view_packs_validity_across_words() {
        let session = scandal::session::new_scan_session();
        let input = PrimitiveArray::from_option_iter(
            (0..67_i32).map(|i| matches!(i, 0 | 63 | 65).then_some(i)),
        );
        let array = StructArray::from_fields(&[("x", input.into_array())])
            .unwrap()
            .into_array();
        let batch = owned(scandal_batch {
            session,
            batch: Batch::new(0, RowSet::empty(), array),
        });
        // SAFETY: the view borrows buffers until the exclusive handle is released.
        unsafe {
            let h = scandal_iceblood_vectors_export(batch, 1, false, null_mut());
            assert!(!h.is_null());
            let mut view = Column::default();
            assert!(scandal_iceblood_column(h, 0, &mut view, null_mut()));
            assert_eq!(view.kind, 1);
            assert_eq!(
                std::slice::from_raw_parts(view.offsets, 2),
                &[1 | (1 << 63), 2]
            );
            assert_eq!(*view.values.cast::<i64>().add(65), 65);
            scandal_iceblood_release(h);
        }
    }

    #[test]
    fn signed_projection_buffers_use_the_host_allocator() {
        let tracking = Tracking::default();
        let session = scandal::session::new_scan_session()
            .with_allocator(BufferAllocatorRef::new(tracking.clone()));
        let mut ctx = session.create_execution_ctx();
        let strings = VarBinViewArray::from_iter_str(["", "é", "é", "💡"]).into_array();
        let input = StructArray::from_fields(&[("x", strings)])
            .unwrap()
            .into_array();
        for (wire, expected) in [
            ("bytes col 1:x", [0, 2, 2, 4]),
            ("eq bytes col 1:x int 2", [0, 1, 1, 0]),
        ] {
            let expr = crate::descriptor::project(wire.as_bytes(), input.dtype()).unwrap();
            let array = input.clone().apply(&expr).unwrap();
            let Values::Int(out) = Values::export(array, false, &mut ctx).unwrap() else {
                panic!()
            };
            assert_eq!(out.as_slice(), expected);
            let start = out.as_ptr() as usize;
            let end = start + size_of_val(out.as_slice());
            let live = || {
                tracking
                    .0
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|range| range.start <= start && end <= range.end)
            };
            assert!(live(), "{wire}");
            drop(out);
            assert!(!live());
        }
    }

    #[test]
    fn projected_byte_lengths_live_in_host_storage_until_release() {
        let tracking = Tracking::default();
        let session = scandal::session::new_scan_session()
            .with_allocator(BufferAllocatorRef::new(tracking.clone()));
        let mut ctx = session.create_execution_ctx();
        let strings = VarBinViewArray::from_iter_str(["", "é", "é", "💡"]).into_array();
        let lengths = strings.apply(&byte_length(root())).unwrap();
        let Values::UInt(out) = Values::export(lengths, false, &mut ctx).unwrap() else {
            panic!()
        };
        assert_eq!(out.as_slice(), &[0, 2, 2, 4]);
        let start = out.as_ptr() as usize;
        let end = start + size_of_val(out.as_slice());
        let live = || {
            tracking
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|range| range.start <= start && end <= range.end)
        };
        assert!(live());
        drop(out);
        assert!(!live());
    }

    #[test]
    fn constants_export_in_host_storage_until_release() {
        let tracking = Tracking::default();
        let session = scandal::session::new_scan_session()
            .with_allocator(BufferAllocatorRef::new(tracking.clone()));
        let mut ctx = session.create_execution_ctx();
        let counts = ConstantArray::new(Scalar::from(u64::MAX), 3).into_array();
        let Values::UInt(out) = Values::export(counts, false, &mut ctx).unwrap() else {
            panic!()
        };
        assert_eq!(out.as_slice(), &[u64::MAX; 3]);
        let addr = out.as_ptr() as usize;
        let live = || tracking.0.lock().unwrap().iter().any(|r| r.contains(&addr));
        assert!(live());
        drop(out);
        assert!(!live());
        let value = Scalar::from(-7i64);
        let timestamp = Scalar::extension::<Timestamp>(
            TimestampOptions {
                unit: TimeUnit::Microseconds,
                tz: None,
            },
            value.clone(),
        );
        let storage = ConstantArray::new(value, 3).into_array();
        let wrapped =
            ExtensionArray::new(timestamp.dtype().as_extension().clone(), storage.clone())
                .into_array();
        for input in [
            storage,
            wrapped,
            ConstantArray::new(timestamp, 3).into_array(),
        ] {
            let Values::Int(out) = Values::export(input, true, &mut ctx).unwrap() else {
                panic!()
            };
            assert_eq!(out.as_slice(), &[-7; 3]);
            let start = out.as_ptr() as usize;
            let end = start + size_of_val(out.as_slice());
            let live = || {
                tracking
                    .0
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|range| range.start <= start && end <= range.end)
            };
            assert!(live());
            drop(out);
            assert!(!live());
        }
    }

    #[test]
    fn integer_export_borrows_the_page_until_release() {
        let tracking = Tracking::default();
        let session = scandal::session::new_scan_session()
            .with_allocator(BufferAllocatorRef::new(tracking.clone()));
        let mut ctx = session.create_execution_ctx();
        let page = ctx.allocator().copy_from([10i64, 20, 30]).freeze();
        let ptr = page.as_ptr();
        let input = PrimitiveArray::new(page.slice(1..), Validity::NonNullable).into_array();
        drop(page);
        let Values::Int(out) = Values::export(input, true, &mut ctx).unwrap() else {
            panic!()
        };
        assert_eq!(out.as_ptr(), ptr.wrapping_add(1));
        assert_eq!(out.as_slice(), &[20, 30]);
        let live = || {
            tracking
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|range| range.contains(&(ptr as usize)))
        };
        assert!(live());
        drop(out);
        assert!(!live());
    }

    #[test]
    fn borrowed_dictionary_retains_host_buffers_until_release() {
        let tracking = Tracking::default();
        let session = scandal::session::new_scan_session()
            .with_allocator(BufferAllocatorRef::new(tracking.clone()));
        let strings = VarBinViewArray::from_iter_nullable_bin([Some(&b"x"[..]), Some(b"yz")]);
        let codes = PrimitiveArray::from_iter([1u8, 0, 1]);
        let input = DictArray::try_new(codes.into_array(), strings.into_array())
            .unwrap()
            .into_array();
        let array = StructArray::from_fields(&[("x", input)])
            .unwrap()
            .into_array();
        let batch = owned(scandal_batch {
            session,
            batch: Batch::new(0, RowSet::empty(), array),
        });
        // SAFETY: this handle is exclusive, outputs are disjoint and we only
        // dereference borrowed pointers before releasing the batch.
        unsafe {
            let h = scandal_iceblood_vectors_export(batch, 1, true, null_mut());
            assert!(!h.is_null());
            let mut view = Column::default();
            let mut indices = std::ptr::null();
            let mut entries = 0;
            assert!(scandal_iceblood_column(h, 0, &mut view, null_mut()));
            assert!(scandal_iceblood_codes(
                h,
                0,
                &mut indices,
                &mut entries,
                null_mut()
            ));
            assert_eq!((view.kind, entries, view.bytes), (3, 2, 3));
            assert_eq!(std::slice::from_raw_parts(indices, 3), &[1, 0, 1]);
            assert_eq!(std::slice::from_raw_parts(view.offsets, 3), &[0, 1, 3]);
            assert_eq!(std::slice::from_raw_parts(view.values, 3), b"xyz");
            let tracked = |start: usize, len: usize| {
                tracking
                    .0
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|r| r.start <= start && start + len <= r.end)
            };
            let buffers = [
                (indices as usize, 12),
                (view.offsets as usize, 24),
                (view.values as usize, 3),
            ];
            assert!(buffers.iter().all(|&(p, n)| tracked(p, n)));
            scandal_iceblood_release(h);
            assert!(buffers.iter().all(|&(p, n)| !tracked(p, n)));
        }
    }
}
