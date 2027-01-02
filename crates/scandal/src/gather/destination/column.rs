//! One output allocation for adjacent plain and dictionary fragments.
use super::Destination;
use smallvec::{SmallVec, smallvec};
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
#[cfg(feature = "arrow")]
use vortex_array::arrays::VarBinView;
#[cfg(feature = "arrow")]
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{
    Chunked, Decimal, DecimalArray, Dict, Extension, ExtensionArray, Filter, Primitive,
    PrimitiveArray,
};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, NativeDecimalType, NativePType, PType};
use vortex_array::validity::Validity;
use vortex_array::{
    ArrayRef, ExecutionCtx, IntoArray, match_each_decimal_value_type, match_each_native_ptype,
};
use vortex_buffer::Buffer;
#[cfg(feature = "arrow")]
use vortex_buffer::{BufferMut, ByteBuffer};
#[cfg(feature = "arrow")]
use vortex_error::vortex_err;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

enum Source<T> {
    Plain(Buffer<T>),
    Codes(Buffer<T>, Buffer<u32>, Mask),
}

#[cfg(feature = "arrow")]
enum ViewSource {
    Plain(Buffer<BinaryView>, Vec<ByteBuffer>),
    Codes(Buffer<BinaryView>, Vec<ByteBuffer>, Buffer<u32>, Mask),
}

/// A destination is sized by the surviving rows, independently of chunk boundaries.
pub(crate) struct Column<'a>(pub &'a ArrayRef, pub &'a ExecutionCtx);

impl<'a> Column<'a> {
    pub fn primitive<T: NativePType>(&self) -> Option<VortexResult<Buffer<T>>> {
        let buffer = |a: &ArrayRef| {
            let ext = a.as_opt::<Extension>();
            let p = ext
                .as_ref()
                .map_or(a, |e| e.storage_array())
                .as_opt::<Primitive>()?;
            (p.ptype() == T::PTYPE && p.buffer_handle().is_on_host()).then(|| p.to_buffer::<T>())
        };
        self.collect(buffer, std::convert::identity)
    }

    pub fn decimal<T: NativeDecimalType, U: Copy + 'static>(
        &self,
        convert: impl Fn(T) -> U + Copy,
    ) -> Option<VortexResult<Buffer<U>>> {
        self.collect(
            |a| {
                let d = a.as_opt::<Decimal>()?;
                (d.values_type() == T::DECIMAL_TYPE && d.buffer_handle().is_on_host())
                    .then(|| d.buffer::<T>())
            },
            convert,
        )
    }

    fn collect<T: Copy, U: Copy + 'static>(
        &self,
        buffer: impl Fn(&ArrayRef) -> Option<Buffer<T>>,
        convert: impl Fn(T) -> U + Copy,
    ) -> Option<VortexResult<Buffer<U>>> {
        let Self(array, ctx) = *self;
        fn page<T>(
            part: &ArrayRef,
            buffer: &impl Fn(&ArrayRef) -> Option<Buffer<T>>,
        ) -> Option<Source<T>> {
            if let Some(d) = part.as_opt::<Dict>() {
                let codes = d.codes();
                let (source, selection) = match (codes.as_opt::<Filter>(), codes.slots()) {
                    (Some(filter), [Some(child)]) => (child, filter.data().filter_mask().clone()),
                    _ => (codes, Mask::AllTrue(codes.len())),
                };
                let codes = source.as_opt::<Primitive>()?;
                if codes.ptype() != PType::U32
                    || !codes.buffer_handle().is_on_host()
                    || !all_valid(source)
                    || !all_valid(d.values())
                {
                    return None;
                }
                return Some(Source::Codes(
                    buffer(d.values())?,
                    codes.to_buffer::<u32>(),
                    selection,
                ));
            }
            all_valid(part).then_some(Source::Plain(buffer(part)?))
        }
        let parts = array.as_opt::<Chunked>();
        // Finish checking before decoding any page. A late cast or
        // null must not force the consumer to decode a prefix a second time.
        let pages: SmallVec<[_; 2]> = if let Some(parts) = &parts {
            parts
                .iter_chunks()
                .map(|p| page(p, &buffer))
                .collect::<Option<_>>()?
        } else {
            smallvec![page(array, &buffer)?]
        };
        let mut out = ctx.allocator().with_capacity(array.len());
        let mut append = |source| -> VortexResult<()> {
            let values = match source {
                Source::Plain(values) => values,
                Source::Codes(entries, codes, selection) => {
                    let true_count = selection.true_count();
                    if true_count == 0 {
                        vortex_ensure!(
                            codes.len() == selection.len(),
                            "wrong decoded page length"
                        );
                        return Ok(());
                    }
                    // Own the slice, so that writing a value cannot make its address stale.
                    let entries = entries.as_slice();
                    let mut out = Destination::new(&mut out, &selection);
                    let all_in_bounds = codes.is_empty()
                        || (!entries.is_empty()
                            && usize::try_from(codes.iter().copied().fold(0u32, u32::max))
                                .is_ok_and(|m| m < entries.len()));
                    if all_in_bounds {
                        if size_of::<T>() != size_of::<U>() && entries.len() < true_count {
                            let widened: Vec<U> = entries.iter().copied().map(convert).collect();
                            out.append_infallible(&codes, |i| {
                                // SAFETY: `all_in_bounds` verified every code in `codes` is `< entries.len() == widened.len()`.
                                unsafe { *widened.get_unchecked(i as usize) }
                            })?;
                        } else {
                            out.append_infallible(&codes, |i| {
                                // SAFETY: `all_in_bounds` verified every code in `codes` is `< entries.len()`.
                                convert(unsafe { *entries.get_unchecked(i as usize) })
                            })?;
                        }
                    } else {
                        out.append(&codes, |i| entries.get(i as usize).copied().map(convert))?;
                    }
                    return out.finish();
                }
            };
            Destination::new(&mut out, &Mask::AllTrue(values.len()))
                .append_infallible(&values, convert)
        };
        if let Err(e) = pages.into_iter().try_for_each(&mut append) {
            return Some(Err(e));
        }
        Some(Ok(out.freeze()))
    }

    #[cfg(feature = "arrow")]
    pub fn varbinview(&self) -> Option<VortexResult<(Buffer<BinaryView>, Vec<ByteBuffer>)>> {
        let Self(array, ctx) = *self;
        fn extract(a: &ArrayRef) -> Option<(Buffer<BinaryView>, Vec<ByteBuffer>)> {
            let v = a.as_opt::<VarBinView>()?;
            if !v.views_handle().is_on_host()
                || !v.data_buffers().iter().all(|b| b.is_on_host())
            {
                return None;
            }
            let views = Buffer::<BinaryView>::from_byte_buffer(v.views_handle().as_host().clone());
            let buffers = v
                .data_buffers()
                .iter()
                .map(|b| b.as_host().clone())
                .collect();
            Some((views, buffers))
        }
        fn page(part: &ArrayRef) -> Option<ViewSource> {
            if let Some(d) = part.as_opt::<Dict>() {
                let codes = d.codes();
                let (source, selection) = match (codes.as_opt::<Filter>(), codes.slots()) {
                    (Some(filter), [Some(child)]) => (child, filter.data().filter_mask().clone()),
                    _ => (codes, Mask::AllTrue(codes.len())),
                };
                let codes = source.as_opt::<Primitive>()?;
                if codes.ptype() != PType::U32
                    || !codes.buffer_handle().is_on_host()
                    || !all_valid(source)
                    || !all_valid(d.values())
                {
                    return None;
                }
                let (views, buffers) = extract(d.values())?;
                return Some(ViewSource::Codes(
                    views,
                    buffers,
                    codes.to_buffer::<u32>(),
                    selection,
                ));
            }
            if !all_valid(part) {
                return None;
            }
            let (views, buffers) = extract(part)?;
            Some(ViewSource::Plain(views, buffers))
        }
        let parts = array.as_opt::<Chunked>();
        let pages: SmallVec<[_; 2]> = if let Some(parts) = &parts {
            parts.iter_chunks().map(page).collect::<Option<_>>()?
        } else {
            smallvec![page(array)?]
        };
        let total_buffers: usize = pages
            .iter()
            .map(|p| match p {
                ViewSource::Plain(_, bufs) | ViewSource::Codes(_, bufs, _, _) => bufs.len(),
            })
            .sum();
        if u32::try_from(total_buffers).is_err() {
            return None;
        }
        let mut views: BufferMut<BinaryView> = ctx.allocator().with_capacity(array.len());
        let mut buffers: Vec<ByteBuffer> = Vec::with_capacity(total_buffers);
        for source in pages {
            match source {
                ViewSource::Plain(part_views, part_bufs) => {
                    if part_views.is_empty() {
                        continue;
                    }
                    let has_bufs = !part_bufs.is_empty();
                    let buf_offset = append_or_reuse_buffers(&mut buffers, part_bufs);
                    if buf_offset == 0 || !has_bufs {
                        views.extend_from_slice(part_views.as_slice());
                    } else if let Err(e) =
                        Destination::new(&mut views, &Mask::AllTrue(part_views.len()))
                            .append_infallible(part_views.as_slice(), |v| remap_view(v, buf_offset))
                    {
                        return Some(Err(e));
                    }
                }
                ViewSource::Codes(dict_views, part_bufs, codes, selection) => {
                    let true_count = selection.true_count();
                    if true_count == 0 {
                        if codes.len() != selection.len() {
                            return Some(Err(vortex_err!("wrong decoded page length")));
                        }
                        continue;
                    }
                    let has_bufs = !part_bufs.is_empty();
                    let buf_offset = append_or_reuse_buffers(&mut buffers, part_bufs);
                    let entries = dict_views.as_slice();
                    let mut out = Destination::new(&mut views, &selection);
                    let all_in_bounds = codes.is_empty()
                        || (!entries.is_empty()
                            && usize::try_from(codes.iter().copied().fold(0u32, u32::max))
                                .is_ok_and(|m| m < entries.len()));
                    let res = if all_in_bounds {
                        if buf_offset == 0 || !has_bufs {
                            out.append_infallible(&codes, |i| {
                                // SAFETY: `all_in_bounds` verified every code in `codes` is `< entries.len()`.
                                unsafe { *entries.get_unchecked(i as usize) }
                            })
                        } else if entries.len() < true_count {
                            let remapped: Vec<BinaryView> = entries
                                .iter()
                                .copied()
                                .map(|v| remap_view(v, buf_offset))
                                .collect();
                            out.append_infallible(&codes, |i| {
                                // SAFETY: `all_in_bounds` verified every code in `codes` is `< entries.len() == remapped.len()`.
                                unsafe { *remapped.get_unchecked(i as usize) }
                            })
                        } else {
                            out.append_infallible(&codes, |i| {
                                // SAFETY: `all_in_bounds` verified every code in `codes` is `< entries.len()`.
                                remap_view(unsafe { *entries.get_unchecked(i as usize) }, buf_offset)
                            })
                        }
                    } else {
                        out.append(&codes, |i| {
                            entries.get(i as usize).copied().map(|v| {
                                if buf_offset == 0 || !has_bufs {
                                    v
                                } else {
                                    remap_view(v, buf_offset)
                                }
                            })
                        })
                    };
                    if let Err(e) = res.and_then(|()| out.finish()) {
                        return Some(Err(e));
                    }
                }
            }
        }
        Some(Ok((views.freeze(), buffers)))
    }

    /// Use the input's validated type, including extension storage and view encoding.
    pub fn native(&self) -> Option<VortexResult<ArrayRef>> {
        self.storage(self.0.dtype())
    }

    fn storage(&self, dtype: &DType) -> Option<VortexResult<ArrayRef>> {
        let validity = Validity::from(dtype.nullability());
        match dtype {
            DType::Extension(t) => Some(
                self.storage(t.storage_dtype())?
                    .and_then(|a| Ok(ExtensionArray::try_new(t.clone(), a)?.into_array())),
            ),
            DType::Primitive(p, _) => match_each_native_ptype!(*p, |T| {
                Some(
                    self.primitive::<T>()?
                        .map(|b| PrimitiveArray::new(b, validity).into_array()),
                )
            }),
            DType::Decimal(d, _) => {
                let width = d.canonical_values_type();
                let out = match_each_decimal_value_type!(width, |T| {
                    self.decimal::<T, _>(std::convert::identity)?
                        .map(Buffer::into_byte_buffer)
                });
                Some(out.and_then(|bytes| {
                    Ok(DecimalArray::try_new_handle_from_trusted_values(
                        BufferHandle::new_host(bytes),
                        width,
                        *d,
                        validity,
                    )?
                    .into_array())
                }))
            }
            _ => None,
        }
    }
}

/// Reuse an existing contiguous slice of identical buffers (e.g. shared dictionary pages)
/// instead of duplicating buffers and remapping views.
#[cfg(feature = "arrow")]
fn append_or_reuse_buffers(buffers: &mut Vec<ByteBuffer>, part_bufs: Vec<ByteBuffer>) -> u32 {
    if part_bufs.is_empty() {
        return 0;
    }
    if let Some(pos) = buffers.windows(part_bufs.len()).position(|window| {
        window
            .iter()
            .zip(&part_bufs)
            .all(|(a, b)| a.as_ptr() == b.as_ptr() && a.len() == b.len())
    }) {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "caller verified total buffer count fits in u32"
        )]
        return pos as u32;
    }
    #[expect(
        clippy::cast_possible_truncation,
        reason = "caller verified total buffer count fits in u32"
    )]
    let offset = buffers.len() as u32;
    buffers.extend(part_bufs);
    offset
}

#[cfg(feature = "arrow")]
#[inline]
fn remap_view(mut view: BinaryView, buf_offset: u32) -> BinaryView {
    if !view.is_inlined() {
        view.as_view_mut().buffer_index += buf_offset;
    }
    view
}

fn all_valid(array: &ArrayRef) -> bool {
    matches!(
        array.validity(),
        Ok(Validity::NonNullable | Validity::AllValid)
    )
}
