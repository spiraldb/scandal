use std::sync::Arc;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{Chunked, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{Alignment, BufferMut};
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;

use super::recipe::{MergeRecipe, Step};
use super::validity::{OutputValidity, append_chunks};

#[inline]
#[allow(clippy::cast_possible_truncation)]
fn rebase_binary_view(view: BinaryView, buf_offset: u32) -> BinaryView {
    let raw = view.as_u128();
    if (raw as u32) <= 12 || buf_offset == 0 {
        view
    } else {
        BinaryView::from(raw.wrapping_add(u128::from(buf_offset) << 64))
    }
}

enum StreamViews {
    Empty,
    Single {
        vbv: VarBinViewArray,
        off: u32,
        mask: Mask,
    },
    PreRebased {
        buf: BufferMut<BinaryView>,
        mask: Mask,
    },
}

impl StreamViews {
    fn prepare(
        chunks: &[ArrayRef],
        combined_buffers: &mut Vec<BufferHandle>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        if chunks.is_empty() {
            return Ok(Self::Empty);
        }
        if chunks.len() == 1 && chunks[0].as_opt::<Chunked>().is_none() {
            let arr = &chunks[0];
            let mask = arr.validity()?.execute_mask(arr.len(), ctx)?;

            let vbv = arr.clone().execute::<VarBinViewArray>(ctx)?;
            let off = u32::try_from(combined_buffers.len())
                .map_err(|_| vortex_err!("VarBinView buffer count exceeds u32::MAX"))?;
            combined_buffers.extend(vbv.data_buffers().iter().cloned());
            return Ok(Self::Single { vbv, off, mask });
        }

        let total_s_len: usize = chunks.iter().map(ArrayRef::len).sum();
        let mut s_views = BufferMut::<BinaryView>::with_capacity_aligned(
            total_s_len,
            Alignment::of::<BinaryView>(),
        );

        let mask = append_chunks(chunks, total_s_len, |leaf| {
            let mask = leaf.validity()?.execute_mask(leaf.len(), ctx)?;
            let vbv = leaf.clone().execute::<VarBinViewArray>(ctx)?;
            let off = u32::try_from(combined_buffers.len())
                .map_err(|_| vortex_err!("VarBinView buffer count exceeds u32::MAX"))?;
            combined_buffers.extend(vbv.data_buffers().iter().cloned());
            let src = vbv.views();
            if off == 0 {
                s_views.extend_from_slice(src);
            } else {
                for &v in src {
                    s_views.push(rebase_binary_view(v, off));
                }
            }

            Ok(mask)
        })?;
        Ok(Self::PreRebased { buf: s_views, mask })
    }

    fn mask(&self) -> Option<&Mask> {
        match self {
            Self::Empty => None,
            Self::Single { mask, .. } | Self::PreRebased { mask, .. } => Some(mask),
        }
    }

    fn append_span(&self, start: usize, len: usize, out: &mut BufferMut<BinaryView>) {
        let src = &self.as_slice()[start..start + len];
        let offset = self.residual_offset();
        if offset == 0 {
            out.extend_from_slice(src);
        } else {
            for &view in src {
                out.push(rebase_binary_view(view, offset));
            }
        }
    }
    #[inline]
    fn as_slice(&self) -> &[BinaryView] {
        match self {
            Self::Empty => &[],
            Self::Single { vbv, .. } => vbv.views(),
            Self::PreRebased { buf, .. } => buf.as_slice(),
        }
    }

    #[inline]
    const fn residual_offset(&self) -> u32 {
        match self {
            Self::Single { off, .. } => *off,
            Self::Empty | Self::PreRebased { .. } => 0,
        }
    }
}

/// Share one buffer table and rebase single-chunk views as they are gathered.
pub(super) fn assemble_varbin(
    dtype: &DType,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let nullable = dtype.is_nullable();
    let num_streams = per_stream_chunks.len();
    let mut combined_buffers = Vec::new();
    let streams = per_stream_chunks
        .iter()
        .map(|chunks| StreamViews::prepare(chunks, &mut combined_buffers, ctx))
        .collect::<VortexResult<Vec<_>>>()?;

    let mut cursors = vec![0usize; num_streams];
    let (views, validity) = if streams
        .iter()
        .all(|stream| stream.mask().is_none_or(Mask::all_true))
    {
        let mut out =
            BufferMut::<BinaryView>::with_capacity_aligned(out_len, Alignment::of::<BinaryView>());
        recipe.visit(&mut cursors, |step| match step {
            Step::Span { stream, start, len } => streams[stream].append_span(start, len, &mut out),
            Step::Combined(group) => {
                if let Some((s, p)) = group.rows().next_back() {
                    out.push(rebase_binary_view(
                        streams[s].as_slice()[p],
                        streams[s].residual_offset(),
                    ));
                }
            }
        });
        (
            out,
            if nullable {
                Validity::AllValid
            } else {
                Validity::NonNullable
            },
        )
    } else {
        let mut out =
            BufferMut::<BinaryView>::zeroed_aligned(out_len, Alignment::of::<BinaryView>());
        let dst = out.as_mut_slice();
        let mut bits = OutputValidity::new(nullable, out_len);
        let mut pos = 0;
        recipe.visit(&mut cursors, |step| match step {
            Step::Span { stream, start, len } => {
                let source = &streams[stream];
                if let Some(mask) = source.mask() {
                    let offset = source.residual_offset();
                    let src = &source.as_slice()[start..start + len];
                    let target = &mut dst[pos..pos + len];
                    if mask.all_true() {
                        if offset == 0 {
                            target.copy_from_slice(src);
                        } else {
                            for (slot, &view) in target.iter_mut().zip(src) {
                                *slot = rebase_binary_view(view, offset);
                            }
                        }
                        bits.repeat(true, len);
                    } else {
                        for (i, &view) in src.iter().enumerate() {
                            let valid = mask.value(start + i);
                            if valid {
                                target[i] = rebase_binary_view(view, offset);
                            }
                            bits.push(valid);
                        }
                    }
                } else {
                    bits.repeat(false, len);
                }
                pos += len;
            }
            Step::Combined(group) => {
                let chosen = group
                    .rows()
                    .rev()
                    .find(|&(s, p)| streams[s].mask().is_some_and(|mask| mask.value(p)));
                if let Some((s, p)) = chosen {
                    dst[pos] =
                        rebase_binary_view(streams[s].as_slice()[p], streams[s].residual_offset());
                }
                bits.push(chosen.is_some());
                pos += 1;
            }
        });
        (out, bits.finish())
    };
    let views_handle = BufferHandle::new_host(views.freeze().into_byte_buffer());
    let buffers: Arc<[BufferHandle]> = Arc::from(combined_buffers);
    Ok(VarBinViewArray::new_handle(views_handle, buffers, dtype.clone(), validity).into_array())
}
