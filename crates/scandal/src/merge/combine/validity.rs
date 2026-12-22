use vortex_array::ArrayRef;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::{BoolArray, Chunked};
use vortex_array::validity::Validity;
use vortex_buffer::{BitBuffer, BitBufferMut};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::recipe::{MergeRecipe, Step};

/// Collect validity alongside decoded leaves. Avoid a bitmap for all-valid chunks.
pub(super) fn append_chunks(
    chunks: &[ArrayRef],
    total_len: usize,
    mut append: impl FnMut(&ArrayRef) -> VortexResult<Mask>,
) -> VortexResult<Mask> {
    let mut chunk_masks = Vec::with_capacity(chunks.len());
    let mut append_leaf = |leaf: &ArrayRef| -> VortexResult<()> {
        chunk_masks.push(append(leaf)?);
        Ok(())
    };
    for raw_ch in chunks {
        if let Some(chunked) = raw_ch.as_opt::<Chunked>() {
            for sub in chunked.iter_chunks() {
                append_leaf(sub)?;
            }
        } else {
            append_leaf(raw_ch)?;
        }
    }

    let mask = if chunk_masks.iter().all(Mask::all_true) {
        Mask::new_true(total_len)
    } else {
        let mut bits = BitBufferMut::with_capacity(total_len);
        for m in chunk_masks {
            if m.all_true() {
                bits.append_n(true, m.len());
            } else if m.all_false() {
                bits.append_n(false, m.len());
            } else {
                for i in 0..m.len() {
                    bits.append(m.value(i));
                }
            }
        }
        Mask::from_buffer(bits.freeze())
    };

    Ok(mask)
}

pub(super) struct OutputValidity {
    nullable: bool,
    any_null: bool,
    bits: BitBufferMut,
}

impl OutputValidity {
    pub(super) fn new(nullable: bool, len: usize) -> Self {
        Self {
            nullable,
            any_null: false,
            bits: BitBufferMut::with_capacity(if nullable { len } else { 0 }),
        }
    }
    #[inline]
    pub(super) fn push(&mut self, valid: bool) {
        if self.nullable {
            self.bits.append(valid);
            self.any_null |= !valid;
        }
    }
    #[inline]
    pub(super) fn repeat(&mut self, valid: bool, len: usize) {
        if self.nullable {
            self.bits.append_n(valid, len);
            self.any_null |= !valid;
        }
    }
    pub(super) fn finish(self) -> Validity {
        if !self.nullable {
            Validity::NonNullable
        } else if !self.any_null {
            Validity::AllValid
        } else {
            Validity::from(self.bits.freeze())
        }
    }
}

pub(super) fn assemble_struct_validity(
    stream_struct_valid: &[Option<BoolArray>],
    struct_nullable: bool,
    recipe: &MergeRecipe,
    out_len: usize,
) -> Validity {
    if !struct_nullable {
        return Validity::NonNullable;
    }
    if stream_struct_valid.iter().all(Option::is_none) {
        return Validity::AllValid;
    }
    let bit_bufs: Vec<Option<BitBuffer>> = stream_struct_valid
        .iter()
        .map(|opt| opt.as_ref().map(BoolArrayExt::to_bit_buffer))
        .collect();
    let mut cursors = vec![0usize; stream_struct_valid.len()];

    let mut bits = OutputValidity::new(true, out_len);
    recipe.visit(&mut cursors, |step| match step {
        Step::Span { stream, start, len } => match &bit_bufs[stream] {
            Some(bb) => {
                for row in start..start + len {
                    bits.push(bb.value(row));
                }
            }
            None => bits.repeat(true, len),
        },
        Step::Combined(group) => bits.push(
            group
                .rows()
                .any(|(s, p)| bit_bufs[s].as_ref().is_none_or(|bb| bb.value(p))),
        ),
    });
    bits.finish()
}
