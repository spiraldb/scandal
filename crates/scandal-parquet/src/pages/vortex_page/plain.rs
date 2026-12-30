//! PLAIN conversions for the logical rows of an opened page.
use super::PageValues;
use crate::pages::hybrid_codes::scatter_try_fn_into;
use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

/// Input validity and the output bits to append for a page containing nulls.
pub(super) type Nulls<'a> = Option<(&'a BitBuffer, &'a mut BitBufferMut)>;

impl PageValues {
    fn visit_selected_rows(
        &self,
        mask: Option<&Mask>,
        mut visit: impl FnMut(usize) -> VortexResult<()>,
    ) -> VortexResult<()> {
        match mask {
            None => self.rows.clone().try_for_each(&mut visit),
            Some(mask) => mask
                .to_bit_buffer()
                .set_indices()
                .try_for_each(|i| visit(self.rows.start + i)),
        }
    }

    pub(super) fn check_width(&self, width: usize) -> VortexResult<()> {
        vortex_ensure!(
            self.validity.present_count().checked_mul(width) == Some(self.bytes.len()),
            "PLAIN page byte size mismatch"
        );
        Ok(())
    }

    fn append_nullable<T: Copy + Default + 'static>(
        &self,
        mask: Option<&Mask>,
        valid: &BitBuffer,
        bits: &mut BitBufferMut,
        out: &mut BufferMut<T>,
        read: impl Fn(usize) -> VortexResult<T>,
    ) -> VortexResult<()> {
        if mask.is_none() {
            let start = valid.count_range(0, self.rows.start);
            let present = valid.slice(self.rows.clone());
            bits.append_buffer(&present);
            scatter_try_fn_into(&present, T::default(), out, start, read)?;
            return Ok(());
        }
        let mut prior = 0;
        let mut physical = 0;
        self.visit_selected_rows(mask, |row| {
            physical += valid.count_range(prior, row);
            prior = row + 1;
            let present = valid.value(row);
            out.push(if present {
                read(physical)?
            } else {
                T::default()
            });
            bits.append(present);
            physical += usize::from(present);
            Ok(())
        })
    }

    pub(super) fn append_narrow<T: Copy + Default + 'static, const N: usize>(
        &self,
        mask: Option<&Mask>,
        nullable: Nulls<'_>,
        convert: impl Fn([u8; N]) -> (T, bool),
        out: &mut BufferMut<T>,
    ) -> VortexResult<()> {
        self.check_width(N)?;
        let (chunks, _) = self.bytes.as_chunks::<N>();
        if let Some((valid, bits)) = nullable {
            return self.append_nullable(mask, valid, bits, out, |i| {
                let (v, fits) = convert(chunks[i]);
                vortex_ensure!(fits, "PLAIN integer exceeds logical range");
                Ok(v)
            });
        }
        let slice_len = self.rows.len();
        let slice_offset = self.rows.start;
        let selected = mask.map_or(slice_len, Mask::true_count);
        out.reserve(selected);
        match mask {
            None | Some(Mask::AllTrue(_)) => {
                let base = out.len();
                let dst = &mut out.spare_capacity_mut()[..slice_len];
                // Validate the round trip alongside the stores. One reduction
                // lets the compiler pack the narrow words without a branch per row.
                let mut fits = true;
                for (slot, &chunk) in dst
                    .iter_mut()
                    .zip(&chunks[slice_offset..slice_offset + slice_len])
                {
                    let (value, valid) = convert(chunk);
                    slot.write(value);
                    fits &= valid;
                }
                vortex_ensure!(fits, "PLAIN integer exceeds logical range");
                // SAFETY: all `slice_len` slots written above.
                unsafe { out.set_len(base + slice_len) };
            }
            Some(Mask::AllFalse(_)) => {}
            Some(Mask::Values(values)) => {
                values.bit_buffer().try_for_each_set_index(|i| {
                    let (value, valid) = convert(chunks[slice_offset + i]);
                    vortex_ensure!(valid, "PLAIN integer exceeds logical range");
                    out.push(value);
                    Ok::<_, vortex_error::VortexError>(())
                })?;
            }
        }
        Ok(())
    }

    pub(super) fn append_decimal<T: Copy + Default + 'static>(
        &self,
        mask: Option<&Mask>,
        nullable: Nulls<'_>,
        width: usize,
        convert: impl Fn(&[u8]) -> VortexResult<T>,
        out: &mut BufferMut<T>,
    ) -> VortexResult<()> {
        self.check_width(width)?;
        let read = |i: usize| {
            let start = i * width;
            convert(&self.bytes[start..start + width])
        };
        if let Some((valid, bits)) = nullable {
            return self.append_nullable(mask, valid, bits, out, read);
        }
        self.visit_selected_rows(mask, |i| {
            out.push(read(i)?);
            Ok(())
        })
    }

    pub(super) fn append_bool(
        &self,
        mask: Option<&Mask>,
        nullable: Nulls<'_>,
        out: &mut BitBufferMut,
    ) -> VortexResult<()> {
        let page_rows = self.validity.present_count();
        let payload = &self.bytes;
        let slice_offset = self.rows.start;
        let slice_len = self.rows.len();
        let expected = page_rows.div_ceil(8);
        vortex_ensure!(
            payload.len() >= expected,
            "PLAIN BOOLEAN page too short: expected >= {expected}, got {}",
            payload.len()
        );
        if let Some((valid, out_valid)) = nullable {
            let present_count = page_rows;
            let bytes = payload.as_ref();
            if mask.is_none() {
                let mut p = if slice_offset == 0 {
                    0
                } else {
                    valid.count_range(0, slice_offset)
                };
                let sub_valid = if slice_offset == 0 && slice_len == valid.len() {
                    valid.clone()
                } else {
                    valid.slice(slice_offset..slice_offset + slice_len)
                };
                out_valid.append_buffer(&sub_valid);
                out.reserve(sub_valid.len());
                let src_bits =
                    BitBuffer::new(ByteBuffer::from(payload.slice(..expected)), present_count);
                let bit_chunks = sub_valid.chunks();
                for word in bit_chunks.iter() {
                    if word == 0 {
                        out.append_n(false, 64);
                    } else if word == !0u64 {
                        out.append_buffer(&src_bits.slice(p..p + 64));
                        p += 64;
                    } else {
                        let mut w = word;
                        for _ in 0..64 {
                            if (w & 1) != 0 {
                                out.append(((bytes[p >> 3] >> (p & 7)) & 1) != 0);
                                p += 1;
                            } else {
                                out.append(false);
                            }
                            w >>= 1;
                        }
                    }
                }
                let rem_len = bit_chunks.remainder_len();
                if rem_len > 0 {
                    let mut w = bit_chunks.remainder_bits();
                    for _ in 0..rem_len {
                        if (w & 1) != 0 {
                            out.append(((bytes[p >> 3] >> (p & 7)) & 1) != 0);
                            p += 1;
                        } else {
                            out.append(false);
                        }
                        w >>= 1;
                    }
                }
                return Ok(());
            }

            let mut prior = 0usize;
            let mut p = 0usize;
            return self.visit_selected_rows(mask, |row| {
                p += valid.count_range(prior, row);
                prior = row + 1;
                if valid.value(row) {
                    out.append(((bytes[p >> 3] >> (p & 7)) & 1) != 0);
                    out_valid.append(true);
                    p += 1;
                } else {
                    out.append(false);
                    out_valid.append(false);
                }
                Ok(())
            });
        }

        match mask {
            None | Some(Mask::AllTrue(_)) => {
                let bits = BitBuffer::new(ByteBuffer::from(payload.slice(..expected)), page_rows)
                    .slice(slice_offset..slice_offset + slice_len);
                out.append_buffer(&bits);
            }
            Some(Mask::AllFalse(_)) => {}
            Some(Mask::Values(values)) => {
                let bytes = payload.as_ref();
                out.reserve(values.true_count());
                values.bit_buffer().for_each_set_index(|i| {
                    let row = slice_offset + i;
                    out.append(((bytes[row >> 3] >> (row & 7)) & 1) != 0);
                });
            }
        }
        Ok(())
    }
}
