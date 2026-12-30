//! Write complete PLAIN pages directly into their column or string backing.
use std::cell::RefCell;
use std::mem::MaybeUninit;

use vortex_array::dtype::NativePType;
use vortex_buffer::BufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use zstd::bulk::Decompressor;
use zstd::zstd_safe::WriteBuf;

use super::{AccumulatorInner, PageAccumulator, PageLayout, PlainDecoder};

thread_local! {
    static ZSTD: RefCell<Option<Decompressor<'static>>> = const { RefCell::new(None) };
}

struct Tail<'a, T> {
    slots: &'a mut [MaybeUninit<T>],
    filled: usize,
}

// SAFETY: the pointer and byte capacity cover exactly the borrowed slots.
// Only the prefix initialized by the decompressor is exposed as bytes.
unsafe impl<T> WriteBuf for Tail<'_, T> {
    fn as_slice(&self) -> &[u8] {
        // SAFETY: filled_until records initialized bytes, including partial words.
        unsafe { std::slice::from_raw_parts(self.slots.as_ptr().cast(), self.filled) }
    }

    fn capacity(&self) -> usize {
        std::mem::size_of_val(self.slots)
    }

    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.slots.as_mut_ptr().cast()
    }

    unsafe fn filled_until(&mut self, n: usize) {
        self.filled = n;
    }
}

impl<T: NativePType> Tail<'_, T> {
    fn inflate(
        out: &mut BufferMut<T>,
        input: &[u8],
        bytes: usize,
        count: usize,
    ) -> VortexResult<()> {
        vortex_ensure!(
            count.checked_mul(size_of::<T>()) == Some(bytes),
            "invalid PLAIN page size"
        );
        let start = out.len();
        out.reserve(count);
        let mut tail = Tail {
            slots: &mut out.spare_capacity_mut()[..count],
            filled: 0,
        };
        ZSTD.with_borrow_mut(|codec| {
            let decoder = match codec {
                Some(decoder) => decoder,
                None => codec.insert(Decompressor::new()?),
            };
            decoder.decompress_to_buffer(input, &mut tail)
        })
        .map_err(|e| vortex_err!("Parquet Zstd page decompression failed: {e}"))?;
        vortex_ensure!(tail.filled == bytes, "wrong decompressed PLAIN page size");
        // SAFETY: each of the count native words is fully written. Every bit
        // pattern is valid for the physical integer types used here.
        unsafe { out.set_len(start + count) };
        Ok(())
    }
}

impl PageAccumulator {
    pub(crate) fn inflate_plain(
        &mut self,
        input: &[u8],
        bytes: usize,
        rows: usize,
    ) -> VortexResult<()> {
        match (&mut self.inner, self.layout) {
            (AccumulatorInner::Fixed4(out), PageLayout::Fixed4)
                if cfg!(target_endian = "little") =>
            {
                Tail::inflate(out, input, bytes, rows)?;
            }
            (AccumulatorInner::Fixed8(out), PageLayout::Fixed8)
                if cfg!(target_endian = "little") =>
            {
                Tail::inflate(out, input, bytes, rows)?;
            }
            (
                AccumulatorInner::ByteArray { views, buffers, .. },
                PageLayout::ByteArray { utf8 },
            ) => {
                let mut payload = self.allocator.with_capacity::<u8>(bytes);
                Tail::inflate(&mut payload, input, bytes, bytes)?;
                if PlainDecoder::append_plain_range(
                    &payload,
                    0,
                    rows,
                    u32::try_from(buffers.len())?,
                    utf8,
                    views,
                    &mut self.increasing,
                )? {
                    buffers.push(payload.freeze());
                }
            }
            _ => vortex_bail!("incompatible PLAIN output layout"),
        }
        self.needs_decimal_check = true;
        self.rows += rows;
        Ok(())
    }
}
