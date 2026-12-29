//! Zero-memset LZ4 raw & Hadoop block decompressors writing directly into `Vec<u8>` spare capacity.
//!
//! Avoids `parquet::compression::{LZ4RawCodec, LZ4HadoopCodec}`'s `output_buf.resize(offset + len, 0)`
//! zero-fill before decompression by decoding directly into `&mut [MaybeUninit<u8>]` and calling
//! `Vec::set_len` only after the exact declared byte count has been written.

use std::mem::MaybeUninit;
use std::ptr;

use vortex_error::{VortexResult, vortex_ensure, vortex_err};

/// Decompresses a raw LZ4 block directly into `output`'s spare capacity without zero-filling.
///
/// Validates that every byte of `expected_len` is written and all input bytes are consumed before
/// advancing `output.len()`.
pub(crate) fn decompress_raw_into(
    input: &[u8],
    output: &mut Vec<u8>,
    expected_len: usize,
) -> VortexResult<()> {
    let base_len = output.len();
    output.reserve(expected_len);
    let dst = &mut output.spare_capacity_mut()[..expected_len];
    let written = decode_block(input, dst)?;
    vortex_ensure!(
        written == expected_len,
        "LZ4_RAW uncompressed length mismatch: decoded {written}, expected {expected_len}"
    );
    // SAFETY: `decode_block` verified all `expected_len` slots in `dst` were initialized.
    unsafe {
        output.set_len(base_len + expected_len);
    }
    Ok(())
}

/// Attempts zero-memset Hadoop-framed LZ4 decompression directly into `output`'s spare capacity.
///
/// Returns `Ok(true)` if the input was valid Hadoop-framed LZ4 matching `expected_len`, or
/// `Ok(false)` if the input does not match Hadoop framing (so callers can fall back to
/// `parquet-rs`'s backward-compatible `LZ4HadoopCodec` for legacy framed/raw streams).
pub(crate) fn try_decompress_hadoop_into(
    mut input: &[u8],
    output: &mut Vec<u8>,
    expected_len: usize,
) -> VortexResult<bool> {
    const PREFIX_LEN: usize = 8;
    if expected_len == 0 && input.is_empty() {
        return Ok(true);
    }
    if input.len() < PREFIX_LEN {
        return Ok(false);
    }

    let base_len = output.len();
    output.reserve(expected_len);
    let dst = &mut output.spare_capacity_mut()[..expected_len];
    let mut written = 0usize;

    while input.len() >= PREFIX_LEN {
        let frame_decomp = u32::from_be_bytes([input[0], input[1], input[2], input[3]]) as usize;
        let frame_comp = u32::from_be_bytes([input[4], input[5], input[6], input[7]]) as usize;
        input = &input[PREFIX_LEN..];
        if input.len() < frame_comp || expected_len.saturating_sub(written) < frame_decomp {
            return Ok(false);
        }
        let Ok(n) = decode_block(
            &input[..frame_comp],
            &mut dst[written..written + frame_decomp],
        ) else {
            return Ok(false);
        };
        if n != frame_decomp {
            return Ok(false);
        }
        input = &input[frame_comp..];
        written += frame_decomp;
    }

    if !input.is_empty() || written != expected_len {
        return Ok(false);
    }

    // SAFETY: Every frame in `dst[..expected_len]` was initialized by `decode_block`.
    unsafe {
        output.set_len(base_len + expected_len);
    }
    Ok(true)
}

#[inline]
fn read_extra_len(src: &[u8], s: &mut usize, base: usize) -> VortexResult<usize> {
    let mut len = base;
    loop {
        let Some(&b) = src.get(*s) else {
            return Err(vortex_err!("Truncated LZ4 extended length"));
        };
        *s += 1;
        len = len
            .checked_add(usize::from(b))
            .ok_or_else(|| vortex_err!("LZ4 length overflow"))?;
        if b != 255 {
            return Ok(len);
        }
    }
}

#[inline]
fn decode_block(src: &[u8], dst: &mut [MaybeUninit<u8>]) -> VortexResult<usize> {
    let src_len = src.len();
    let dst_len = dst.len();
    let dst_ptr = dst.as_mut_ptr().cast::<u8>();
    let mut s = 0usize;
    let mut d = 0usize;

    while s < src_len {
        let token = src[s];
        s += 1;

        // 1. Literals
        let mut lit_len = usize::from(token >> 4);
        if lit_len == 15 {
            lit_len = read_extra_len(src, &mut s, 15)?;
        }
        if lit_len > 0 {
            if lit_len <= 16 && s + 16 <= src_len && d + 16 <= dst_len {
                // SAFETY: Both `src[s..s+16]` and `dst[d..d+16]` are in bounds and non-overlapping.
                unsafe {
                    ptr::copy_nonoverlapping(src.as_ptr().add(s), dst_ptr.add(d), 16);
                }
            } else {
                vortex_ensure!(
                    src_len - s >= lit_len && dst_len - d >= lit_len,
                    "LZ4 literal out of bounds (len={lit_len}, src_rem={}, dst_rem={})",
                    src_len - s,
                    dst_len - d
                );
                // SAFETY: Bounds verified above; `src` and `dst` are disjoint.
                unsafe {
                    ptr::copy_nonoverlapping(src.as_ptr().add(s), dst_ptr.add(d), lit_len);
                }
            }
            s += lit_len;
            d += lit_len;
        }

        // The last sequence of an LZ4 block ends immediately after its literals.
        if s == src_len {
            break;
        }

        // 2. Match offset (2-byte little-endian) + match length (+4).
        vortex_ensure!(src_len - s >= 2, "Truncated LZ4 match offset");
        let offset = usize::from(u16::from_le_bytes([src[s], src[s + 1]]));
        s += 2;
        vortex_ensure!(
            offset > 0 && offset <= d,
            "Invalid LZ4 match offset {offset} at position {d}"
        );

        let mut match_len = usize::from(token & 0x0F) + 4;
        if (token & 0x0F) == 15 {
            match_len = read_extra_len(src, &mut s, 19)?;
        }

        let end = d
            .checked_add(match_len)
            .ok_or_else(|| vortex_err!("LZ4 match end overflow"))?;
        vortex_ensure!(
            end <= dst_len,
            "LZ4 match overflows output buffer (end={end}, dst_len={dst_len})"
        );

        // Invariant: `dst[..d]` is strictly initialized. Every fast path below only reads
        // strictly `< cur` (already initialized).
        if offset >= 8 && match_len <= 16 && d + 16 <= dst_len {
            // SAFETY: `offset >= 8` and `offset <= d` ensure `[d-offset..d-offset+8]` is strictly
            // in `[0..d)`. After copying 8 bytes to `[d..d+8)`, the second 8-byte copy reads
            // strictly from `[0..d+8)`.
            unsafe {
                let dp = dst_ptr.add(d);
                let sp = dp.sub(offset);
                ptr::copy_nonoverlapping(sp, dp, 8);
                ptr::copy_nonoverlapping(sp.add(8), dp.add(8), 8);
            }
        } else if offset >= 16 && end + 16 <= dst_len {
            // SAFETY: `offset >= 16` ensures every 16-byte load reads strictly `< cur` and
            // `end + 16 <= dst_len` keeps the final store in bounds.
            unsafe {
                let mut cur = d;
                let mut dp = dst_ptr.add(d);
                let mut sp = dp.sub(offset);
                while cur < end {
                    ptr::copy_nonoverlapping(sp, dp, 16);
                    sp = sp.add(16);
                    dp = dp.add(16);
                    cur += 16;
                }
            }
        } else if offset == 1 {
            // SAFETY: `d >= 1`, so `dst[d - 1]` is initialized; `d + match_len <= dst_len`.
            unsafe {
                let byte = *dst_ptr.add(d - 1);
                ptr::write_bytes(dst_ptr.add(d), byte, match_len);
            }
        } else if offset < 16 && end + 16 <= dst_len {
            // SAFETY: Doubling the initialized pattern only copies strictly initialized bytes
            // `< cur`, followed by 16-byte copies with stride >= 16.
            unsafe {
                let base = dst_ptr.add(d - offset);
                let mut cur = d;
                let mut span = offset;
                while span < 16 && cur < end {
                    let copy_n = span.min(end - cur);
                    ptr::copy_nonoverlapping(base, dst_ptr.add(cur), copy_n);
                    cur += copy_n;
                    span += copy_n;
                }
                let mut sp = dst_ptr.add(cur - span);
                let mut dp = dst_ptr.add(cur);
                while cur < end {
                    ptr::copy_nonoverlapping(sp, dp, 16);
                    sp = sp.add(16);
                    dp = dp.add(16);
                    cur += 16;
                }
            }
        } else {
            let mut cur = d;
            while cur < end {
                dst[cur] = dst[cur - offset];
                cur += 1;
            }
        }
        d = end;
    }

    Ok(d)
}

#[cfg(test)]
mod tests {
    use parquet::basic::Compression;
    use parquet::compression::{CodecOptionsBuilder, create_codec};
    use vortex_error::{VortexResult, vortex_err};

    use super::{decompress_raw_into, try_decompress_hadoop_into};

    fn compress_with(compression: Compression, input: &[u8]) -> VortexResult<Vec<u8>> {
        let opts = CodecOptionsBuilder::default().build();
        let mut codec = create_codec(compression, &opts)
            .map_err(|e| vortex_err!("{e}"))?
            .ok_or_else(|| vortex_err!("missing codec {compression:?}"))?;
        let mut out = Vec::new();
        codec
            .compress(input, &mut out)
            .map_err(|e| vortex_err!("{e}"))?;
        Ok(out)
    }

    #[test]
    fn lz4_raw_and_hadoop_roundtrip_edge_cases() -> VortexResult<()> {
        let mut cases: Vec<Vec<u8>> = vec![
            vec![],
            vec![7],
            b"short literal only".to_vec(),
            vec![b'Z'; 4096],
            b"ab".repeat(512),
            b"abc".repeat(512),
            b"abcd".repeat(512),
            b"1234567".repeat(400),
            b"12345678".repeat(400),
            b"0123456789abcde".repeat(300),
            b"0123456789abcdef".repeat(300),
        ];
        // Long incompressible literal (> 255 + 15 bytes) + long matches (> 255 + 19 bytes).
        let mut mixed = Vec::with_capacity(64 * 1024);
        let mut x = 0x1234_5678u32;
        for _ in 0..4096 {
            x = x.wrapping_mul(1664525).wrapping_add(1013904223);
            mixed.push((x >> 24) as u8);
        }
        mixed.extend_from_slice(&vec![0xAA; 1024]);
        let snapshot = mixed.clone();
        mixed.extend_from_slice(&snapshot);
        cases.push(mixed);

        for case in &cases {
            let comp_raw = compress_with(Compression::LZ4_RAW, case)?;
            let mut out = vec![0xDE, 0xAD];
            decompress_raw_into(&comp_raw, &mut out, case.len())?;
            assert_eq!(&out[..2], &[0xDE, 0xAD]);
            assert_eq!(&out[2..], case.as_slice());

            let comp_hadoop = compress_with(Compression::LZ4, case)?;
            let mut out_h = vec![0xBE, 0xEF];
            let ok = try_decompress_hadoop_into(&comp_hadoop, &mut out_h, case.len())?;
            assert!(ok);
            assert_eq!(&out_h[..2], &[0xBE, 0xEF]);
            assert_eq!(&out_h[2..], case.as_slice());
        }
        Ok(())
    }

    #[test]
    fn lz4_raw_rejects_corrupt_streams() {
        let mut out = Vec::new();
        // Invalid zero offset
        assert!(decompress_raw_into(&[0x10, b'a', 0x00, 0x00], &mut out, 5).is_err());
        // Offset exceeding decoded prefix
        assert!(decompress_raw_into(&[0x10, b'a', 0x05, 0x00], &mut out, 5).is_err());
        // Output size mismatch
        assert!(decompress_raw_into(&[0x30, b'a', b'b', b'c'], &mut out, 4).is_err());
        // Truncated literal
        assert!(decompress_raw_into(&[0x50, b'a', b'b'], &mut out, 5).is_err());
    }
}
