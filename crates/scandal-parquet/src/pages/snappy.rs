//! Zero-memset raw Snappy decompressor writing directly into `Vec<u8>` spare capacity.
//!
//! Avoids `parquet::compression::SnappyCodec`'s `output_buf.resize(offset + len, 0)` zero-fill
//! before decompression by decoding directly into `&mut [MaybeUninit<u8>]` and calling
//! `Vec::set_len` only after the exact declared byte count has been written.

use std::mem::MaybeUninit;
use std::ptr;

use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

/// Precomputed lookup table for Snappy copy tag bytes (`tag & 0b11 != 0`).
///
/// Bit layout per `u16` entry:
/// - bits `11..14`: number of trailing offset bytes (`1`, `2`, or `4`)
/// - bits `8..11`: high 3 bits of offset for 1-byte copy tags (`0` for 2/4-byte tags)
/// - bits `0..8`: copy length (`1..=64`)
const TAG_TABLE: [u16; 256] = {
    let mut table = [0u16; 256];
    let mut i = 0u16;
    while i < 256 {
        let tag = i & 0b11;
        table[i as usize] = match tag {
            1 => {
                let len = ((i >> 2) & 0x07) + 4;
                let high_off = (i >> 5) & 0x07;
                (1u16 << 11) | (high_off << 8) | len
            }
            2 => {
                let len = (i >> 2) + 1;
                (2u16 << 11) | len
            }
            3 => {
                let len = (i >> 2) + 1;
                (4u16 << 11) | len
            }
            _ => 0,
        };
        i += 1;
    }
    table
};

const WORD_MASK: [usize; 5] = [0, 0xFF, 0xFFFF, 0xFF_FFFF, 0xFFFF_FFFF];

/// Decompresses a raw Snappy block directly into `output`'s spare capacity without zero-filling.
///
/// Validates that the Snappy header's declared uncompressed length matches `expected_len` and
/// that every byte of `expected_len` is written before advancing `output.len()`.
pub(crate) fn decompress_into(
    input: &[u8],
    output: &mut Vec<u8>,
    expected_len: usize,
) -> VortexResult<()> {
    vortex_ensure!(!input.is_empty(), "Empty Snappy input");
    let (declared_len, header_len) = read_snappy_header(input)?;
    vortex_ensure!(
        declared_len == expected_len,
        "Snappy uncompressed length mismatch: header={declared_len}, expected={expected_len}"
    );
    let src = &input[header_len..];
    if declared_len == 0 {
        vortex_ensure!(
            src.is_empty(),
            "Trailing bytes in empty Snappy block ({} bytes)",
            src.len()
        );
        return Ok(());
    }

    let base_len = output.len();
    output.reserve(declared_len);
    let dst = &mut output.spare_capacity_mut()[..declared_len];
    decode_body(src, dst)?;

    // SAFETY: `decode_body` verified that every slot in `dst[..declared_len]` was initialized.
    unsafe {
        output.set_len(base_len + declared_len);
    }
    Ok(())
}

#[inline]
fn read_snappy_header(input: &[u8]) -> VortexResult<(usize, usize)> {
    let mut acc: u64 = 0;
    let mut shift: u32 = 0;
    for (idx, &byte) in input.iter().take(5).enumerate() {
        if idx == 4 && byte > 0x0F {
            vortex_bail!("Snappy uncompressed length exceeds u32::MAX");
        }
        acc |= u64::from(byte & 0x7F) << shift;
        if (byte & 0x80) == 0 {
            let len = usize::try_from(acc)
                .map_err(|_| vortex_err!("Snappy uncompressed length exceeds usize"))?;
            return Ok((len, idx + 1));
        }
        shift += 7;
    }
    vortex_bail!("Truncated or invalid Snappy uncompressed length header");
}

#[inline]
fn decode_body(src: &[u8], dst: &mut [MaybeUninit<u8>]) -> VortexResult<()> {
    let dst_len = dst.len();
    let dst_ptr = dst.as_mut_ptr().cast::<u8>();
    let mut s = 0usize;
    let mut d = 0usize;

    while s < src.len() {
        let tag = src[s];
        s += 1;

        if (tag & 0b11) == 0 {
            let mut len = usize::from(tag >> 2) + 1;
            if len <= 16 && s + 16 <= src.len() && d + 16 <= dst_len {
                // SAFETY: Both `src[s..s+16]` and `dst[d..d+16]` are in bounds and non-overlapping.
                // Bytes beyond `d + len` remain uninitialized until overwritten or truncated at `d`.
                unsafe {
                    ptr::copy_nonoverlapping(src.as_ptr().add(s), dst_ptr.add(d), 16);
                }
                s += len;
                d += len;
                continue;
            }
            if len >= 61 {
                let byte_count = len - 60;
                vortex_ensure!(
                    src.len() - s >= byte_count,
                    "Truncated Snappy literal length"
                );
                let raw_len = if src.len() - s >= 4 {
                    let word = u32::from_le_bytes([src[s], src[s + 1], src[s + 2], src[s + 3]]);
                    word as usize & WORD_MASK[byte_count]
                } else {
                    let mut acc = 0usize;
                    for i in 0..byte_count {
                        acc |= usize::from(src[s + i]) << (8 * i);
                    }
                    acc
                };
                len = raw_len
                    .checked_add(1)
                    .ok_or_else(|| vortex_err!("Snappy literal length overflow"))?;
                s += byte_count;
            }
            vortex_ensure!(
                src.len() - s >= len && dst_len - d >= len,
                "Snappy literal out of bounds (len={len}, src_rem={}, dst_rem={})",
                src.len() - s,
                dst_len - d
            );
            // SAFETY: Bounds verified above; `src` and `dst` are disjoint allocations.
            unsafe {
                ptr::copy_nonoverlapping(src.as_ptr().add(s), dst_ptr.add(d), len);
            }
            s += len;
            d += len;
        } else {
            let entry = usize::from(TAG_TABLE[usize::from(tag)]);
            let num_bytes = entry >> 11;
            let len = entry & 0xFF;
            let trailer = if s + 4 <= src.len() {
                let word = u32::from_le_bytes([src[s], src[s + 1], src[s + 2], src[s + 3]]);
                word as usize & WORD_MASK[num_bytes]
            } else {
                vortex_ensure!(
                    src.len() - s >= num_bytes,
                    "Truncated Snappy copy offset ({num_bytes} bytes)"
                );
                match num_bytes {
                    1 => usize::from(src[s]),
                    2 => usize::from(u16::from_le_bytes([src[s], src[s + 1]])),
                    4 => u32::from_le_bytes([src[s], src[s + 1], src[s + 2], src[s + 3]]) as usize,
                    _ => unreachable!(),
                }
            };
            s += num_bytes;

            let offset = (entry & 0x0700) | trailer;
            vortex_ensure!(
                offset > 0 && offset <= d,
                "Invalid Snappy copy offset {offset} at position {d}"
            );
            let end = d
                .checked_add(len)
                .ok_or_else(|| vortex_err!("Snappy copy end overflow"))?;
            vortex_ensure!(
                end <= dst_len,
                "Snappy copy overflows output buffer (end={end}, dst_len={dst_len})"
            );

            // Invariant: `dst[..d]` is strictly initialized. Every fast path below only reads
            // from strictly `< d` (or bytes initialized by an earlier iteration in this copy).
            if offset >= 8 && len <= 16 && d + 16 <= dst_len {
                // SAFETY: `offset >= 8` and `offset <= d` ensure `[d-offset .. d-offset+8]` lies
                // strictly in `[0..d)` (initialized). After the first 8-byte copy initializes
                // `[d..d+8)`, `[d-offset+8 .. d-offset+16]` lies strictly in `[0..d+8)` (initialized).
                unsafe {
                    let dp = dst_ptr.add(d);
                    let sp = dp.sub(offset);
                    ptr::copy_nonoverlapping(sp, dp, 8);
                    ptr::copy_nonoverlapping(sp.add(8), dp.add(8), 8);
                }
            } else if offset >= 16 && end + 16 <= dst_len {
                // SAFETY: `offset >= 16` means every 16-byte load reads strictly from `< cur`
                // (already initialized), and `end + 16 <= dst_len` keeps the final store in bounds.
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
                // SAFETY: `d >= 1`, so `dst[d - 1]` is initialized; `d + len <= dst_len`.
                unsafe {
                    let byte = *dst_ptr.add(d - 1);
                    ptr::write_bytes(dst_ptr.add(d), byte, len);
                }
            } else if offset < 16 && end + 16 <= dst_len {
                // Grow the initialized repeating pattern from `offset` to `>= 16` bytes reading
                // strictly initialized bytes, then copy 16 bytes at a time.
                // SAFETY: Every iteration copies `step` bytes from `[d - offset .. d - offset + step]`
                // where `step <= cur - (d - offset)`, so source is strictly `< cur` (initialized).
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
                // Tail fallback: strictly byte-by-byte from initialized `< cur`.
                let mut cur = d;
                while cur < end {
                    dst[cur] = dst[cur - offset];
                    cur += 1;
                }
            }
            d = end;
        }
    }

    vortex_ensure!(
        d == dst_len,
        "Snappy output length mismatch: decoded {d}, expected {dst_len}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use parquet::basic::Compression;
    use parquet::compression::{CodecOptionsBuilder, create_codec};
    use vortex_error::{VortexResult, vortex_err};

    use super::decompress_into;

    fn compress_snappy(input: &[u8]) -> VortexResult<Vec<u8>> {
        let opts = CodecOptionsBuilder::default().build();
        let mut codec = create_codec(Compression::SNAPPY, &opts)
            .map_err(|e| vortex_err!("{e}"))?
            .ok_or_else(|| vortex_err!("missing snappy codec"))?;
        let mut out = Vec::new();
        codec
            .compress(input, &mut out)
            .map_err(|e| vortex_err!("{e}"))?;
        Ok(out)
    }

    #[test]
    fn snappy_roundtrip_edge_cases_and_offsets() -> VortexResult<()> {
        let mut cases: Vec<Vec<u8>> = vec![
            vec![],
            vec![42],
            b"short literal".to_vec(),
            vec![b'A'; 4096],                 // offset == 1 RLE copy
            b"ab".repeat(512),                // offset == 2 repeating copy
            b"abc".repeat(512),               // offset == 3 repeating copy
            b"abcd".repeat(512),              // offset == 4 repeating copy
            b"1234567".repeat(400),           // offset == 7 repeating copy
            b"12345678".repeat(400),          // offset == 8 copy
            b"0123456789abcde".repeat(300),   // offset == 15 copy
            b"0123456789abcdef".repeat(300),  // offset == 16 copy
            b"0123456789abcdefX".repeat(300), // offset == 17 copy
            (0..250_000_usize)
                .map(|i| u8::try_from((i * 131 + (i >> 5)) & 0xFF).unwrap_or(0))
                .collect(), // incompressible + long literals (> 60, > 256, > 65536)
        ];
        // Realistic mixed literal + backreference ClickBench-like string payload.
        let mut mixed = Vec::new();
        for i in 0..2000usize {
            mixed.extend_from_slice(b"https://example.com/search?q=vortex_scandal_");
            mixed.extend_from_slice(&(i % 37).to_string().into_bytes());
            mixed.push(b'\n');
        }
        cases.push(mixed);

        for case in &cases {
            let compressed = compress_snappy(case)?;
            // Test with non-empty prefix (DataPageV2 levels prefix!) as well as empty output.
            for prefix in [&[][..], &[1u8, 2, 3, 4, 5][..]] {
                let mut out = Vec::with_capacity(prefix.len() + case.len() + 32);
                out.extend_from_slice(prefix);
                decompress_into(&compressed, &mut out, case.len())?;
                assert_eq!(&out[..prefix.len()], prefix);
                assert_eq!(&out[prefix.len()..], case.as_slice());
            }
        }
        Ok(())
    }

    #[test]
    fn snappy_rejects_corrupt_inputs() {
        let mut out = Vec::new();
        // Empty input
        assert!(decompress_into(&[], &mut out, 0).is_err());
        // Header mismatch
        assert!(decompress_into(&[4, 0, 1, 2], &mut out, 5).is_err());
        // Zero copy offset (invalid)
        assert!(decompress_into(&[4, 0, b'a', 0x05, 0x00], &mut out, 4).is_err());
        // Copy offset > current position
        assert!(decompress_into(&[5, 0, b'a', 0x05, 0x02], &mut out, 5).is_err());
        // Truncated literal
        assert!(decompress_into(&[4, 0x0C, 1, 2], &mut out, 4).is_err());
        // Under-produced output
        assert!(decompress_into(&[4, 0x04, 1, 2], &mut out, 4).is_err());
        // Output length unchanged on error
        assert!(out.is_empty());
    }
}
