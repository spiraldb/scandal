use snap::raw::{Decoder, Encoder};
use vortex_buffer::BufferMut;
use vortex_error::{VortexResult, vortex_err};

use super::{decode, decompress_into, read_snappy_header};

fn compare(input: &[u8], expected: usize) {
    let mut reference = vec![0; expected];
    let accepted = Decoder::new().decompress(input, &mut reference).ok() == Some(expected);
    let prefix = b"levels";
    let mut output = BufferMut::with_capacity(prefix.len() + expected);
    output.extend_from_slice(prefix);
    let result = decompress_into(input, &mut output, expected);
    assert_eq!(result.is_ok(), accepted, "{input:?}");
    if accepted {
        assert_eq!(&output[prefix.len()..], reference);
    } else {
        assert_eq!(output.len(), prefix.len());
    }
    assert_eq!(&output[..prefix.len()], prefix);

    // Exercise the portable loop even when the machine dispatches to AVX2.
    if let Ok((len, header)) = read_snappy_header(input)
        && len == expected
    {
        let mut portable = Vec::<u8>::with_capacity(len);
        // SAFETY: the portable loop needs no optional CPU features.
        let result =
            unsafe { decode::<false>(&input[header..], &mut portable.spare_capacity_mut()[..len]) };
        assert_eq!(result.is_ok(), accepted, "{input:?}");
        if accepted {
            // SAFETY: success means the decoder initialized all len bytes.
            unsafe { portable.set_len(len) };
            assert_eq!(portable, reference);
        }
    }
}

fn block(mut len: usize, body: &[u8]) -> Vec<u8> {
    let mut input = Vec::new();
    while len >= 128 {
        input.push(len.to_le_bytes()[0] | 128);
        len >>= 7;
    }
    input.push(len.to_le_bytes()[0]);
    input.extend_from_slice(body);
    input
}

fn damage(input: &[u8], expected: usize) {
    for i in 0..input.len() {
        compare(&input[..i], expected);
        let mut damaged = input.to_vec();
        for bit in 0..8 {
            damaged[i] ^= 1 << bit;
            compare(&damaged, expected);
            damaged[i] ^= 1 << bit;
        }
    }
}

#[test]
fn encoded_blocks() -> Result<(), snap::Error> {
    for period in 1..=70 {
        let bytes: Vec<_> = (0..period).cycle().take(4096).collect();
        let input = Encoder::new().compress_vec(&bytes)?;
        compare(&input, bytes.len());
        if matches!(period, 1 | 15 | 16 | 17 | 70) {
            damage(&input, bytes.len());
        }
    }
    for len in [0, 1, 60, 61, 255, 256, 257, 65535, 65536, 65537, 250000] {
        let bytes: Vec<_> = (0..len)
            .map(|i: u32| (i * 131 + (i >> 5)).to_le_bytes()[0])
            .collect();
        compare(&Encoder::new().compress_vec(&bytes)?, bytes.len());
    }
    Ok(())
}

#[test]
fn raw_tags() {
    for distance in 0u16..=70 {
        for tag in 0..=255u8 {
            // An extended literal forces a return to the fast loop.
            let mut body = vec![240, 69];
            body.extend(0..70);
            body.push(tag);
            let n = tag >> 2;
            let len = match tag & 3 {
                0 => {
                    if n >= 60 {
                        body.extend_from_slice(&u32::from(n).to_le_bytes()[..usize::from(n - 59)]);
                    }
                    body.extend(0..=n);
                    n + 1
                }
                1 => {
                    body.push(distance.to_le_bytes()[0]);
                    4 + (n & 7)
                }
                kind => {
                    let width = if kind == 2 { 2 } else { 4 };
                    body.extend_from_slice(&u32::from(distance).to_le_bytes()[..width]);
                    n + 1
                }
            };
            body.extend([236; 183]); // three 60-byte literals
            compare(
                &block(250 + usize::from(len), &body),
                250 + usize::from(len),
            );
        }
    }
}

#[test]
fn long_distances() {
    // Seed a history large enough for every COPY_1 high bit and COPY_4
    // offsets beyond u16. Vary the bytes across 256-byte boundaries.
    let mut body = vec![248, 0, 0, 1];
    body.extend((0..=65536u32).map(|i| (i ^ (i >> 8) ^ (i >> 16)).to_le_bytes()[0]));
    for high in 0..8 {
        body.extend([high << 5 | 1, 255]);
    }
    body.extend([254, 255, 255, 255, 0, 0, 1, 0]);
    body.extend([236; 122]);
    let len = 65537 + 8 * 4 + 2 * 64 + 120;
    compare(&block(len, &body), len);
}

#[test]
fn boundaries_and_damage() {
    for tail in 0usize..=128 {
        // Adjust the input and output windows independently. A single
        // literal varies the input by one byte, a copy holds it short.
        for copy in [false, true] {
            let mut body = vec![60];
            body.extend(0..16);
            let mut len = 16 + tail;
            if copy {
                body.extend([254, 1, 0, 1, 16, 255, 70, 0, 0, 0]);
                len += 132;
            }
            if tail > 0 {
                body.extend([240, (tail - 1).to_le_bytes()[0]]);
                body.extend(std::iter::repeat_n(42, tail));
            }
            let input = block(len, &body);
            compare(&input, len);
            if tail == 128 {
                damage(&input, len);
            }
        }
    }
    // A full input window with every possible remaining output length,
    // including malformed streams that would write beyond the page.
    let mut body = vec![0, 42];
    body.extend([236; 122]);
    for len in 0..=122 {
        compare(&block(len, &body), len);
    }
}

fn compress_snappy(input: &[u8]) -> VortexResult<Vec<u8>> {
    Encoder::new()
        .compress_vec(input)
        .map_err(|e| vortex_err!("{e}"))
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
            let mut out = BufferMut::with_capacity(prefix.len() + case.len() + 32);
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
    let mut out = BufferMut::empty();
    // Empty input
    assert!(decompress_into(&[], &mut out, 0).is_err());
    // A length of 2^32 would wrap to an otherwise valid empty block.
    assert!(decompress_into(&[128, 128, 128, 128, 16], &mut out, 0).is_err());
    assert!(decompress_into(&[128, 128], &mut out, 0).is_err());
    // Header mismatch
    assert!(decompress_into(&[4, 0, 1, 2], &mut out, 5).is_err());
    // Zero copy offset (invalid)
    assert!(decompress_into(&[4, 0, b'a', 0x05, 0x00], &mut out, 4).is_err());
    // Copy offset > current position
    assert!(decompress_into(&[5, 0, b'a', 0x05, 0x02], &mut out, 5).is_err());
    // A one-byte seed followed by a four-byte copy with an incomplete offset.
    for tag in [1, 14, 15] {
        let width = 1 << ((tag & 3) - 1);
        let block = [5, 0, b'a', tag, 1, 0, 0, 0];
        for available in 0..width {
            assert!(decompress_into(&block[..4 + available], &mut out, 5).is_err());
        }
    }
    // Truncated literal
    assert!(decompress_into(&[4, 0x0C, 1, 2], &mut out, 4).is_err());
    // Under-produced output
    assert!(decompress_into(&[4, 0x04, 1, 2], &mut out, 4).is_err());
    // Output length unchanged on error
    assert!(out.is_empty());
}

#[test]
fn mixed_tags_match_bytewise_expansion() -> VortexResult<()> {
    // Seed enough distinct history for the high bits of COPY_1.
    let mut expected: Vec<u8> = (0..=255).cycle().take(2048).collect();
    let mut body = vec![244, 255, 7];
    body.extend_from_slice(&expected);
    for tag in 0..=u8::MAX {
        body.push(tag);
        if tag & 3 == 0 {
            let len = (tag >> 2) + 1;
            if len > 60 {
                body.extend_from_slice(&u32::from(len - 1).to_le_bytes()[..usize::from(len - 60)]);
            }
            for i in 0..len {
                body.push(tag ^ i);
                expected.push(tag ^ i);
            }
            continue;
        }
        let len = if tag & 3 == 1 {
            4 + ((tag >> 2) & 7)
        } else {
            1 + (tag >> 2)
        };
        let width = 1 << ((tag & 3) - 1);
        for distance in [1u32, 63, 64, 65] {
            if distance != 1 {
                body.push(tag);
            }
            body.extend_from_slice(&distance.to_le_bytes()[..width]);
            let offset =
                distance as usize + (usize::from(tag & 0xe0) << 3) * usize::from(width == 1);
            for _ in 0..len {
                expected.push(expected[expected.len() - offset]);
            }
        }
    }
    let mut input = Vec::new();
    let mut size = expected.len();
    while size >= 128 {
        input.push((size.to_le_bytes()[0] & 127) | 128);
        size >>= 7;
    }
    input.push(size.to_le_bytes()[0]);
    input.extend_from_slice(&body);
    let mut out = BufferMut::empty();
    decompress_into(&input, &mut out, expected.len())?;
    assert_eq!(&out[..], &expected);
    Ok(())
}

#[test]
fn copy_at_wide_copy_boundary_preserves_prefix_on_error() -> VortexResult<()> {
    // A 256-byte seed, one inline literal, a COPY_4 and a 60-byte literal.
    // The copy starts with exactly 64 output bytes and 66 input bytes left.
    let mut input = vec![193, 2, 240, 255];
    input.extend(0..=255);
    input.extend_from_slice(&[0, 99, 15, 64, 0, 0, 0, 236]);
    input.extend(0..60);
    let mut out = BufferMut::empty();
    out.extend_from_slice(b"prefix");
    for offset in [0u32, 258, u32::MAX] {
        input[263..267].copy_from_slice(&offset.to_le_bytes());
        assert!(decompress_into(&input, &mut out, 321).is_err());
        assert_eq!(&out[..], b"prefix");
    }
    input[263..267].copy_from_slice(&4u32.to_le_bytes());
    decompress_into(&input, &mut out, 321)?;
    assert_eq!(&out[263..267], &[253, 254, 255, 99]);
    Ok(())
}

#[test]
fn wide_copy_transitions_match_snap() -> VortexResult<()> {
    // Vary history around 64, the input window around 65 and the copy
    // distance around its logical length. COPY_4 consumes five bytes.
    for seed in [63u8, 64, 65] {
        for tail in [58u8, 59, 60] {
            for distance in [3, 4, 5] {
                let size = seed + 4 + tail;
                let mut input = Vec::new();
                if size >= 128 {
                    input.extend_from_slice(&[size, 1]);
                } else {
                    input.push(size);
                }
                input.extend_from_slice(&[240, seed - 1]);
                input.extend(0..seed);
                input.extend_from_slice(&[15, distance, 0, 0, 0, (tail - 1) << 2]);
                input.extend((0..tail).rev());
                let expected = Decoder::new()
                    .decompress_vec(&input)
                    .map_err(|e| vortex_err!("{e}"))?;
                let mut out = BufferMut::empty();
                decompress_into(&input, &mut out, usize::from(size))?;
                assert_eq!(
                    &out[..],
                    expected,
                    "seed={seed} tail={tail} distance={distance}"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn truncated_final_copy2_after_wide_run() -> VortexResult<()> {
    // A 64-byte seed and 43 full copies produce 2816 bytes. Even with
    // both final offset bytes missing, 127 input bytes follow the seed.
    let mut input = vec![128, 22, 240, 63];
    input.extend(0..64);
    for _ in 0..43 {
        input.extend_from_slice(&[254, 64, 0]);
    }

    let mut out = BufferMut::empty();
    out.extend_from_slice(b"prefix");
    for missing in [1, 2] {
        let truncated = &input[..input.len() - missing];
        let result = decompress_into(truncated, &mut out, 2816);
        assert!(result.is_err_and(|err| err.to_string().contains("Truncated Snappy tag")));
        assert_eq!(&out[..], b"prefix");
    }
    decompress_into(&input, &mut out, 2816)?;
    assert!(out[6..].iter().copied().eq((0..64).cycle().take(2816)));
    Ok(())
}
