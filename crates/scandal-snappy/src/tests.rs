use snap::raw::{Decoder, Encoder};
use vortex_buffer::BufferMut;
use vortex_error::{VortexResult, vortex_err};

use super::decompress_into;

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
    // The second tag starts with exactly 68 output and 65 input bytes left.
    let mut input = vec![192, 1, 240, 63];
    input.extend(0..64);
    input.push(236);
    input.extend(0..60);
    input.extend_from_slice(&[35, 64, 0, 0, 0, 232]);
    input.extend(0..59);
    let mut out = BufferMut::empty();
    out.extend_from_slice(b"prefix");
    for offset in [0u32, 129, u32::MAX] {
        input[130..134].copy_from_slice(&offset.to_le_bytes());
        assert!(decompress_into(&input, &mut out, 192).is_err());
        assert_eq!(&out[..], b"prefix");
    }
    input[130..134].copy_from_slice(&4u32.to_le_bytes());
    decompress_into(&input, &mut out, 192)?;
    assert_eq!(&out[130..135], &[56, 57, 58, 59, 56]);
    Ok(())
}

#[test]
fn wide_copy_transitions_match_snap() -> VortexResult<()> {
    // Vary history around 64, the input window around 126 and the copy
    // distance around its logical length. COPY_4 consumes five bytes.
    for seed in [63u8, 64, 65] {
        for tail in [58u8, 59, 60] {
            for distance in [8, 9, 10] {
                let size = seed + 60 + 9 + tail;
                let mut input = Vec::new();
                if size >= 128 {
                    input.extend_from_slice(&[size, 1]);
                } else {
                    input.push(size);
                }
                input.extend_from_slice(&[240, seed - 1]);
                input.extend(0..seed);
                input.push(236);
                input.extend(0..60);
                input.extend_from_slice(&[35, distance, 0, 0, 0, (tail - 1) << 2]);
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
fn copy2_run_stops_at_overlap_or_invalid_offset() -> VortexResult<()> {
    // A maximal inline literal puts the first full copy in the second slot.
    // The shorter copy has 68 output bytes and 65 input bytes remaining.
    let mut input = vec![128, 2, 240, 63];
    input.extend(0..64);
    input.push(236);
    input.extend(0..60);
    input.extend_from_slice(&[254, 64, 0, 30, 8, 0, 240, 59]);
    input.extend(0..60);
    for offset in [8, 7, 1, 188] {
        input[133] = offset;
        let expected = Decoder::new()
            .decompress_vec(&input)
            .map_err(|e| vortex_err!("{e}"))?;
        let mut out = BufferMut::empty();
        decompress_into(&input, &mut out, 256)?;
        assert_eq!(&out[..], expected);
    }
    let mut out = BufferMut::empty();
    for offset in [0, 189] {
        input[133] = offset;
        assert!(decompress_into(&input, &mut out, 256).is_err());
    }
    for end in [130, 131, 133, 134] {
        assert!(decompress_into(&input[..end], &mut out, 256).is_err());
    }
    assert!(out.is_empty());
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
        assert!(result.is_err_and(|err| err.to_string().contains("Truncated Snappy copy offset")));
        assert_eq!(&out[..], b"prefix");
    }
    decompress_into(&input, &mut out, 2816)?;
    assert!(out[6..].iter().copied().eq((0..64).cycle().take(2816)));
    Ok(())
}
