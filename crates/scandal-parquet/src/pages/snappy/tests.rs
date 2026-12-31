use snap::raw::{Decoder, Encoder};
use vortex_buffer::BufferMut;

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
        input.push((len & 127) as u8 | 128);
        len >>= 7;
    }
    input.push(len as u8);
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
    body.extend((0..=65536u32).map(|i| (i ^ (i >> 8) ^ (i >> 16)) as u8));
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
    for tail in 0..=128 {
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
                body.extend([240, (tail - 1) as u8]);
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
