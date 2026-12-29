use super::*;

#[test]
fn point_and_bulk_unpack_match_bit_reference_at_all_widths() -> VortexResult<()> {
    for width in 0..=128u8 {
        let n = DuckDbFastPFor::required_size(96, width)?;
        let src: Vec<_> = (0..n)
            .map(|i| (i.wrapping_mul(151) ^ (i >> 1)).to_le_bytes()[0])
            .collect();
        let w = usize::from(width);
        let expected: Vec<_> = (0..96)
            .map(|i| {
                (0..w).fold(0u128, |acc, b| {
                    let bit = i * w + b;
                    acc | (u128::from((src[bit / 8] >> (bit % 8)) & 1) << b)
                })
            })
            .collect();
        macro_rules! check {
            ($t:ty) => {
                if u32::from(width) <= <$t>::BITS {
                    let mut full = [0 as $t; 96];
                    <$t as Packed>::unpack(&src, width, 0, &mut full);
                    for (i, &v) in expected.iter().enumerate() {
                        let mut point = [0 as $t];
                        <$t as Packed>::unpack(&src, width, i, &mut point);
                        assert_eq!(point[0], full[i]);
                        assert_eq!(u128::from(full[i]), v, "width {width}, index {i}");
                    }
                }
            };
        }
        check!(u8);
        check!(u16);
        check!(u32);
        check!(u64);
        check!(u128);
    }
    Ok(())
}

#[test]
fn signed_frames_and_delta_prefixes_cross_metadata_boundaries() -> VortexResult<()> {
    let mut bytes = vec![0; 8];
    for word in [-2i32, 1] {
        bytes.extend(word.to_le_bytes());
    }
    bytes.extend([0xaa; 256]);
    let second = u32::try_from(bytes.len()).map_err(|_| vortex_err!("test segment overflow"))?;
    for word in [-1i32, 1, i32::MIN] {
        bytes.extend(word.to_le_bytes());
    }
    bytes.extend([0xaa; 8]);
    bytes.extend(((4u32 << 24) | second).to_le_bytes());
    bytes.extend(((5u32 << 24) | 8).to_le_bytes());
    let size = bytes.len() as u64;
    bytes[..8].copy_from_slice(&size.to_le_bytes());
    let mut out = BufferMut::empty();
    let rows = RowSet::from_indices(vec![0, 33, 2047, 2048, 2051, 2080])?;
    BitPackingDecoder::decode_u32(&bytes, 2081, &rows, &mut out)?;
    assert_eq!(
        out.as_slice(),
        [-2, -1, -1, i32::MAX, i32::MAX - 1, i32::MAX - 16].map(|v| v as u32)
    );
    Ok(())
}
