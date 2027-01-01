use super::*;
use crate::pages::vortex_page::initialize_session;
use bytes::Bytes;
use scandal::session::new_scan_session;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::Nullability;
use vortex_buffer::BitBuffer;

#[test]
fn histogram_matches_decoded_sliced_nullable_runs() -> VortexResult<()> {
    let session = new_scan_session();
    initialize_session(&session);
    let mut ctx = ExecutionCtx::new(session);
    let dtype = DType::Primitive(PType::U32, Nullability::Nullable);
    // Five twos, eight packed values, then a long run of zeros.
    let bytes = Bytes::from_static(&[2, 10, 2, 3, 0xe4, 0x1b, 200, 1, 0]);
    let required = PageValues::required(bytes.clone(), 113).select(3..110)?;
    let valid = BitBuffer::collect_bool(169, |i| i % 3 != 1);
    let optional = PageValues {
        bytes: bytes.into(),
        validity: PageValidity::from_bits(valid.clone(), valid.true_count()),
        rows: 1..168,
    };
    let nulls = PageValues {
        bytes: Default::default(),
        validity: PageValidity::from_bits(BitBuffer::new_unset(19), 0),
        rows: 2..17,
    };
    let array = CodePages::array(vec![required, nulls, optional], &dtype, ctx.allocator())?;
    let decoded = array.clone().execute::<PrimitiveArray>(&mut ctx)?;
    let valid = decoded.validity()?.execute_mask(decoded.len(), &mut ctx)?;
    for rows in [
        0..array.len(),
        1..10,
        108..119,
        105..138,
        127..array.len() - 3,
    ] {
        let slice = Codes::slice(array.as_opt::<Codes>().unwrap(), rows.clone())?.unwrap();
        let mut expected = [0u64; 5];
        for i in rows {
            let bin = if valid.value(i) {
                decoded.as_slice::<u32>()[i] as usize
            } else {
                4
            };
            expected[bin] += 1;
        }
        let mut counts = [0; 5];
        UNPACKED.set(0);
        assert!(histogram(&slice, &mut counts, &mut ctx)?);
        assert_eq!(UNPACKED.get(), 0);
        assert_eq!(counts, expected);
    }
    for bytes in [&[2u8, 2, 3][..], &[2, 3, 3], &[2, 3], &[33], &[]] {
        let page = PageValues::required(Bytes::copy_from_slice(bytes), 1);
        let bad = CodePages::array(vec![page], &dtype, ctx.allocator())?;
        assert!(histogram(&bad, &mut [0; 4], &mut ctx).is_err());
    }
    Ok(())
}

#[test]
fn narrow_cast_matches_decoded_codes_without_u32_unpacking() -> VortexResult<()> {
    let session = new_scan_session();
    initialize_session(&session);
    let mut ctx = ExecutionCtx::new(session);
    for (target, bytes, nullability) in [
        (
            PType::U8,
            &[8u8, 4, 255, 66, 7, 4, 1][..],
            Nullability::NonNullable,
        ),
        (
            PType::U16,
            &[16, 4, 255, 255, 66, 0, 1, 4, 1, 0][..],
            Nullability::Nullable,
        ),
    ] {
        let mut pages = vec![
            PageValues::required(Bytes::from_static(&[0]), 3),
            PageValues::required(Bytes::from_static(&[1, 3, 0xaa]), 8),
            PageValues::required(Bytes::from_static(&[1, 4, 1, 3, 0xaa, 6, 0]), 13),
            PageValues::required(Bytes::copy_from_slice(bytes), 37),
        ];
        // Exercise the u32 reference and both narrow stores at their lane
        // boundaries, with no spare space, one spare lane or a full vector.
        let start: usize = pages.iter().map(|p| p.rows.len()).sum();
        let mut expected = Vec::new();
        for lanes in [8_u8, 16, 32] {
            for n in [lanes - 1, lanes, lanes + 1] {
                for tail in [0, 1, lanes] {
                    expected.extend(std::iter::repeat_n(1_u32, usize::from(n)));
                    expected.extend(std::iter::repeat_n(0, usize::from(tail)));
                    let mut runs = vec![1, n * 2, 1];
                    if tail != 0 {
                        runs.extend([tail * 2, 0]);
                    }
                    pages.push(PageValues::required(
                        Bytes::from(runs),
                        usize::from(n + tail),
                    ));
                }
            }
        }
        if target == PType::U16 {
            // Three groups clipped to 19 nine-bit values, exactly 22 payload bytes.
            let mut packed = vec![9, 7];
            packed.extend(128..150);
            pages.push(PageValues {
                bytes: Bytes::from(packed).into(),
                validity: PageValidity::AllValid(19),
                rows: 0..19,
            });
        }
        let dtype = DType::Primitive(PType::U32, nullability);
        let array = CodePages::array(pages, &dtype, ctx.allocator())?;
        let decoded = array.clone().execute::<PrimitiveArray>(&mut ctx)?;
        let boundary = &decoded.as_slice::<u32>()[start..start + expected.len()];
        assert_eq!(boundary, expected);
        let target = DType::Primitive(target, nullability);
        UNPACKED.set(0);
        NARROWED.set(0);
        let result = array
            .cast(target.clone())?
            .execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(UNPACKED.get(), decoded.len());
        assert_eq!(NARROWED.get(), decoded.len());
        assert_eq!(result.dtype(), &target);
        let widened = result
            .into_array()
            .cast(dtype)?
            .execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(widened.as_slice::<u32>(), decoded.as_slice::<u32>());
    }
    Ok(())
}

#[test]
fn narrow_cast_declines_partial_and_wide_pages() -> VortexResult<()> {
    let session = new_scan_session();
    initialize_session(&session);
    let mut ctx = ExecutionCtx::new(session);
    let dtype = DType::Primitive(PType::U32, Nullability::NonNullable);
    let target = DType::Primitive(PType::U8, Nullability::NonNullable);
    for page in [
        PageValues::required(Bytes::from_static(&[9, 16, 1, 0]), 8),
        PageValues::required(Bytes::from_static(&[1, 16, 1]), 8).select(0..5)?,
    ] {
        let array = CodePages::array(vec![page], &dtype, ctx.allocator())?;
        let decoded = array.clone().execute::<PrimitiveArray>(&mut ctx)?;
        UNPACKED.set(0);
        NARROWED.set(0);
        let result = array
            .cast(target.clone())?
            .execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(UNPACKED.get(), decoded.len());
        assert_eq!(NARROWED.get(), 0);
        assert!(
            result
                .as_slice::<u8>()
                .iter()
                .copied()
                .map(u32::from)
                .eq(decoded.as_slice::<u32>().iter().copied())
        );
    }
    Ok(())
}

#[test]
fn narrow_cast_preserves_decode_and_overflow_errors() -> VortexResult<()> {
    let session = new_scan_session();
    initialize_session(&session);
    let mut ctx = ExecutionCtx::new(session);
    let dtype = DType::Primitive(PType::U32, Nullability::NonNullable);
    for (ptype, bytes, rows) in [
        (PType::U8, &[9u8, 2, 0, 1][..], 1),
        (PType::U16, &[17, 2, 0, 0, 1][..], 1),
        (PType::U8, &[1, 2, 2][..], 1),
        (PType::U8, &[8, 2][..], 1),
        (PType::U8, &[33][..], 1),
        (PType::U16, &[9, 3, 255][..], 1),
        (PType::U8, &[][..], 1),
        // A speculative vector store for the first code cannot satisfy the missing run value.
        (PType::U8, &[1, 2, 1, 62][..], 32),
        (PType::U16, &[1, 2, 1, 30][..], 16),
    ] {
        let page = PageValues::required(Bytes::copy_from_slice(bytes), rows);
        let array = CodePages::array(vec![page], &dtype, ctx.allocator())?;
        let target = DType::Primitive(ptype, Nullability::NonNullable);
        let expected = array
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)
            .and_then(|a| {
                a.into_array()
                    .cast(target.clone())?
                    .execute::<PrimitiveArray>(&mut ctx)
            })
            .unwrap_err();
        let actual = array
            .cast(target)?
            .execute::<PrimitiveArray>(&mut ctx)
            .unwrap_err();
        assert_eq!(
            actual.to_string().lines().next(),
            expected.to_string().lines().next()
        );
    }
    Ok(())
}
