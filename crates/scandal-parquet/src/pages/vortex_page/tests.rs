use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use vortex_array::arrays::dict::DictArray;
use vortex_array::arrays::filter::FilterArray;
use vortex_array::arrays::slice::SliceArray;
use vortex_array::arrays::{DecimalArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBuffer;
use vortex_error::VortexResult;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use super::{ParquetPage, ParquetPageData, ParquetPageDict, register_parquet_page_kernels};

fn test_session() -> VortexSession {
    let session = VortexSession::empty();
    register_parquet_page_kernels(&session);
    session
}

fn plain_i32_bytes(vals: &[i32]) -> Bytes {
    let mut out = Vec::with_capacity(vals.len() * 4);
    for &v in vals {
        out.extend_from_slice(&v.to_le_bytes());
    }
    Bytes::from(out)
}

fn plain_byte_array_bytes(vals: &[&[u8]]) -> Bytes {
    let mut out = Vec::new();
    for v in vals {
        out.extend_from_slice(&u32::try_from(v.len()).unwrap_or(0).to_le_bytes());
        out.extend_from_slice(v);
    }
    Bytes::from(out)
}

fn rle_single_run(bit_width: u8, value: u32, count: usize) -> Bytes {
    let mut out = vec![bit_width];
    let mut header = (count as u64) << 1;
    loop {
        let mut b = (header & 0x7F) as u8;
        header >>= 7;
        if header != 0 {
            b |= 0x80;
        }
        out.push(b);
        if header == 0 {
            break;
        }
    }
    let byte_len = (bit_width as usize).div_ceil(8);
    out.extend_from_slice(&value.to_le_bytes()[..byte_len]);
    Bytes::from(out)
}

fn bit_packed_codes(bit_width: u8, codes: &[u32]) -> Bytes {
    let mut out = vec![bit_width];
    let groups = codes.len().div_ceil(8);
    let mut header = ((groups as u64) << 1) | 1;
    loop {
        let mut b = (header & 0x7F) as u8;
        header >>= 7;
        if header != 0 {
            b |= 0x80;
        }
        out.push(b);
        if header == 0 {
            break;
        }
    }
    let mut acc: u64 = 0;
    let mut bits_in_acc = 0usize;
    let mask = (1u64 << bit_width) - 1;
    for chunk in codes.chunks(8) {
        for i in 0..8 {
            let v = chunk.get(i).copied().unwrap_or(0) as u64;
            acc |= (v & mask) << bits_in_acc;
            bits_in_acc += bit_width as usize;
            while bits_in_acc >= 8 {
                out.push(u8::try_from(acc & 0xFF).unwrap_or(0));
                acc >>= 8;
                bits_in_acc -= 8;
            }
        }
    }
    if bits_in_acc > 0 {
        out.push(u8::try_from(acc & 0xFF).unwrap_or(0));
    }
    Bytes::from(out)
}

#[test]
fn plain_i32_execute_filter_take_slice() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    let src = [10_i32, 20, 30, 40, 50, 60];
    let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let data = ParquetPageData::new(
        plain_i32_bytes(&src),
        Encoding::PLAIN,
        PhysicalType::INT32,
        0,
        src.len(),
        None,
    );
    let page = ParquetPage::try_new(data, dtype.clone(), src.len())?;

    // Dense execute
    let dense = page
        .clone()
        .execute::<Canonical>(&mut ctx)?
        .into_primitive();
    assert_eq!(dense.as_slice::<i32>(), &src);

    // Filter AllFalse -> empty
    let empty = FilterArray::try_new(page.clone(), Mask::AllFalse(src.len()))?
        .into_array()
        .execute::<Canonical>(&mut ctx)?;
    assert_eq!(empty.len(), 0);
    assert_eq!(empty.dtype(), &dtype);

    // Filter AllTrue -> all
    let all = FilterArray::try_new(page.clone(), Mask::AllTrue(src.len()))?
        .into_array()
        .execute::<Canonical>(&mut ctx)?
        .into_primitive();
    assert_eq!(all.as_slice::<i32>(), &src);

    // Filter Values
    let mask = Mask::from_buffer(BitBuffer::from_iter([
        true, false, true, false, false, true,
    ]));
    let filtered = FilterArray::try_new(page.clone(), mask)?
        .into_array()
        .execute::<Canonical>(&mut ctx)?
        .into_primitive();
    assert_eq!(filtered.as_slice::<i32>(), &[10, 30, 60]);

    // Slice (O(1) offset/len) -> chained Slice -> Filter
    let sliced = SliceArray::new(page, 1..5).into_array();
    let sliced_again = SliceArray::new(sliced, 1..4).into_array();
    let sliced_vals = sliced_again
        .clone()
        .execute::<Canonical>(&mut ctx)?
        .into_primitive();
    assert_eq!(sliced_vals.as_slice::<i32>(), &[30, 40, 50]);

    // Take on sliced page
    let indices: ArrayRef = PrimitiveArray::from_iter([2_u32, 0, 2]).into_array();
    let taken = DictArray::try_new(indices, sliced_again)?
        .into_array()
        .execute::<Canonical>(&mut ctx)?
        .into_primitive();
    assert_eq!(taken.as_slice::<i32>(), &[50, 30, 50]);

    Ok(())
}

#[test]
fn dict_byte_array_lazy_utf8_validation() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    // Entry 1 is invalid UTF-8; entry 0 and entry 2 are valid.
    let dict_bytes = plain_byte_array_bytes(&[b"hello", &[0xFF, 0xFE], b"world_is_longer_than_12"]);
    let dtype = DType::Utf8(Nullability::NonNullable);
    let dict = Arc::new(ParquetPageDict::try_decode(
        dict_bytes,
        3,
        PhysicalType::BYTE_ARRAY,
        0,
        &dtype,
    )?);
    let codes = bit_packed_codes(2, &[0, 1, 2, 0]);
    let data = ParquetPageData::new(
        codes,
        Encoding::RLE_DICTIONARY,
        PhysicalType::BYTE_ARRAY,
        0,
        4,
        Some(dict),
    );
    let page = ParquetPage::try_new(data, dtype, 4)?;

    // Filtering out index 1 (invalid UTF-8) must succeed!
    let mask = Mask::from_buffer(BitBuffer::from_iter([true, false, true, true]));
    let out: VarBinViewArray = FilterArray::try_new(page.clone(), mask)?
        .into_array()
        .execute::<Canonical>(&mut ctx)?
        .into_varbinview();
    let vals: Vec<String> = (0..out.len())
        .map(|i| {
            String::from_utf8(out.bytes_at(i).to_vec())
                .map_err(|e| vortex_error::vortex_err!("{e}"))
        })
        .collect::<VortexResult<_>>()?;
    assert_eq!(vals, vec!["hello", "world_is_longer_than_12", "hello"]);

    // Dense execute touches index 1 -> must fail UTF-8 validation.
    let err = page.execute::<Canonical>(&mut ctx);
    assert!(err.is_err(), "expected invalid UTF-8 error");
    Ok(())
}

#[test]
fn dict_i32_oob_and_zero_row_page() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let dict = Arc::new(ParquetPageDict::try_decode(
        plain_i32_bytes(&[100, 200]),
        2,
        PhysicalType::INT32,
        0,
        &dtype,
    )?);

    // Zero-row page succeeds cleanly without decoding codes.
    let zero_data = ParquetPageData::new(
        Bytes::new(),
        Encoding::RLE_DICTIONARY,
        PhysicalType::INT32,
        0,
        0,
        Some(Arc::clone(&dict)),
    );
    let zero_page = ParquetPage::try_new(zero_data, dtype.clone(), 0)?;
    assert_eq!(zero_page.execute::<Canonical>(&mut ctx)?.len(), 0);

    // Out-of-bounds dictionary code (5 >= 2) must fail.
    let oob_data = ParquetPageData::new(
        rle_single_run(3, 5, 4),
        Encoding::RLE_DICTIONARY,
        PhysicalType::INT32,
        0,
        4,
        Some(dict),
    );
    let oob_page = ParquetPage::try_new(oob_data, dtype, 4)?;
    assert!(oob_page.execute::<Canonical>(&mut ctx).is_err());
    Ok(())
}

#[test]
fn flba_decimal128_negative_and_overflow_rejection() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    let dec_dt = DecimalDType::new(20, 2);
    let dtype = DType::Decimal(dec_dt, Nullability::NonNullable);

    // 10-byte big-endian two's complement representation of -1 and +42.
    let mut payload = Vec::new();
    payload.extend_from_slice(&[0xFF; 10]); // -1
    let mut pos = [0u8; 10];
    pos[9] = 42;
    payload.extend_from_slice(&pos);

    let data = ParquetPageData::new(
        Bytes::from(payload),
        Encoding::PLAIN,
        PhysicalType::FIXED_LEN_BYTE_ARRAY,
        10,
        2,
        None,
    );
    let page = ParquetPage::try_new(data, dtype, 2)?;
    let dec: DecimalArray = page.execute::<Canonical>(&mut ctx)?.into_decimal();
    assert_eq!(dec.buffer::<i128>().as_slice(), &[-1_i128, 42_i128]);

    // Out-of-precision Decimal32 (precision 5 max is 99_999, value 100_000 must error).
    let tight_dt = DType::Decimal(DecimalDType::new(5, 0), Nullability::NonNullable);
    let bad_data = ParquetPageData::new(
        plain_i32_bytes(&[100, 100_000]),
        Encoding::PLAIN,
        PhysicalType::INT32,
        0,
        2,
        None,
    );
    let bad_page = ParquetPage::try_new(bad_data, tight_dt, 2)?;
    assert!(bad_page.execute::<Canonical>(&mut ctx).is_err());
    Ok(())
}

#[test]
fn nullable_take_and_unsorted_duplicate_take() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());

    // 1. Nullable Take on Decimal32 (null slot must zero-fill & pass checked_decimal)
    let dec_dt = DType::Decimal(DecimalDType::new(5, 0), Nullability::NonNullable);
    let dec_page = ParquetPage::try_new(
        ParquetPageData::new(
            plain_i32_bytes(&[10, 20, 30]),
            Encoding::PLAIN,
            PhysicalType::INT32,
            0,
            3,
            None,
        ),
        dec_dt,
        3,
    )?;
    assert!(matches!(
        dec_page.validity()?,
        vortex_array::validity::Validity::NonNullable
    ));
    let null_indices: ArrayRef =
        PrimitiveArray::from_option_iter([Some(2_i32), None, Some(0)]).into_array();
    let taken_dec = DictArray::try_new(null_indices, dec_page.clone())?
        .into_array()
        .execute::<Canonical>(&mut ctx)?
        .into_decimal();
    assert!(taken_dec.dtype().is_nullable());
    assert_eq!(taken_dec.len(), 3);
    assert!(taken_dec.is_valid(0, &mut ctx)?);
    assert!(!taken_dec.is_valid(1, &mut ctx)?);
    assert!(taken_dec.is_valid(2, &mut ctx)?);
    assert_eq!(taken_dec.buffer::<i32>().as_slice()[0], 30);
    assert_eq!(taken_dec.buffer::<i32>().as_slice()[2], 10);

    // 2. AllFalse nullable Take -> all-null canonical array with union nullability
    let all_null_idx: ArrayRef = PrimitiveArray::from_option_iter([None::<u32>, None]).into_array();
    let all_null = DictArray::try_new(all_null_idx, dec_page)?
        .into_array()
        .execute::<Canonical>(&mut ctx)?
        .into_array();
    assert!(all_null.dtype().is_nullable());
    assert_eq!(all_null.len(), 2);
    assert!(!all_null.is_valid(0, &mut ctx)?);
    assert!(!all_null.is_valid(1, &mut ctx)?);

    // 3. Unsorted & duplicate Take on PLAIN BYTE_ARRAY
    let utf8_dt = DType::Utf8(Nullability::NonNullable);
    let ba_page = ParquetPage::try_new(
        ParquetPageData::new(
            plain_byte_array_bytes(&[b"aa", b"bb", b"cc_longer_than_12"]),
            Encoding::PLAIN,
            PhysicalType::BYTE_ARRAY,
            0,
            3,
            None,
        ),
        utf8_dt.clone(),
        3,
    )?;
    let dup_idx: ArrayRef = PrimitiveArray::from_iter([2_u32, 0, 2, 0]).into_array();
    let taken_ba = DictArray::try_new(dup_idx, ba_page)?
        .into_array()
        .execute::<Canonical>(&mut ctx)?
        .into_varbinview();
    let got: Vec<String> = (0..taken_ba.len())
        .map(|i| {
            String::from_utf8(taken_ba.bytes_at(i).to_vec())
                .map_err(|e| vortex_error::vortex_err!("{e}"))
        })
        .collect::<VortexResult<_>>()?;
    assert_eq!(
        got,
        vec!["cc_longer_than_12", "aa", "cc_longer_than_12", "aa"]
    );

    // 4. ParquetPage::validate rejects mismatched dict variant / dtype
    let i32_dict = Arc::new(ParquetPageDict::try_decode(
        plain_i32_bytes(&[1, 2]),
        2,
        PhysicalType::INT32,
        0,
        &DType::Primitive(PType::I32, Nullability::NonNullable),
    )?);
    let mismatched = ParquetPage::try_new(
        ParquetPageData::new(
            rle_single_run(1, 0, 2),
            Encoding::RLE_DICTIONARY,
            PhysicalType::INT32,
            0,
            2,
            Some(Arc::clone(&i32_dict)),
        ),
        DType::Primitive(PType::U32, Nullability::NonNullable),
        2,
    );
    assert!(mismatched.is_err());

    let bin_dict = Arc::new(ParquetPageDict::try_decode(
        plain_byte_array_bytes(&[&[0xFF, 0xFE]]),
        1,
        PhysicalType::BYTE_ARRAY,
        0,
        &DType::Binary(Nullability::NonNullable),
    )?);
    let utf8_with_bin_dict = ParquetPage::try_new(
        ParquetPageData::new(
            rle_single_run(0, 0, 1),
            Encoding::RLE_DICTIONARY,
            PhysicalType::BYTE_ARRAY,
            0,
            1,
            Some(bin_dict),
        ),
        utf8_dt,
        1,
    );
    assert!(utf8_with_bin_dict.is_err());
    Ok(())
}
