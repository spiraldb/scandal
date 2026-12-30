use std::sync::Arc;

use arrow_array::{
    ArrayRef as ArrowArrayRef, Date32Array, Decimal128Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::basic::{Compression, Encoding, Type as PhysicalType};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use scandal::plan::RowSet;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::DictArray;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::filter::FilterArray;
use vortex_array::arrays::slice::SliceArray;
use vortex_array::arrays::{
    BoolArray, ConstantArray, DecimalArray, ExtensionArray, PrimitiveArray, VarBinViewArray,
};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_array::optimizer::ArrayOptimizer;
use vortex_array::stats::{Precision, Stat, StatsProviderExt};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::{BitBuffer, BufferAllocatorRef};
use vortex_error::{VortexResult, vortex_err};
use vortex_functions::byte_length::ByteLengthKernel;
use vortex_functions::like::{LikeKernel, LikeOptions};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use super::decode::{PageAccumulator, PageLayout};
use super::{PageValidity, ParquetPage, ParquetPageData, ParquetPageDict, initialize_session};
use crate::metadata::ParquetSchemaMap;
use crate::pages::array_reader::try_decode_flat_column_via_array_reader;
use scandal::session::new_scan_session;

fn test_session() -> VortexSession {
    let session = VortexSession::empty();
    initialize_session(&session);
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

#[test]
fn sparse_views_rebase_only_selected_external_strings() -> VortexResult<()> {
    let mut out = PageAccumulator::new(
        PageLayout::ByteArray { utf8: true },
        6,
        BufferAllocatorRef::static_ref(),
    );
    let first = b"first external string";
    let last = b"second external string";
    for _ in 0..2 {
        out.append_page(
            &plain_byte_array_bytes(&[&[0xff; 256], first, b"a", &[0; 256], last]),
            Encoding::PLAIN,
            5,
            &PageValidity::NonNullable(5),
            None,
            0,
            5,
            Some(&Mask::from_iter([false, true, true, false, true])),
        )?;
    }
    let array = out.finish(&DType::Utf8(Nullability::NonNullable), None)?;
    let views = array.execute::<VarBinViewArray>(&mut ExecutionCtx::new(test_session()))?;
    for (i, page) in views.views().chunks_exact(3).enumerate() {
        assert_eq!(views.buffer(i).len(), first.len() + last.len());
        assert!(page[1].is_inlined());
        for (view, expected) in [(page[0], first.as_slice()), (page[2], last.as_slice())] {
            let v = view.as_view();
            assert_eq!(v.buffer_index as usize, i);
            assert_eq!(&views.buffer(i)[v.as_range()], expected);
        }
    }
    Ok(())
}

#[test]
fn byte_order_proof_must_cross_pages_and_resolve_prefixes() -> VortexResult<()> {
    let a = b"abcdefgh-long-a".as_slice();
    let b = b"abcdefgi-long-b".as_slice();
    let c = b"abcdefgj-long-c".as_slice();
    for (last, proven) in [
        (c, true),
        (a, false),
        (b"abcdefgi-long-a", false),
        (b"x", false),
    ] {
        let mut out = PageAccumulator::new(
            PageLayout::ByteArray { utf8: true },
            3,
            BufferAllocatorRef::static_ref(),
        );
        for values in [&[a, b][..], &[last][..]] {
            out.append_page(
                &plain_byte_array_bytes(values),
                Encoding::PLAIN,
                values.len(),
                &PageValidity::NonNullable(values.len()),
                None,
                0,
                values.len(),
                None,
            )?;
        }
        let array = out.finish(&DType::Utf8(Nullability::NonNullable), None)?;
        assert_eq!(
            matches!(
                array.statistics().get_as::<bool>(Stat::IsSorted),
                Precision::Exact(true)
            ),
            proven
        );
    }
    Ok(())
}

#[test]
fn byte_order_checks_each_length_and_utf8() -> VortexResult<()> {
    let append = |values: &[&[u8]]| {
        let mut out = PageAccumulator::new(
            PageLayout::ByteArray { utf8: true },
            values.len(),
            BufferAllocatorRef::static_ref(),
        );
        out.append_page(
            &plain_byte_array_bytes(values),
            Encoding::PLAIN,
            values.len(),
            &PageValidity::NonNullable(values.len()),
            None,
            0,
            values.len(),
            None,
        )?;
        out.finish(&DType::Utf8(Nullability::NonNullable), None)
    };
    // The first record has the mean length, but the next two differ.
    let array = append(&[&[b'a'; 16], &[b'b'; 15], &[b'c'; 17]])?;
    assert_eq!(
        array
            .execute::<VarBinViewArray>(&mut test_session().create_execution_ctx())?
            .bytes_at(2)
            .as_slice(),
        &[b'c'; 17]
    );
    assert!(append(&[&[b'a'; 16], &[0xff; 16]]).is_err());
    Ok(())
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
fn plain_like_keeps_matches_inside_values() -> VortexResult<()> {
    let session = new_scan_session();
    initialize_session(&session);
    let mut ctx = ExecutionCtx::new(session);
    let rows = ["skip", "", "ab", "c", "abcabc", "é\0\0", "\0\0\0", "xyz"];
    let payload = plain_byte_array_bytes(&rows.map(str::as_bytes));
    let mut data = ParquetPageData::new(
        payload,
        Encoding::PLAIN,
        PhysicalType::BYTE_ARRAY,
        0,
        rows.len(),
        None,
    );
    data.slice_offset = 1;
    let selected = &rows[1..rows.len() - 1];
    let array = ParquetPage::try_new(data, DType::Utf8(Nullability::NonNullable), selected.len())?
        .cast(DType::Utf8(Nullability::Nullable))?
        .optimize_ctx(&ctx)?;
    assert!(array.dtype().is_nullable());
    for needle in ["abc", "é", "\0\0\0", "b\x01", "xyz", "c"] {
        let pattern =
            ConstantArray::new(format!("%{needle}%").as_str(), selected.len()).into_array();
        for negated in [false, true] {
            let result = ParquetPage::like(
                array.as_opt::<ParquetPage>().unwrap(),
                &pattern,
                LikeOptions {
                    negated,
                    case_insensitive: false,
                },
                &mut ctx,
            )?
            .unwrap();
            let actual = result
                .execute::<BoolArray>(&mut ctx)?
                .to_mask_fill_null_false(&mut ctx)?;
            let expected: Mask = selected
                .iter()
                .map(|s| s.contains(needle) ^ negated)
                .collect();
            assert_eq!(actual, expected);
        }
    }
    Ok(())
}

#[test]
fn plain_lengths_respect_slices_and_validate_selected_strings() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    let bytes = plain_byte_array_bytes(&[b"skip", b"", "é".as_bytes(), &[b'x'; 128], &[0xff]]);
    let page = |bytes, ty, start, len| {
        let mut data =
            ParquetPageData::new(bytes, Encoding::PLAIN, PhysicalType::BYTE_ARRAY, 0, 5, None);
        data.slice_offset = start;
        ParquetPage::try_new(data, ty, len)
    };
    let mut lengths = |array: ArrayRef| -> VortexResult<_> {
        let page = array
            .as_opt::<ParquetPage>()
            .ok_or_else(|| vortex_err!("expected Parquet page"))?;
        let values = ParquetPage::byte_length(page, &mut ctx)?
            .ok_or_else(|| vortex_err!("missing PLAIN length kernel"))?;
        Ok(values
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<u64>()
            .to_vec())
    };
    let text = DType::Utf8(Nullability::Nullable);
    assert_eq!(
        lengths(page(bytes.clone(), text.clone(), 1, 3)?)?,
        [0, 2, 128]
    );
    assert!(lengths(page(bytes.clone(), text, 4, 1)?).is_err());
    let binary = DType::Binary(Nullability::NonNullable);
    assert_eq!(lengths(page(bytes.clone(), binary.clone(), 4, 1)?)?, [1]);
    assert!(lengths(page(bytes.slice(..bytes.len() - 1), binary, 4, 1)?).is_err());
    Ok(())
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
            PhysicalType::INT64,
            0,
            2,
            Some(Arc::clone(&i32_dict)),
        ),
        DType::Primitive(PType::I64, Nullability::NonNullable),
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

#[test]
fn decimal_dict_precision_checked_once_at_dict_decode() -> VortexResult<()> {
    // Out-of-precision Decimal32 dictionary entry (precision 6 max is 999_999) must be rejected
    // immediately by `ParquetPageDict::try_decode` instead of per expanded row.
    let tight = DType::Decimal(DecimalDType::new(6, 0), Nullability::NonNullable);
    let bad = ParquetPageDict::try_decode(
        plain_i32_bytes(&[10, 1_000_000]),
        2,
        PhysicalType::INT32,
        0,
        &tight,
    );
    assert!(bad.is_err());

    // Valid Decimal32 dictionary decodes and expands cleanly.
    let good = Arc::new(ParquetPageDict::try_decode(
        plain_i32_bytes(&[-999_999, 0, 999_999]),
        3,
        PhysicalType::INT32,
        0,
        &tight,
    )?);
    let mut ctx = ExecutionCtx::new(test_session());
    let codes = bit_packed_codes(2, &[0, 1, 2, 2, 0]);
    let page = ParquetPage::try_new(
        ParquetPageData::new(
            codes,
            Encoding::RLE_DICTIONARY,
            PhysicalType::INT32,
            0,
            5,
            Some(Arc::clone(&good)),
        ),
        tight,
        5,
    )?;
    let dec = page.execute::<Canonical>(&mut ctx)?.into_decimal();
    assert_eq!(
        dec.buffer::<i32>().as_slice(),
        &[-999_999, 0, 999_999, 999_999, -999_999]
    );

    // A dict validated for Decimal(6, 0) must be rejected if attached to Decimal(5, 0).
    let tighter = DType::Decimal(DecimalDType::new(5, 0), Nullability::NonNullable);
    let mismatched = ParquetPage::try_new(
        ParquetPageData::new(
            rle_single_run(2, 0, 2),
            Encoding::RLE_DICTIONARY,
            PhysicalType::INT32,
            0,
            2,
            Some(good),
        ),
        tighter,
        2,
    );
    assert!(mismatched.is_err());
    Ok(())
}

#[test]
fn multi_page_decode_vortex_pages_and_max_def_level_one_fast_and_nullable() -> VortexResult<()> {
    let n = 1024usize;
    // 1. Single-present-run `max_def_level == 1` PLAIN Int64 (DuckDB ClickBench `UserID` style!)
    let userid_vals: Vec<i64> = (0..n).map(|i| (i as i64) * 1_000_003 - 9_999).collect();
    let userid_opt = Int64Array::from_iter(userid_vals.iter().copied().map(Some));

    // 2. Multi-page `RLE_DICTIONARY` Utf8 (`max_def_level == 1`, zero nulls) with >12-byte strings
    let dict_strings: Vec<String> = (0..n)
        .map(|i| format!("https://clickbench.example.org/search?q=phrase_{}", i % 19))
        .collect();
    let utf8_dict_opt = StringArray::from_iter(dict_strings.iter().map(|s| Some(s.as_str())));

    // 3. Multi-page nullable `RLE_DICTIONARY` Utf8 (page 0 all-valid, middle pages nullable, last page all-null!)
    let utf8_mixed_null_vals: Vec<Option<String>> = (0..n)
        .map(|i| {
            if i < 128 {
                Some(format!("long_page_zero_entry_{}", i % 7))
            } else if i >= n - 128 || i % 5 == 0 {
                None
            } else {
                Some(format!("nullable_dict_value_{}", i % 11))
            }
        })
        .collect();
    let utf8_mixed_null = StringArray::from_iter(utf8_mixed_null_vals.iter().map(|o| o.as_deref()));

    // 4. Multi-page nullable `PLAIN` Int64 + FLBA `Decimal128` + `Date32` Extension
    let plain_i64_null_vals: Vec<Option<i64>> = (0..n)
        .map(|i| {
            if i % 4 == 0 {
                None
            } else {
                Some((i as i64) * -71)
            }
        })
        .collect();
    let plain_i64_null = Int64Array::from_iter(plain_i64_null_vals.iter().copied());

    let dec_vals: Vec<Option<i128>> = (0..n)
        .map(|i| {
            if i % 6 == 0 {
                None
            } else {
                Some(((i % 13) as i128 - 6) * 100_000_000_000)
            }
        })
        .collect();
    let dec_arr = Decimal128Array::from_iter(dec_vals.iter().copied())
        .with_precision_and_scale(22, 2)
        .map_err(|e| vortex_err!("{e}"))?;

    let date_vals: Vec<Option<i32>> = (0..n)
        .map(|i| {
            if i % 7 == 0 {
                None
            } else {
                Some(19_000 + i32::try_from(i % 23).unwrap_or(0))
            }
        })
        .collect();
    let date_arr = Date32Array::from_iter(date_vals.iter().copied());

    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("userid_opt_plain", ArrowDataType::Int64, true),
        ArrowField::new("utf8_dict_opt", ArrowDataType::Utf8, true),
        ArrowField::new("utf8_mixed_null", ArrowDataType::Utf8, true),
        ArrowField::new("plain_i64_null", ArrowDataType::Int64, true),
        ArrowField::new("dec128_dict", ArrowDataType::Decimal128(22, 2), true),
        ArrowField::new("date32_dict", ArrowDataType::Date32, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(userid_opt) as ArrowArrayRef,
            Arc::new(utf8_dict_opt) as ArrowArrayRef,
            Arc::new(utf8_mixed_null) as ArrowArrayRef,
            Arc::new(plain_i64_null) as ArrowArrayRef,
            Arc::new(dec_arr) as ArrowArrayRef,
            Arc::new(date_arr) as ArrowArrayRef,
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::SNAPPY)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(128)
        .set_write_batch_size(128)
        .set_column_dictionary_enabled("userid_opt_plain".into(), false)
        .set_column_encoding("userid_opt_plain".into(), Encoding::PLAIN)
        .set_column_dictionary_enabled("plain_i64_null".into(), false)
        .set_column_encoding("plain_i64_null".into(), Encoding::PLAIN)
        .set_column_dictionary_enabled("utf8_dict_opt".into(), true)
        .set_column_dictionary_enabled("utf8_mixed_null".into(), true)
        .set_column_dictionary_enabled("dec128_dict".into(), true)
        .set_column_dictionary_enabled("date32_dict".into(), true)
        .build();

    let mut raw = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut raw, schema, Some(props)).map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    let bytes = Bytes::from(raw);
    let file_len = bytes.len() as u64;

    let meta = Arc::new(
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&bytes)
            .map_err(|e| vortex_err!("{e}"))?,
    );
    let session = new_scan_session();
    let schema_map = ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), &session)?;
    let DType::Struct(sf, _) = schema_map.vortex_dtype() else {
        return Err(vortex_err!("expected struct dtype"));
    };
    let mut ctx = session.create_execution_ctx();
    let n_u64 = n as u64;

    // Verify multi-page `utf8_dict_opt` produces a VarBinViewArray with ONLY 1 backing buffer
    let col1 = Arc::new(meta.row_group(0).column(1).clone());
    let descr1 = meta.file_metadata().schema_descr().column(1);
    let dtype1 = sf
        .field_by_index(1)
        .ok_or_else(|| vortex_err!("missing field 1"))?;
    let locs1: Arc<[PageLocation]> = Arc::from(
        meta.page_index()
            .and_then(|pi| pi.offset_index(0, 1))
            .ok_or_else(|| vortex_err!("missing offset index for col 1"))?
            .page_locations()
            .as_slice(),
    );
    assert!(locs1.len() >= 4, "expected multi-page utf8_dict_opt");

    let full_utf8 = try_decode_flat_column_via_array_reader(
        BufferAllocatorRef::static_ref(),
        &col1,
        &descr1,
        &dtype1,
        file_len,
        n_u64,
        Some(&locs1),
        &(0..n_u64),
        &RowSet::from_range(0..n_u64),
        &[(0..file_len, bytes.clone())],
    )?
    .ok_or_else(|| vortex_err!("expected flat decode for col 1"))?;
    let vbv = full_utf8.execute::<VarBinViewArray>(&mut ctx)?;
    assert_eq!(
        vbv.data_buffers().len(),
        1,
        "multi-page RLE_DICTIONARY VarBinViewArray must hold 1 shared dict backing buffer, got {}",
        vbv.data_buffers().len()
    );
    // Check every column across full scan, sub-page slice, sparse indices, and dense bitmap!
    let selections = [
        RowSet::from_range(0..n_u64),
        RowSet::from_range(73..641),
        RowSet::from_indices(vec![0, 1, 127, 128, 300, 511, 512, 950, 1023])?,
        RowSet::from_mask(
            0,
            Mask::from_buffer(BitBuffer::from_iter((0..n).map(|i| i % 3 != 1))),
        )?,
    ];
    for col_idx in 0..6 {
        let col_meta = Arc::new(meta.row_group(0).column(col_idx).clone());
        let descr = meta.file_metadata().schema_descr().column(col_idx);
        let dtype = sf
            .field_by_index(col_idx)
            .ok_or_else(|| vortex_err!("missing field {col_idx}"))?;
        let locs: Option<Arc<[PageLocation]>> = meta
            .page_index()
            .and_then(|pi| pi.offset_index(0, col_idx))
            .map(|oi| Arc::from(oi.page_locations().as_slice()));

        for use_index in [false, true] {
            for sel in &selections {
                let expected_rows: Vec<usize> = sel
                    .to_runs_vec()
                    .into_iter()
                    .flat_map(|r| r.start..r.end)
                    .map(|r| usize::try_from(r).unwrap_or(0))
                    .collect();
                let decoded = try_decode_flat_column_via_array_reader(
                    BufferAllocatorRef::static_ref(),
                    &col_meta,
                    &descr,
                    &dtype,
                    file_len,
                    n_u64,
                    if use_index { locs.as_ref() } else { None },
                    &(0..n_u64),
                    sel,
                    &[(0..file_len, bytes.clone())],
                )?
                .ok_or_else(|| vortex_err!("expected decode for col {col_idx}"))?;
                assert_eq!(decoded.len(), expected_rows.len());
                match col_idx {
                    0 => {
                        let p = decoded.execute::<PrimitiveArray>(&mut ctx)?;
                        for (out_i, &src_i) in expected_rows.iter().enumerate() {
                            assert!(p.is_valid(out_i, &mut ctx)?);
                            assert_eq!(p.as_slice::<i64>()[out_i], userid_vals[src_i]);
                        }
                    }
                    1 => {
                        let v = decoded.execute::<VarBinViewArray>(&mut ctx)?;
                        for (out_i, &src_i) in expected_rows.iter().enumerate() {
                            assert!(v.is_valid(out_i, &mut ctx)?);
                            assert_eq!(
                                v.bytes_at(out_i).as_slice(),
                                dict_strings[src_i].as_bytes()
                            );
                        }
                    }
                    2 => {
                        let v = decoded.execute::<VarBinViewArray>(&mut ctx)?;
                        for (out_i, &src_i) in expected_rows.iter().enumerate() {
                            match &utf8_mixed_null_vals[src_i] {
                                Some(s) => {
                                    assert!(v.is_valid(out_i, &mut ctx)?);
                                    assert_eq!(v.bytes_at(out_i).as_slice(), s.as_bytes());
                                }
                                None => assert!(!v.is_valid(out_i, &mut ctx)?),
                            }
                        }
                    }
                    3 => {
                        let p = decoded.execute::<PrimitiveArray>(&mut ctx)?;
                        for (out_i, &src_i) in expected_rows.iter().enumerate() {
                            match plain_i64_null_vals[src_i] {
                                Some(v) => {
                                    assert!(p.is_valid(out_i, &mut ctx)?);
                                    assert_eq!(p.as_slice::<i64>()[out_i], v);
                                }
                                None => assert!(!p.is_valid(out_i, &mut ctx)?),
                            }
                        }
                    }
                    4 => {
                        let d = decoded.execute::<DecimalArray>(&mut ctx)?;
                        for (out_i, &src_i) in expected_rows.iter().enumerate() {
                            match dec_vals[src_i] {
                                Some(v) => {
                                    assert!(d.is_valid(out_i, &mut ctx)?);
                                    assert_eq!(d.buffer::<i128>().as_slice()[out_i], v);
                                }
                                None => assert!(!d.is_valid(out_i, &mut ctx)?),
                            }
                        }
                    }
                    5 => {
                        let ext = decoded.execute::<ExtensionArray>(&mut ctx)?;
                        let p = ext
                            .storage_array()
                            .clone()
                            .execute::<PrimitiveArray>(&mut ctx)?;
                        for (out_i, &src_i) in expected_rows.iter().enumerate() {
                            match date_vals[src_i] {
                                Some(v) => {
                                    assert!(p.is_valid(out_i, &mut ctx)?);
                                    assert_eq!(p.as_slice::<i32>()[out_i], v);
                                }
                                None => assert!(!p.is_valid(out_i, &mut ctx)?),
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

#[test]
fn max_def_level_one_with_non_nullable_dtype_preserves_validity_invariant() -> VortexResult<()> {
    // Parquet column has `max_def_level == 1` with actual nulls at even rows, but caller asks for
    // a `NonNullable` target `DType` (e.g. non-nullable ARROW:schema override).
    let n = 256usize;
    let str_vals: Vec<Option<String>> = (0..n)
        .map(|i| (i % 2 == 1).then(|| format!("non_null_entry_longer_than_12_{}", i % 7)))
        .collect();
    let i64_vals: Vec<Option<i64>> = (0..n)
        .map(|i| (i % 2 == 1).then_some(i as i64 * 11))
        .collect();
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("opt_utf8", ArrowDataType::Utf8, true),
        ArrowField::new("opt_i64", ArrowDataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from_iter(
                str_vals.iter().map(|o| o.as_deref()),
            )) as ArrowArrayRef,
            Arc::new(Int64Array::from_iter(i64_vals.iter().copied())) as ArrowArrayRef,
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::SNAPPY)
        .set_data_page_row_count_limit(64)
        .set_write_batch_size(64)
        .set_column_dictionary_enabled("opt_utf8".into(), true)
        .set_column_dictionary_enabled("opt_i64".into(), false)
        .set_column_encoding("opt_i64".into(), Encoding::PLAIN)
        .build();
    let mut raw = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut raw, schema, Some(props)).map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    let bytes = Bytes::from(raw);
    let file_len = bytes.len() as u64;
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&bytes)
        .map_err(|e| vortex_err!("{e}"))?;

    let valid_only_rows = RowSet::from_indices((0..n as u64).filter(|r| r % 2 == 1).collect())?;
    let with_null_rows = RowSet::from_range(0..n as u64);
    let session = new_scan_session();
    let mut ctx = session.create_execution_ctx();

    // 1. `opt_utf8` (`max_def_level == 1`, `RLE_DICTIONARY`) with `DType::Utf8(NonNullable)`:
    let utf8_col = Arc::new(meta.row_group(0).column(0).clone());
    let utf8_descr = meta.file_metadata().schema_descr().column(0);
    let non_null_utf8 = DType::Utf8(Nullability::NonNullable);
    {
        let arr = try_decode_flat_column_via_array_reader(
            BufferAllocatorRef::static_ref(),
            &utf8_col,
            &utf8_descr,
            &non_null_utf8,
            file_len,
            n as u64,
            None,
            &(0..n as u64),
            &valid_only_rows,
            &[(0..file_len, bytes.clone())],
        )?
        .ok_or_else(|| vortex_err!("expected decode"))?;
        assert_eq!(arr.dtype(), &non_null_utf8);
        assert!(matches!(arr.validity()?, Validity::NonNullable));
        let vbv = arr.execute::<VarBinViewArray>(&mut ctx)?;
        assert_eq!(vbv.len(), n / 2);

        // Selecting actual nulls into a `NonNullable` target MUST return Err (never UB!).
        let err = try_decode_flat_column_via_array_reader(
            BufferAllocatorRef::static_ref(),
            &utf8_col,
            &utf8_descr,
            &non_null_utf8,
            file_len,
            n as u64,
            None,
            &(0..n as u64),
            &with_null_rows,
            &[(0..file_len, bytes.clone())],
        );
        assert!(
            err.is_err(),
            "null decoded into NonNullable Utf8 must error"
        );
    }

    // 2. `opt_i64` (`max_def_level == 1`, `PLAIN`) with `DType::Primitive(I64, NonNullable)`:
    let i64_col = Arc::new(meta.row_group(0).column(1).clone());
    let i64_descr = meta.file_metadata().schema_descr().column(1);
    let non_null_i64 = DType::Primitive(PType::I64, Nullability::NonNullable);
    let arr = try_decode_flat_column_via_array_reader(
        BufferAllocatorRef::static_ref(),
        &i64_col,
        &i64_descr,
        &non_null_i64,
        file_len,
        n as u64,
        None,
        &(0..n as u64),
        &valid_only_rows,
        &[(0..file_len, bytes.clone())],
    )?
    .ok_or_else(|| vortex_err!("expected i64 decode"))?;
    assert_eq!(arr.dtype(), &non_null_i64);
    assert!(matches!(arr.validity()?, Validity::NonNullable));
    assert_eq!(arr.len(), n / 2);

    let err = try_decode_flat_column_via_array_reader(
        BufferAllocatorRef::static_ref(),
        &i64_col,
        &i64_descr,
        &non_null_i64,
        file_len,
        n as u64,
        None,
        &(0..n as u64),
        &with_null_rows,
        &[(0..file_len, bytes)],
    );
    assert!(err.is_err(), "null decoded into NonNullable I64 must error");
    Ok(())
}

#[test]
fn narrow_int_bool_flba_i64_decimal_and_dict_codes_disjoint_range() -> VortexResult<()> {
    use arrow_array::{
        BooleanArray, Decimal64Array, Int8Array, Int16Array, RecordBatch, UInt8Array, UInt16Array,
    };
    use arrow_schema::{DataType as ArrowDT, Field as ArrowField, Schema as ArrowSchema};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::properties::{WriterProperties, WriterVersion};
    use vortex_array::arrays::BoolArray;
    use vortex_array::arrays::bool::BoolArrayExt;
    use vortex_array::dtype::DecimalDType;

    use crate::pages::PlainDecoder;
    use crate::pages::array_reader::try_decode_flat_column_via_array_reader;
    use scandal::session::new_scan_session;

    let n = 400usize;
    let i8_vals: Vec<Option<i8>> = (0..n)
        .map(|i| Ok((i % 7 != 0).then_some(i8::try_from((i32::try_from(i)? % 200) - 100)?)))
        .collect::<VortexResult<_>>()?;
    let i16_vals: Vec<i16> = (0..n)
        .map(|i| Ok(i16::try_from(i % 19)? * 100 - 900))
        .collect::<VortexResult<_>>()?;
    let u8_vals: Vec<u8> = (0..n)
        .map(|i| Ok(u8::try_from(i % 13)?))
        .collect::<VortexResult<_>>()?;
    let u16_vals: Vec<Option<u16>> = (0..n)
        .map(|i| Ok((i % 5 != 0).then_some(u16::try_from(i % 23)? * 1000)))
        .collect::<VortexResult<_>>()?;
    let bool_vals: Vec<Option<bool>> = (0..n)
        .map(|i| (i % 11 != 0).then_some(i % 3 == 0))
        .collect();
    let req_bool_vals: Vec<bool> = (0..n).map(|i| (i * 7 + 3) % 5 < 2).collect();
    let dec64_vals: Vec<Option<i64>> = (0..n)
        .map(|i| (i % 6 != 0).then_some(((i as i64 % 17) - 8) * 123_456_789))
        .collect();

    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("c_i8", ArrowDT::Int8, true),
        ArrowField::new("c_i16", ArrowDT::Int16, false),
        ArrowField::new("c_u8", ArrowDT::UInt8, false),
        ArrowField::new("c_u16", ArrowDT::UInt16, true),
        ArrowField::new("c_bool_opt", ArrowDT::Boolean, true),
        ArrowField::new("c_bool_req", ArrowDT::Boolean, false),
        ArrowField::new("c_dec64", ArrowDT::Decimal64(15, 2), true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int8Array::from(i8_vals.clone())),
            Arc::new(Int16Array::from(i16_vals.clone())),
            Arc::new(UInt8Array::from(u8_vals.clone())),
            Arc::new(UInt16Array::from(u16_vals.clone())),
            Arc::new(BooleanArray::from(bool_vals.clone())),
            Arc::new(BooleanArray::from(req_bool_vals.clone())),
            Arc::new(
                Decimal64Array::from(dec64_vals.clone())
                    .with_precision_and_scale(15, 2)
                    .map_err(|e| vortex_err!("{e}"))?,
            ),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let session = new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let target_dtypes = [
        DType::Primitive(PType::I8, Nullability::Nullable),
        DType::Primitive(PType::I16, Nullability::NonNullable),
        DType::Primitive(PType::U8, Nullability::NonNullable),
        DType::Primitive(PType::U16, Nullability::Nullable),
        DType::Bool(Nullability::Nullable),
        DType::Bool(Nullability::NonNullable),
        DType::Decimal(DecimalDType::new(15, 2), Nullability::Nullable),
    ];

    for (version, dict_enabled) in [
        (WriterVersion::PARQUET_1_0, false),
        (WriterVersion::PARQUET_1_0, true),
        (WriterVersion::PARQUET_2_0, false),
        (WriterVersion::PARQUET_2_0, true),
    ] {
        let props = WriterProperties::builder()
            .set_writer_version(version)
            .set_dictionary_enabled(dict_enabled)
            .set_data_page_row_count_limit(64)
            .set_write_batch_size(32)
            .build();
        let mut raw = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut raw, Arc::clone(&schema), Some(props))
            .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
        writer.close().map_err(|e| vortex_err!("{e}"))?;
        let bytes = Bytes::from(raw);
        let file_len = bytes.len() as u64;
        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes)
            .map_err(|e| vortex_err!("{e}"))?;

        let selections = [
            RowSet::from_range(0..n as u64),
            RowSet::from_range(37..219),
            RowSet::from_indices(
                (0..n as u64)
                    .filter(|r| r % 3 == 0 || r % 11 == 1)
                    .collect(),
            )?,
        ];

        for rows in &selections {
            let expected_indices: Vec<usize> = rows
                .to_runs_vec()
                .into_iter()
                .flatten()
                .map(|r| Ok(usize::try_from(r)?))
                .collect::<VortexResult<_>>()?;
            for (col_idx, dt) in target_dtypes.iter().enumerate() {
                let col_meta = Arc::new(meta.row_group(0).column(col_idx).clone());
                let descr = meta.file_metadata().schema_descr().column(col_idx);
                let arr = try_decode_flat_column_via_array_reader(
                    BufferAllocatorRef::static_ref(),
                    &col_meta,
                    &descr,
                    dt,
                    file_len,
                    n as u64,
                    None,
                    &(0..n as u64),
                    rows,
                    &[(0..file_len, bytes.clone())],
                )?
                .ok_or_else(|| vortex_err!("expected flat decode for col {col_idx}"))?;
                assert_eq!(arr.len(), expected_indices.len());
                match col_idx {
                    0 => {
                        let p = arr.execute::<PrimitiveArray>(&mut ctx)?;
                        for (pos, &r) in expected_indices.iter().enumerate() {
                            match i8_vals[r] {
                                Some(v) => {
                                    assert!(p.is_valid(pos, &mut ctx)?);
                                    assert_eq!(p.as_slice::<i8>()[pos], v);
                                }
                                None => assert!(!p.is_valid(pos, &mut ctx)?),
                            }
                        }
                    }
                    1 => {
                        let p = arr.execute::<PrimitiveArray>(&mut ctx)?;
                        for (pos, &r) in expected_indices.iter().enumerate() {
                            assert_eq!(p.as_slice::<i16>()[pos], i16_vals[r]);
                        }
                    }
                    2 => {
                        let p = arr.execute::<PrimitiveArray>(&mut ctx)?;
                        for (pos, &r) in expected_indices.iter().enumerate() {
                            assert_eq!(p.as_slice::<u8>()[pos], u8_vals[r]);
                        }
                    }
                    3 => {
                        let p = arr.execute::<PrimitiveArray>(&mut ctx)?;
                        for (pos, &r) in expected_indices.iter().enumerate() {
                            match u16_vals[r] {
                                Some(v) => {
                                    assert!(p.is_valid(pos, &mut ctx)?);
                                    assert_eq!(p.as_slice::<u16>()[pos], v);
                                }
                                None => assert!(!p.is_valid(pos, &mut ctx)?),
                            }
                        }
                    }
                    4 => {
                        let b = arr.execute::<BoolArray>(&mut ctx)?;
                        let bits = b.to_bit_buffer();
                        for (pos, &r) in expected_indices.iter().enumerate() {
                            match bool_vals[r] {
                                Some(v) => {
                                    assert!(b.is_valid(pos, &mut ctx)?);
                                    assert_eq!(bits.value(pos), v);
                                }
                                None => assert!(!b.is_valid(pos, &mut ctx)?),
                            }
                        }
                    }
                    5 => {
                        let b = arr.execute::<BoolArray>(&mut ctx)?;
                        let bits = b.to_bit_buffer();
                        for (pos, &r) in expected_indices.iter().enumerate() {
                            assert_eq!(bits.value(pos), req_bool_vals[r]);
                        }
                    }
                    6 => {
                        let d = arr.execute::<DecimalArray>(&mut ctx)?;
                        for (pos, &r) in expected_indices.iter().enumerate() {
                            match dec64_vals[r] {
                                Some(v) => {
                                    assert!(d.is_valid(pos, &mut ctx)?);
                                    assert_eq!(d.buffer::<i64>().as_slice()[pos], v);
                                }
                                None => assert!(!d.is_valid(pos, &mut ctx)?),
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }
    }

    // Verify `PlainDecoder::validate_plain_utf8` coalescing on `>= 128B` strings and rejection.
    let mut valid_plain = Vec::new();
    let long_ok = "x".repeat(160);
    for s in ["short", long_ok.as_str(), "tail_ascii"] {
        valid_plain.extend_from_slice(&u32::try_from(s.len())?.to_le_bytes());
        valid_plain.extend_from_slice(s.as_bytes());
    }
    PlainDecoder::validate_plain_utf8(&valid_plain, 3)?;

    let mut bad_long = Vec::new();
    let mut bad_payload = vec![b'a'; 150];
    bad_payload[140] = 0xFF;
    bad_long.extend_from_slice(&u32::try_from(bad_payload.len())?.to_le_bytes());
    bad_long.extend_from_slice(&bad_payload);
    bad_long.extend_from_slice(&4u32.to_le_bytes());
    bad_long.extend_from_slice(b"good");
    assert!(PlainDecoder::validate_plain_utf8(&bad_long, 2).is_err());

    Ok(())
}

#[test]
fn plain_narrow_checks_only_selected_words() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    for (ty, lo, hi) in [
        (PType::I8, -128, 127),
        (PType::U8, 0, 255),
        (PType::I16, -32768, 32767),
        (PType::U16, 0, 65535),
    ] {
        for bad in [lo - 1, hi + 1] {
            let mut src = [lo; 65];
            src[31] = bad;
            src[64] = hi;
            let data = ParquetPageData::new(
                plain_i32_bytes(&src),
                Encoding::PLAIN,
                PhysicalType::INT32,
                0,
                src.len(),
                None,
            );
            let page = ParquetPage::try_new(
                data,
                DType::Primitive(ty, Nullability::NonNullable),
                src.len(),
            )?;
            assert!(page.clone().execute::<Canonical>(&mut ctx).is_err());
            let mask = Mask::from_iter((0..src.len()).map(|i| i != 31));
            let filtered = FilterArray::try_new(page, mask)?
                .into_array()
                .execute::<Canonical>(&mut ctx)?
                .into_primitive();
            assert_eq!(filtered.len(), 64);
            for (i, expected) in [(0, lo), (63, hi)] {
                assert_eq!(
                    filtered
                        .as_ref()
                        .execute_scalar(i, &mut ctx)?
                        .as_primitive()
                        .as_::<i32>(),
                    Some(expected)
                );
            }
        }
    }
    Ok(())
}

#[test]
#[cfg(target_endian = "little")]
fn inflate_rejects_partial_words_without_publishing_them() -> VortexResult<()> {
    let mut out = PageAccumulator::new(PageLayout::Fixed4, 4, BufferAllocatorRef::static_ref());
    let encoded = zstd::bulk::compress(&plain_i32_bytes(&[42, -7]), 1).unwrap();
    let short = zstd::bulk::compress(&[0; 7], 1).unwrap();
    assert!(out.inflate_plain(&encoded, 8, 2)?);
    assert!(out.inflate_plain(&short, 8, 2).is_err());
    assert!(out.inflate_plain(&encoded, 8, 1).is_err());
    assert!(out.inflate_plain(&encoded, 8, 2)?);
    let array = out.finish(
        &DType::Primitive(PType::I32, Nullability::NonNullable),
        None,
    )?;
    let words = array.execute::<PrimitiveArray>(&mut ExecutionCtx::new(test_session()))?;
    assert_eq!(words.as_slice::<i32>(), &[42, -7, 42, -7]);
    Ok(())
}
