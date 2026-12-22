use std::sync::{Arc, OnceLock};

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
use vortex_array::arrays::dict::{Dict, DictArray};
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::filter::FilterArray;
use vortex_array::arrays::slice::SliceArray;
use vortex_array::arrays::{DecimalArray, ExtensionArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::{BitBuffer, BufferAllocatorRef};
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use super::{ParquetPage, ParquetPageData, ParquetPageDict, register_parquet_page_kernels};
use crate::ParquetSession;
use crate::metadata::ParquetSchemaMap;
use crate::pages::array_reader::try_decode_flat_column_via_array_reader;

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
    let session = ParquetSession::new();
    let schema_map = ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), &session)?;
    let DType::Struct(sf, _) = schema_map.vortex_dtype() else {
        return Err(vortex_err!("expected struct dtype"));
    };
    let mut ctx = session.create_execution_ctx();
    let n_u64 = n as u64;

    // Verify multi-page `utf8_dict_opt` produces a VarBinViewArray with ONLY 1 backing buffer
    // (proving N× duplicate `dict_backing` handles are eliminated) and caches `ParquetPageDict`
    // across intra-RG morsel windows!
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

    let shared_page = Arc::new(OnceLock::new());
    let shared_vortex_dict = Arc::new(OnceLock::new());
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
        false,
        Some(Arc::clone(&shared_page)),
        None,
        Some(Arc::clone(&shared_vortex_dict)),
        None,
    )?
    .ok_or_else(|| vortex_err!("expected flat decode for col 1"))?;
    let vbv = full_utf8.execute::<VarBinViewArray>(&mut ctx)?;
    assert_eq!(
        vbv.data_buffers().len(),
        1,
        "multi-page RLE_DICTIONARY VarBinViewArray must hold 1 shared dict backing buffer, got {}",
        vbv.data_buffers().len()
    );
    let cached_dict_1 = shared_vortex_dict
        .get()
        .ok_or_else(|| vortex_err!("expected cached ParquetPageDict"))?;
    // Second intra-RG window reuses the exact cached `Arc<ParquetPageDict>`!
    let win2 = try_decode_flat_column_via_array_reader(
        BufferAllocatorRef::static_ref(),
        &col1,
        &descr1,
        &dtype1,
        file_len,
        n_u64,
        Some(&locs1),
        &(512..n_u64),
        &RowSet::from_range(0..(n_u64 - 512)),
        &[(0..file_len, bytes.clone())],
        false,
        Some(Arc::clone(&shared_page)),
        None,
        Some(Arc::clone(&shared_vortex_dict)),
        None,
    )?
    .ok_or_else(|| vortex_err!("expected window 2 decode"))?;
    let cached_dict_2 = shared_vortex_dict
        .get()
        .ok_or_else(|| vortex_err!("expected cached ParquetPageDict on win2"))?;
    assert!(Arc::ptr_eq(cached_dict_1, cached_dict_2));
    assert_eq!(win2.len(), n - 512);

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
                    false,
                    None,
                    None,
                    None,
                    None,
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
    let session = ParquetSession::new();
    let mut ctx = session.create_execution_ctx();

    // 1. `opt_utf8` (`max_def_level == 1`, `RLE_DICTIONARY`) with `DType::Utf8(NonNullable)`:
    //    both flat (`prefer_dict_array = false`) and dict (`prefer_dict_array = true`) paths!
    let utf8_col = Arc::new(meta.row_group(0).column(0).clone());
    let utf8_descr = meta.file_metadata().schema_descr().column(0);
    let non_null_utf8 = DType::Utf8(Nullability::NonNullable);
    for prefer_dict in [false, true] {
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
            prefer_dict,
            None,
            None,
            None,
            None,
        )?
        .ok_or_else(|| vortex_err!("expected decode"))?;
        assert_eq!(arr.dtype(), &non_null_utf8);
        assert!(matches!(arr.validity()?, Validity::NonNullable));
        if prefer_dict {
            assert!(arr.as_opt::<Dict>().is_some());
        }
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
            prefer_dict,
            None,
            None,
            None,
            None,
        );
        assert!(
            err.is_err(),
            "null decoded into NonNullable Utf8 (prefer_dict={prefer_dict}) must error"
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
        false,
        None,
        None,
        None,
        None,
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
        false,
        None,
        None,
        None,
        None,
    );
    assert!(err.is_err(), "null decoded into NonNullable I64 must error");
    Ok(())
}
