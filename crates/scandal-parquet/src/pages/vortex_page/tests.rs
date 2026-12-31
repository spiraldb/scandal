mod lookup;
mod predicate;
mod selections;
mod strings;
mod types;

use std::sync::Arc;

use allocator_api2::alloc::Global;
use arrow_array::{
    ArrayRef as ArrowArrayRef, Date32Array, Decimal128Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::basic::{Compression, Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::{ColumnDescriptor, ColumnPath, Type};
use scandal::plan::{Children, ColumnPlan, Plan, RowSet};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::DictArray;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::filter::FilterArray;
use vortex_array::arrays::slice::SliceArray;
use vortex_array::arrays::{
    BoolArray, ConstantArray, DecimalArray, ExtensionArray, PrimitiveArray, VarBinViewArray,
};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::StructFields;
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_array::memory::MemorySessionExt;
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
use super::{PageValues, ParquetPage, ParquetPageData, initialize_session};
use crate::metadata::ParquetSchemaMap;
use crate::pages::PlainDecoder;
use crate::pages::tests::read_pages;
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
    );
    let words = data.payload.as_ptr().cast::<i32>();
    let page = ParquetPage::try_new(data, dtype.clone(), src.len())?;

    // Dense execute
    let dense = page
        .clone()
        .execute::<Canonical>(&mut ctx)?
        .into_primitive();
    assert_eq!(dense.as_slice::<i32>(), &src);
    if cfg!(target_endian = "little") && words.is_aligned() {
        assert_eq!(dense.as_slice::<i32>().as_ptr(), words);
    }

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
fn filtered_codes_and_separate_dictionary() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    let ty = DType::Primitive(PType::U32, Nullability::NonNullable);
    let codes = |bytes, n| {
        ParquetPage::try_new(
            ParquetPageData::new(
                bytes,
                Encoding::RLE_DICTIONARY,
                PhysicalType::BYTE_ARRAY,
                0,
                n,
            ),
            ty.clone(),
            n,
        )
    };
    let page = codes(bit_packed_codes(2, &[0, 1, 2, 0]), 4)?;
    let mask = Mask::from_iter([true, false, true, true]);
    let filtered = FilterArray::try_new(page, mask)?.into_array();
    let strings = |items: &[&[u8]]| {
        PlainDecoder::decode_present_values(
            ctx.allocator(),
            PhysicalType::BYTE_ARRAY,
            0,
            &plain_byte_array_bytes(items),
            items.len(),
            &DType::Utf8(Nullability::NonNullable),
        )
    };
    assert!(strings(&[b"hello", &[0xff], b"world_is_longer_than_12"]).is_err());
    let values = strings(&[b"hello", b"skip", b"world_is_longer_than_12"])?;
    let out = DictArray::try_new(filtered, values.clone())?
        .into_array()
        .execute::<VarBinViewArray>(&mut ctx)?;
    assert_eq!(out.bytes_at(0).as_slice(), b"hello");
    assert_eq!(out.bytes_at(1).as_slice(), b"world_is_longer_than_12");
    assert_eq!(out.bytes_at(2).as_slice(), b"hello");
    assert_eq!(
        codes(Bytes::new(), 0)?
            .execute::<Canonical>(&mut ctx)?
            .len(),
        0
    );
    let invalid = codes(rle_single_run(3, 5, 4), 4)?;
    // The plan owns bounds checking when it binds the codes to the values.
    let dict = ColumnPlan::dict(ColumnPlan::resident(invalid), ColumnPlan::resident(values))?;
    let dtype = DType::Struct(
        StructFields::from_iter([("x", dict.dtype().clone())]),
        Nullability::NonNullable,
    );
    let plan = Plan::group(4, dtype, Children::resident(vec![Arc::new(dict)]))?;
    let error = scandal::audit::audit(&plan, &[], &test_session()).unwrap_err();
    assert!(error.to_string().contains("outside 3 entries"), "{error}");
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
        ),
        utf8_dt,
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

    Ok(())
}

#[test]
fn decimal_precision_is_checked_on_the_values_page() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    let values = |numbers: &[i32], precision| {
        PlainDecoder::decode_present_values(
            ctx.allocator(),
            PhysicalType::INT32,
            0,
            &plain_i32_bytes(numbers),
            numbers.len(),
            &DType::Decimal(DecimalDType::new(precision, 0), Nullability::NonNullable),
        )
    };
    assert!(values(&[10, 1_000_000], 6).is_err());
    let numbers = [-999_999, 0, 999_999];
    assert!(values(&numbers, 5).is_err());
    let good = values(&numbers, 6)?;
    let data = ParquetPageData::new(
        bit_packed_codes(2, &[0, 1, 2, 2, 0]),
        Encoding::RLE_DICTIONARY,
        PhysicalType::INT32,
        0,
        5,
    );
    assert!(ParquetPage::try_new(data.clone(), good.dtype().clone(), 5).is_err());
    let codes = ParquetPage::try_new(
        data,
        DType::Primitive(PType::U32, Nullability::NonNullable),
        5,
    )?;
    let dec = DictArray::try_new(codes, good)?
        .into_array()
        .execute::<DecimalArray>(&mut ctx)?;
    assert_eq!(
        dec.buffer::<i32>().as_slice(),
        &[-999_999, 0, 999_999, 999_999, -999_999]
    );
    Ok(())
}
