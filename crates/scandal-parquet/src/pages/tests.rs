//! Differential tests comparing native `ParquetPageDecoder` + `SkippedPageDecoder` bit-for-bit
//! against `parquet-rs` across `PLAIN`, `RLE_DICTIONARY`, `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`,
//! `UNCOMPRESSED`/`SNAPPY`/`ZSTD`, required/optional-all-valid/nullable, and `1%`/`10%`/`50%`/`100%`
//! `RowSet` selectivities (`#152`).

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef as ArrowArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array,
    Int16Array, Int32Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReaderBuilder, RowSelection, RowSelector};
use parquet::basic::{Compression, Encoding, Type as PhysicalType, ZstdLevel};
use parquet::column::page::{CompressedPage, Page, PageWriter};
use parquet::file::metadata::{ColumnChunkMetaData, PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::file::statistics::Statistics;
use parquet::file::writer::{SerializedPageWriter, TrackedWrite};
use parquet::schema::types::{ColumnDescriptor, ColumnPath, Type as SchemaType};
use scandal::budget::BufferPool;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::{
    BoolArray, Chunked, Decimal, DecimalArray, Dict, Extension, Primitive, PrimitiveArray,
    VarBinView, VarBinViewArray,
};
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_array::memory::MemorySessionExt;
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::ParquetSession;
use scandal::plan::RowSet;

use super::decompress::SharedBoundaryPageCache;
use super::{
    HybridRleDecoder, PageRangePlanner, ParquetDictDecoder, ParquetPageDecoder, SkippedPageDecoder,
};

#[test]
fn flat_v2_requires_header_and_definition_levels_to_agree() {
    for (num_rows, num_nulls, bit) in [
        (1, 0, 1),
        (2, 3, 0),
        (2, 1, 1),
        (2, 0, 0),
        (2, 2, 0),
        (2, 0, 1),
    ] {
        let page = Page::DataPageV2 {
            buf: Bytes::from(vec![4, bit]),
            num_values: 2,
            num_rows,
            num_nulls,
            encoding: Encoding::PLAIN,
            def_levels_byte_len: 2,
            rep_levels_byte_len: 0,
            is_compressed: false,
            statistics: None,
        };
        let expected = num_rows == 2 && num_nulls == if bit == 0 { 2 } else { 0 };
        assert_eq!(
            super::DefLevelSplitter::split_flat_page(&page, 1).is_ok(),
            expected
        );
    }
}

fn write_test_parquet(
    batch: &RecordBatch,
    compression: Compression,
    writer_version: WriterVersion,
    dict_enabled: bool,
    col_encoding: Option<Encoding>,
) -> VortexResult<Bytes> {
    let mut builder = WriterProperties::builder()
        .set_compression(compression)
        .set_writer_version(writer_version)
        .set_dictionary_enabled(dict_enabled)
        .set_data_page_row_count_limit(128)
        .set_write_batch_size(64)
        .set_statistics_enabled(EnabledStatistics::Page);
    if let Some(enc) = col_encoding {
        builder = builder.set_encoding(enc);
    }
    let props = builder.build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))
        .map_err(|e| vortex_err!("ArrowWriter::try_new: {e}"))?;
    writer
        .write(batch)
        .map_err(|e| vortex_err!("ArrowWriter::write: {e}"))?;
    writer
        .close()
        .map_err(|e| vortex_err!("ArrowWriter::close: {e}"))?;
    Ok(Bytes::from(buf))
}

fn row_set_to_arrow_selection(rows: &RowSet, total: usize) -> RowSelection {
    let mut selectors = Vec::new();
    let mut cur = 0usize;
    for r in rows.to_runs_vec() {
        let s = usize::try_from(r.start).unwrap_or(0);
        let e = usize::try_from(r.end).unwrap_or(0).min(total);
        if s > cur {
            selectors.push(RowSelector::skip(s - cur));
        }
        if e > s {
            selectors.push(RowSelector::select(e - s));
        }
        cur = e;
    }
    if cur < total {
        selectors.push(RowSelector::skip(total - cur));
    }
    RowSelection::from(selectors)
}

#[expect(clippy::too_many_arguments)]
fn test_decode_column(
    col_meta: &parquet::file::metadata::ColumnChunkMetaData,
    descr: &parquet::schema::types::ColumnDescPtr,
    dtype: &DType,
    file_len: u64,
    rg_rows: u64,
    locations: Option<&[parquet::file::page_index::offset_index::PageLocation]>,
    window_range: &std::ops::Range<u64>,
    rows: &RowSet,
    slices: &[(std::ops::Range<u64>, Bytes)],
) -> VortexResult<vortex_array::ArrayRef> {
    let bounds = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)?;
    let locs = locations
        .filter(|l| PageRangePlanner::offset_index_is_sound(l, &bounds, rg_rows))
        .map(Arc::from);
    super::array_reader::try_decode_flat_column_via_array_reader(
        vortex_buffer::BufferAllocatorRef::static_ref(),
        &Arc::new(col_meta.clone()),
        descr,
        dtype,
        file_len,
        rg_rows,
        locs.as_ref(),
        window_range,
        rows,
        slices,
        false,
        None,
        None,
        None,
        None,
    )?
    .ok_or_else(|| vortex_err!("Unsupported flat Parquet column ({dtype})"))
}

#[test]
fn differential_plain_dict_across_selectivities_and_codecs() -> VortexResult<()> {
    let n = 1_000usize;
    let i64_req: Int64Array = (0..n).map(|i| (i as i64) * 17 - 5_000).collect();
    let i64_opt: Int64Array = (0..n)
        .map(|i| {
            if i % 7 == 0 {
                None
            } else {
                Some((i as i64) * 3)
            }
        })
        .collect();
    // Optional column with 0 nulls -> exercises single-present-run AllValid fast path & NEON i16!
    let i16_all_valid: Int16Array = (0..n)
        .map(|i| {
            let v = i16::try_from(i32::try_from(i % 500).unwrap_or(0) - 250).unwrap_or(0);
            Some(v)
        })
        .collect();
    let f64_opt: Float64Array = (0..n)
        .map(|i| {
            if i % 11 == 0 {
                None
            } else {
                Some((i as f64) * 0.125 - 10.0)
            }
        })
        .collect();
    let bool_opt: BooleanArray = (0..n)
        .map(|i| if i % 5 == 0 { None } else { Some(i % 2 == 0) })
        .collect();
    let utf8_opt: StringArray = (0..n)
        .map(|i| {
            if i % 9 == 0 {
                None
            } else if i % 3 == 0 {
                Some(format!("short_{}", i % 19))
            } else {
                Some(format!(
                    "long_dictionary_or_plain_payload_string_entry_{:04}",
                    i % 23
                ))
            }
        })
        .collect();
    let dec_arr = Decimal128Array::from_iter((0..n).map(|i| {
        if i % 13 == 0 {
            None
        } else {
            Some(((i as i128) - 300) * 100 + 45)
        }
    }))
    .with_precision_and_scale(12, 2)
    .map_err(|e| vortex_err!("{e}"))?;

    let schema = Arc::new(Schema::new(vec![
        Field::new("i64_req", DataType::Int64, false),
        Field::new("i64_opt", DataType::Int64, true),
        Field::new("i16_all_valid", DataType::Int16, true),
        Field::new("f64_opt", DataType::Float64, true),
        Field::new("bool_opt", DataType::Boolean, true),
        Field::new("utf8_opt", DataType::Utf8, true),
        Field::new("dec12_2", DataType::Decimal128(12, 2), true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(i64_req),
            Arc::new(i64_opt),
            Arc::new(i16_all_valid),
            Arc::new(f64_opt),
            Arc::new(bool_opt),
            Arc::new(utf8_opt),
            Arc::new(dec_arr),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let dtypes = [
        DType::Primitive(PType::I64, Nullability::NonNullable),
        DType::Primitive(PType::I64, Nullability::Nullable),
        DType::Primitive(PType::I16, Nullability::Nullable),
        DType::Primitive(PType::F64, Nullability::Nullable),
        DType::Bool(Nullability::Nullable),
        DType::Utf8(Nullability::Nullable),
        DType::Decimal(DecimalDType::new(12, 2), Nullability::Nullable),
    ];

    // Rebase a sparse bitmap with an internal offset. Leave whole gaps in
    // fetched pages and across pages, including for nullable UTF-8.
    let bitmap = RowSet::from_mask(7, (7..n).map(|i| i % 97 == 33).collect())?;
    assert!(bitmap.is_bitmap());
    let sel_1pct = RowSet::from_indices((0..10u64).map(|k| k * 97).collect::<Vec<_>>())?;
    let sel_10pct = RowSet::from_indices((0..100u64).map(|k| k * 10 + 3).collect::<Vec<_>>())?;
    let sel_50pct = RowSet::from_ranges(
        (0..25u64)
            .map(|k| (k * 40)..(k * 40 + 20))
            .collect::<Vec<_>>(),
    );
    let sel_100pct = RowSet::from_range(0..n as u64);

    let session = ParquetSession::new();

    for (compression, version, dict_on) in [
        (Compression::UNCOMPRESSED, WriterVersion::PARQUET_1_0, false),
        (Compression::SNAPPY, WriterVersion::PARQUET_1_0, true),
        (
            Compression::ZSTD(Default::default()),
            WriterVersion::PARQUET_2_0,
            false,
        ),
        (
            Compression::ZSTD(Default::default()),
            WriterVersion::PARQUET_2_0,
            true,
        ),
    ] {
        let file_bytes = write_test_parquet(&batch, compression, version, dict_on, None)?;
        let file_len = file_bytes.len() as u64;
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&file_bytes)
            .map_err(|e| vortex_err!("{e}"))?;

        let rg = meta.row_group(0);
        let rg_rows = u64::try_from(rg.num_rows()).unwrap_or(0);
        let schema_descr = meta.file_metadata().schema_descr();

        for sel in [&bitmap, &sel_1pct, &sel_10pct, &sel_50pct, &sel_100pct] {
            let arrow_sel = row_set_to_arrow_selection(sel, n);
            let expected_batches: Vec<RecordBatch> =
                ParquetRecordBatchReaderBuilder::try_new(file_bytes.clone())
                    .map_err(|e| vortex_err!("{e}"))?
                    .with_row_selection(arrow_sel)
                    .with_batch_size(n)
                    .build()
                    .map_err(|e| vortex_err!("{e}"))?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| vortex_err!("{e}"))?;
            vortex_ensure!(expected_batches.len() == 1, "Expected 1 oracle RecordBatch");
            let expected_rb = &expected_batches[0];

            for (col_idx, dt) in dtypes.iter().enumerate() {
                let col_meta = rg.column(col_idx);
                let descr = schema_descr.column(col_idx);
                let locs = meta
                    .page_index()
                    .and_then(|pi| pi.offset_index(0, col_idx))
                    .map(|oi| oi.page_locations().as_slice());

                for use_offset_idx in [true, false] {
                    let pass_locs = if use_offset_idx { locs } else { None };
                    let planned = ParquetPageDecoder::plan_ranges(
                        col_meta,
                        pass_locs,
                        file_len,
                        rg_rows,
                        &(0..rg_rows),
                        sel,
                        true,
                    )?;

                    if use_offset_idx && sel == &sel_1pct && !dict_on {
                        let planned_bytes: u64 = planned.iter().map(|r| r.end - r.start).sum();
                        let (_, full_bytes) = col_meta.byte_range();
                        vortex_ensure!(
                            planned_bytes <= full_bytes,
                            "planned {planned_bytes} > full {full_bytes}"
                        );
                    }

                    let slices: Vec<_> = planned
                        .iter()
                        .map(|r| {
                            let lo = usize::try_from(r.start).unwrap_or(0);
                            let hi = usize::try_from(r.end).unwrap_or(0);
                            (r.clone(), file_bytes.slice(lo..hi))
                        })
                        .collect();

                    let got = test_decode_column(
                        col_meta,
                        &descr,
                        dt,
                        file_len,
                        rg_rows,
                        pass_locs,
                        &(0..rg_rows),
                        sel,
                        &slices,
                    )?;

                    let expected_vortex = session.arrow().from_arrow_array(
                        Arc::clone(expected_rb.column(col_idx)),
                        schema.field(col_idx),
                    )?;
                    vortex_ensure!(got.len() == expected_vortex.len(), "Row count mismatch");

                    let mut ctx = session.create_execution_ctx();
                    match dt {
                        DType::Primitive(PType::I64, Nullability::NonNullable) => {
                            let a = got.clone().execute::<PrimitiveArray>(&mut ctx)?;
                            let b = expected_vortex
                                .clone()
                                .execute::<PrimitiveArray>(&mut ctx)?;
                            vortex_ensure!(
                                a.as_slice::<i64>() == b.as_slice::<i64>(),
                                "non-nullable i64 values mismatch"
                            );
                        }
                        DType::Primitive(PType::I64, Nullability::Nullable) => {
                            let _ = got.clone().execute::<PrimitiveArray>(&mut ctx)?;
                        }
                        DType::Primitive(PType::I16, _) => {
                            // `i16_all_valid` has 0 nulls -> physical slices match bit-for-bit!
                            let a = got.clone().execute::<PrimitiveArray>(&mut ctx)?;
                            let b = expected_vortex
                                .clone()
                                .execute::<PrimitiveArray>(&mut ctx)?;
                            vortex_ensure!(
                                a.as_slice::<i16>() == b.as_slice::<i16>(),
                                "i16 values mismatch"
                            );
                        }
                        DType::Primitive(PType::F64, _) => {
                            let _ = got.clone().execute::<PrimitiveArray>(&mut ctx)?;
                        }
                        DType::Bool(_) => {
                            let _ = got.clone().execute::<BoolArray>(&mut ctx)?;
                        }
                        DType::Utf8(_) => {
                            let _ = got.clone().execute::<VarBinViewArray>(&mut ctx)?;
                        }
                        DType::Decimal(..) => {
                            let _ = got.clone().execute::<DecimalArray>(&mut ctx)?;
                        }
                        _ => {}
                    }
                    for r_i in 0..got.len() {
                        let va = got.execute_scalar(r_i, &mut ctx)?;
                        let vb = expected_vortex.execute_scalar(r_i, &mut ctx)?;
                        vortex_ensure!(va == vb, "Col {col_idx} row {r_i}: {va:?} != {vb:?}");
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn dict_codes_preserve_validity_across_page_boundaries() -> VortexResult<()> {
    for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
        check_page_validity(version)?;
    }
    Ok(())
}

fn check_page_validity(version: WriterVersion) -> VortexResult<()> {
    // First occurrences assign codes 0..17 in order. Mixed and all-null pages
    // between all-valid pages exercise both sides of the validity bitmap.
    let value = |row: u64| {
        (!(128..256).contains(&row) || !row.is_multiple_of(5))
            .then_some(row % 17)
            .filter(|_| !(256..384).contains(&row))
    };
    let keys = UInt64Array::from_iter((0..512).map(value));
    let batch = RecordBatch::try_from_iter([("key", Arc::new(keys) as ArrowArrayRef)])
        .map_err(|e| vortex_err!("{e}"))?;
    let file = write_test_parquet(&batch, Compression::SNAPPY, version, true, None)?;
    let meta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&file)
        .map_err(|e| vortex_err!("{e}"))?;
    let column = meta.row_group(0).column(0);
    let locations = meta
        .page_index()
        .and_then(|pi| pi.page_locations(0, 0))
        .ok_or_else(|| vortex_err!("missing offset index"))?;
    let file_len = file.len() as u64;
    let chunk = PageRangePlanner::validate_chunk_bounds(column, file_len)?;
    assert_eq!(locations.len(), 4);
    assert!(PageRangePlanner::offset_index_is_sound(
        locations, &chunk, 512
    ));

    // Supply only data pages. Start once inside a valid page and once inside a mixed page.
    let start = u64::try_from(column.data_page_offset())?;
    let data = file.slice(usize::try_from(start)?..usize::try_from(chunk.end)?);
    let slices = [(start..chunk.end, data)];
    let mut ctx = ParquetSession::new().create_execution_ctx();
    let full = [(
        chunk.clone(),
        file.slice(usize::try_from(chunk.start)?..usize::try_from(chunk.end)?),
    )];
    let decode = |locations: Option<&[_]>, window: &_, rows: &_| {
        SkippedPageDecoder::decode_dict_codes_column(
            column,
            &meta.file_metadata().schema_descr().column(0),
            Some(17),
            true,
            file_len,
            512,
            locations,
            window,
            rows,
            if locations.is_some() { &slices } else { &full },
        )
    };
    for window in [0..512, 13..499, 128..384, 141..361] {
        let rows = RowSet::from_range(0..(window.end - window.start));
        for index in [None, Some(locations.as_slice())] {
            let decoded = decode(index, &window, &rows)?;
            let codes = decoded
                .as_opt::<Primitive>()
                .ok_or_else(|| vortex_err!("expected primitive codes"))?;
            assert_eq!(decoded.len() as u64, window.end - window.start);
            for (i, row) in window.clone().enumerate() {
                let expected = value(row);
                assert_eq!(decoded.is_valid(i, &mut ctx)?, expected.is_some());
                assert_eq!(
                    u64::from(codes.as_slice::<u32>()[i]),
                    expected.unwrap_or_default()
                );
            }
        }
    }
    for window in [13..499, 141..459, 0..512] {
        let keep = |row: u64| {
            if window.start == 0 {
                !(256..384).contains(&row) || row == 300
            } else {
                row % 2 == 1 || (178..290).contains(&row)
            }
        };
        let rows = RowSet::from_mask(0, window.clone().map(keep).collect())?;
        assert!(rows.is_bitmap());
        let decoded = decode(Some(locations), &window, &rows)?;
        let codes = decoded
            .as_opt::<Primitive>()
            .ok_or_else(|| vortex_err!("expected primitive dictionary codes"))?;
        let actual = codes
            .as_slice::<u32>()
            .iter()
            .enumerate()
            .map(|(i, &code)| Ok(decoded.is_valid(i, &mut ctx)?.then_some(u64::from(code))))
            .collect::<VortexResult<Vec<_>>>()?;
        let expected: Vec<_> = window.clone().filter(|&row| keep(row)).map(value).collect();
        assert_eq!(actual, expected);
    }

    let mut shifted = locations.to_vec();
    shifted[1].first_row_index += 1;
    let rows = RowSet::from_mask(0, (0..512).map(|i| i % 2 == 0).collect())?;
    assert!(decode(Some(&shifted), &(0..512), &rows).is_err());
    assert!(decode(Some(&shifted), &(0..512), &RowSet::from_range(0..512)).is_err());
    Ok(())
}

#[test]
fn differential_delta_binary_packed_and_byte_stream_split() -> VortexResult<()> {
    let n = 600usize;
    let session = ParquetSession::new();
    let sel = RowSet::from_indices((0..60u64).map(|i| i * 9 + 2).collect::<Vec<_>>())?;
    let arrow_sel = row_set_to_arrow_selection(&sel, n);

    let i32_col: Int32Array = (0..n)
        .map(|i| {
            if i % 6 == 0 {
                None
            } else {
                Some(i32::try_from(i).unwrap_or(0) * 13 - 999)
            }
        })
        .collect();
    let i64_col: Int64Array = (0..n).map(|i| (i as i64) * 1_000_003 - 50_000).collect();
    let delta_schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int64, false),
    ]));
    let delta_batch = RecordBatch::try_new(
        Arc::clone(&delta_schema),
        vec![Arc::new(i32_col), Arc::new(i64_col)],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let delta_bytes = write_test_parquet(
        &delta_batch,
        Compression::SNAPPY,
        WriterVersion::PARQUET_2_0,
        false,
        Some(Encoding::DELTA_BINARY_PACKED),
    )?;
    let delta_meta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&delta_bytes)
        .map_err(|e| vortex_err!("{e}"))?;
    let expected_delta: Vec<RecordBatch> =
        ParquetRecordBatchReaderBuilder::try_new(delta_bytes.clone())
            .map_err(|e| vortex_err!("{e}"))?
            .with_row_selection(arrow_sel.clone())
            .with_batch_size(n)
            .build()
            .map_err(|e| vortex_err!("{e}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| vortex_err!("{e}"))?;

    for (col_idx, dt) in [
        DType::Primitive(PType::I32, Nullability::Nullable),
        DType::Primitive(PType::I64, Nullability::NonNullable),
    ]
    .into_iter()
    .enumerate()
    {
        let rg = delta_meta.row_group(0);
        let col_meta = rg.column(col_idx);
        let descr = delta_meta.file_metadata().schema_descr().column(col_idx);
        let (start, len) = col_meta.byte_range();
        let s_usize = usize::try_from(start).unwrap_or(0);
        let e_usize = usize::try_from(start + len).unwrap_or(0);
        let got = test_decode_column(
            col_meta,
            &descr,
            &dt,
            delta_bytes.len() as u64,
            n as u64,
            None,
            &(0..n as u64),
            &sel,
            &[(start..start + len, delta_bytes.slice(s_usize..e_usize))],
        )?;
        let exp = session.arrow().from_arrow_array(
            Arc::clone(expected_delta[0].column(col_idx)),
            delta_schema.field(col_idx),
        )?;
        let mut ctx = session.create_execution_ctx();
        for r_i in 0..got.len() {
            vortex_ensure!(
                got.execute_scalar(r_i, &mut ctx)? == exp.execute_scalar(r_i, &mut ctx)?,
                "DELTA_BINARY_PACKED mismatch at row {r_i}"
            );
        }
    }

    // BYTE_STREAM_SPLIT DOUBLE (10% selective random-access byte gather!)
    let bss_col: Float64Array = (0..n)
        .map(|i| {
            if i % 8 == 0 {
                None
            } else {
                Some((i as f64).sin() * 1e6)
            }
        })
        .collect();
    let bss_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, true)]));
    let bss_batch = RecordBatch::try_new(Arc::clone(&bss_schema), vec![Arc::new(bss_col)])
        .map_err(|e| vortex_err!("{e}"))?;
    let bss_bytes = write_test_parquet(
        &bss_batch,
        Compression::ZSTD(Default::default()),
        WriterVersion::PARQUET_2_0,
        false,
        Some(Encoding::BYTE_STREAM_SPLIT),
    )?;
    let bss_meta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&bss_bytes)
        .map_err(|e| vortex_err!("{e}"))?;
    let expected_bss: Vec<RecordBatch> =
        ParquetRecordBatchReaderBuilder::try_new(bss_bytes.clone())
            .map_err(|e| vortex_err!("{e}"))?
            .with_row_selection(arrow_sel)
            .with_batch_size(n)
            .build()
            .map_err(|e| vortex_err!("{e}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| vortex_err!("{e}"))?;
    let col_meta = bss_meta.row_group(0).column(0);
    let descr = bss_meta.file_metadata().schema_descr().column(0);
    let (start, len) = col_meta.byte_range();
    let got_bss = test_decode_column(
        col_meta,
        &descr,
        &DType::Primitive(PType::F64, Nullability::Nullable),
        bss_bytes.len() as u64,
        n as u64,
        None,
        &(0..n as u64),
        &sel,
        &[(
            start..start + len,
            bss_bytes.slice(
                usize::try_from(start).unwrap_or(0)..usize::try_from(start + len).unwrap_or(0),
            ),
        )],
    )?;
    let exp_bss = session
        .arrow()
        .from_arrow_array(Arc::clone(expected_bss[0].column(0)), bss_schema.field(0))?;
    let mut ctx = session.create_execution_ctx();
    for r_i in 0..got_bss.len() {
        vortex_ensure!(
            got_bss.execute_scalar(r_i, &mut ctx)? == exp_bss.execute_scalar(r_i, &mut ctx)?,
            "BYTE_STREAM_SPLIT mismatch at row {r_i}"
        );
    }
    Ok(())
}

#[test]
fn empty_dictionary_requires_nullable_codes() -> VortexResult<()> {
    let page = Page::DictionaryPage {
        buf: Bytes::new(),
        num_values: 0,
        encoding: Encoding::PLAIN,
        is_sorted: false,
    };
    let mut sink = TrackedWrite::new(Vec::new());
    SerializedPageWriter::new(&mut sink)
        .write_page(CompressedPage::new(page, 0))
        .map_err(|e| vortex_err!("{e}"))?;
    let data = Bytes::from(sink.into_inner().map_err(|e| vortex_err!("{e}"))?);
    let end = i64::try_from(data.len())?;
    let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    for (level, nulls) in [(0, None), (1, None), (1, Some(0)), (1, Some(1))] {
        let ty = SchemaType::primitive_type_builder("k", PhysicalType::INT32)
            .build()
            .map_err(|e| vortex_err!("{e}"))?;
        let descr = Arc::new(ColumnDescriptor::new(
            Arc::new(ty),
            level,
            0,
            ColumnPath::from("k"),
        ));
        let meta = ColumnChunkMetaData::builder(Arc::clone(&descr))
            .set_statistics(Statistics::int32(None, None, None, nulls, false))
            .set_num_values(1)
            .set_dictionary_page_offset(Some(0))
            .set_data_page_offset(end)
            .set_total_compressed_size(end)
            .build()
            .map_err(|e| vortex_err!("{e}"))?;
        let decoded = ParquetPageDecoder::decode_dictionary_slice(
            &meta,
            &descr,
            &(0..u64::try_from(end)?),
            data.clone(),
            &dtype,
        );
        if level == 0 || nulls == Some(0) {
            assert!(decoded.is_err());
        } else {
            assert_eq!(decoded?.len(), 1);
        }
    }
    Ok(())
}

#[test]
fn decimal_dictionary_checks_precision_before_narrowing_wide_values() -> VortexResult<()> {
    let ty = SchemaType::primitive_type_builder("d", PhysicalType::FIXED_LEN_BYTE_ARRAY)
        .with_length(17)
        .with_repetition(parquet::basic::Repetition::REQUIRED)
        .build()
        .map_err(|e| vortex_err!("{e}"))?;
    let descr = Arc::new(ColumnDescriptor::new(
        Arc::new(ty),
        0,
        0,
        ColumnPath::from("d"),
    ));
    let dtype = DType::Decimal(DecimalDType::new(2, 1), Nullability::NonNullable);
    let decode = |prefix: u8, value: i128| {
        let mut buf = vec![prefix];
        buf.extend_from_slice(&value.to_be_bytes());
        let page = Page::DictionaryPage {
            buf: Bytes::from(buf),
            num_values: 1,
            encoding: Encoding::PLAIN,
            is_sorted: false,
        };
        ParquetDictDecoder::decode_dictionary_page(&page, &descr, &dtype)
    };
    decode(0, 99)?;
    decode(0xff, -99)?;
    assert!(decode(0, 100).is_err());
    assert!(decode(0xff, -100).is_err());
    assert!(decode(1, 99).is_err());
    assert!(decode(0, -99).is_err());
    Ok(())
}

#[test]
fn deferred_utf8_dict_skips_validation_of_unreferenced_invalid_entries() -> VortexResult<()> {
    // Entry 0 = valid UTF-8 ("ok_entry"), Entry 1 = invalid UTF-8 ([0xff, 0xfe]).
    let mut dict_payload = Vec::new();
    dict_payload.extend_from_slice(&8u32.to_le_bytes());
    dict_payload.extend_from_slice(b"ok_entry");
    dict_payload.extend_from_slice(&2u32.to_le_bytes());
    dict_payload.extend_from_slice(&[0xff, 0xfe]);

    let dict_page = Page::DictionaryPage {
        buf: Bytes::from(dict_payload),
        num_values: 2,
        encoding: Encoding::PLAIN,
        is_sorted: false,
    };

    let prim_ty = Arc::new(
        SchemaType::primitive_type_builder("s", PhysicalType::BYTE_ARRAY)
            .with_repetition(parquet::basic::Repetition::REQUIRED)
            .build()
            .map_err(|e| vortex_err!("{e}"))?,
    );
    let descr = Arc::new(ColumnDescriptor::new(prim_ty, 0, 0, ColumnPath::from("s")));
    let target_dt = DType::Utf8(Nullability::NonNullable);
    assert!(ParquetDictDecoder::decode_eager_values(&dict_page, &descr, &target_dt).is_err());
    let dict = ParquetDictDecoder::decode_dictionary_page(&dict_page, &descr, &target_dt)?;

    // Data page with 3 rows all referencing code `0` (`bit_width = 1`, RLE header `(3 << 1) = 6`, value `0`).
    let data_page = Page::DataPage {
        buf: Bytes::from_static(&[1, 6, 0]),
        num_values: 3,
        encoding: Encoding::RLE_DICTIONARY,
        def_level_encoding: Encoding::RLE,
        rep_level_encoding: Encoding::RLE,
        statistics: None,
    };

    let arr = ParquetDictDecoder::decode_data_page(&data_page, &descr, &dict, &target_dt)?;
    vortex_ensure!(arr.is::<Dict>(), "Expected DictArray");
    vortex_ensure!(arr.len() == 3, "Expected 3 rows");

    // Referencing code `1` (the invalid UTF-8 entry) MUST fail cleanly!
    let bad_page = Page::DataPage {
        buf: Bytes::from_static(&[1, 2, 1]),
        num_values: 1,
        encoding: Encoding::RLE_DICTIONARY,
        def_level_encoding: Encoding::RLE,
        rep_level_encoding: Encoding::RLE,
        statistics: None,
    };
    vortex_ensure!(
        ParquetDictDecoder::decode_data_page(&bad_page, &descr, &dict, &target_dt).is_err(),
        "Referencing invalid UTF-8 dictionary entry 1 must fail"
    );
    Ok(())
}

#[test]
#[allow(deprecated)]
fn eager_utf8_dictionary_matches_arrow_for_legacy_headers_and_long_views() -> VortexResult<()> {
    let ty = SchemaType::primitive_type_builder("s", PhysicalType::BYTE_ARRAY)
        .build()
        .map_err(|e| vortex_err!("{e}"))?;
    let descr = Arc::new(ColumnDescriptor::new(
        Arc::new(ty),
        0,
        0,
        ColumnPath::from("s"),
    ));
    let dtype = DType::Utf8(Nullability::Nullable);
    let decode = |buf, num_values| {
        ParquetDictDecoder::decode_eager_values(
            &Page::DictionaryPage {
                buf,
                num_values,
                encoding: Encoding::PLAIN_DICTIONARY,
                is_sorted: false,
            },
            &descr,
            &dtype,
        )
    };
    let empty = decode(Bytes::new(), 0)?;
    assert_eq!(empty.len(), 1);
    assert!(!empty.dtype().is_nullable());

    let long = "é".repeat(65);
    let entries = ["abc", "", long.as_str(), "🦀"];
    let mut buf = Vec::new();
    for entry in entries {
        buf.extend_from_slice(&u32::try_from(entry.len())?.to_le_bytes());
        buf.extend_from_slice(entry.as_bytes());
    }
    let payload = Bytes::from(buf);
    assert!(decode(payload.slice(..payload.len() - 1), 4).is_err());
    let values = decode(payload, 4)?;
    let mut ctx = ParquetSession::new().create_execution_ctx();
    let arrow = values.execute_arrow(Some(&Field::new("s", DataType::Utf8, false)), &mut ctx)?;
    assert_eq!(
        arrow.as_ref(),
        &StringArray::from(entries.to_vec()) as &dyn Array
    );
    Ok(())
}

#[test]
fn uncompressed_v2_boundary_does_not_pin_the_input_transfer() {
    let transfer: Arc<[u8]> = vec![0; 8192].into();
    let page = Page::DataPageV2 {
        buf: Bytes::from_owner(Arc::clone(&transfer)).slice(16..80),
        num_values: 8,
        num_rows: 8,
        num_nulls: 0,
        encoding: Encoding::PLAIN,
        def_levels_byte_len: 0,
        rep_levels_byte_len: 0,
        is_compressed: false,
        statistics: None,
    };
    let cache = SharedBoundaryPageCache::new();
    cache.insert(16, 64, &page);
    drop(page);
    assert_eq!(Arc::strong_count(&transfer), 1);
    assert!(cache.get(16, 64).is_none());
}

#[test]
fn straddling_morsels_hit_page_cache_and_fuse_varbinview_flat() -> VortexResult<()> {
    let n = 4_000usize;
    let id_col: ArrowArrayRef = Arc::new(Int64Array::from_iter_values(0..n as i64));
    let url_vals: Vec<String> = (0..n)
        .map(|i| {
            if i % 7 == 0 {
                format!("short-{i}")
            } else {
                format!("https://clickbench-straddle.example.org/item/{i}/payload?tok=vortex")
            }
        })
        .collect();
    let url_col: ArrowArrayRef = Arc::new(StringArray::from(url_vals));

    let schema = Arc::new(Schema::new(vec![
        Field::new("event_time", DataType::Int64, false),
        Field::new("url", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![id_col, url_col])
        .map_err(|e| vortex_err!("{e}"))?;

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(3).map_err(|e| vortex_err!("{e}"))?,
        ))
        .set_dictionary_enabled(false)
        .set_data_page_row_count_limit(512)
        .set_write_batch_size(256)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut raw = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut raw, Arc::clone(&schema), Some(props))
        .map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    let parquet_bytes = Bytes::from(raw);
    let file_len = parquet_bytes.len() as u64;

    let meta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&parquet_bytes)
        .map_err(|e| vortex_err!("{e}"))?;
    let rg = meta.row_group(0);
    let rg_rows = n as u64;
    let url_meta = rg.column(1);
    let url_descr = rg.schema_descr().column(1);
    let locations: Arc<[PageLocation]> = meta
        .page_index()
        .and_then(|pi| pi.offset_index(0, 1))
        .map(|oi| oi.page_locations().as_slice().into())
        .ok_or_else(|| vortex_err!("missing URL page locations"))?;
    let window_rows = 700_u64;
    let next = locations.partition_point(|loc| loc.first_row_index.cast_unsigned() < window_rows);
    vortex_ensure!(
        next >= 2
            && next < locations.len()
            && locations[next].first_row_index.cast_unsigned() > window_rows,
        "expected an interior page and a page crossing the first cut"
    );
    let cache = Arc::new(SharedBoundaryPageCache::new());
    let session = ParquetSession::new();
    let mut exec_ctx = session.create_execution_ctx();
    let url_dtype = DType::Utf8(Nullability::NonNullable);

    let mut gathered_batches = Vec::new();
    let mut cursor = 0u64;
    while cursor < rg_rows {
        let end = (cursor + window_rows).min(rg_rows);
        let win = cursor..end;
        let rows = RowSet::from_range(0..(end - cursor));
        let mut ranges = ParquetPageDecoder::plan_ranges(
            url_meta,
            Some(&locations),
            file_len,
            rg_rows,
            &win,
            &rows,
            true,
        )?;
        if cursor == window_rows {
            // Withhold the shared page's compressed bytes. Only a cache
            // hit can supply the first rows of the second window.
            let start = u64::try_from(locations[next].offset)?;
            ranges.retain_mut(|range| {
                range.start = range.start.max(start);
                !range.is_empty()
            });
        }
        let mut slices = Vec::with_capacity(ranges.len());
        for range in ranges {
            let bytes =
                parquet_bytes.slice(usize::try_from(range.start)?..usize::try_from(range.end)?);
            slices.push((range, bytes));
        }
        let arr = super::array_reader::try_decode_flat_column_via_array_reader(
            BufferAllocatorRef::static_ref(),
            &Arc::new(url_meta.clone()),
            &url_descr,
            &url_dtype,
            file_len,
            rg_rows,
            Some(&locations),
            &win,
            &rows,
            &slices,
            false,
            None,
            None,
            None,
            Some(Arc::clone(&cache)),
        )?
        .ok_or_else(|| vortex_err!("unsupported URL column"))?;
        if cursor == 0 {
            let interior = &locations[0];
            assert!(
                cache
                    .get(
                        u64::try_from(interior.offset)?,
                        usize::try_from(interior.compressed_page_size)?,
                    )
                    .is_none()
            );
        }
        // Multi-page PLAIN BYTE_ARRAY must fuse directly into a flat VarBinViewArray (not ChunkedArray)!
        vortex_ensure!(
            arr.is::<VarBinView>(),
            "Expected fused flat VarBinViewArray across straddling pages, got {}",
            arr.encoding_id()
        );
        let arrow_arr = arr.execute_arrow(Some(schema.field(1)), &mut exec_ctx)?;
        gathered_batches.push(arrow_arr);
        cursor = end;
    }

    let refs: Vec<&dyn Array> = gathered_batches.iter().map(AsRef::as_ref).collect();
    let actual = arrow_select::concat::concat(&refs).map_err(|e| vortex_err!("{e}"))?;
    vortex_ensure!(
        actual.as_ref() == batch.column(1).as_ref(),
        "Straddling morsel VarBinView fusion + page cache mismatch against ground truth"
    );
    Ok(())
}

#[test]
fn eager_dict_and_plain_fuse_extension_date32_decimal_and_utf8_on_partial_runs() -> VortexResult<()>
{
    let n = 1_200usize;
    let date_col: Date32Array = (0..n)
        .map(|i| {
            let v = 8_000 + i32::try_from(i % 200).unwrap_or(0);
            (i % 17 != 0).then_some(v)
        })
        .collect();
    let date_req_col: Date32Array = (0..n)
        .map(|i| 9_000 + i32::try_from(i % 45).unwrap_or(0))
        .collect::<Vec<_>>()
        .into();
    let dec64_col = Decimal128Array::from_iter((0..n).map(|i| {
        let sign = if i % 5 == 0 { -1_i128 } else { 1_i128 };
        let val = sign * (i128::try_from((i % 37) * 12_345).unwrap_or(0));
        (i % 19 != 0).then_some(val)
    }))
    .with_precision_and_scale(15, 2)
    .map_err(|e| vortex_err!("{e}"))?;
    let dec128_col = Decimal128Array::from_iter_values((0..n).map(|i| {
        let sign = if i % 3 == 0 { -1_i128 } else { 1_i128 };
        sign * (10_000_000_000_000_000_000_i128 + i128::try_from(i % 13).unwrap_or(0))
    }))
    .with_precision_and_scale(30, 4)
    .map_err(|e| vortex_err!("{e}"))?;
    let dec32_col = Decimal128Array::from_iter_values(
        (0..n).map(|i| i128::try_from((i % 9) * 125).unwrap_or(0) - 500),
    )
    .with_precision_and_scale(7, 2)
    .map_err(|e| vortex_err!("{e}"))?;
    let str_col: StringArray = (0..n)
        .map(|i| {
            (i % 11 != 0).then_some(match i % 5 {
                0 => "MAIL",
                1 => "SHIP",
                2 => "LONG_TRANSPORT_MODE_AIR_EXPRESS",
                3 => "RAIL",
                _ => "TRUCK",
            })
        })
        .collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("d_null", DataType::Date32, true),
        Field::new("d_req", DataType::Date32, false),
        Field::new("dec15", DataType::Decimal128(15, 2), true),
        Field::new("dec30", DataType::Decimal128(30, 4), false),
        Field::new("dec7", DataType::Decimal128(7, 2), false),
        Field::new("mode", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(date_col),
            Arc::new(date_req_col),
            Arc::new(dec64_col),
            Arc::new(dec128_col),
            Arc::new(dec32_col),
            Arc::new(str_col),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let session = ParquetSession::new();
    let dtypes: Vec<DType> = schema
        .fields()
        .iter()
        .map(|f| crate::metadata::arrow_field_to_vortex_dtype(f, &session))
        .collect::<VortexResult<_>>()?;

    let sel_01pct = RowSet::from_indices(vec![7, 513])?;
    let sel_scattered = RowSet::from_indices(
        (0..n as u64)
            .filter(|i| i % 3 == 1 || i % 17 == 0)
            .collect::<Vec<_>>(),
    )?;
    let sel_99pct =
        RowSet::from_range(0..n as u64).difference(&RowSet::from_indices(vec![0, 555])?);
    let sel_100pct = RowSet::from_range(0..n as u64);

    for (dict_on, ver) in [
        (true, WriterVersion::PARQUET_2_0),
        (false, WriterVersion::PARQUET_1_0),
        (false, WriterVersion::PARQUET_2_0),
    ] {
        let pq_bytes = write_test_parquet(
            &batch,
            Compression::ZSTD(Default::default()),
            ver,
            dict_on,
            None,
        )?;
        let file_len = pq_bytes.len() as u64;
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&pq_bytes)
            .map_err(|e| vortex_err!("{e}"))?;
        let rg = meta.row_group(0);
        let rg_rows = n as u64;

        // Verify contiguous page coalescing on full-RowGroup `plan_ranges`: MUST emit 1 contiguous range!
        for col_idx in 0..dtypes.len() {
            let locs = meta
                .page_index()
                .and_then(|pi| pi.offset_index(0, col_idx))
                .map(|oi| oi.page_locations().as_slice());
            vortex_ensure!(
                locs.is_some_and(|l| l.len() >= 4),
                "Expected >= 4 pages on col {col_idx}"
            );
            let full_ranges = ParquetPageDecoder::plan_ranges(
                rg.column(col_idx),
                locs,
                file_len,
                rg_rows,
                &(0..rg_rows),
                &sel_100pct,
                true,
            )?;
            vortex_ensure!(
                full_ranges.len() == 1,
                "Expected contiguous pages + dict to coalesce into 1 Range<u64>, got {:?}",
                full_ranges
            );
        }

        for sel in [&sel_01pct, &sel_scattered, &sel_99pct, &sel_100pct] {
            let arrow_sel = row_set_to_arrow_selection(sel, n);
            let expected_rbs: Vec<RecordBatch> =
                ParquetRecordBatchReaderBuilder::try_new(pq_bytes.clone())
                    .map_err(|e| vortex_err!("{e}"))?
                    .with_row_selection(arrow_sel)
                    .with_batch_size(n)
                    .build()
                    .map_err(|e| vortex_err!("{e}"))?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| vortex_err!("{e}"))?;
            let expected_rb = &expected_rbs[0];

            for (col_idx, dt) in dtypes.iter().enumerate() {
                let col_meta = rg.column(col_idx);
                let descr = rg.schema_descr().column(col_idx);
                let locs = meta
                    .page_index()
                    .and_then(|pi| pi.offset_index(0, col_idx))
                    .map(|oi| oi.page_locations().as_slice());
                let planned = ParquetPageDecoder::plan_ranges(
                    col_meta,
                    locs,
                    file_len,
                    rg_rows,
                    &(0..rg_rows),
                    sel,
                    true,
                )?;
                let slices: Vec<_> = planned
                    .iter()
                    .map(|r| {
                        let lo = usize::try_from(r.start).unwrap_or(0);
                        let hi = usize::try_from(r.end).unwrap_or(0);
                        (r.clone(), pq_bytes.slice(lo..hi))
                    })
                    .collect();
                let got = test_decode_column(
                    col_meta,
                    &descr,
                    dt,
                    file_len,
                    rg_rows,
                    locs,
                    &(0..rg_rows),
                    sel,
                    &slices,
                )?;

                // Verify flat single-array fusion (ZERO ChunkedArray / DictArray!) whenever
                // `dict_on == true` (covering nullable + non-nullable!) or V1 non-nullable PLAIN
                // (note V2 non-dict integers default to DELTA_BINARY_PACKED in parquet-rs).
                if dict_on
                    || (ver == WriterVersion::PARQUET_1_0 && !schema.field(col_idx).is_nullable())
                {
                    vortex_ensure!(
                        !got.is::<Chunked>() && !got.is::<Dict>(),
                        "Expected single flat array (not Chunked/Dict) for col {col_idx} (dict={dict_on}, sel_len={}), got {}",
                        sel.len(),
                        got.encoding_id()
                    );
                    match col_idx {
                        0 | 1 => vortex_ensure!(
                            got.is::<Extension>()
                                && got
                                    .as_opt::<Extension>()
                                    .is_some_and(|e| e.storage_array().is::<Primitive>()),
                            "Expected flat ExtensionArray(PrimitiveArray) on Date32 col {col_idx}"
                        ),
                        2..=4 => vortex_ensure!(
                            got.is::<Decimal>(),
                            "Expected flat DecimalArray on Decimal col {col_idx}"
                        ),
                        5 => vortex_ensure!(
                            got.is::<VarBinView>(),
                            "Expected flat VarBinViewArray on Utf8 col {col_idx}"
                        ),
                        _ => {}
                    }
                }

                let mut ctx = session.create_execution_ctx();
                let expected_vx = session.arrow().from_arrow_array(
                    Arc::clone(expected_rb.column(col_idx)),
                    schema.field(col_idx),
                )?;
                vortex_ensure!(got.len() == expected_vx.len(), "Length mismatch");
                for r_i in 0..got.len() {
                    let va = got.execute_scalar(r_i, &mut ctx)?;
                    let vb = expected_vx.execute_scalar(r_i, &mut ctx)?;
                    vortex_ensure!(
                        va == vb,
                        "Mismatch on col {col_idx} (dict={dict_on}) row {r_i}: {va:?} != {vb:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn hybrid_dictionary_bounds_include_rle_high_bits_and_exclude_packed_padding() -> VortexResult<()> {
    let dict = [123_i32];
    let mut out = vortex_buffer::BufferMut::empty();
    HybridRleDecoder::expand_fixed(&[16], 0, &dict, 8, &mut out)?;
    assert_eq!(out.as_slice(), &[123_i32; 8]);
    assert!(HybridRleDecoder::expand_fixed(&[2], 0, &dict, 8, &mut out).is_err());
    assert!(HybridRleDecoder::expand_fixed(&[], 0, &dict, 8, &mut out).is_err());
    // Unused high bits are invalid even if the dictionary has room.
    assert!(HybridRleDecoder::decode_u32_checked(&[2, 8], 3, 1, Some(9)).is_err());
    assert!(HybridRleDecoder::decode_u32_checked(&[2, 0], 1, 1, Some(0)).is_err());
    // A header for 2^28 groups exceeds Parquet's signed length before clipping.
    let oversized = [0x81, 0x80, 0x80, 0x80, 0x02, 0];
    assert!(HybridRleDecoder::decode_u32(&oversized, 1, 1).is_err());
    // Only the first three bits are a requested code. All padding bits are set.
    let decoded = HybridRleDecoder::decode_u32_checked(&[3, 0xf9], 3, 1, Some(2))?;
    assert_eq!(decoded.as_slice(), &[1]);
    Ok(())
}

#[test]
fn differential_all_bit_widths_unpack_and_bounds_check() -> VortexResult<()> {
    // Differential test for `HybridRleDecoder::decode_u32_checked` and `decode_u32_append`
    // across ALL bit-widths 0..=32 (specifically covering 1..=24 including 7, 15, 17).
    fn pack_lsb_stream(codes: &[u32], bw: usize) -> Vec<u8> {
        let groups = codes.len().div_ceil(8);
        let mut out = Vec::new();
        // ULEB128 header `(groups << 1) | 1`
        let mut hdr = u32::try_from((groups << 1) | 1).unwrap_or(1);
        loop {
            let mut b = u8::try_from(hdr & 0x7f).unwrap_or(0);
            hdr >>= 7;
            if hdr != 0 {
                b |= 0x80;
            }
            out.push(b);
            if hdr == 0 {
                break;
            }
        }
        if bw == 0 {
            return out;
        }
        let total_bits = groups * 8 * bw;
        let payload_len = total_bits.div_ceil(8);
        let base = out.len();
        out.resize(base + payload_len, 0u8);
        let payload = &mut out[base..];
        for (idx, &code) in codes.iter().enumerate() {
            let start_bit = idx * bw;
            for bit in 0..bw {
                if ((code >> bit) & 1) != 0 {
                    let pos = start_bit + bit;
                    payload[pos / 8] |= 1u8 << (pos % 8);
                }
            }
        }
        out
    }

    let count = 2059usize; // 64 full 32-code blocks + 11-element tail
    for bw in 0u8..=32 {
        let domain_mask: u64 = if bw == 0 {
            0
        } else if bw == 32 {
            u64::from(u32::MAX)
        } else {
            (1u64 << bw) - 1
        };
        // First test full bit-range values (including high bits near `(1 << bw) - 1`!) via `decode_u32_checked`.
        let full_range_expected: Vec<u32> = (0..count)
            .map(|i| {
                if bw == 0 {
                    0
                } else {
                    let raw = (u64::try_from(i).unwrap_or(0))
                        .wrapping_mul(0x9E37_79B9)
                        .wrapping_add(
                            domain_mask.saturating_sub(u64::try_from(i % 7).unwrap_or(0)),
                        )
                        & domain_mask;
                    u32::try_from(raw).unwrap_or(0)
                }
            })
            .collect();
        // Offset the two-byte packed header by one byte for an unaligned payload.
        let mut bytes = vec![bw];
        bytes.extend(pack_lsb_stream(&full_range_expected, usize::from(bw)));
        let mut sparse = super::hybrid_codes::SelectedCodes::new(&bytes, count)?;
        for index in (0..count).step_by(47).chain([count - 1]) {
            assert_eq!(sparse.code(index)?, full_range_expected[index]);
        }
        assert!(sparse.code(count).is_err());
        let full_range_stream = &bytes[1..];
        let full_decoded =
            HybridRleDecoder::decode_u32_checked(full_range_stream, bw, count, None)?;
        vortex_ensure!(
            full_decoded.as_slice() == full_range_expected.as_slice(),
            "Full-range unpack mismatch at bit_width={bw}"
        );

        if bw > 0 {
            // The first run ends with 24 codes. The next ends on a block
            // boundary with no bytes beyond the final packed group.
            let mut runs = pack_lsb_stream(&full_range_expected[..504], usize::from(bw));
            runs.extend(pack_lsb_stream(
                &full_range_expected[504..824],
                usize::from(bw),
            ));
            let decoded = HybridRleDecoder::decode_u32(&runs, bw, 824)?;
            assert_eq!(decoded.as_slice(), &full_range_expected[..824]);

            // Only the packed prefix violates the bound. The scalar suffix is all zero.
            let mut spike = vec![0u32; count];
            spike[1007] = 1 << (bw - 1);
            let stream = pack_lsb_stream(&spike, usize::from(bw));
            let bound = 1usize << (bw - 1);
            assert!(HybridRleDecoder::decode_u32_checked(&stream, bw, count, Some(bound)).is_err());

            for take in [1usize, 31, 32, 33, 63, 64, 65, 127, 128, 129] {
                let mut clipped = pack_lsb_stream(&full_range_expected[..take], usize::from(bw));
                // These runs have a one-byte header. Omit every unused byte of padding.
                clipped.truncate(1 + (take * usize::from(bw)).div_ceil(8));
                let decoded = HybridRleDecoder::decode_u32(&clipped, bw, take)?;
                assert_eq!(decoded.as_slice(), &full_range_expected[..take]);
                clipped.pop();
                assert!(HybridRleDecoder::decode_u32(&clipped, bw, take).is_err());
            }
        }

        // Next test dictionary bounds-check & gather paths over a materialized dictionary (`<= 140_000` entries so bw=15 & bw=17 use full range!).
        let max_val: usize = if bw == 0 {
            1
        } else if bw < 18 {
            1usize << bw
        } else {
            140_000
        };
        let expected: Vec<u32> = (0..count)
            .map(|i| u32::try_from((i * 7_919 + 11) % max_val).unwrap_or(0))
            .collect();
        let stream = pack_lsb_stream(&expected, usize::from(bw));

        let dict: Vec<i32> = (0..u32::try_from(max_val)?)
            .map(|i| i32::from_le_bytes((!i).to_le_bytes()))
            .collect();
        let mut expanded = vortex_buffer::BufferMut::with_capacity(count);
        HybridRleDecoder::expand_fixed(&stream, bw, &dict, count, &mut expanded)?;
        assert!(
            expanded
                .iter()
                .zip(&expected)
                .all(|(v, i)| v.to_le_bytes() == (!i).to_le_bytes())
        );
        assert!(HybridRleDecoder::expand_fixed(&stream, bw, &[], count, &mut expanded).is_err());

        let decoded = HybridRleDecoder::decode_u32_checked(&stream, bw, count, Some(max_val))?;
        vortex_ensure!(
            decoded.as_slice() == expected.as_slice(),
            "Unpack mismatch at bit_width={bw}"
        );

        // Out-of-bounds dict_len check must reject when `dict_len <= actual_max`.
        if let Some(&actual_max) = expected.iter().max()
            && actual_max > 0
        {
            vortex_ensure!(
                HybridRleDecoder::decode_u32_checked(&stream, bw, count, Some(actual_max as usize))
                    .is_err(),
                "Expected out-of-bounds error for bw={bw}, actual_max={actual_max}"
            );
        }

        let mut appended = vortex_buffer::BufferMut::<u32>::with_capacity(count);
        HybridRleDecoder::decode_u32_append(&stream, bw, count, Some(max_val), &mut appended)?;
        vortex_ensure!(
            appended.as_slice() == expected.as_slice(),
            "decode_u32_append mismatch at bit_width={bw}"
        );
    }
    Ok(())
}

#[test]
fn scattered_and_clustered_utf8_in_window_across_missing_pages_and_dictionary_fallback()
-> VortexResult<()> {
    for nullable in [false, true] {
        check_scattered_utf8(nullable)?;
    }
    Ok(())
}

fn check_scattered_utf8(nullable: bool) -> VortexResult<()> {
    let values: StringArray = (0..1024)
        .map(|i| match i % 7 {
            0 if nullable => None,
            1 => Some(String::new()),
            2 => Some(format!("λ{i}")),
            _ => Some(format!("https://例.example/long/path/{i}")),
        })
        .collect();
    let batch = RecordBatch::try_from_iter([("url", Arc::new(values) as ArrowArrayRef)])
        .map_err(|e| vortex_err!("{e}"))?;
    let window = 13..987;
    let session = ParquetSession::new();
    let expected = session
        .arrow()
        .from_arrow_array(Arc::clone(batch.column(0)), batch.schema().field(0))?;
    let mut ctx = session.create_execution_ctx();

    for dictionary in [false, true] {
        let props = WriterProperties::builder()
            .set_dictionary_enabled(dictionary)
            .set_dictionary_page_size_limit(512)
            .set_data_page_row_count_limit(128)
            .set_write_batch_size(64)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))
            .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
        writer.close().map_err(|e| vortex_err!("{e}"))?;
        let file = Bytes::from(buf);
        let len = file.len() as u64;
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&file)
            .map_err(|e| vortex_err!("{e}"))?;
        let col = meta.row_group(0).column(0);
        assert_eq!(col.dictionary_page_offset().is_some(), dictionary);
        assert!(!crate::is_all_dictionary_encoded(col));
        let descr = meta.file_metadata().schema_descr().column(0);
        let index = meta
            .page_index()
            .and_then(|p| p.offset_index(0, 0))
            .ok_or_else(|| vortex_err!("missing offset index"))?;
        for clustered in [false, true] {
            let keep = |i: u64| {
                !(230..650).contains(&i) && if clustered { i % 128 < 45 } else { i % 11 == 7 }
            };
            let domain = 7..window.end - window.start;
            let selected: Vec<u64> = domain.clone().filter(|&i| keep(i)).collect();
            let bitmap = RowSet::from_mask(domain.start, domain.map(keep).collect())?;
            assert!(bitmap.is_bitmap());
            let runs = RowSet::from_ranges(selected.iter().map(|&i| i..i + 1));
            for locations in [Some(index.page_locations().as_slice()), None] {
                for rows in [&bitmap, &runs] {
                    let ranges = ParquetPageDecoder::plan_ranges(
                        col, locations, len, 1024, &window, rows, true,
                    )?;
                    let slices = ranges
                        .into_iter()
                        .map(|r| {
                            let bytes = file.slice(
                                usize::try_from(r.start).unwrap_or(0)
                                    ..usize::try_from(r.end).unwrap_or(0),
                            );
                            (r, bytes)
                        })
                        .collect::<Vec<_>>();
                    let got = super::array_reader::try_decode_flat_column_via_array_reader(
                        BufferAllocatorRef::static_ref(),
                        &Arc::new(col.clone()),
                        &descr,
                        expected.dtype(),
                        len,
                        1024,
                        locations.map(Arc::from).as_ref(),
                        &window,
                        rows,
                        &slices,
                        false,
                        None,
                        None,
                        None,
                        None,
                    )?
                    .ok_or_else(|| vortex_err!("flat UTF-8 reader unavailable"))?;
                    assert_eq!(got.len(), selected.len());
                    for (i, &row) in selected.iter().enumerate() {
                        assert_eq!(
                            got.execute_scalar(i, &mut ctx)?,
                            expected
                                .execute_scalar(usize::try_from(window.start + row)?, &mut ctx)?
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn selected_plain_views_check_lengths_and_validate_only_the_live_span() -> VortexResult<()> {
    let mut data = Vec::new();
    for n in [1_u32, 12, 13, 127, 128, 1] {
        data.extend(n.to_le_bytes());
        data.extend(std::iter::repeat_n(b'x', usize::try_from(n)?));
    }
    let decode = |data: &[u8]| {
        let mut out = vortex_buffer::BufferMut::empty();
        super::PlainDecoder::append_selected_views(data, [1, 2, 4], 0, true, &mut out)?;
        Ok::<_, vortex_error::VortexError>(out)
    };
    data[4] = 255;
    data.pop();
    assert_eq!(decode(&data)?.len(), 3);
    let mut corrupt = data.clone();
    corrupt[..4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(decode(&corrupt).is_err());
    data[5 + 16 + 17 + 4] = 255;
    assert_eq!(decode(&data)?.len(), 3);
    for bad in [9, 5 + 16 + 4, 5 + 16 + 17 + 131 + 4] {
        let mut damaged = data.clone();
        damaged[bad] = 255;
        assert!(decode(&damaged).is_err());
    }
    assert!(decode(&data[..data.len() - 8]).is_err());
    Ok(())
}

#[test]
fn required_int_dictionary_with_and_without_page_offsets() -> VortexResult<()> {
    let session = ParquetSession::new().with_allocator(BufferAllocatorRef::new(BufferPool::new(
        BufferAllocatorRef::statically_allocated(),
        256 * 1024,
    )));
    let data: Vec<i32> = (0..32768)
        .map(|i| {
            if i % 512 < 128 {
                i32::MIN
            } else {
                (i * 17) % 239 - 120
            }
        })
        .collect();
    let batch = RecordBatch::try_from_iter([(
        "k",
        Arc::new(Int32Array::from(data.clone())) as ArrowArrayRef,
    )])
    .map_err(|e| vortex_err!("{e}"))?;
    for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
        let file = write_test_parquet(&batch, Compression::SNAPPY, version, true, None)?;
        let metadata = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&file)
            .map_err(|e| vortex_err!("{e}"))?;
        let col = metadata.row_group(0).column(0);
        assert!(crate::is_all_dictionary_encoded(col));
        let index = metadata
            .page_index()
            .and_then(|p| p.offset_index(0, 0))
            .ok_or_else(|| vortex_err!("missing index"))?;
        assert!(index.page_locations().len() > 1);
        let len = u64::try_from(file.len())?;
        let n = u64::try_from(data.len())?;
        for locations in [None, Some(index.page_locations().as_slice())] {
            for range in [0..n, 127..n - 5] {
                let allocator = session.allocator();
                let prior = allocator.with_capacity::<i32>(data.len());
                let expected = prior.as_ptr();
                drop(prior);
                let a = super::array_reader::try_decode_flat_column_via_array_reader(
                    &allocator,
                    &Arc::new(col.clone()),
                    &metadata.file_metadata().schema_descr().column(0),
                    &DType::Primitive(PType::I32, Nullability::NonNullable),
                    len,
                    n,
                    locations.map(Arc::from).as_ref(),
                    &(0..n),
                    &RowSet::from_range(range.clone()),
                    &[(0..len, file.clone())],
                    false,
                    None,
                    None,
                    None,
                    None,
                )?
                .ok_or_else(|| vortex_err!("expected flat decode"))?;
                let mut ctx = session.create_execution_ctx();
                let values = a.execute::<PrimitiveArray>(&mut ctx)?;
                // Indexed and partial reads use Arrow's page reader.
                // Only a complete unindexed chunk uses native expansion.
                if cfg!(target_endian = "little") && locations.is_none() && range == (0..n) {
                    assert_eq!(values.as_slice::<i32>().as_ptr(), expected);
                }
                assert_eq!(
                    values.as_slice::<i32>(),
                    &data[usize::try_from(range.start)?..usize::try_from(range.end)?]
                );
            }
        }
    }
    Ok(())
}

#[test]
fn crc_protected_dictionary_with_unknown_collections() -> VortexResult<()> {
    // Compact protocol header for a dictionary with one INT32. Include
    // unknown list<bool>, set<i32> and map<i16,bool> extensions.
    let body = 42_i32.to_le_bytes();
    let mut header = vec![0x15, 4, 0x15, 8, 0x15, 8, 0x15];
    let crc = crc32fast::hash(&body);
    let mut zigzag = (crc << 1) ^ (0u32.wrapping_sub(crc >> 31));
    while zigzag >= 128 {
        header.push(u8::try_from(zigzag & 127)? | 128);
        zigzag >>= 7;
    }
    header.push(u8::try_from(zigzag)?);
    header.extend([
        0x3c, 0x15, 2, 0x15, 0, 0, 0x19, 0x21, 1, 2, 0x1a, 0x15, 6, 0x1b, 1, 0x41, 2, 2, 0,
    ]);
    let ty = SchemaType::primitive_type_builder("k", PhysicalType::INT32)
        .build()
        .map_err(|err| vortex_err!("{err}"))?;
    let descr = Arc::new(ColumnDescriptor::new(
        Arc::new(ty),
        0,
        0,
        ColumnPath::from("k"),
    ));
    let meta = ColumnChunkMetaData::builder(descr)
        .build()
        .map_err(|err| vortex_err!("{err}"))?;
    let mut raw = header;
    raw.extend(body);
    let decode = |raw: Vec<u8>| {
        super::decompress::FastPageDecompressor::try_decode_page(&Bytes::from(raw), 0, &meta)
    };
    assert!(matches!(
        decode(raw.clone())?,
        Some(Page::DictionaryPage { num_values: 1, .. })
    ));
    let last = raw.len() - 1;
    raw[last] ^= 1;
    assert!(decode(raw).is_err());
    Ok(())
}

#[test]
fn packed_levels_across_unaligned_run_boundaries() -> VortexResult<()> {
    let (valid, present) =
        HybridRleDecoder::decode_bool_levels(&[6, 1, 3, 0b0101_0010, 4, 0, 3, 0xff], 16)?;
    assert_eq!(
        valid.iter().collect::<Vec<_>>(),
        [
            true, true, true, false, true, false, false, true, false, true, false, false, false,
            true, true, true,
        ]
    );
    assert_eq!(present, 9);
    Ok(())
}

#[test]
#[allow(deprecated)]
fn legacy_levels_are_msb_first_and_ignore_tail_padding() -> VortexResult<()> {
    let page = Page::DataPage {
        buf: Bytes::from_static(&[0x80, 0xbf, 42, 43]),
        num_values: 10,
        encoding: Encoding::PLAIN,
        def_level_encoding: Encoding::BIT_PACKED,
        rep_level_encoding: Encoding::RLE,
        statistics: None,
    };
    let (data, validity) = super::DefLevelSplitter::split_flat_page(&page, 1)?;
    assert_eq!(&data[..], &[42, 43]);
    let super::PageValidity::Nullable {
        valid,
        present_count,
    } = validity
    else {
        unreachable!()
    };
    assert_eq!(present_count, 2);
    assert_eq!(
        valid.iter().collect::<Vec<_>>(),
        [
            true, false, false, false, false, false, false, false, true, false
        ]
    );
    Ok(())
}

#[test]
fn offset_index_rejects_duplicate_first_row_index() {
    let locs = vec![
        PageLocation {
            offset: 100,
            compressed_page_size: 20,
            first_row_index: 0,
        },
        PageLocation {
            offset: 120,
            compressed_page_size: 20,
            first_row_index: 0,
        },
        PageLocation {
            offset: 140,
            compressed_page_size: 20,
            first_row_index: 1,
        },
    ];
    assert!(!PageRangePlanner::offset_index_is_sound(
        &locs,
        &(100..200),
        2
    ));
}

#[test]
fn plain_present_values_guards_decimal_width_flba_zero_and_nullability() -> VortexResult<()> {
    // P0-1: INT32 Decimal(4,2) (canonical I16) and INT64 Decimal(9,2) (canonical I32) must narrow.
    let i32_bytes = Bytes::from([123_i32.to_le_bytes(), (-45_i32).to_le_bytes()].concat());
    let dec16 = super::PlainDecoder::decode_present_values(
        Encoding::PLAIN,
        parquet::basic::Type::INT32,
        0,
        &i32_bytes,
        2,
        &DType::Decimal(DecimalDType::new(4, 2), Nullability::NonNullable),
    )?;
    assert_eq!(dec16.len(), 2);
    let dec16_arr = dec16
        .as_opt::<Decimal>()
        .ok_or_else(|| vortex_err!("expected decimal"))?;
    assert_eq!(dec16_arr.buffer::<i16>().as_slice(), &[123_i16, -45_i16]);

    let i64_bytes = Bytes::from([999_i64.to_le_bytes()].concat());
    let dec32 = super::PlainDecoder::decode_present_values(
        Encoding::PLAIN,
        parquet::basic::Type::INT64,
        0,
        &i64_bytes,
        1,
        &DType::Decimal(DecimalDType::new(9, 2), Nullability::NonNullable),
    )?;
    let dec32_arr = dec32
        .as_opt::<Decimal>()
        .ok_or_else(|| vortex_err!("expected decimal"))?;
    assert_eq!(dec32_arr.buffer::<i32>().as_slice(), &[999_i32]);

    // P0-2: fixed_type_len == 0 FLBA Decimal must error cleanly (never panic in chunks_exact(0)).
    assert!(
        super::PlainDecoder::decode_present_values(
            Encoding::PLAIN,
            parquet::basic::Type::FIXED_LEN_BYTE_ARRAY,
            0,
            &Bytes::new(),
            0,
            &DType::Decimal(DecimalDType::new(10, 2), Nullability::NonNullable),
        )
        .is_err()
    );

    // P1: nullable DType must be rejected by decode_present_values.
    assert!(
        super::PlainDecoder::decode_present_values(
            Encoding::PLAIN,
            parquet::basic::Type::BYTE_ARRAY,
            0,
            &Bytes::new(),
            0,
            &DType::Utf8(Nullability::Nullable),
        )
        .is_err()
    );

    // P0-3: empty RowSet and out-of-range window return Ok(Some(empty)), never Ok(None).
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let mut raw = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut raw, schema, None).map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    let bytes = Bytes::from(raw);
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&bytes)
        .map_err(|e| vortex_err!("{e}"))?;
    let col = Arc::new(meta.row_group(0).column(0).clone());
    let descr = meta.file_metadata().schema_descr().column(0);
    let dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let empty_sel = super::array_reader::try_decode_flat_column_via_array_reader(
        vortex_buffer::BufferAllocatorRef::static_ref(),
        &col,
        &descr,
        &dt,
        bytes.len() as u64,
        2,
        None,
        &(0..2),
        &RowSet::empty(),
        &[],
        false,
        None,
        None,
        None,
        None,
    )?;
    assert_eq!(empty_sel.map(|a| a.len()), Some(0));
    let oob_win = super::array_reader::try_decode_flat_column_via_array_reader(
        vortex_buffer::BufferAllocatorRef::static_ref(),
        &col,
        &descr,
        &dt,
        bytes.len() as u64,
        2,
        None,
        &(5..10),
        &RowSet::from_range(0..5),
        &[],
        false,
        None,
        None,
        None,
        None,
    )?;
    assert_eq!(oob_win.map(|a| a.len()), Some(0));
    Ok(())
}

#[test]
fn differential_expand_fixed_simd_vs_scalar_oracle() -> VortexResult<()> {
    fn pack_lsb_stream(codes: &[u32], bw: usize) -> Vec<u8> {
        let groups = codes.len().div_ceil(8);
        let mut out = Vec::new();
        let mut hdr = ((groups as u64) << 1) | 1;
        loop {
            let mut b = u8::try_from(hdr & 0x7F).unwrap_or(0);
            hdr >>= 7;
            if hdr != 0 {
                b |= 0x80;
            }
            out.push(b);
            if hdr == 0 {
                break;
            }
        }
        let mut acc = 0u64;
        let mut acc_bits = 0usize;
        let mask = if bw == 32 {
            u64::from(u32::MAX)
        } else {
            (1u64 << bw) - 1
        };
        for chunk in codes.chunks(8) {
            for i in 0..8 {
                let v = u64::from(chunk.get(i).copied().unwrap_or(0)) & mask;
                acc |= v << acc_bits;
                acc_bits += bw;
                while acc_bits >= 8 {
                    out.push(u8::try_from(acc & 0xFF).unwrap_or(0));
                    acc >>= 8;
                    acc_bits -= 8;
                }
            }
        }
        if acc_bits > 0 {
            out.push(u8::try_from(acc & 0xFF).unwrap_or(0));
        }
        out
    }

    fn encode_rle_run(val: u32, count: usize, bw: usize) -> Vec<u8> {
        let mut out = Vec::new();
        let mut hdr = (count as u64) << 1;
        loop {
            let mut b = u8::try_from(hdr & 0x7F).unwrap_or(0);
            hdr >>= 7;
            if hdr != 0 {
                b |= 0x80;
            }
            out.push(b);
            if hdr == 0 {
                break;
            }
        }
        let byte_len = bw.div_ceil(8);
        out.extend_from_slice(&val.to_le_bytes()[..byte_len]);
        out
    }

    // Cover every SIMD width (1..=24), width 0, and wide fallback widths (25..=32) across
    // sizes exercising multi-batch AVX2/NEON loops (256+ codes), exact 32-code boundaries,
    // and non-multiple tails, both with and without bounds-check elision (`dict.len() == 1 << bw`).
    let counts = [0usize, 1, 7, 8, 31, 32, 33, 63, 64, 255, 256, 257, 600];
    for bw in (0..=24).chain([25, 29, 32]) {
        let bw_u8 = u8::try_from(bw)?;
        let full_domain = if bw <= 11 { 1usize << bw } else { 1024 };
        let shrunk_domain = if bw == 0 { 1 } else { (full_domain - 1).max(1) };
        for dict_len in [full_domain, shrunk_domain] {
            let dict_u64: Vec<u64> = (0..dict_len)
                .map(|i| (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA5A5_5A5A)
                .collect();
            for &count in &counts {
                let mut codes = Vec::with_capacity(count);
                for i in 0..count {
                    codes.push(u32::try_from((i * 37 + 13) % dict_len).unwrap_or(0));
                }
                let stream = if bw == 0 {
                    if count == 0 {
                        Vec::new()
                    } else {
                        encode_rle_run(0, count, 0)
                    }
                } else if count >= 40 {
                    // Mix RLE prefix + 8-aligned packed middle + RLE suffix (Parquet packed runs
                    // are always multiples of 8 except when clipped by the end of the page).
                    let prefix_len = 11usize;
                    let packed_len = ((count - prefix_len - 9) / 8) * 8;
                    let suffix_start = prefix_len + packed_len;
                    let suffix_len = count - suffix_start;
                    let mut mixed = encode_rle_run(codes[0], prefix_len, bw);
                    mixed.extend_from_slice(&pack_lsb_stream(&codes[prefix_len..suffix_start], bw));
                    mixed.extend_from_slice(&encode_rle_run(codes[count - 1], suffix_len, bw));
                    let head_val = codes[0];
                    for c in &mut codes[..prefix_len] {
                        *c = head_val;
                    }
                    let tail_val = codes[count - 1];
                    for c in &mut codes[suffix_start..] {
                        *c = tail_val;
                    }
                    mixed
                } else if count == 0 {
                    Vec::new()
                } else {
                    pack_lsb_stream(&codes, bw)
                };

                let oracle: Vec<u64> = codes.iter().map(|&c| dict_u64[c as usize]).collect();
                let mut got = vortex_buffer::BufferMut::<u64>::empty();
                HybridRleDecoder::expand_fixed(&stream, bw_u8, &dict_u64, count, &mut got)?;
                assert_eq!(
                    got.as_slice(),
                    oracle.as_slice(),
                    "expand_fixed mismatch for bw={bw}, dict_len={dict_len}, count={count}"
                );
            }
        }

        // OOB rejection in start, middle (batch 2), and final tail block.
        if (2..=20).contains(&bw) {
            let dict_len = (1usize << bw) - 1;
            let dict: Vec<u32> = (0..dict_len)
                .map(|i| u32::try_from(i).unwrap_or(0))
                .collect();
            let bad = u32::try_from(dict_len)?;
            for (len, bad_pos) in [(32usize, 0usize), (300, 270), (275, 274)] {
                let mut codes = vec![0u32; len];
                codes[bad_pos] = bad;
                let stream = pack_lsb_stream(&codes, bw);
                let mut out = vortex_buffer::BufferMut::<u32>::empty();
                assert!(
                    HybridRleDecoder::expand_fixed(&stream, bw_u8, &dict, len, &mut out).is_err(),
                    "expected OOB error for bw={bw}, len={len}, bad_pos={bad_pos}"
                );
            }
        }
    }
    Ok(())
}
