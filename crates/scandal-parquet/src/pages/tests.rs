//! Differential tests comparing native `ParquetPageDecoder` + `SkippedPageDecoder` bit-for-bit
//! against `parquet-rs` across `PLAIN`, `RLE_DICTIONARY`, `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`,
//! `UNCOMPRESSED`/`SNAPPY`/`ZSTD`, required/optional-all-valid/nullable, and `1%`/`10%`/`50%`/`100%`
//! `RowSet` selectivities (`#152`).

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use arrow_array::{
    Array, ArrayRef as ArrowArrayRef, BooleanArray, Decimal128Array, Float64Array, Int16Array,
    Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReaderBuilder, RowSelection, RowSelector};
use parquet::basic::{Compression, Encoding, Type as PhysicalType, ZstdLevel};
use parquet::column::page::Page;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::{ColumnDescriptor, ColumnPath, Type as SchemaType};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::{
    BoolArray, Chunked, DecimalArray, Dict, PrimitiveArray, VarBinView, VarBinViewArray,
};
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::ParquetSession;
use scandal::plan::RowSet;

use super::{DecodedDictValues, ParquetDictDecoder, ParquetPageDecoder};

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

    let sel_1pct = RowSet::from_indices((0..10u64).map(|k| k * 97).collect::<Vec<_>>());
    let sel_10pct = RowSet::from_indices((0..100u64).map(|k| k * 10 + 3).collect::<Vec<_>>());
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

        for sel in [&sel_1pct, &sel_10pct, &sel_50pct, &sel_100pct] {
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

                    if use_offset_idx && sel.len() == 10 && !dict_on {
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

                    let shared_dict: OnceLock<Arc<DecodedDictValues>> = OnceLock::new();
                    let got = ParquetPageDecoder::decode_column(
                        col_meta,
                        &descr,
                        dt,
                        file_len,
                        rg_rows,
                        pass_locs,
                        &(0..rg_rows),
                        sel,
                        &slices,
                        Some(&shared_dict),
                    )?;

                    if dict_on && col_idx == 5 {
                        let is_dict_preserved = got.is::<Dict>()
                            || got
                                .as_opt::<Chunked>()
                                .is_some_and(|c| c.chunks().iter().all(|ch| ch.is::<Dict>()));
                        vortex_ensure!(
                            is_dict_preserved,
                            "Expected dictionary Utf8 pages to decode into Vortex DictArray (or Chunked<DictArray>)"
                        );
                    }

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
fn differential_delta_binary_packed_and_byte_stream_split() -> VortexResult<()> {
    let n = 600usize;
    let session = ParquetSession::new();
    let sel = RowSet::from_indices((0..60u64).map(|i| i * 9 + 2).collect::<Vec<_>>());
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
        let got = ParquetPageDecoder::decode_column(
            col_meta,
            &descr,
            &dt,
            delta_bytes.len() as u64,
            n as u64,
            None,
            &(0..n as u64),
            &sel,
            &[(start..start + len, delta_bytes.slice(s_usize..e_usize))],
            None,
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
    let got_bss = ParquetPageDecoder::decode_column(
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
        None,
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
    let url_locs = meta
        .page_index()
        .and_then(|pi| pi.offset_index(0, 1))
        .map(|oi| oi.page_locations().as_slice());
    vortex_ensure!(
        url_locs.is_some_and(|l| l.len() >= 4),
        "Expected >= 4 URL pages to test straddling morsels"
    );

    let session = ParquetSession::new();
    let mut exec_ctx = session.create_execution_ctx();
    let url_dtype = DType::Utf8(Nullability::NonNullable);

    // Deliberately cut morsels at 700-row unaligned boundaries so every morsel straddles 2+ 512-row Zstd pages!
    let mut gathered_batches = Vec::new();
    let mut cursor = 0u64;
    while cursor < rg_rows {
        let end = (cursor + 700).min(rg_rows);
        let win = cursor..end;
        let rows = RowSet::from_range(0..(end - cursor));
        let ranges = ParquetPageDecoder::plan_ranges(
            url_meta, url_locs, file_len, rg_rows, &win, &rows, true,
        )?;
        let slices: Vec<(Range<u64>, Bytes)> = ranges
            .into_iter()
            .map(|r| {
                let lo = usize::try_from(r.start).unwrap_or(0);
                let hi = usize::try_from(r.end).unwrap_or(0);
                let b = parquet_bytes.slice(lo..hi);
                (r, b)
            })
            .collect();
        let arr = ParquetPageDecoder::decode_column(
            url_meta, &url_descr, &url_dtype, file_len, rg_rows, url_locs, &win, &rows, &slices,
            None,
        )?;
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
