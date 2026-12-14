use std::sync::Arc;

use arrow_array::builder::{
    FixedSizeBinaryBuilder, Int32Builder, Int64Builder, ListBuilder, MapBuilder, StringBuilder,
};
use arrow_array::{
    Array, ArrayRef as ArrowArrayRef, BooleanArray, FixedSizeBinaryArray,
    FixedSizeListArray as ArrowFixedSizeListArray, Float32Array, Int32Array, Int64Array,
    ListArray as ArrowListArray, RecordBatch, StructArray as ArrowStructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::extension::Uuid;
use arrow_schema::{DataType, Field, Fields, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataPushDecoder};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use vortex_array::scalar::Scalar;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_arrow::ExecuteArrowExt;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::metadata::pq_err;
use crate::{ParquetIoPump, ParquetPlanBuilder, ParquetSession};
use scandal::compile::ScanProgram;
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, Expression, FieldId, NumericalAggregateOpts, Plan, RowSet,
    col, eq, lit, lt,
};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::dtype::{DType, Nullability, PType};

fn parse_meta_with_index(
    file_bytes: &Bytes,
) -> VortexResult<Arc<parquet::file::metadata::ParquetMetaData>> {
    let len = u64::try_from(file_bytes.len()).unwrap_or(0);
    let mut dec = ParquetMetaDataPushDecoder::try_new(len)
        .map_err(pq_err)?
        .with_page_index_policy(PageIndexPolicy::Optional);
    dec.push_range(0..len, file_bytes.clone()).map_err(pq_err)?;
    let parquet::DecodeResult::Data(meta) = dec.try_decode().map_err(pq_err)? else {
        vortex_bail!("Expected decoded ParquetMetaData");
    };
    Ok(Arc::new(meta))
}

fn scan_parquet_bytes(
    file_bytes: &Bytes,
    version_index: bool,
    program: Option<Arc<ScanProgram>>,
) -> VortexResult<(Vec<vortex_array::ArrayRef>, Vec<Scalar>, usize)> {
    let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);
    let meta = if version_index {
        parse_meta_with_index(file_bytes)?
    } else {
        let mut dec = ParquetMetaDataPushDecoder::try_new(file_len)
            .map_err(pq_err)?
            .with_page_index_policy(PageIndexPolicy::Skip);
        dec.push_range(0..file_len, file_bytes.clone())
            .map_err(pq_err)?;
        let parquet::DecodeResult::Data(m) = dec.try_decode().map_err(pq_err)? else {
            vortex_bail!("Expected metadata");
        };
        Arc::new(m)
    };

    let session = ParquetSession::new();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("pq-dremel-test"),
        16,
        None,
        Some(file_len),
    ));
    let plan: Arc<Plan> = ParquetPlanBuilder::new(session, obj_id)
        .with_file_len(file_len)
        .with_target_morsel_rows(Some(16))
        .build(meta)?;
    let program = program.unwrap_or_else(|| Arc::new(ScanProgram::project_all(plan.dtype(), None)));
    let scan = Scan::open_with_scheduler(
        plan,
        ScanRequest::from(program),
        Arc::clone(&scheduler),
        ScanOrder::RowOrdered,
    )?;
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    let mut gets = 0usize;
    for _ in 0..256 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute()?)?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => batches.push(arr),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {
                let (g, _) = ParquetIoPump::pump_in_memory(&scheduler, file_bytes);
                gets += g;
            }
        }
    }
    let aggs = if scan.emit().is_scalar_aggregate() {
        worker.finish_aggregates()?
    } else {
        Vec::new()
    };
    Ok((batches, aggs, gets))
}

#[test]
fn differential_2level_nested_lists_nulls_empty_v1_and_v2_and_nullable_fsl() -> VortexResult<()> {
    // Build `List<List<Int32>>` with null outer lists, empty outer lists `[]`, null inner lists,
    // empty inner lists `[[]]`, and null leaf elements `[Some([1, null, 2])]`, plus a nullable
    // `FixedSizeList<Float32, 4>` column!
    for writer_ver in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
        for with_page_index in [true, false] {
            let mut outer_builder = ListBuilder::new(ListBuilder::new(Int32Builder::new()));
            let mut fsl_vals = Vec::new();
            let mut fsl_valid = Vec::new();
            let num_rows = 48usize;

            for r in 0..num_rows {
                match r % 6 {
                    0 => {
                        // Null outer list
                        outer_builder.append(false);
                    }
                    1 => {
                        // Empty outer list `[]`
                        outer_builder.append(true);
                    }
                    2 => {
                        // `[ [], null, [r, null, r+1] ]`
                        let inner = outer_builder.values();
                        inner.append(true); // []
                        inner.append(false); // null inner list
                        inner.values().append_value(i32::try_from(r).unwrap_or(0));
                        inner.values().append_null();
                        inner
                            .values()
                            .append_value(i32::try_from(r + 1).unwrap_or(0));
                        inner.append(true);
                        outer_builder.append(true);
                    }
                    _ => {
                        let inner = outer_builder.values();
                        for k in 0..(r % 3 + 1) {
                            inner
                                .values()
                                .append_value(i32::try_from(r * 10 + k).unwrap_or(0));
                        }
                        inner.append(true);
                        outer_builder.append(true);
                    }
                }

                let is_fsl_valid = r % 5 != 0;
                fsl_valid.push(is_fsl_valid);
                for k in 0..4usize {
                    if is_fsl_valid {
                        fsl_vals.push(f32::from(u16::try_from(r * 4 + k).unwrap_or(0)) * 0.25);
                    } else {
                        fsl_vals.push(0.0);
                    }
                }
            }

            let nested_list = Arc::new(outer_builder.finish());
            let fsl_item = Arc::new(Field::new("item", DataType::Float32, false));
            let fsl_arr = Arc::new(ArrowFixedSizeListArray::new(
                Arc::clone(&fsl_item),
                4,
                Arc::new(Float32Array::from(fsl_vals)),
                Some(NullBuffer::from(fsl_valid)),
            ));

            let schema = Arc::new(Schema::new(vec![
                Field::new("ll", nested_list.data_type().clone(), true),
                Field::new("fsl", DataType::FixedSizeList(fsl_item, 4), true),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![nested_list as ArrowArrayRef, fsl_arr as ArrowArrayRef],
            )
            .map_err(|e| vortex_err!("{e}"))?;

            let props = WriterProperties::builder()
                .set_writer_version(writer_ver)
                .set_compression(Compression::ZSTD(parquet::basic::ZstdLevel::default()))
                .set_data_page_row_count_limit(10)
                .set_write_batch_size(10)
                .set_statistics_enabled(EnabledStatistics::Page)
                .build();
            let mut raw = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut raw, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
            writer.write(&batch).map_err(pq_err)?;
            writer.close().map_err(pq_err)?;
            let file_bytes = Bytes::from(raw);

            // Oracle from `parquet-rs`:
            let oracle_batches: Vec<RecordBatch> =
                ParquetRecordBatchReaderBuilder::try_new(file_bytes.clone())
                    .map_err(pq_err)?
                    .with_batch_size(1024)
                    .build()
                    .map_err(pq_err)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| vortex_err!("{e}"))?;
            let oracle = arrow_select::concat::concat_batches(&schema, &oracle_batches)
                .map_err(|e| vortex_err!("{e}"))?;

            let (vx_batches, _, _) = scan_parquet_bytes(&file_bytes, with_page_index, None)?;
            let session = ParquetSession::new();
            let mut ctx = session.create_execution_ctx();
            let target_struct_field = Field::new_struct("root", schema.fields().clone(), false);
            let mut arrow_out = Vec::with_capacity(vx_batches.len());
            for b in vx_batches {
                let arr = b
                    .into_array()
                    .execute_arrow(Some(&target_struct_field), &mut ctx)?;
                let st = arr
                    .as_any()
                    .downcast_ref::<ArrowStructArray>()
                    .ok_or_else(|| vortex_err!("Expected StructArray"))?;
                arrow_out.push(RecordBatch::from(st.clone()));
            }
            let got = arrow_select::concat::concat_batches(&schema, &arrow_out)
                .map_err(|e| vortex_err!("{e}"))?;

            assert_eq!(
                got, oracle,
                "2-level List<List<Int32>> + nullable FixedSizeList mismatch (ver={writer_ver:?}, idx={with_page_index})"
            );
        }
    }
    Ok(())
}

#[test]
fn s3_parquet_16_level_nullable_structs_with_required_leaf_and_fast_1level_list() -> VortexResult<()>
{
    // 1. Build a genuine 16-level nested Parquet Struct where levels 0, 5, 10, 15 are nullable
    //    and the innermost leaf is REQUIRED Int64!
    let rows = 16usize;
    let leaf_arr: ArrowArrayRef = Arc::new(Int64Array::from_iter_values(
        (0..i64::try_from(rows).unwrap_or(0)).map(|i| i * 100 + 7),
    ));
    let mut cur_field = Field::new("leaf", DataType::Int64, false);
    let mut cur_arr = leaf_arr;

    for depth in 0..16usize {
        let is_nullable = depth % 5 == 0;
        let nulls = if is_nullable {
            Some(NullBuffer::from(
                (0..rows)
                    .map(|r| (r + depth) % 4 != 0)
                    .collect::<Vec<bool>>(),
            ))
        } else {
            None
        };
        let fields = Fields::from(vec![Arc::new(cur_field.clone())]);
        cur_arr = Arc::new(ArrowStructArray::new(fields.clone(), vec![cur_arr], nulls));
        cur_field = Field::new(format!("s_{depth}"), DataType::Struct(fields), is_nullable);
    }

    // 2. Also include a 2-bit dictionary-encoded `List<Int32>` column!
    let item_f = Arc::new(Field::new("item", DataType::Int32, false));
    let list_elems = Arc::new(Int32Array::from_iter_values(
        (0..(rows * 64)).map(|i| i32::try_from(i % 3).unwrap_or(0)),
    ));
    let list_offs = OffsetBuffer::from_lengths(std::iter::repeat_n(64, rows));
    let fast_list_arr: ArrowArrayRef = Arc::new(ArrowListArray::new(
        Arc::clone(&item_f),
        list_offs,
        list_elems,
        None,
    ));

    let schema = Arc::new(Schema::new(vec![
        cur_field,
        Field::new("geno", DataType::List(item_f), false),
    ]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![cur_arr, fast_list_arr])
        .map_err(|e| vortex_err!("{e}"))?;

    let mut raw = Vec::new();
    let props = WriterProperties::builder()
        .set_data_page_row_count_limit(6)
        .set_write_batch_size(6)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut writer =
        ArrowWriter::try_new(&mut raw, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(raw);

    let (vx_batches, _, _) = scan_parquet_bytes(&file_bytes, true, None)?;
    let session = ParquetSession::new();
    let mut ctx = session.create_execution_ctx();
    let target_struct_field = Field::new_struct("root", schema.fields().clone(), false);
    let mut arrow_out = Vec::with_capacity(vx_batches.len());
    for b in vx_batches {
        let arr = b
            .into_array()
            .execute_arrow(Some(&target_struct_field), &mut ctx)?;
        let st = arr
            .as_any()
            .downcast_ref::<ArrowStructArray>()
            .ok_or_else(|| vortex_err!("Expected StructArray"))?;
        arrow_out.push(RecordBatch::from(st.clone()));
    }
    let got = arrow_select::concat::concat_batches(&schema, &arrow_out)
        .map_err(|e| vortex_err!("{e}"))?;

    let oracle_batches: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(file_bytes)
        .map_err(pq_err)?
        .build()
        .map_err(pq_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| vortex_err!("{e}"))?;
    let oracle = arrow_select::concat::concat_batches(&schema, &oracle_batches)
        .map_err(|e| vortex_err!("{e}"))?;
    assert_eq!(
        got, oracle,
        "16-level nullable Parquet Struct + fast 2-bit List<Int32> mismatch!"
    );
    let _ = RowSet::from_range(0..1);
    Ok(())
}

#[test]
fn zero_io_parquet_footer_pushdown_count_min_max() -> VortexResult<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("l_shipdate", DataType::Int32, false),
        Field::new("l_payload", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from_iter_values(8_000..8_500)),
            Arc::new(Int64Array::from_iter_values(0..500)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let mut raw = Vec::new();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(250))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let mut writer =
        ArrowWriter::try_new(&mut raw, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let file_bytes = Bytes::from(raw);

    let root_dt = DType::struct_(
        [
            (
                "l_shipdate",
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ),
            (
                "l_payload",
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ),
        ],
        Nullability::NonNullable,
    );
    let program = Arc::new(ScanProgram::compile_aggregates(
        None,
        vec![
            AggRequest::row_count(),
            AggRequest::top_field(
                &root_dt,
                FieldId(0),
                Min.bind(NumericalAggregateOpts::default()),
            )?,
            AggRequest::top_field(
                &root_dt,
                FieldId(0),
                Max.bind(NumericalAggregateOpts::default()),
            )?,
        ],
    ));
    let (batches, aggs, leaf_gets) = scan_parquet_bytes(&file_bytes, false, Some(program))?;
    assert!(
        batches.is_empty(),
        "Pure aggregate scan must emit 0 data batches"
    );
    assert_eq!(
        leaf_gets, 0,
        "0-I/O footer aggregate must issue ZERO leaf reads!"
    );
    assert_eq!(
        aggs,
        vec![
            Scalar::from(500_u64),
            Scalar::from(Some(8_000_i32)),
            Scalar::from(Some(8_499_i32)),
        ]
    );
    Ok(())
}

#[test]
fn differential_map_and_fixed_size_binary_flat_and_nested_vs_oracle() -> VortexResult<()> {
    let n = 800usize;
    let id_arr = Int32Array::from_iter_values(0..i32::try_from(n).unwrap_or(0));
    let stripe_arr =
        Int32Array::from_iter_values((0..n).map(|i| i32::try_from(i % 2).unwrap_or(0)));

    let fb_nonnull = FixedSizeBinaryArray::try_from_iter((0..n).map(|i| {
        let mut b = [0u8; 16];
        b[0..8].copy_from_slice(&(i as u64).to_le_bytes());
        b[8..16].copy_from_slice(&(!(i as u64)).to_be_bytes());
        b
    }))
    .map_err(|e| vortex_err!("{e}"))?;

    let mut fb_null_builder = FixedSizeBinaryBuilder::with_capacity(n, 16);
    for i in 0..n {
        if (200..450).contains(&i) || i % 7 == 0 {
            fb_null_builder.append_null();
        } else {
            // Low cardinality (`i % 5`) so RLE_DICTIONARY exercises dictionary-encoded FixedSizeBinary!
            let tag = u8::try_from(i % 5).unwrap_or(0).wrapping_mul(37);
            fb_null_builder
                .append_value([tag; 16])
                .map_err(|e| vortex_err!("{e}"))?;
        }
    }
    let fb_nullable = fb_null_builder.finish();

    let mut uuid_field = Field::new("uuid_ext", DataType::FixedSizeBinary(16), false);
    uuid_field
        .try_with_extension_type(Uuid)
        .map_err(|e| vortex_err!("{e}"))?;
    let uuid_arr = FixedSizeBinaryArray::try_from_iter((0..n).map(|i| {
        let mut b = [0x42u8; 16];
        b[0..4].copy_from_slice(&u32::try_from(i % 4).unwrap_or(0).to_be_bytes());
        b
    }))
    .map_err(|e| vortex_err!("{e}"))?;

    let mut map_builder = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    for i in 0..n {
        if (200..450).contains(&i) || i % 9 == 0 {
            map_builder.append(false).map_err(|e| vortex_err!("{e}"))?;
        } else if i % 6 == 0 {
            // Empty non-null map `{}`
            map_builder.append(true).map_err(|e| vortex_err!("{e}"))?;
        } else {
            let entries = (i % 3) + 1;
            for k in 0..entries {
                map_builder
                    .keys()
                    .append_value(format!("k_{}_{}", i % 7, k));
                if (i + k) % 4 == 0 {
                    map_builder.values().append_null();
                } else {
                    map_builder
                        .values()
                        .append_value(((i * 10 + k) as i64) * -3);
                }
            }
            map_builder.append(true).map_err(|e| vortex_err!("{e}"))?;
        }
    }
    let map_arr = map_builder.finish();
    let map_field = Field::new("map_col", map_arr.data_type().clone(), true);

    let mut list_fb_builder = ListBuilder::new(FixedSizeBinaryBuilder::new(16));
    for i in 0..n {
        if (200..450).contains(&i) || i % 11 == 0 {
            list_fb_builder.append(false);
        } else if i % 5 == 0 {
            list_fb_builder.append(true);
        } else {
            for j in 0..((i % 3) + 1) {
                if (i + j) % 4 == 0 {
                    list_fb_builder.values().append_null();
                } else {
                    let byte = u8::try_from((i + j) % 6).unwrap_or(0);
                    list_fb_builder
                        .values()
                        .append_value([byte; 16])
                        .map_err(|e| vortex_err!("{e}"))?;
                }
            }
            list_fb_builder.append(true);
        }
    }
    let list_fb_arr = list_fb_builder.finish();
    let list_fb_field = Field::new("list_fb", list_fb_arr.data_type().clone(), true);

    // Nested Struct containing `FixedSizeBinary(7)?` + `Map<Utf8, Int64?>?`:
    let mut lbl_b = StringBuilder::with_capacity(n, n * 8);
    let mut tok7_b = FixedSizeBinaryBuilder::with_capacity(n, 7);
    let mut inner_map_b = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    let mut st_valid = Vec::with_capacity(n);
    for i in 0..n {
        let is_st_valid = !((200..450).contains(&i) || i % 13 == 0);
        st_valid.push(is_st_valid);
        lbl_b.append_value(format!("lbl_{}", i % 5));
        if !is_st_valid || i % 3 == 0 {
            tok7_b.append_null();
        } else {
            tok7_b
                .append_value([u8::try_from(i % 9).unwrap_or(0); 7])
                .map_err(|e| vortex_err!("{e}"))?;
        }
        if !is_st_valid || i % 8 == 0 {
            inner_map_b.append(false).map_err(|e| vortex_err!("{e}"))?;
        } else if i % 4 == 0 {
            inner_map_b.append(true).map_err(|e| vortex_err!("{e}"))?;
        } else {
            inner_map_b.keys().append_value(format!("ik_{}", i % 4));
            if i % 2 == 0 {
                inner_map_b.values().append_null();
            } else {
                inner_map_b.values().append_value(i as i64);
            }
            inner_map_b.append(true).map_err(|e| vortex_err!("{e}"))?;
        }
    }
    let lbl_arr: ArrowArrayRef = Arc::new(lbl_b.finish());
    let tok7_arr: ArrowArrayRef = Arc::new(tok7_b.finish());
    let inner_map_arr: ArrowArrayRef = Arc::new(inner_map_b.finish());
    let st_fields = Fields::from(vec![
        Field::new("label", DataType::Utf8, false),
        Field::new("token", DataType::FixedSizeBinary(7), true),
        Field::new("inner_map", inner_map_arr.data_type().clone(), true),
    ]);
    let st_arr = ArrowStructArray::try_new(
        st_fields.clone(),
        vec![lbl_arr, tok7_arr, inner_map_arr],
        Some(NullBuffer::from(st_valid)),
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("stripe", DataType::Int32, false),
        Field::new("fb_nonnull", DataType::FixedSizeBinary(16), false),
        Field::new("fb_nullable", DataType::FixedSizeBinary(16), true),
        uuid_field,
        map_field,
        list_fb_field,
        Field::new("struct_map_fb", DataType::Struct(st_fields), true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(id_arr),
            Arc::new(stripe_arr),
            Arc::new(fb_nonnull),
            Arc::new(fb_nullable),
            Arc::new(uuid_arr),
            Arc::new(map_arr),
            Arc::new(list_fb_arr),
            Arc::new(st_arr),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    for writer_ver in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
        for dict_enabled in [false, true] {
            let props = WriterProperties::builder()
                .set_writer_version(writer_ver)
                .set_dictionary_enabled(dict_enabled)
                .set_compression(Compression::SNAPPY)
                .set_max_row_group_row_count(Some(350))
                .set_data_page_size_limit(512)
                .set_statistics_enabled(EnabledStatistics::Page)
                .build();
            let mut raw = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut raw, Arc::clone(&schema), Some(props)).map_err(pq_err)?;
            writer.write(&batch).map_err(pq_err)?;
            writer.close().map_err(pq_err)?;
            let file_bytes = Bytes::from(raw);

            let oracle_batches: Vec<RecordBatch> =
                ParquetRecordBatchReaderBuilder::try_new(file_bytes.clone())
                    .map_err(pq_err)?
                    .build()
                    .map_err(pq_err)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| vortex_err!("{e}"))?;
            let full_oracle =
                arrow_select::concat::concat_batches(&oracle_batches[0].schema(), &oracle_batches)
                    .map_err(|e| vortex_err!("{e}"))?;

            // 1. Verify `ParquetSession::new()` preserves `arrow.uuid` (`vortex.uuid`) on col 4!
            {
                let (vx_batches, _, _) = scan_parquet_bytes(&file_bytes, true, None)?;
                let pq_session = ParquetSession::new();
                let mut ctx = pq_session.create_execution_ctx();
                let mut arrow_rbs = Vec::with_capacity(vx_batches.len());
                for b in vx_batches {
                    let arr = b.execute_arrow(None, &mut ctx)?;
                    let st = arr
                        .as_any()
                        .downcast_ref::<ArrowStructArray>()
                        .ok_or_else(|| vortex_err!("Expected StructArray"))?;
                    // Col 4 (`uuid_ext`) must export with `arrow.uuid` metadata intact!
                    assert_eq!(
                        st.fields()[4].extension_type_name(),
                        Some("arrow.uuid"),
                        "ParquetSession must preserve arrow.uuid extension alongside plain FixedSizeBinary"
                    );
                    arrow_rbs.push(RecordBatch::from(st.clone()));
                }
                let got = arrow_select::concat::concat_batches(&arrow_rbs[0].schema(), &arrow_rbs)
                    .map_err(|e| vortex_err!("{e}"))?;
                for c in 0..got.num_columns() {
                    let casted = arrow_cast::cast(got.column(c), full_oracle.column(c).data_type())
                        .map_err(|e| vortex_err!("col {c} cast: {e}"))?;
                    assert_eq!(casted.as_ref(), full_oracle.column(c).as_ref());
                }
            }

            // 2. Verify bare `VortexSession::empty()` + `execute_arrow(None)` + `arrow_cast::cast`
            //    (exact `prop_parquet_dremel.rs` contract!) across 0%, 50%, 100%, and stripe==1!
            let cases: Vec<(&str, Option<Expression>, Option<BooleanArray>)> = vec![
                ("100%", None, None),
                (
                    "0%",
                    Some(lt(col("id"), lit(0i32))),
                    Some(BooleanArray::from(vec![false; n])),
                ),
                (
                    "50%",
                    Some(lt(col("id"), lit(400i32))),
                    Some(BooleanArray::from(
                        (0..n).map(|i| i < 400).collect::<Vec<_>>(),
                    )),
                ),
                (
                    "stripe",
                    Some(eq(col("stripe"), lit(1i32))),
                    Some(BooleanArray::from(
                        (0..n).map(|i| i % 2 == 1).collect::<Vec<_>>(),
                    )),
                ),
            ];

            for with_idx in [false, true] {
                for (label, pred, mask_opt) in &cases {
                    let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);
                    let meta = if with_idx {
                        parse_meta_with_index(&file_bytes)?
                    } else {
                        let mut dec = ParquetMetaDataPushDecoder::try_new(file_len)
                            .map_err(pq_err)?
                            .with_page_index_policy(PageIndexPolicy::Skip);
                        dec.push_range(0..file_len, file_bytes.clone())
                            .map_err(pq_err)?;
                        let parquet::DecodeResult::Data(m) = dec.try_decode().map_err(pq_err)?
                        else {
                            vortex_bail!("Expected metadata");
                        };
                        Arc::new(m)
                    };

                    let empty_session = vortex_session::VortexSession::empty();
                    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
                    let obj_id = scheduler.register(ObjectSpec::new(
                        ObjectIdentity::unique("pq-map-fsb"),
                        16,
                        None,
                        Some(file_len),
                    ));
                    let plan = ParquetPlanBuilder::new(empty_session, obj_id)
                        .with_file_len(file_len)
                        .with_target_morsel_rows(Some(64))
                        .build(meta)?;
                    let bound_pred = pred
                        .as_ref()
                        .map(|p| p.clone().bind(plan.dtype()))
                        .transpose()?;
                    let request = ScanRequest::new(
                        bound_pred,
                        scandal::plan::Emit::project_all(plan.dtype()),
                    );
                    let scan = Scan::open_with_scheduler(
                        plan,
                        request,
                        Arc::clone(&scheduler),
                        ScanOrder::RowOrdered,
                    )?;
                    let mut worker = scan.worker();
                    let mut rbs = Vec::new();
                    for _ in 0..1024 {
                        match worker.step()? {
                            ScanWorkerProgress::Compute(work) => {
                                worker.complete(work.execute()?)?;
                                continue;
                            }
                            ScanWorkerProgress::Batch(arr) => {
                                let mut ctx = vortex_array::ExecutionCtx::new(
                                    vortex_session::VortexSession::empty(),
                                );
                                let arrow = arr.execute_arrow(None, &mut ctx)?;
                                let st = arrow
                                    .as_any()
                                    .downcast_ref::<ArrowStructArray>()
                                    .ok_or_else(|| vortex_err!("Expected StructArray"))?;
                                rbs.push(RecordBatch::from(st.clone()));
                            }
                            ScanWorkerProgress::Done => break,
                            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {
                                let _ = ParquetIoPump::pump_in_memory(&scheduler, &file_bytes);
                            }
                        }
                    }
                    let actual_opt = if rbs.is_empty() {
                        None
                    } else {
                        Some(
                            arrow_select::concat::concat_batches(&rbs[0].schema(), &rbs)
                                .map_err(|e| vortex_err!("{e}"))?,
                        )
                    };
                    let expected_opt = match mask_opt {
                        None => Some(full_oracle.clone()),
                        Some(m) => {
                            let f = arrow_select::filter::filter_record_batch(&full_oracle, m)
                                .map_err(|e| vortex_err!("{e}"))?;
                            if f.num_rows() == 0 { None } else { Some(f) }
                        }
                    };
                    assert_eq!(
                        actual_opt.as_ref().map(RecordBatch::num_rows),
                        expected_opt.as_ref().map(RecordBatch::num_rows),
                        "row count mismatch ({writer_ver:?}, dict={dict_enabled}, idx={with_idx}, sel={label})"
                    );
                    if let (Some(a), Some(e)) = (actual_opt, expected_opt) {
                        for c in 0..a.num_columns() {
                            let ac = arrow_cast::cast(a.column(c), e.column(c).data_type())
                                .map_err(|err| {
                                    vortex_err!(
                                        "col {c} cast failed ({writer_ver:?}, dict={dict_enabled}, idx={with_idx}, sel={label}): {err}"
                                    )
                                })?;
                            assert_eq!(
                                ac.as_ref(),
                                e.column(c).as_ref(),
                                "col {c} mismatch ({writer_ver:?}, dict={dict_enabled}, idx={with_idx}, sel={label})"
                            );
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn shared_list_shell_preserves_all_invalid_validity_on_sibling_hit() -> VortexResult<()> {
    use vortex_array::arrays::{ListArray, PrimitiveArray};
    use vortex_array::validity::Validity;
    use vortex_buffer::Buffer;

    let mut ctx = vortex_array::ExecutionCtx::new(vortex_session::VortexSession::empty());
    let elements =
        PrimitiveArray::new(Buffer::from(Vec::<i32>::new()), Validity::NonNullable).into_array();
    let offsets =
        PrimitiveArray::new(Buffer::from(vec![0i32; 5]), Validity::NonNullable).into_array();
    let leaf0 = ListArray::try_new(
        elements.clone(),
        offsets.clone(),
        Validity::AllInvalid,
        &mut ctx,
    )?
    .into_array();
    let leaf1 = ListArray::try_new(elements, offsets, Validity::AllInvalid, &mut ctx)?.into_array();

    let mut col_cache = scandal::morsel::ColumnCache::default();
    let rows = scandal::plan::RowSet::from_range(0..4);
    let stats = super::DremelCacheStats::default();

    let out0 = super::apply_shared_list_shell(
        leaf0,
        super::ShellCacheCtx {
            col_cache: &mut col_cache,
            rows: &rows,
            offsets_tag: 1,
            validity_tag: 2,
            stats: &stats,
        },
    )?;
    let out1 = super::apply_shared_list_shell(
        leaf1,
        super::ShellCacheCtx {
            col_cache: &mut col_cache,
            rows: &rows,
            offsets_tag: 1,
            validity_tag: 2,
            stats: &stats,
        },
    )?;

    assert_eq!(stats.misses(), 1);
    assert_eq!(stats.hits(), 1);
    assert_eq!(out0.valid_count(&mut ctx)?, 0);
    assert_eq!(out1.valid_count(&mut ctx)?, 0);
    Ok(())
}
