use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder};
use arrow_array::{
    Array, ArrayRef as ArrowArrayRef, FixedSizeListArray as ArrowFixedSizeListArray, Float32Array,
    Int32Array, Int64Array, ListArray as ArrowListArray, RecordBatch,
    StructArray as ArrowStructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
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

use crate::compile::{AggFloatOrder, AggKind, Blueprint};
use crate::formats::parquet::metadata::pq_err;
use crate::formats::parquet::{ParquetIoPump, ParquetPlanBuilder, ParquetSession};
use crate::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use crate::plan::{ColMask, FieldId, Plan, RowSet, RowSpace};
use crate::scan::{OrderMode, Progress, Scan};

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
    bp: Arc<Blueprint>,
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
    let scan = Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::RowOrdered);
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    let mut gets = 0usize;
    for step in 0..256 {
        match worker.step(step * 100)? {
            Progress::Batch(arr) => batches.push(arr),
            Progress::Done => break,
            Progress::Blocked(_) | Progress::Yield => {
                let (g, _) = ParquetIoPump::pump_in_memory(&scheduler, file_bytes);
                gets += g;
            }
        }
    }
    let aggs = worker.agg_state().clone().finish();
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

            let bp = Arc::new(Blueprint::compile(
                None,
                ColMask::all(),
                Vec::new(),
                RowSpace::Dense,
            ));
            let (vx_batches, _, _) = scan_parquet_bytes(&file_bytes, with_page_index, bp)?;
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

    // 2. Also include a 2-bit dictionary-encoded `List<Int32>` column exercising `fast_list.rs`!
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

    let bp = Arc::new(Blueprint::compile(
        None,
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));
    let (vx_batches, _, _) = scan_parquet_bytes(&file_bytes, true, bp)?;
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

    let bp = Arc::new(Blueprint::compile(
        None,
        ColMask::from_indices(Vec::new()),
        vec![
            AggKind::CountStar,
            AggKind::Min {
                col: FieldId(0),
                order: AggFloatOrder::TotalOrderNaNHigh,
            },
            AggKind::Max {
                col: FieldId(0),
                order: AggFloatOrder::TotalOrderNaNHigh,
            },
        ],
        RowSpace::Dense,
    ));
    let (batches, aggs, leaf_gets) = scan_parquet_bytes(&file_bytes, false, bp)?;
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
            Scalar::from(8_000.0_f64),
            Scalar::from(8_499.0_f64),
        ]
    );
    Ok(())
}
