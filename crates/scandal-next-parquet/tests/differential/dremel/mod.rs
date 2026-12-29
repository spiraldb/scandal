//! Compare decoded nested columns and skewed selections with a full parquet-rs read.

mod nested;

use std::sync::Arc;

use arrow_array::ArrayRef as ArrowArrayRef;
use arrow_array::{
    BinaryArray, BooleanArray, FixedSizeBinaryArray, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringArray,
};
use arrow_schema::extension::{Json, Uuid};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, Encoding};
use parquet::data_type::{Int96, Int96Type};
use parquet::file::metadata::ParquetMetaDataWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::file::statistics::Statistics;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use parquet::variant::{VariantArrayBuilder, VariantBuilderExt};
use scandal_next::plan::{AggRequest, FieldOrdinal};
use scandal_next_parquet::open;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts, fns::count::Count};
use vortex_array::{
    VortexSessionExecute, arrays::StructArray as VortexStruct, arrays::struct_::StructArrayExt,
    dtype::DType,
};
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::{Expression, col, eq, gt_eq, lit};

use super::plain;
use crate::{
    aggregate,
    common::{self, Rng, concat, expected, scan},
};

fn assert_batches_equal(
    bytes: &Bytes,
    filter: &Expression,
    mask: Vec<bool>,
    label: &str,
) -> VortexResult<()> {
    let session = scandal_next::session::new_scan_session();
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes.clone()).unwrap();
    let projection: Vec<_> = (0..builder.schema().fields().len()).collect();
    let batches = builder
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let full = concat_batches(&batches[0].schema(), &batches).unwrap();
    let subset = filter_record_batch(&full, &BooleanArray::from(mask)).unwrap();
    let want = expected(&plain(&subset), None, &projection, &session);
    let (result, _) = scan(
        &mut Rng(0),
        open,
        bytes,
        Some(filter),
        &projection,
        &session,
    )?;
    assert_eq!(
        concat(result, &want, &session).as_ref(),
        want.as_ref(),
        "{label}"
    );
    Ok(())
}

fn build_flat_batch(rng: &mut Rng, n: usize) -> VortexResult<RecordBatch> {
    let i32_vals: Vec<i32> = (0..n).map(|i| i32::try_from(i).unwrap_or(0)).collect();
    let stripe_vals: Vec<i32> = (0..n).map(|i| i32::try_from(i % 2).unwrap_or(0)).collect();
    let i64_vals: Vec<Option<i64>> = (0..n)
        .map(|i| {
            if (200..450).contains(&i) || rng.below(10) == 0 {
                None
            } else {
                Some(rng.next() as i64)
            }
        })
        .collect();
    let f32_vals: Vec<Option<f32>> = (0..n)
        .map(|i| {
            if (200..450).contains(&i) || rng.below(12) == 0 {
                None
            } else if i % 17 == 0 {
                Some(-0.0)
            } else {
                Some((i as f32) * 0.25)
            }
        })
        .collect();
    let f64_vals: Vec<f64> = (0..n).map(|i| (i as f64) * 1.5).collect();
    let bool_vals: Vec<Option<bool>> = (0..n)
        .map(|i| {
            if (200..450).contains(&i) || rng.below(8) == 0 {
                None
            } else {
                Some(rng.below(2) == 0)
            }
        })
        .collect();
    let utf8_vals: Vec<Option<String>> = (0..n)
        .map(|i| {
            if (200..450).contains(&i) || rng.below(10) == 0 {
                None
            } else if i % 3 == 0 {
                Some(format!("s{i}"))
            } else {
                Some(format!("outline_utf8_🦀_{i}_payload_string"))
            }
        })
        .collect();
    let bin_vals: Vec<&[u8]> = (0..n)
        .map(|i| {
            if i % 2 == 0 {
                b"ab".as_slice()
            } else {
                b"0123456789abcdef".as_slice()
            }
        })
        .collect();
    let fsb_vals: Vec<[u8; 16]> = (0..n)
        .map(|i| {
            let mut b = [0u8; 16];
            b[0..8].copy_from_slice(&(i as u64).to_le_bytes());
            b
        })
        .collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("stripe", DataType::Int32, false),
        Field::new("i64_col", DataType::Int64, true),
        Field::new("f32_col", DataType::Float32, true),
        Field::new("f64_col", DataType::Float64, false),
        Field::new("bool_col", DataType::Boolean, true),
        Field::new("utf8_col", DataType::Utf8, true),
        Field::new("bin_col", DataType::Binary, false),
        Field::new("fsb_col", DataType::FixedSizeBinary(16), false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(i32_vals)),
            Arc::new(Int32Array::from(stripe_vals)),
            Arc::new(Int64Array::from(i64_vals)),
            Arc::new(Float32Array::from(f32_vals)),
            Arc::new(Float64Array::from(f64_vals)),
            Arc::new(BooleanArray::from(bool_vals)),
            Arc::new(StringArray::from(utf8_vals)),
            Arc::new(BinaryArray::from(bin_vals)),
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(fsb_vals.iter().map(|b| b.as_slice()))
                    .map_err(|e| vortex_err!("{e}"))?,
            ),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))
}

#[test]
fn differential_flat_encodings_compressions_v1_v2_and_selectivities() -> VortexResult<()> {
    let mut rng = Rng(0x5EED_C0DE_0001);
    let n = 1_000;
    let batch = build_flat_batch(&mut rng, n)?;

    let configs = [
        (
            WriterVersion::PARQUET_1_0,
            Compression::UNCOMPRESSED,
            Encoding::PLAIN,
        ),
        (
            WriterVersion::PARQUET_2_0,
            Compression::SNAPPY,
            Encoding::PLAIN,
        ),
        (
            WriterVersion::PARQUET_2_0,
            Compression::ZSTD(Default::default()),
            Encoding::RLE_DICTIONARY,
        ),
        (
            WriterVersion::PARQUET_2_0,
            Compression::LZ4_RAW,
            Encoding::BYTE_STREAM_SPLIT,
        ),
        (
            WriterVersion::PARQUET_2_0,
            Compression::ZSTD(Default::default()),
            Encoding::DELTA_BINARY_PACKED,
        ),
    ];

    let thresholds = [
        ("0%", i32::MAX),
        ("0.1%", 999),
        ("1%", 990),
        ("50%", 500),
        ("99.9%", 1),
        ("100%", 0),
    ];

    for (ver, comp, enc) in configs {
        let mut props = WriterProperties::builder()
            .set_writer_version(ver)
            .set_compression(comp)
            .set_data_page_size_limit(512)
            .set_statistics_enabled(EnabledStatistics::Page);
        if enc == Encoding::RLE_DICTIONARY {
            props = props.set_dictionary_enabled(true);
        } else if enc == Encoding::BYTE_STREAM_SPLIT {
            props = props
                .set_dictionary_enabled(false)
                .set_column_encoding("f32_col".into(), Encoding::BYTE_STREAM_SPLIT)
                .set_column_encoding("f64_col".into(), Encoding::BYTE_STREAM_SPLIT);
        } else if enc == Encoding::DELTA_BINARY_PACKED {
            props = props
                .set_dictionary_enabled(false)
                .set_column_encoding("id".into(), Encoding::DELTA_BINARY_PACKED)
                .set_column_encoding("i64_col".into(), Encoding::DELTA_BINARY_PACKED)
                .set_column_encoding("utf8_col".into(), Encoding::DELTA_LENGTH_BYTE_ARRAY)
                .set_column_encoding("bin_col".into(), Encoding::DELTA_LENGTH_BYTE_ARRAY);
        } else {
            props = props.set_dictionary_enabled(false).set_encoding(enc);
        }
        let mut out = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props.build()))
                .map_err(|e| vortex_err!("{e}"))?;
            writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
            writer.close().map_err(|e| vortex_err!("{e}"))?;
        }
        let bytes = Bytes::from(out);

        for (label, thresh) in thresholds {
            let filter = gt_eq(col("id"), lit(thresh));
            let mask_bools: Vec<bool> = (0..n)
                .map(|i| i32::try_from(i).unwrap_or(0) >= thresh)
                .collect();
            assert_batches_equal(
                &bytes,
                &filter,
                mask_bools,
                &format!("{ver:?} {comp:?} {enc:?} {label}"),
            )?;
        }

        let extra_filters: Vec<(&str, Expression, Vec<bool>)> = vec![
            (
                "single_0",
                eq(col("id"), lit(0_i32)),
                (0..n).map(|i| i == 0).collect(),
            ),
            (
                "single_last",
                eq(col("id"), lit(i32::try_from(n - 1).unwrap_or(0))),
                (0..n).map(|i| i == n - 1).collect(),
            ),
            (
                "alternating_stripe",
                eq(col("stripe"), lit(1_i32)),
                (0..n).map(|i| i % 2 == 1).collect(),
            ),
        ];
        for (label, filter, mask_bools) in extra_filters {
            assert_batches_equal(
                &bytes,
                &filter,
                mask_bools,
                &format!("{ver:?} {comp:?} {enc:?} {label}"),
            )?;
        }
    }
    Ok(())
}

#[test]
fn eager_int96_timestamp_decode() -> VortexResult<()> {
    // Write a genuine legacy Parquet INT96 column via `SerializedFileWriter` and verify eager decode!
    let msg = "message schema { REQUIRED INT96 ts; }";
    let schema_type = Arc::new(parse_message_type(msg).map_err(|e| vortex_err!("{e}"))?);
    let props = Arc::new(WriterProperties::builder().build());
    let mut out = Vec::new();
    let mut file_writer =
        SerializedFileWriter::new(&mut out, schema_type, props).map_err(|e| vortex_err!("{e}"))?;
    {
        let mut rg = file_writer
            .next_row_group()
            .map_err(|e| vortex_err!("{e}"))?;
        if let Some(mut col) = rg.next_column().map_err(|e| vortex_err!("{e}"))? {
            // Julian day 2440588 = 1970-01-01 + nanos
            let mut v1 = Int96::new();
            v1.set_data(1_000_000, 0, 2_440_588);
            let mut v2 = Int96::new();
            v2.set_data(2_000_000, 0, 2_440_588);
            col.typed::<Int96Type>()
                .write_batch(&[v1, v2], None, None)
                .map_err(|e| vortex_err!("{e}"))?;
            col.close().map_err(|e| vortex_err!("{e}"))?;
        }
        rg.close().map_err(|e| vortex_err!("{e}"))?;
    }
    file_writer.close().map_err(|e| vortex_err!("{e}"))?;
    let file_bytes = Bytes::from(out);

    let session = scandal_next::session::new_scan_session();
    let (out, _) = scan(&mut Rng(0), open, &file_bytes, None, &[0], &session)?;
    let want = arrow_array::TimestampNanosecondArray::from(vec![1_000_000, 2_000_000]);
    let batch = RecordBatch::try_from_iter([("ts", Arc::new(want) as ArrowArrayRef)]).unwrap();
    let want = expected(&batch, None, &[0], &session);
    assert_eq!(concat(out, &want, &session).as_ref(), want.as_ref());
    Ok(())
}

#[test]
fn s1_variant_and_canonical_extension_types_uuid_json() -> VortexResult<()> {
    // Build a 2-RowGroup Parquet file containing:
    // - `v` (`arrow.parquet.variant` via `VariantArrayBuilder`),
    // - `id` (`arrow.uuid` FixedSizeBinary(16)),
    // - `doc` (`arrow.json` Utf8).
    let mut vb0 = VariantArrayBuilder::new(2);
    vb0.new_object().with_field("k", 42_i32).finish();
    vb0.append_value("hello");
    let var0 = vb0.build();
    let var_field = var0.field("v").with_nullable(true);

    let mut uuid_field = Field::new("id", DataType::FixedSizeBinary(16), false);
    uuid_field
        .try_with_extension_type(Uuid)
        .map_err(|e| vortex_err!("{e}"))?;

    let mut json_field = Field::new("doc", DataType::Utf8, false);
    json_field
        .try_with_extension_type(Json::default())
        .map_err(|e| vortex_err!("{e}"))?;

    let schema = Arc::new(Schema::new(vec![var_field, uuid_field, json_field]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props))
        .map_err(|e| vortex_err!("{e}"))?;

    let uuids0 = FixedSizeBinaryArray::try_from_iter([[1_u8; 16], [2_u8; 16]].into_iter())
        .map_err(|e| vortex_err!("{e}"))?;
    let jsons0 = StringArray::from(vec![r#"{"a":1}"#, r#"{"a":2}"#]);
    let batch0 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            ArrowArrayRef::from(var0),
            Arc::new(uuids0),
            Arc::new(jsons0),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch0).map_err(|e| vortex_err!("{e}"))?;

    let mut vb1 = VariantArrayBuilder::new(2);
    vb1.new_object().with_field("k", 99_i32).finish();
    vb1.append_null();
    let var1 = vb1.build();
    let uuids1 = FixedSizeBinaryArray::try_from_iter([[3_u8; 16], [4_u8; 16]].into_iter())
        .map_err(|e| vortex_err!("{e}"))?;
    let jsons1 = StringArray::from(vec![r#"{"b":true}"#, r#"null"#]);
    let batch1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            ArrowArrayRef::from(var1),
            Arc::new(uuids1),
            Arc::new(jsons1),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch1).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    let file_bytes = Bytes::from(out);

    let session = scandal_next::session::new_scan_session();
    vortex_parquet_variant::initialize(&session);
    vortex_uuid::initialize(&session);
    let (batches, _) = scan(&mut Rng(0), open, &file_bytes, None, &[0, 1, 2], &session)?;
    assert_eq!(batches.iter().map(|b| b.len()).sum::<usize>(), 4);
    let mut ctx = session.create_execution_ctx();
    let first = batches[0].clone().execute::<VortexStruct>(&mut ctx)?;
    assert!(matches!(first.unmasked_field(0).dtype(), DType::Variant(_)));
    assert!(matches!(
        first.unmasked_field(1).dtype(),
        DType::Extension(_)
    ));
    assert!(matches!(
        first.unmasked_field(2).dtype(),
        DType::Extension(_)
    ));
    assert!(
        !first
            .unmasked_field(2)
            .execute_scalar(0, &mut ctx)?
            .is_null()
    );
    Ok(())
}

#[test]
fn float_count_skip_nans_does_not_trust_footer_zero_nans() {
    let values = Float64Array::from(vec![Some(f64::NAN), None, Some(2.), Some(1.)]);
    let batch = RecordBatch::try_from_iter([("f", Arc::new(values) as ArrowArrayRef)]).unwrap();
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_offset_index_disabled(true)
        .build();
    let mut file = vec![];
    let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let mut footer = writer.close().unwrap().into_builder();

    // Keep the exact null count and omit the optional NaN count.
    let mut group = footer.take_row_groups().remove(0).into_builder();
    let column = group.take_columns().remove(0);
    let Statistics::Double(stats) = column.statistics().unwrap().clone() else {
        unreachable!()
    };
    assert_eq!(stats.null_count_opt(), Some(1));
    let column = column
        .into_builder()
        .set_statistics(Statistics::Double(stats.with_nan_count(None)));
    let group = group
        .set_column_metadata(vec![column.build().unwrap()])
        .build()
        .unwrap();
    let footer = footer.set_row_groups(vec![group]).build();
    ParquetMetaDataWriter::new(&mut file, &footer)
        .finish()
        .unwrap();
    let file = Bytes::from(file);
    let session = scandal_next::session::new_scan_session();
    let plan = common::load(&mut Rng(7), open, &file, &session).unwrap();
    let counts = [true, false].map(|skip_nans| {
        AggRequest::top_field(
            plan.dtype(),
            FieldOrdinal(0),
            Count.bind(NumericalAggregateOpts { skip_nans }),
        )
        .unwrap()
    });
    let (v, stats) = aggregate::reduce(plan, &session, &[file], counts.into(), None, None);
    assert_eq!(v, [2u64.into(), 3u64.into()]);
    assert!(stats.pages_decoded > 0);
}
