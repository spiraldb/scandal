use super::*;
use arrow_array::builder::{Int32Builder, ListBuilder};
use arrow_array::{Array, FixedSizeListArray, ListArray, MapArray, StructArray};
use arrow_buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::Fields;
use parquet::file::metadata::KeyValue;
use scandal_next::fields::Path;
use scandal_next::kernel::RowSet;
use scandal_next::scan::{Config, Query, Scan, Wanted};

use crate::TAIL;

#[test]
fn differential_nested_dremel_lists_structs_maps_and_fsl() -> VortexResult<()> {
    let n = 256;
    let id_arr = Int32Array::from_iter_values(0..i32::try_from(n).unwrap_or(0));
    let stripe_arr =
        Int32Array::from_iter_values((0..n).map(|i| i32::try_from(i % 2).unwrap_or(0)));

    // 1. List<Int64?> with empty lists, nulls, and contiguous all-null run (80..120)
    let mut l_i64_off = vec![0i32];
    let mut l_i64_vals = Vec::new();
    let mut l_i64_nulls = Vec::new();
    for i in 0..n {
        if (80..120).contains(&i) || i % 7 == 0 {
            l_i64_nulls.push(false);
            l_i64_off.push(*l_i64_off.last().unwrap_or(&0));
        } else if i % 5 == 0 {
            l_i64_nulls.push(true);
            l_i64_off.push(*l_i64_off.last().unwrap_or(&0));
        } else {
            l_i64_nulls.push(true);
            l_i64_vals.push(Some(i64::from(i32::try_from(i).unwrap_or(0)) * 10));
            l_i64_vals.push(None);
            l_i64_off.push(l_i64_off.last().unwrap_or(&0) + 2);
        }
    }
    let l_i64_field = Arc::new(Field::new("item", DataType::Int64, true));
    let l_i64_arr = ListArray::new(
        Arc::clone(&l_i64_field),
        OffsetBuffer::new(ScalarBuffer::from(l_i64_off)),
        Arc::new(Int64Array::from(l_i64_vals)),
        Some(NullBuffer::new(BooleanBuffer::from(l_i64_nulls))),
    );

    // 2. List<Utf8?>
    let mut l_str_off = vec![0i32];
    let mut l_str_vals = Vec::new();
    for i in 0..n {
        if i % 4 == 0 {
            l_str_off.push(*l_str_off.last().unwrap_or(&0));
        } else {
            l_str_vals.push(Some(format!("item_{i}")));
            l_str_off.push(l_str_off.last().unwrap_or(&0) + 1);
        }
    }
    let l_str_field = Arc::new(Field::new("item", DataType::Utf8, true));
    let l_str_arr = ListArray::new(
        Arc::clone(&l_str_field),
        OffsetBuffer::new(ScalarBuffer::from(l_str_off)),
        Arc::new(StringArray::from(l_str_vals)),
        None,
    );

    // 3. List<List<Int32>>
    let mut outer_off = vec![0i32];
    let mut inner_off = vec![0i32];
    let mut inner_vals = Vec::new();
    for i in 0..n {
        if i % 3 == 0 {
            outer_off.push(*outer_off.last().unwrap_or(&0));
        } else {
            inner_vals.push(i32::try_from(i).unwrap_or(0));
            inner_off.push(inner_off.last().unwrap_or(&0) + 1);
            outer_off.push(outer_off.last().unwrap_or(&0) + 1);
        }
    }
    let inner_item = Arc::new(Field::new("item", DataType::Int32, false));
    let inner_list = Arc::new(ListArray::new(
        Arc::clone(&inner_item),
        OffsetBuffer::new(ScalarBuffer::from(inner_off)),
        Arc::new(Int32Array::from(inner_vals)),
        None,
    ));
    let outer_item = Arc::new(Field::new("item", DataType::List(inner_item), false));
    let l_l_i32_arr = ListArray::new(
        Arc::clone(&outer_item),
        OffsetBuffer::new(ScalarBuffer::from(outer_off)),
        inner_list,
        None,
    );

    // 4. FixedSizeList<Float32, 64>
    let fsl_vals = Float32Array::from_iter_values((0..(n * 64)).map(|i| i as f32 * 0.5));
    let fsl_field = Arc::new(Field::new("item", DataType::Float32, false));
    let fsl_arr = FixedSizeListArray::new(Arc::clone(&fsl_field), 64, Arc::new(fsl_vals), None);

    // 5. Struct<a: Int32, b: List<Utf8?>>
    let mut sb_off = vec![0i32];
    let mut sb_vals = Vec::new();
    for i in 0..n {
        sb_vals.push(Some(format!("sb_{i}")));
        sb_off.push(sb_off.last().unwrap_or(&0) + 1);
    }
    let sb_list = ListArray::new(
        Arc::clone(&l_str_field),
        OffsetBuffer::new(ScalarBuffer::from(sb_off)),
        Arc::new(StringArray::from(sb_vals)),
        None,
    );
    let st_fields = Fields::from(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::List(Arc::clone(&l_str_field)), false),
    ]);
    let st_a = Int32Array::from_iter_values(0..i32::try_from(n).unwrap_or(0));
    let st_arr = StructArray::new(
        st_fields.clone(),
        vec![Arc::new(st_a), Arc::new(sb_list)],
        None,
    );

    // 6. Map<Utf8, Int64?> with empty maps, null maps, and null values
    let map_entries_fields = Fields::from(vec![
        Field::new("keys", DataType::Utf8, false),
        Field::new("values", DataType::Int64, true),
    ]);
    let map_struct_field = Arc::new(Field::new(
        "entries",
        DataType::Struct(map_entries_fields.clone()),
        false,
    ));
    let mut map_keys_vec = Vec::new();
    let mut map_vals_vec = Vec::new();
    let mut map_offsets_vec = vec![0i32];
    let mut map_nulls_vec = Vec::new();
    for i in 0..n {
        if i % 9 == 0 {
            map_nulls_vec.push(false);
            map_offsets_vec.push(*map_offsets_vec.last().unwrap_or(&0));
        } else if i % 6 == 0 {
            map_nulls_vec.push(true);
            map_offsets_vec.push(*map_offsets_vec.last().unwrap_or(&0)); // empty map
        } else {
            map_nulls_vec.push(true);
            map_keys_vec.push(format!("k{i}"));
            map_vals_vec.push((i % 4 != 0).then_some(i as i64));
            map_offsets_vec.push(map_offsets_vec.last().unwrap_or(&0) + 1);
        }
    }
    let map_keys = StringArray::from_iter_values(map_keys_vec);
    let map_vals = Int64Array::from_iter(map_vals_vec);
    let map_entries = StructArray::new(
        map_entries_fields,
        vec![Arc::new(map_keys), Arc::new(map_vals)],
        None,
    );
    let map_arr = MapArray::new(
        Arc::clone(&map_struct_field),
        OffsetBuffer::new(ScalarBuffer::from(map_offsets_vec)),
        map_entries,
        Some(NullBuffer::new(BooleanBuffer::from(map_nulls_vec))),
        false,
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("stripe", DataType::Int32, false),
        Field::new("l_i64", DataType::List(l_i64_field), true),
        Field::new("l_str", DataType::List(l_str_field), false),
        Field::new("l_l_i32", DataType::List(outer_item), false),
        Field::new("fsl_f32", DataType::FixedSizeList(fsl_field, 64), false),
        Field::new("st", DataType::Struct(st_fields), false),
        Field::new("m", DataType::Map(map_struct_field, false), true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(id_arr),
            Arc::new(stripe_arr),
            Arc::new(l_i64_arr),
            Arc::new(l_str_arr),
            Arc::new(l_l_i32_arr),
            Arc::new(fsl_arr),
            Arc::new(st_arr),
            Arc::new(map_arr),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;

    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(Default::default()))
        .set_key_value_metadata(Some(vec![KeyValue::new("pad".into(), "x".repeat(TAIL))]))
        .set_dictionary_enabled(false)
        .set_write_batch_size(16)
        .set_data_page_row_count_limit(16)
        .set_data_page_size_limit(512)
        .build();
    let mut out = Vec::new();
    {
        let mut writer =
            ArrowWriter::try_new(&mut out, schema, Some(props)).map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
        writer.close().map_err(|e| vortex_err!("{e}"))?;
    }
    let bytes = Bytes::from(out);

    // Keep the data pages outside the initial footer read. Both runs project
    // just the vector, so the only difference is the parent row selection.
    let session = scandal_next::session::new_scan_session();
    let measure = |rows| -> VortexResult<_> {
        let plan = common::load(&mut Rng(0), open, &bytes, &session)?;
        let query = Query {
            rows,
            filter: None,
            emit: Path::project(plan.dtype(), vec![FieldOrdinal(5).into()])?,
            ordered: true,
            wanted: Wanted::All,
        };
        let mut config = Config::new(session.clone());
        // With no request latency the scheduler need not bridge skipped pages.
        config.link.latency_ns = 0;
        let scan = Scan::open(plan, query, config)?;
        let batches = common::drive(|_| {}, &mut Rng(0), &scan, std::slice::from_ref(&bytes))?;
        Ok((batches, scan.stats().bytes_read))
    };
    let (_, full) = measure(None)?;
    let (rows, sparse) = measure(Some(RowSet::from_indices(vec![5, 185])?))?;
    let subset =
        concat_batches(&batch.schema(), &[batch.slice(5, 1), batch.slice(185, 1)]).unwrap();
    let want = expected(&plain(&subset), None, &[5], &session);
    let got = rows.into_iter().map(|b| b.array).collect();
    assert_eq!(concat(got, &want, &session).as_ref(), want.as_ref());
    assert!(sparse < full, "sparse {sparse} bytes, full {full}");

    let cases: Vec<(&str, Expression, Vec<bool>)> = vec![
        ("0%", gt_eq(col("id"), lit(i32::MAX)), vec![false; n]),
        ("100%", gt_eq(col("id"), lit(0_i32)), vec![true; n]),
        (
            "50%",
            gt_eq(col("id"), lit(128_i32)),
            (0..n).map(|i| i >= 128).collect(),
        ),
        (
            "alternating_stripe",
            eq(col("stripe"), lit(1_i32)),
            (0..n).map(|i| i % 2 == 1).collect(),
        ),
    ];
    for (label, filter, mask_bools) in cases {
        assert_batches_equal(&bytes, &filter, mask_bools, label)?;
    }
    Ok(())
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
            let fsl_arr = Arc::new(FixedSizeListArray::new(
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
                .set_offset_index_disabled(!with_page_index)
                .set_compression(Compression::ZSTD(parquet::basic::ZstdLevel::default()))
                .set_data_page_row_count_limit(10)
                .set_write_batch_size(10)
                .set_statistics_enabled(EnabledStatistics::Page)
                .build();
            let mut raw = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut raw, Arc::clone(&schema), Some(props))
                .map_err(|e| vortex_err!("{e}"))?;
            writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
            writer.close().map_err(|e| vortex_err!("{e}"))?;
            let file_bytes = Bytes::from(raw);

            // Oracle from `parquet-rs`:
            let oracle_batches: Vec<RecordBatch> =
                ParquetRecordBatchReaderBuilder::try_new(file_bytes.clone())
                    .map_err(|e| vortex_err!("{e}"))?
                    .with_batch_size(1024)
                    .build()
                    .map_err(|e| vortex_err!("{e}"))?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| vortex_err!("{e}"))?;
            let oracle = arrow_select::concat::concat_batches(&schema, &oracle_batches)
                .map_err(|e| vortex_err!("{e}"))?;

            let session = scandal_next::session::new_scan_session();
            let (out, _) = scan(&mut Rng(0), open, &file_bytes, None, &[0, 1], &session)?;
            let want = expected(&oracle, None, &[0, 1], &session);
            assert_eq!(concat(out, &want, &session).as_ref(), want.as_ref());
        }
    }
    Ok(())
}
