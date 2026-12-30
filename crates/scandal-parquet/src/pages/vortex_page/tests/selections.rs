use super::*;

#[test]
fn multi_page_required_and_optional_selections() -> VortexResult<()> {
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

    let full_utf8 = read_pages(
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
    )?;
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
                let decoded = read_pages(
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
                )?;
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
        let arr = read_pages(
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
        )?;
        assert_eq!(arr.dtype(), &non_null_utf8);
        assert!(matches!(arr.validity()?, Validity::NonNullable));
        let vbv = arr.execute::<VarBinViewArray>(&mut ctx)?;
        assert_eq!(vbv.len(), n / 2);

        // Selecting actual nulls into a `NonNullable` target MUST return Err (never UB!).
        let err = read_pages(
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
    let arr = read_pages(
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
    )?;
    assert_eq!(arr.dtype(), &non_null_i64);
    assert!(matches!(arr.validity()?, Validity::NonNullable));
    assert_eq!(arr.len(), n / 2);

    let err = read_pages(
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
