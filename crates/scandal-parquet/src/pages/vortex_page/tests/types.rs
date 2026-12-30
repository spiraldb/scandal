use super::*;
use arrow_array::{BooleanArray, Decimal64Array, Int8Array, Int16Array, UInt8Array, UInt16Array};

#[test]
fn narrow_int_bool_flba_i64_decimal_and_dict_codes_disjoint_range() -> VortexResult<()> {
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
        ArrowField::new("c_i8", ArrowDataType::Int8, true),
        ArrowField::new("c_i16", ArrowDataType::Int16, false),
        ArrowField::new("c_u8", ArrowDataType::UInt8, false),
        ArrowField::new("c_u16", ArrowDataType::UInt16, true),
        ArrowField::new("c_bool_opt", ArrowDataType::Boolean, true),
        ArrowField::new("c_bool_req", ArrowDataType::Boolean, false),
        ArrowField::new("c_dec64", ArrowDataType::Decimal64(15, 2), true),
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
                let arr = read_pages(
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
                )?;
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
    out.inflate_plain(&encoded, 8, 2)?;
    assert!(out.inflate_plain(&short, 8, 2).is_err());
    assert!(out.inflate_plain(&encoded, 8, 1).is_err());
    out.inflate_plain(&encoded, 8, 2)?;
    let array = out.finish(&DType::Primitive(PType::I32, Nullability::NonNullable))?;
    let words = array.execute::<PrimitiveArray>(&mut ExecutionCtx::new(test_session()))?;
    assert_eq!(words.as_slice::<i32>(), &[42, -7, 42, -7]);
    Ok(())
}
