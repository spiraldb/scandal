use super::*;

#[test]
fn sparse_views_rebase_only_selected_external_strings() -> VortexResult<()> {
    let mut out = PageAccumulator::new(
        PageLayout::ByteArray { utf8: true },
        6,
        BufferAllocatorRef::static_ref(),
    );
    let first = b"first external string";
    let last = b"second external string";
    for _ in 0..2 {
        out.append_page(
            &PageValues::required(
                plain_byte_array_bytes(&[&[0xff; 256], first, b"a", &[0; 256], last]),
                5,
            ),
            Some(&Mask::from_iter([false, true, true, false, true])),
        )?;
    }
    let array = out.finish(&DType::Utf8(Nullability::NonNullable))?;
    let views = array.execute::<VarBinViewArray>(&mut ExecutionCtx::new(test_session()))?;
    for (i, page) in views.views().as_chunks::<3>().0.iter().enumerate() {
        assert_eq!(views.buffer(i).len(), first.len() + last.len());
        assert!(page[1].is_inlined());
        for (view, expected) in [(page[0], first.as_slice()), (page[2], last.as_slice())] {
            let v = view.as_view();
            assert_eq!(v.buffer_index as usize, i);
            assert_eq!(&views.buffer(i)[v.as_range()], expected);
        }
    }
    Ok(())
}

#[test]
fn byte_order_proof_must_cross_pages_and_resolve_prefixes() -> VortexResult<()> {
    let a = b"abcdefgh-long-a".as_slice();
    let b = b"abcdefgi-long-b".as_slice();
    let c = b"abcdefgj-long-c".as_slice();
    for (last, proven) in [
        (c, true),
        (a, false),
        (b"abcdefgi-long-a", false),
        (b"x", false),
    ] {
        let mut out = PageAccumulator::new(
            PageLayout::ByteArray { utf8: true },
            3,
            BufferAllocatorRef::static_ref(),
        );
        for values in [&[a, b][..], &[last][..]] {
            out.append_page(
                &PageValues::required(plain_byte_array_bytes(values), values.len()),
                None,
            )?;
        }
        let array = out.finish(&DType::Utf8(Nullability::NonNullable))?;
        assert_eq!(
            matches!(
                array.statistics().get_as::<bool>(Stat::IsSorted),
                Precision::Exact(true)
            ),
            proven
        );
    }
    Ok(())
}

#[test]
fn byte_order_checks_each_length_and_utf8() -> VortexResult<()> {
    let append = |values: &[&[u8]]| {
        let mut out = PageAccumulator::new(
            PageLayout::ByteArray { utf8: true },
            values.len(),
            BufferAllocatorRef::static_ref(),
        );
        out.append_page(
            &PageValues::required(plain_byte_array_bytes(values), values.len()),
            None,
        )?;
        out.finish(&DType::Utf8(Nullability::NonNullable))
    };
    // The first record has the mean length, but the next two differ.
    let array = append(&[&[b'a'; 16], &[b'b'; 15], &[b'c'; 17]])?;
    assert_eq!(
        array
            .execute::<VarBinViewArray>(&mut test_session().create_execution_ctx())?
            .bytes_at(2)
            .as_slice(),
        &[b'c'; 17]
    );
    assert!(append(&[&[b'a'; 16], &[0xff; 16]]).is_err());
    Ok(())
}

#[test]
fn plain_like_keeps_matches_inside_values() -> VortexResult<()> {
    let session = new_scan_session();
    initialize_session(&session);
    let mut ctx = ExecutionCtx::new(session);
    let rows = ["skip", "", "ab", "c", "abcabc", "é\0\0", "\0\0\0", "xyz"];
    let payload = plain_byte_array_bytes(&rows.map(str::as_bytes));
    let mut data = ParquetPageData::new(
        payload,
        Encoding::PLAIN,
        PhysicalType::BYTE_ARRAY,
        0,
        rows.len(),
    );
    data.slice_offset = 1;
    let selected = &rows[1..rows.len() - 1];
    let array = ParquetPage::try_new(data, DType::Utf8(Nullability::NonNullable), selected.len())?
        .cast(DType::Utf8(Nullability::Nullable))?
        .optimize_ctx(&ctx)?;
    assert!(array.dtype().is_nullable());
    for needle in ["abc", "é", "\0\0\0", "b\x01", "xyz", "c"] {
        let pattern =
            ConstantArray::new(format!("%{needle}%").as_str(), selected.len()).into_array();
        for negated in [false, true] {
            let result = ParquetPage::like(
                array.as_opt::<ParquetPage>().unwrap(),
                &pattern,
                LikeOptions {
                    negated,
                    case_insensitive: false,
                },
                &mut ctx,
            )?
            .unwrap();
            let actual = result
                .execute::<BoolArray>(&mut ctx)?
                .to_mask_fill_null_false(&mut ctx)?;
            let expected: Mask = selected
                .iter()
                .map(|s| s.contains(needle) ^ negated)
                .collect();
            assert_eq!(actual, expected);
        }
    }
    Ok(())
}

#[test]
fn plain_lengths_respect_slices_and_validate_selected_strings() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    let bytes = plain_byte_array_bytes(&[b"skip", b"", "é".as_bytes(), &[b'x'; 128], &[0xff]]);
    let page = |bytes, ty, start, len| {
        let mut data = ParquetPageData::new(bytes, Encoding::PLAIN, PhysicalType::BYTE_ARRAY, 0, 5);
        data.slice_offset = start;
        ParquetPage::try_new(data, ty, len)
    };
    let mut lengths = |array: ArrayRef| -> VortexResult<_> {
        let page = array
            .as_opt::<ParquetPage>()
            .ok_or_else(|| vortex_err!("expected Parquet page"))?;
        let values = ParquetPage::byte_length(page, &mut ctx)?
            .ok_or_else(|| vortex_err!("missing PLAIN length kernel"))?;
        Ok(values
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<u64>()
            .to_vec())
    };
    let text = DType::Utf8(Nullability::Nullable);
    assert_eq!(
        lengths(page(bytes.clone(), text.clone(), 1, 3)?)?,
        [0, 2, 128]
    );
    assert!(lengths(page(bytes.clone(), text, 4, 1)?).is_err());
    let binary = DType::Binary(Nullability::NonNullable);
    assert_eq!(lengths(page(bytes.clone(), binary.clone(), 4, 1)?)?, [1]);
    assert!(lengths(page(bytes.slice(..bytes.len() - 1), binary, 4, 1)?).is_err());
    Ok(())
}

#[test]
fn optional_string_kernels_rank_the_slice_in_the_page() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session().with_allocator(BufferAllocatorRef::new(Global)));
    let field = Type::primitive_type_builder("s", PhysicalType::BYTE_ARRAY)
        .build()
        .unwrap();
    let column = Arc::new(ColumnDescriptor::new(
        Arc::new(field),
        1,
        0,
        ColumnPath::from("s"),
    ));
    let ty = DType::Utf8(Nullability::Nullable);
    for v2 in [false, true] {
        // Logical rows: skip, null, x, null, xy, skip. The slice starts on a null.
        let mut buf = if v2 { vec![] } else { vec![2, 0, 0, 0] };
        buf.extend([3, 0b0011_0101]);
        buf.extend(plain_byte_array_bytes(&[b"skip", b"x", b"xy", b"skip"]));
        let page = if v2 {
            Page::DataPageV2 {
                buf: buf.into(),
                num_values: 6,
                encoding: Encoding::PLAIN,
                num_rows: 6,
                num_nulls: 2,
                def_levels_byte_len: 2,
                rep_levels_byte_len: 0,
                is_compressed: false,
                statistics: None,
            }
        } else {
            Page::DataPage {
                buf: buf.into(),
                num_values: 6,
                encoding: Encoding::PLAIN,
                def_level_encoding: Encoding::RLE,
                rep_level_encoding: Encoding::RLE,
                statistics: None,
            }
        };
        let data = ParquetPageData::from_page(page, &column)?;
        let array = ParquetPage::try_new(data, ty.clone(), 6)?
            .slice(1..5)?
            .optimize_ctx(&ctx)?;
        let page = array.as_opt::<ParquetPage>().unwrap();
        let pattern = ConstantArray::new("%y%", 4).into_array();
        let like = ParquetPage::like(
            page,
            &pattern,
            LikeOptions {
                negated: true,
                case_insensitive: false,
            },
            &mut ctx,
        )?
        .unwrap();
        let lengths = ParquetPage::byte_length(page, &mut ctx)?.unwrap();
        let levels = array.validity()?.execute_mask(4, &mut ctx)?.to_bit_buffer();
        for a in [&like, &lengths] {
            let bits = a.validity()?.execute_mask(4, &mut ctx)?.to_bit_buffer();
            assert_ne!(bits.inner().as_ptr(), levels.inner().as_ptr());
            assert_eq!(bits, levels);
            assert_eq!(
                a.validity()?.execute_mask(4, &mut ctx)?,
                Mask::from_iter([false, true, false, true])
            );
        }
        assert_eq!(
            lengths
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<u64>(),
            &[0, 1, 0, 2]
        );
        assert_eq!(
            like.execute::<BoolArray>(&mut ctx)?
                .to_mask_fill_null_false(&mut ctx)?,
            Mask::from_iter([false, true, false, false])
        );
        assert!(array.execute_scalar(0, &mut ctx)?.is_null());
        assert_eq!(
            array
                .execute_scalar(3, &mut ctx)?
                .as_utf8()
                .value()
                .unwrap()
                .as_str(),
            "xy"
        );
    }
    Ok(())
}
