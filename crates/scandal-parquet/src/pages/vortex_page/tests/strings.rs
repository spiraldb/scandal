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
fn plain_slices_validate_selected_strings() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    let bytes = plain_byte_array_bytes(&[b"skip", b"", "é".as_bytes(), &[b'x'; 128], &[0xff]]);
    let mut decode = |bytes, ty: &DType, rows| {
        ParquetPageData::new(bytes, Encoding::PLAIN, PhysicalType::BYTE_ARRAY, 0, 5)
            .decode(ty, rows, None, &mut ctx)
    };
    let text = DType::Utf8(Nullability::Nullable);
    let strings = decode(bytes.clone(), &text, 1..4)?;
    assert!(decode(bytes.clone(), &text, 4..5).is_err());
    let binary = DType::Binary(Nullability::NonNullable);
    let raw = decode(bytes.clone(), &binary, 4..5)?;
    assert!(decode(bytes.slice(..bytes.len() - 1), &binary, 4..5).is_err());
    let strings = strings.execute::<VarBinViewArray>(&mut ctx)?;
    assert_eq!(strings.bytes_at(0).as_slice(), b"");
    assert_eq!(strings.bytes_at(1).as_slice(), "é".as_bytes());
    assert_eq!(strings.bytes_at(2).as_slice(), &[b'x'; 128]);
    assert_eq!(
        raw.execute::<VarBinViewArray>(&mut ctx)?
            .bytes_at(0)
            .as_slice(),
        &[0xff]
    );
    Ok(())
}

#[test]
fn optional_string_slice_starts_on_a_null() -> VortexResult<()> {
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
        let array = data.decode(&ty, 1..5, None, &mut ctx)?;
        assert_eq!(
            array.validity()?.execute_mask(4, &mut ctx)?,
            Mask::from_iter([false, true, false, true])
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
