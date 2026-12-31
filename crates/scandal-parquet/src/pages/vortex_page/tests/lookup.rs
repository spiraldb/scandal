use super::*;
use vortex_array::arrays::{Chunked, ChunkedArray};
use vortex_temporal::datetime::{Date, TimeUnit};

fn code_page(codes: &[u32]) -> VortexResult<ArrayRef> {
    let data = ParquetPageData::new(
        bit_packed_codes(2, codes),
        Encoding::RLE_DICTIONARY,
        PhysicalType::INT32,
        0,
        codes.len(),
    );
    let ty = DType::Primitive(PType::U32, Nullability::NonNullable);
    ParquetPage::try_new(data, ty, codes.len())
}

/// Two pages of codes with a selection in the second.
fn code_column() -> VortexResult<(ArrayRef, Vec<usize>)> {
    let a = [2u32, 0, 1, 2, 1, 0, 2];
    let b: Vec<_> = (0..300).map(|i| i * 7 % 3).collect();
    let rows = Mask::from_iter((0..b.len()).map(|i| i % 64 != 5 && i % 3 != 1));
    let kept = b.iter().enumerate().filter(|(i, _)| rows.value(*i));
    let kept = kept.map(|(_, code)| *code);
    let want = a.into_iter().chain(kept).map(|i| i as usize).collect();
    let pages = [
        code_page(&a)?,
        FilterArray::try_new(code_page(&b)?, rows)?.into_array(),
    ];
    let ty = pages[0].dtype().clone();
    Ok((ChunkedArray::try_new(pages, ty)?.into_array(), want))
}

#[test]
fn lookups_join_selected_pages_in_the_entry_type() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    let (codes, want) = code_column()?;
    assert!(codes.is::<Chunked>());
    let days = Date::new(TimeUnit::Days, Nullability::NonNullable).erased();
    let decimal = DecimalDType::new(9, 2);
    for entries in [
        PrimitiveArray::from_iter([-7i64, 0, 13]).into_array(),
        PrimitiveArray::from_iter([1.5f32, f32::NAN, -0.0]).into_array(),
        DecimalArray::from_iter([-17i32, 0, 5], decimal).into_array(),
        VarBinViewArray::from_iter_str(["", "short", "longer than an inline view"]).into_array(),
        ExtensionArray::try_new(days, PrimitiveArray::from_iter([-7i32, 0, 19]).into_array())?
            .into_array(),
        BoolArray::from_iter([true, false, true]).into_array(),
        // A null entry leaves the lookup to Vortex.
        PrimitiveArray::from_option_iter([Some(3i32), None, Some(4)]).into_array(),
    ] {
        let dict = DictArray::try_new(codes.clone(), entries.clone())?.into_array();
        let out = dict.execute::<Canonical>(&mut ctx)?.into_array();
        assert_eq!(out.dtype(), entries.dtype());
        assert_eq!(out.len(), want.len());
        for (row, &code) in want.iter().enumerate() {
            let expected = entries.execute_scalar(code, &mut ctx)?;
            assert_eq!(out.execute_scalar(row, &mut ctx)?, expected);
        }
    }
    Ok(())
}

#[test]
fn only_a_selected_code_must_name_an_entry() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    let page = code_page(&[0, 3, 1, 3, 0])?;
    let entries = PrimitiveArray::from_iter([5i64, 6]).into_array();
    let dict = |codes| DictArray::try_new(codes, entries.clone()).map(IntoArray::into_array);
    assert!(dict(page.clone())?.execute::<Canonical>(&mut ctx).is_err());
    let rows = Mask::from_indices(5, [0, 2, 4]);
    let codes = FilterArray::try_new(page.clone(), rows)?.into_array();
    let out = dict(codes)?.execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(out.as_slice::<i64>(), [5, 6, 5]);

    // A page that knows its dictionary rejects the code by itself, for
    // consumers that read the codes without the lookup kernel.
    let bound = ParquetPage::bound(&page, 2)?.unwrap();
    assert!(bound.execute::<Canonical>(&mut ctx).is_err());
    assert!(page.execute::<Canonical>(&mut ctx).is_ok());
    Ok(())
}
