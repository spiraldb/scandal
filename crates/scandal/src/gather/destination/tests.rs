use super::*;
#[cfg(feature = "arrow")]
use crate::kernel::arrow::ScanArrowExt;
#[cfg(feature = "arrow")]
use vortex_array::arrays::{StructArray, VarBinViewArray};
use vortex_array::arrays::{ChunkedArray, DecimalArray, DictArray, FilterArray, PrimitiveArray};
#[cfg(feature = "arrow")]
use vortex_array::dtype::{DType, Nullability};
use vortex_array::dtype::DecimalDType;
use vortex_array::{ExecutionCtx, IntoArray};
#[cfg(feature = "arrow")]
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, ExecuteArrowExt};

#[test]
fn dictionary_selection_requires_the_whole_code_stream() -> VortexResult<()> {
    let ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let codes = PrimitiveArray::from_iter([0u32, 1]).into_array();
    let filter = FilterArray::new(codes, Mask::from_indices(3, [0, 2]));
    let entries = PrimitiveArray::from_iter([3i64, 5]).into_array();
    let array = DictArray::try_new(filter.into_array(), entries)?.into_array();
    assert!(Column(&array, &ctx).native().unwrap().is_err());
    Ok(())
}

#[test]
fn unvisited_rows_cannot_publish_a_short_output() -> VortexResult<()> {
    let rows = Mask::from_indices(4, [1, 3]);
    let mut out = BufferMut::<u32>::empty();
    let mut sink = Destination::new(&mut out, &rows);
    sink.repeat(2, || Some(7))?;
    assert!(sink.finish().is_err());

    let mut out = BufferMut::<u32>::empty();
    let mut sink = Destination::new(&mut out, &rows);
    // An unselected row may hold any code, but a selected one may not.
    sink.append(&[9, 1], |i| (i < 4).then_some(i))?;
    assert!(sink.append(&[0, 9], |i| (i < 4).then_some(i)).is_err());
    Ok(())
}

#[cfg(feature = "arrow")]
#[test]
fn mixed_decimals_match_canonical_output_at_each_width() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let opts = ArrowExportOptions::default();
    for precision in [2, 4, 9, 15, 38] {
        let ty = DecimalDType::new(precision, 2);
        let entries = DecimalArray::from_iter([-17i64, 0, 5], ty).into_array();
        let codes = FilterArray::new(
            PrimitiveArray::from_iter([2u32, 3, 1, 0]).into_array(),
            Mask::from_iter([true, false, true, true]),
        );
        let dict = DictArray::try_new(codes.into_array(), entries.clone())?.into_array();
        let mixed =
            ChunkedArray::try_new([dict, entries.clone()], entries.dtype().clone())?.into_array();
        let actual = StructArray::from_fields(&[("x", mixed)])?.into_array();
        let plain = DecimalArray::from_iter([5i64, 0, -17, -17, 0, 5], ty).into_array();
        let rows = StructArray::from_fields(&[("x", plain)])?.into_array();
        let field = session.arrow().default_arrow_export_field(rows.dtype())?;
        let expected = rows.execute_arrow_with_options(Some(&field), &opts, &mut ctx)?;
        let actual = actual.export_struct(&field, &opts, &mut ctx)?;
        assert_eq!(actual.to_data(), expected.to_data());
    }
    Ok(())
}

#[cfg(feature = "arrow")]
#[test]
fn varbinview_dict_fallback_and_corrupt_oob_code() -> VortexResult<()> {
    let ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let dict_values =
        VarBinViewArray::from_iter_str(["short", "a much longer outlined string value"])
            .into_array();

    // Unselected OOB code (99 at index 1) must succeed via checked fallback.
    let codes_unselected_oob = FilterArray::new(
        PrimitiveArray::from_iter([1u32, 99, 0, 1]).into_array(),
        Mask::from_iter([true, false, true, true]),
    );
    let dict_ok = DictArray::try_new(codes_unselected_oob.into_array(), dict_values.clone())?
        .into_array();
    let (views, buffers) = Column(&dict_ok, &ctx)
        .varbinview()
        .transpose()?
        .ok_or_else(|| vortex_err!("expected varbinview"))?;
    assert_eq!(views.len(), 3);
    assert_eq!(buffers.len(), 1);
    let buf_slices: Vec<&[u8]> = buffers.iter().map(|b| b.as_slice()).collect();
    assert_eq!(
        views[0].bytes(&buf_slices),
        b"a much longer outlined string value"
    );
    assert_eq!(views[1].bytes(&buf_slices), b"short");
    assert_eq!(
        views[2].bytes(&buf_slices),
        b"a much longer outlined string value"
    );

    // Selected OOB code (99 at index 2) must return an error.
    let codes_selected_oob = FilterArray::new(
        PrimitiveArray::from_iter([0u32, 1, 99]).into_array(),
        Mask::from_iter([true, false, true]),
    );
    let dict_err =
        DictArray::try_new(codes_selected_oob.into_array(), dict_values)?.into_array();
    assert!(
        Column(&dict_err, &ctx)
            .varbinview()
            .is_some_and(|r| r.is_err())
    );
    Ok(())
}

#[test]
fn decimal128_widening_from_i64_dict_and_plain() -> VortexResult<()> {
    let ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let ty = DecimalDType::new(18, 2);
    let entries = DecimalArray::from_iter([-100i64, 0, 42], ty).into_array();
    // More codes than entries to exercise the pre-widened dictionary fast path.
    let codes = PrimitiveArray::from_iter([2u32, 0, 1, 2, 2, 0, 1, 0]).into_array();
    let dict = DictArray::try_new(codes, entries.clone())?.into_array();
    let plain = DecimalArray::from_iter([99i64, -7], ty).into_array();
    let mixed = ChunkedArray::try_new([dict, plain], entries.dtype().clone())?.into_array();

    let out = Column(&mixed, &ctx)
        .decimal::<i64, i128>(i128::from)
        .transpose()?
        .ok_or_else(|| vortex_err!("expected decimal"))?;
    assert_eq!(
        out.as_slice(),
        &[42i128, -100, 0, 42, 42, -100, 0, -100, 99, -7]
    );
    Ok(())
}

#[cfg(feature = "arrow")]
#[test]
fn empty_chunked_and_empty_dict_all_false_selection() -> VortexResult<()> {
    let ctx = ExecutionCtx::new(crate::session::new_scan_session());

    // Empty ChunkedArray (0 chunks) for varbinview
    let empty_chunked =
        ChunkedArray::try_new([], DType::Utf8(Nullability::NonNullable))?.into_array();
    let (views, buffers) = Column(&empty_chunked, &ctx)
        .varbinview()
        .transpose()?
        .ok_or_else(|| vortex_err!("expected varbinview"))?;
    assert!(views.is_empty());
    assert!(buffers.is_empty());

    // Empty entries + empty codes with Mask::AllFalse
    let empty_entries = VarBinViewArray::from_iter_str(std::iter::empty::<&str>()).into_array();
    let empty_codes = FilterArray::new(
        PrimitiveArray::from_iter(std::iter::empty::<u32>()).into_array(),
        Mask::AllFalse(0),
    );
    let empty_dict = DictArray::try_new(empty_codes.into_array(), empty_entries)?.into_array();
    let (views, buffers) = Column(&empty_dict, &ctx)
        .varbinview()
        .transpose()?
        .ok_or_else(|| vortex_err!("expected varbinview"))?;
    assert!(views.is_empty());
    assert!(buffers.is_empty());

    // Non-empty codes with Mask::AllFalse must not append unused buffers
    let non_empty_entries =
        VarBinViewArray::from_iter_str(["outlined string that should not be retained"])
            .into_array();
    let skipped_codes = FilterArray::new(
        PrimitiveArray::from_iter([0u32, 0, 0]).into_array(),
        Mask::AllFalse(3),
    );
    let skipped_dict =
        DictArray::try_new(skipped_codes.into_array(), non_empty_entries)?.into_array();
    let (views, buffers) = Column(&skipped_dict, &ctx)
        .varbinview()
        .transpose()?
        .ok_or_else(|| vortex_err!("expected varbinview"))?;
    assert!(views.is_empty());
    assert!(buffers.is_empty());
    Ok(())
}

#[cfg(feature = "arrow")]
#[test]
fn varbinview_filtered_buf_offset_and_shared_dict_dedup() -> VortexResult<()> {
    let ctx = ExecutionCtx::new(crate::session::new_scan_session());

    // First chunk owns buffer 0
    let plain0 = VarBinViewArray::from_iter_str(["buffer zero outlined string"]).into_array();

    // Shared dictionary owns buffer 1; used by two chunks:
    // - dict1: entries.len() (2) < true_count (3) -> pre-remapped branch
    // - dict2: entries.len() (2) >= true_count (1) -> per-row remap / reused buffer branch
    let shared_dict_vals = VarBinViewArray::from_iter_str([
        "shared dict outlined string A",
        "shared dict outlined string B",
    ])
    .into_array();
    let dict1 = DictArray::try_new(
        FilterArray::new(
            PrimitiveArray::from_iter([0u32, 1, 0, 1]).into_array(),
            Mask::from_iter([true, false, true, true]),
        )
        .into_array(),
        shared_dict_vals.clone(),
    )?
    .into_array();
    let dict2 = DictArray::try_new(
        FilterArray::new(
            PrimitiveArray::from_iter([1u32, 0, 1]).into_array(),
            Mask::from_iter([false, true, false]),
        )
        .into_array(),
        shared_dict_vals,
    )?
    .into_array();

    let chunked = ChunkedArray::try_new(
        [plain0, dict1, dict2],
        DType::Utf8(Nullability::NonNullable),
    )?
    .into_array();
    let (views, buffers) = Column(&chunked, &ctx)
        .varbinview()
        .transpose()?
        .ok_or_else(|| vortex_err!("expected varbinview"))?;
    // Shared dictionary buffer must be deduplicated: 2 buffers total, not 3.
    assert_eq!(buffers.len(), 2);
    assert_eq!(views.len(), 5);
    let bufs: Vec<&[u8]> = buffers.iter().map(|b| b.as_slice()).collect();
    assert_eq!(views[0].bytes(&bufs), b"buffer zero outlined string");
    assert_eq!(views[1].bytes(&bufs), b"shared dict outlined string A");
    assert_eq!(views[2].bytes(&bufs), b"shared dict outlined string A");
    assert_eq!(views[3].bytes(&bufs), b"shared dict outlined string B");
    assert_eq!(views[4].bytes(&bufs), b"shared dict outlined string A");
    Ok(())
}

#[test]
fn append_infallible_over_multi_word_mask_with_full_words_and_tail() -> VortexResult<()> {
    // 135 rows: word 0 = all true (64), word 1 = alternating (32), tail = 7 bits (3 true)
    let mut flags = vec![true; 64];
    for i in 0..64 {
        flags.push(i % 2 == 0);
    }
    flags.extend([true, false, true, false, false, false, true]);
    let mask = Mask::from_iter(flags.iter().copied());
    let input: Vec<i32> = (0..135i32).collect();

    let mut out = BufferMut::<i64>::empty();
    let mut sink = Destination::new(&mut out, &mask);
    sink.append_infallible(&input, i64::from)?;
    sink.finish()?;

    let expected: Vec<i64> = input
        .iter()
        .zip(&flags)
        .filter_map(|(&v, &keep)| keep.then_some(i64::from(v)))
        .collect();
    assert_eq!(out.as_slice(), expected.as_slice());
    Ok(())
}
