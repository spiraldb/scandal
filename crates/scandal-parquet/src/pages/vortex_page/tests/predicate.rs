#[allow(
    clippy::expect_used,
    reason = "The shared scan fixture asserts its test snapshot."
)]
#[path = "../../../../../scandal/tests/support/image.rs"]
mod image;

use super::super::{lookup::CODES, predicate::PLAIN};
use super::*;
use crate::pages::hybrid_codes::UNPACKED;
use scandal::plan::Emit;
use scandal::scan::{Query, Wanted};
use scandal::seam::load;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::NativePType;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
use vortex_buffer::ByteBuffer;
use vortex_expr::{Expression, col, gt, lit, not, root};
use vortex_functions::between::{Between, BetweenOptions, StrictComparison};
use vortex_functions::expr::is_null;

#[test]
fn scan_tests_the_page_once_before_projecting_small_batches() -> VortexResult<()> {
    let session = new_scan_session();
    for (dictionary, bound, domain) in [
        (true, 3, 19),
        (false, 3, 19),
        (true, -1i64, 19),
        (true, 255, 509),
    ] {
        let values = (0..4097)
            .map(|i| (bound < 0 || i % 7 != 0).then_some(i % domain))
            .collect::<Vec<Option<i64>>>();
        let input = Arc::new(Int64Array::from(values.clone())) as ArrowArrayRef;
        let batch = RecordBatch::try_from_iter([("x", input)]).unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(dictionary)
            .set_encoding(Encoding::PLAIN)
            .set_compression(Compression::ZSTD(Default::default()))
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = Bytes::from(writer.into_inner().unwrap());
        let cell = crate::open(0, bytes.len() as u64, &session);
        let plan = load(&cell, &session, |s| {
            let start = s.offset as usize;
            Ok(ByteBuffer::from(bytes.slice(start..start + s.len as usize)))
        })?;
        let setup = image::Setup {
            sources: image::one(b"filter"),
            batch: 31,
            ..Default::default()
        };
        let query = Query {
            rows: None,
            filter: Some(gt(col("x"), lit(bound)).bind(plan.dtype())?),
            emit: Emit::Project(root().bind(plan.dtype())?),
            ordered: true,
            wanted: Wanted::All,
        };
        CODES.set(0);
        PLAIN.set(0);
        UNPACKED.set(0);
        let out = image::scan(Arc::clone(&plan), query, &session, setup, |_, r| {
            Ok(ByteBuffer::from(
                bytes.slice(r.start as usize..r.end as usize),
            ))
        })?;
        assert!(out.batches.len() > 1);
        let mut ctx = session.create_execution_ctx();
        let mut got = vec![];
        for batch in out.batches {
            let rows = batch.array.execute::<StructArray>(&mut ctx)?;
            let x = rows
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            got.extend_from_slice(x.as_slice::<i64>());
        }
        assert!(
            got.into_iter()
                .eq(values.iter().flatten().copied().filter(|&v| v > bound))
        );
        assert!(
            UNPACKED.get() <= values.iter().flatten().count(),
            "unpacked {} codes",
            UNPACKED.get()
        );
        let tested = if dictionary {
            CODES.take()
        } else {
            PLAIN.take()
        };
        // Wide packed codes are unpacked before the test.
        if domain > 256 {
            assert_eq!(tested, 0);
            assert_eq!(UNPACKED.get(), values.iter().flatten().count());
        } else {
            let expected = values.iter().flatten().count();
            assert_eq!(tested, expected, "dictionary={dictionary} {bound}");
        }
    }
    Ok(())
}

#[test]
fn selected_dictionary_codes_ignore_holes_and_out_of_range_indices() -> VortexResult<()> {
    let session = new_scan_session();
    initialize_session(&session);
    let mut ctx = session.create_execution_ctx();
    let n = 259usize;
    let values: Vec<_> = (0..n)
        .map(|i| (i % 7 != 3).then_some(i as u32 % 8))
        .collect();
    let valid = BitBuffer::from_iter(values.iter().map(Option::is_some));
    let mut bytes = vec![((n.div_ceil(8) << 1) | 1) as u8];
    bytes.extend_from_slice(valid.inner());
    let levels = bytes.len();
    bytes.extend_from_slice(&bit_packed_codes(
        3,
        &values.iter().flatten().copied().collect::<Vec<_>>(),
    ));
    let column = Arc::new(ColumnDescriptor::new(
        Arc::new(
            Type::primitive_type_builder("x", PhysicalType::INT32)
                .build()
                .unwrap(),
        ),
        1,
        0,
        ColumnPath::from("x"),
    ));
    let data = ParquetPageData::from_page(
        Page::DataPageV2 {
            buf: bytes.into(),
            num_values: n as u32,
            num_rows: n as u32,
            num_nulls: (n - valid.true_count()) as u32,
            encoding: Encoding::RLE_DICTIONARY,
            def_levels_byte_len: levels as u32,
            rep_levels_byte_len: 0,
            is_compressed: false,
            statistics: None,
        },
        &column,
    )?;
    let page = ParquetPage::try_new(data, DType::Primitive(PType::U32, Nullability::Nullable), n)?;
    for range in [0..n, 5..202, 3..4] {
        for stride in [1, 2, 19] {
            let selection = Mask::from_iter((0..range.len()).map(|i| i % stride == 0));
            let codes = page
                .slice(range.clone())?
                .filter(selection)?
                .optimize_ctx(&ctx)?;
            for entries in [vec![true; 5], vec![false, true, false, true, true]] {
                CODES.set(0);
                let a = DictArray::try_new(
                    codes.clone(),
                    BoolArray::from_iter(entries.iter().copied()).into_array(),
                )?
                .into_array()
                .execute::<BoolArray>(&mut ctx)?;
                let selected: Vec<_> = values[range.clone()]
                    .iter()
                    .step_by(stride)
                    .copied()
                    .collect();
                assert_eq!(CODES.take(), selected.iter().flatten().count());
                assert_eq!(
                    a.validity()?.execute_mask(a.len(), &mut ctx)?,
                    Mask::from_iter(selected.iter().map(Option::is_some))
                );
                let expected = selected
                    .iter()
                    .map(|v| v.is_some_and(|i| entries.get(i as usize) == Some(&true)));
                assert_eq!(
                    a.to_mask_fill_null_false(&mut ctx)?,
                    Mask::from_iter(expected)
                );
            }
        }
    }
    Ok(())
}

#[test]
fn plain_predicates_follow_vortex_on_slices_and_selections() -> VortexResult<()> {
    let session = new_scan_session();
    initialize_session(&session);
    let mut ctx = session.create_execution_ctx();
    let values = [
        f64::NEG_INFINITY,
        -f64::NAN,
        -0.0,
        0.0,
        1.0,
        f64::NAN,
        f64::INFINITY,
    ];
    let values: Vec<_> = values.into_iter().cycle().take(139).collect();
    let bytes = values
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect::<Vec<_>>();
    let data = ParquetPageData::new(
        bytes.into(),
        Encoding::PLAIN,
        PhysicalType::DOUBLE,
        -1,
        values.len(),
    );
    let reference = PrimitiveArray::from_iter(values).into_array();
    let page = ParquetPage::try_new(data, reference.dtype().clone(), reference.len())?;
    for stride in [1, 3] {
        let select = Mask::from_iter((0..131).map(|i| i % stride == 0));
        let rows = |a: &ArrayRef| a.slice(3..134)?.filter(select.clone());
        let page = rows(&page)?.optimize_ctx(&ctx)?;
        let reference = rows(&reference)?
            .execute::<PrimitiveArray>(&mut ctx)?
            .into_array();
        let bound = |v: f64| ConstantArray::new(v, page.len()).into_array();
        for order in [
            FloatOrder::TotalOrder,
            FloatOrder::Canonical,
            FloatOrder::ZerosEqual,
            FloatOrder::Ieee754,
        ] {
            let test = |array: ArrayRef, ctx: &mut ExecutionCtx| {
                Compare::try_new(
                    bound(-0.0),
                    array,
                    CompareOperator::Lt,
                    CompareMode::new(order),
                )?
                .into_array()
                .execute::<BoolArray>(ctx)?
                .to_mask_fill_null_false(ctx)
            };
            PLAIN.set(0);
            assert_eq!(
                test(page.clone(), &mut ctx)?,
                test(reference.clone(), &mut ctx)?
            );
            assert_eq!(PLAIN.take(), 131);
        }
        let range = |array: ArrayRef, ctx: &mut ExecutionCtx| {
            Between::try_new(
                array,
                bound(-0.0),
                bound(1.0),
                BetweenOptions {
                    lower_strict: StrictComparison::Strict,
                    upper_strict: StrictComparison::NonStrict,
                },
            )?
            .into_array()
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)
        };
        PLAIN.set(0);
        assert_eq!(range(page.clone(), &mut ctx)?, range(reference, &mut ctx)?);
        if stride == 1 {
            assert_eq!(PLAIN.take(), page.len());
        }
    }
    Ok(())
}

/// All values of `x` that pass the filter.
fn passing(bytes: &Bytes, filter: Option<Expression>) -> VortexResult<Vec<i64>> {
    let session = new_scan_session();
    let read = |start: usize, len: usize| ByteBuffer::from(bytes.slice(start..start + len));
    let cell = crate::open(0, bytes.len() as u64, &session);
    let plan = load(&cell, &session, |s| {
        Ok(read(s.offset as usize, s.len as usize))
    })?;
    let setup = image::Setup {
        sources: image::one(b"damaged"),
        batch: 1024,
        ..Default::default()
    };
    let query = Query {
        rows: None,
        filter: filter.map(|f| f.bind(plan.dtype())).transpose()?,
        emit: Emit::Project(root().bind(plan.dtype())?),
        ordered: true,
        wanted: Wanted::All,
    };
    let out = image::scan(Arc::clone(&plan), query, &session, setup, |_, r| {
        Ok(read(r.start as usize, (r.end - r.start) as usize))
    })?;
    let mut ctx = session.create_execution_ctx();
    let mut got = vec![];
    for batch in out.batches {
        let rows = batch.array.execute::<StructArray>(&mut ctx)?;
        let x = rows
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        got.extend_from_slice(x.as_slice::<i64>());
    }
    Ok(got)
}

/// The writer gives up on the dictionary within the column. Each page
/// serves several batches, and its codes are unpacked once.
#[test]
fn output_of_mixed_pages_unpacks_each_code_once() -> VortexResult<()> {
    let values: Vec<_> = (0..40_000i64).map(|i| i * 7919 % 40_009).collect();
    let input = Arc::new(Int64Array::from(values.clone())) as ArrowArrayRef;
    let batch = RecordBatch::try_from_iter([("x", input)]).unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_page_size_limit(64 << 10)
        .set_data_page_row_count_limit(5_000)
        .set_write_batch_size(1_000)
        .set_statistics_enabled(EnabledStatistics::None)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    for bound in [-1, 20_000, 39_900] {
        UNPACKED.set(0);
        let filter = (bound >= 0).then(|| gt(col("x"), lit(bound)));
        let got = passing(&file, filter)?;
        let want = values.iter().copied().filter(|&v| v > bound);
        assert!(got.into_iter().eq(want));
        let unpacked = UNPACKED.take();
        assert!((1..values.len()).contains(&unpacked), "{unpacked} codes");
        let encoded = 10_000;
        assert!(unpacked <= encoded, "{unpacked} of {encoded} codes");
    }
    Ok(())
}

fn dictionary_file(domain: i64) -> Vec<u8> {
    let values = Int64Array::from_iter((0..4096).map(|i| Some(i % domain)));
    let batch = RecordBatch::try_from_iter([("x", Arc::new(values) as ArrowArrayRef)]).unwrap();
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::None)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

/// A code outside the dictionary fails a test or the query. It is never a
/// value, a null or a panic.
#[test]
fn codes_outside_the_dictionary_have_no_value() -> VortexResult<()> {
    for (domain, width) in [(19, 5), (300, 9)] {
        let mut file = dictionary_file(domain);
        let codes: Vec<_> = (0..8).collect();
        let packed = bit_packed_codes(width, &codes);
        let group = &packed[packed.len() - usize::from(width)..];
        let at = file.windows(group.len()).position(|w| w == group).unwrap();
        let intact = Bytes::from(file.clone());
        file[at..at + group.len()].fill(0xff);
        let damaged = Bytes::from(file);
        assert!(passing(&damaged, None).is_err());
        for (filter, damaged_matches) in [
            (gt(col("x"), lit(-1i64)), 8),
            (gt(col("x"), lit(3i64)), 4),
            (not(is_null(col("x"))), 8),
            (is_null(col("x")), 0),
        ] {
            let intact = passing(&intact, Some(filter.clone()))?;
            if let Ok(rows) = passing(&damaged, Some(filter)) {
                assert!(rows == intact[damaged_matches..]);
            }
        }
    }
    Ok(())
}

#[test]
fn an_empty_dictionary_does_not_make_nulls() -> VortexResult<()> {
    let mut file = dictionary_file(19);
    // The header of a dictionary page, then its number of values.
    let header = [0x4c, 0x15, 2 * 19];
    let at = file.windows(3).position(|w| w == header).unwrap();
    file[at + 2] = 0;
    let file = Bytes::from(file);
    assert!(passing(&file, None).is_err());
    for filter in [is_null(col("x")), gt(col("x"), lit(3i64))] {
        // A test may drop such a row, as no entry matches.
        assert!(passing(&file, Some(filter)).map_or(true, |rows| rows.is_empty()));
    }
    Ok(())
}

/// One optional INT32 page with the given declared type.
fn plain_page(values: &[Option<i32>], dtype: DType) -> VortexResult<ArrayRef> {
    let n = values.len();
    let valid = BitBuffer::from_iter(values.iter().map(Option::is_some));
    let mut bytes = vec![((n.div_ceil(8) << 1) | 1) as u8];
    bytes.extend_from_slice(valid.inner());
    let levels = bytes.len();
    bytes.extend(values.iter().flatten().flat_map(|v| v.to_le_bytes()));
    let node = Type::primitive_type_builder("x", PhysicalType::INT32)
        .build()
        .unwrap();
    let column = ColumnDescriptor::new(Arc::new(node), 1, 0, ColumnPath::from("x"));
    let data = ParquetPageData::from_page(
        Page::DataPageV2 {
            buf: bytes.into(),
            num_values: n as u32,
            num_rows: n as u32,
            num_nulls: (n - valid.true_count()) as u32,
            encoding: Encoding::PLAIN,
            def_levels_byte_len: levels as u32,
            rep_levels_byte_len: 0,
            is_compressed: false,
            statistics: None,
        },
        &Arc::new(column),
    )?;
    ParquetPage::try_new(data, dtype, n)
}

fn equals(
    array: ArrayRef,
    bound: ConstantArray,
    ctx: &mut ExecutionCtx,
) -> VortexResult<BoolArray> {
    Compare::try_new(
        array,
        bound.into_array(),
        CompareOperator::Eq,
        CompareMode::new(FloatOrder::TotalOrder),
    )?
    .into_array()
    .execute(ctx)
}

#[test]
fn narrow_and_nullable_plain_pages_compare_like_their_values() -> VortexResult<()> {
    let session = new_scan_session();
    initialize_session(&session);
    let mut ctx = session.create_execution_ctx();
    macro_rules! check {
        ($t:ty) => {{
            let dtype = DType::Primitive(<$t>::PTYPE, Nullability::Nullable);
            let mut values: Vec<_> = (0..79).map(|i| (i % 5 != 0).then_some(i % 7)).collect();
            for outside in [false, true] {
                if outside {
                    // An unselected value may be outside the declared type.
                    values[1] = Some(1 << 20);
                }
                let page = plain_page(&values, dtype.clone())?;
                let keep = Mask::from_iter((0..values.len()).map(|i| i != 1 && i % 3 != 0));
                let bound = ConstantArray::new(3 as $t, keep.true_count());
                PLAIN.set(0);
                let rows = page.filter(keep.clone())?.optimize_ctx(&ctx)?;
                let got = equals(rows, bound, &mut ctx)?;
                // Values outside the type leave the page to the ordinary decoder.
                let tested = if outside {
                    0
                } else {
                    values.iter().flatten().count()
                };
                assert_eq!(PLAIN.take(), tested);
                let kept = values.iter().zip(keep.iter()).filter(|(_, k)| *k);
                let kept: Vec<_> = kept.map(|(v, _)| *v).collect();
                assert_eq!(
                    got.validity()?.execute_mask(kept.len(), &mut ctx)?,
                    Mask::from_iter(kept.iter().map(Option::is_some))
                );
                assert_eq!(
                    got.to_mask_fill_null_false(&mut ctx)?,
                    Mask::from_iter(kept.iter().map(|v| *v == Some(3)))
                );
                if outside {
                    let whole = ConstantArray::new(3 as $t, values.len());
                    assert!(equals(page, whole, &mut ctx).is_err());
                }
            }
        }};
    }
    check!(i8);
    check!(u8);
    check!(i16);
    check!(u16);
    Ok(())
}

#[test]
fn a_selected_null_in_a_required_column_is_an_error() -> VortexResult<()> {
    let session = new_scan_session();
    initialize_session(&session);
    let mut ctx = session.create_execution_ctx();
    let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let page = plain_page(&[None, Some(5), Some(6)], dtype)?;
    for bound in [Scalar::from(5i32), Scalar::from(Some(5i32))] {
        let bound = |n| ConstantArray::new(bound.clone(), n);
        assert!(equals(page.clone(), bound(3), &mut ctx).is_err());
        let rows = page
            .filter(Mask::from_iter([false, true, true]))?
            .optimize_ctx(&ctx)?;
        let hits = equals(rows, bound(2), &mut ctx)?.to_mask_fill_null_false(&mut ctx)?;
        assert_eq!(hits, Mask::from_iter([true, false]));
    }
    Ok(())
}
