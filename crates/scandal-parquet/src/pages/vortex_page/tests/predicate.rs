#[allow(
    clippy::expect_used,
    reason = "The shared scan fixture asserts its test snapshot."
)]
#[path = "../../../../../scandal/tests/support/image.rs"]
mod image;

use super::super::predicate::{CODES, PLAIN};
use super::*;
use crate::pages::hybrid_codes::UNPACKED;
use scandal::plan::Emit;
use scandal::scan::{Query, Wanted};
use scandal::seam::load;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
use vortex_buffer::ByteBuffer;
use vortex_expr::{col, gt, lit, root};
use vortex_functions::between::{Between, BetweenOptions, StrictComparison};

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
        // An all-true domain can prove the predicate before the page lands.
        if domain > 256 {
            assert_eq!(tested, 0);
            assert_eq!(UNPACKED.get(), values.iter().flatten().count());
        } else if bound >= 0 {
            assert_eq!(
                tested,
                values.iter().flatten().count(),
                "dictionary={dictionary}"
            );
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
            if stride == 1 {
                assert_eq!(PLAIN.take(), page.len());
            }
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
