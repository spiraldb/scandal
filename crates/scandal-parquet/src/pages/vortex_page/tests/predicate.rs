#[allow(
    clippy::expect_used,
    reason = "The shared scan fixture asserts its test snapshot."
)]
#[path = "../../../../../scandal/tests/support/image.rs"]
mod image;

use super::*;
use crate::pages::hybrid_codes::UNPACKED;
use scandal::kernel::RowSet;
use scandal::plan::{AggRequest, Cell, Directory, Emit, Plan};
use scandal::scan::{Query, Wanted};
use scandal::seam::load;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_buffer::ByteBuffer;
use vortex_expr::{Expression, col, gt, lit, not, root};
use vortex_functions::expr::is_null;

#[test]
fn filtered_small_batches_unpack_each_code_once() -> VortexResult<()> {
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
        let present = values.iter().flatten().count();
        assert_eq!(UNPACKED.take(), if dictionary { present } else { 0 });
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

/// One optional INT32 page.
fn plain_page(values: &[Option<i32>]) -> VortexResult<ParquetPageData> {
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
    ParquetPageData::from_page(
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
    )
}

#[test]
fn narrow_nullable_plain_pages_check_selected_values() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    for ty in [PType::I8, PType::U8, PType::I16, PType::U16] {
        let dtype = DType::Primitive(ty, Nullability::Nullable);
        let mut values: Vec<_> = (0..79).map(|i| (i % 5 != 0).then_some(i % 7)).collect();
        for outside in [false, true] {
            if outside {
                values[1] = Some(1 << 20);
            }
            let page = plain_page(&values)?;
            let keep = Mask::from_iter((0..values.len()).map(|i| i != 1 && i % 3 != 0));
            let rows = page.decode(&dtype, 0..values.len(), Some(&keep), &mut ctx)?;
            let kept = values.iter().zip(keep.iter()).filter(|(_, k)| *k);
            assert_eq!(rows.len(), keep.true_count());
            for (i, (expected, _)) in kept.enumerate() {
                assert_eq!(
                    rows.execute_scalar(i, &mut ctx)?
                        .as_primitive()
                        .as_::<i32>(),
                    *expected
                );
            }
            if outside {
                assert!(
                    page.decode(&dtype, 0..values.len(), None, &mut ctx)
                        .is_err()
                );
            }
        }
    }
    Ok(())
}

#[test]
fn a_selected_null_in_a_required_column_is_an_error() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(test_session());
    let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let page = plain_page(&[None, Some(5), Some(6)])?;
    assert!(page.decode(&dtype, 0..3, None, &mut ctx).is_err());
    let keep = Mask::from_iter([false, true, true]);
    let rows = page.decode(&dtype, 0..3, Some(&keep), &mut ctx)?;
    assert_eq!(
        rows.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i32>(),
        &[5, 6]
    );
    Ok(())
}

#[test]
fn grouped_count_keeps_compressed_dictionary_codes_packed() -> VortexResult<()> {
    let session = new_scan_session();
    let key = |i: usize| {
        if i.is_multiple_of(19) {
            17
        } else if i % 128 < 64 {
            0
        } else {
            i % 17
        }
    };
    let values = (0..4096)
        .map(|i| (key(i) != 17).then(|| format!("mobile model {}", key(i))))
        .collect::<Vec<_>>();
    let batch =
        RecordBatch::try_from_iter([("x", Arc::new(StringArray::from(values)) as ArrowArrayRef)])
            .unwrap();
    for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
        let bytes = crate::pages::tests::write_test_parquet(
            &batch,
            Compression::ZSTD(Default::default()),
            version,
            true,
            None,
        )?;
        let cell = crate::open(0, bytes.len() as u64, &session);
        let plan = load(&cell, &session, |s| {
            let start = s.offset as usize;
            Ok(ByteBuffer::from(bytes.slice(start..start + s.len as usize)))
        })?;
        let plan = Arc::clone(plan.as_ref());
        // A table opens its files during the scan, so it may turn out to have deletes.
        let table = Directory::plan(plan.dtype().clone(), vec![cell]);
        let first = Cell::ready(RowSet::from_range(0..3));
        let deletes = Plan::deleting(Arc::clone(&plan), first)?;
        for (plan, deleted) in [(plan, 0), (Arc::new(table), 0), (Arc::new(deletes), 3)] {
            let query = Query {
                rows: None,
                filter: None,
                emit: Emit::grouped_aggregate(
                    vec![col("x").bind(plan.dtype())?],
                    vec![AggRequest::row_count()],
                )?,
                ordered: false,
                wanted: Wanted::All,
            };
            let setup = image::Setup {
                sources: image::one(b"counts"),
                ..Default::default()
            };
            UNPACKED.set(0);
            let out = image::scan(plan, query, &session, setup, |_, r| {
                Ok(ByteBuffer::from(
                    bytes.slice(r.start as usize..r.end as usize),
                ))
            })?;
            assert_eq!(UNPACKED.take() == 0, deleted == 0);
            let mut ctx = session.create_execution_ctx();
            let mut got = [0u64; 18];
            for batch in out.batches {
                let rows = batch.array.execute::<StructArray>(&mut ctx)?;
                for i in 0..rows.len() {
                    let key = rows
                        .unmasked_field(0)
                        .execute_scalar(i, &mut ctx)?
                        .as_utf8()
                        .value()
                        .map_or(17, |s| {
                            s.as_str()
                                .strip_prefix("mobile model ")
                                .unwrap()
                                .parse::<usize>()
                                .unwrap()
                        });
                    got[key] += rows
                        .unmasked_field(1)
                        .execute_scalar(i, &mut ctx)?
                        .as_primitive()
                        .as_opt::<u64>()
                        .unwrap()
                        .unwrap();
                }
            }
            let mut expected = [0u64; 18];
            (deleted..4096).for_each(|i| expected[key(i)] += 1);
            assert_eq!(got, expected);
        }
    }
    Ok(())
}
