#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::clone_on_ref_ptr,
        clippy::expect_used,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Random files and queries against the rows that were written.

#[path = "../../scandal-parquet/tests/common/mod.rs"]
mod common;
#[path = "differential/indexed.rs"]
mod indexed;
#[path = "../../scandal-parquet/tests/common/readers.rs"]
mod readers;
#[path = "differential/serial.rs"]
mod serial;
#[path = "../../scandal/tests/support/shards.rs"]
mod shards;
#[path = "differential/views.rs"]
mod views;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::*;
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use scandal::fields::Path;
use scandal::plan::{AggRequest, FieldOrdinal};
use scandal_vortex::open;
use vortex_array::IntoArray;
use vortex_array::aggregate_fn::fns::{
    all_nan::AllNan, all_non_nan::AllNonNan, all_non_null::AllNonNull, all_null::AllNull, sum::Sum,
    sum_v2::SumV2,
};
use vortex_array::aggregate_fn::{
    AggregateFnRef, AggregateFnVTableExt, EmptyOptions, NumericalAggregateOpts,
};
use vortex_array::arrays::ChunkedArray;
use vortex_array::dtype::Nullability;
use vortex_array::stats::Stat;
use vortex_arrow::ArrowSessionExt;
use vortex_btrblocks::BtrBlocksCompressorBuilder;
use vortex_buffer::ByteBufferMut;
use vortex_error::VortexResult;
use vortex_expr::{Expression, and, col, eq, get_item, gt, is_not_null, lit, lt, or, pack};
use vortex_file::{
    DeserializeStep, Footer, OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder,
    register_default_encodings,
};
use vortex_io::runtime::BlockingRuntime;
use vortex_io::runtime::single::{SingleThreadRuntime, block_on};
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::dict::writer::{DictLayoutOptions, DictStrategy};
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::struct_::StructStrategy;
use vortex_layout::layouts::table::TableStrategy;
use vortex_layout::layouts::zoned::writer::{ZonedLayoutOptions, ZonedStrategy};
use vortex_session::VortexSession;

use crate::common::{
    Rng, arrow, column, comparison, concat, expected, predicate, same_rows, scan, scan_paths, types,
};

fn session() -> VortexSession {
    let session = scandal::session::new_scan_session().with::<RuntimeSession>();
    vortex_layout::initialize(&session);
    register_default_encodings(&session);
    session
}

fn write(rng: &mut Rng, batch: &RecordBatch, session: &VortexSession) -> VortexResult<Bytes> {
    let schema = Field::new("", DataType::Struct(batch.schema().fields().clone()), false);
    let (mut chunks, mut start) = (vec![], 0);
    while start < batch.num_rows() {
        let len = rng
            .pick(&[1, 50, 700, 100_000])
            .min(batch.num_rows() - start);
        chunks.push(session.arrow().from_arrow_array(
            Arc::new(StructArray::from(batch.slice(start, len))),
            &schema,
        )?);
        start += len;
    }
    let dtype = chunks[0].dtype().clone();
    let array = ChunkedArray::try_new(chunks, dtype)?.into_array();
    block_on(|handle| async {
        let session = session.clone().with_handle(handle);
        let mut options = session.write_options().disable_editions();
        // Flat chunks without statistics or dictionaries, or what a writer does by default.
        options = options.with_strategy(if rng.below(6) == 0 {
            let flat = || Arc::new(ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()));
            Arc::new(TableStrategy::new(flat(), flat()))
        } else {
            WriteStrategyBuilder::from_session(&session)
                .with_btrblocks_builder(
                    BtrBlocksCompressorBuilder::from_session(&session).disable_editions(),
                )
                .with_row_block_size(rng.pick(&[13, 256, 2000]))
                .with_data_block_target_bytes(rng.pick(&[None, Some(500), Some(1 << 20)]))
                .with_dict_max_bytes(rng.pick(&[300, 1 << 20]))
                .build()
        });
        options = match rng.below(3) {
            0 => options.with_file_statistics(vec![]),
            1 => options
                .include_nested_statistics()
                .with_file_statistics(vec![
                    AllNull.bind(EmptyOptions),
                    AllNonNull.bind(EmptyOptions),
                    AllNan.bind(EmptyOptions),
                    AllNonNan.bind(EmptyOptions),
                ]),
            _ => options,
        };
        let mut out = ByteBufferMut::empty();
        options.write(&mut out, array.to_array_stream()).await?;
        Ok(Bytes::copy_from_slice(out.freeze().as_slice()))
    })
}

/// Counts what the writer chose, so that the test says what it has covered.
fn layouts(file: &Bytes, session: &VortexSession, seen: &mut BTreeMap<String, usize>) {
    fn visit(layout: &LayoutRef, seen: &mut BTreeMap<String, usize>) {
        *seen.entry(layout.encoding_id().to_string()).or_default() += 1;
        for child in (0..layout.nslots()).filter_map(|slot| layout.slot(slot).unwrap()) {
            visit(&child, seen);
        }
    }
    let bytes = vortex_buffer::ByteBuffer::from(file.clone());
    let mut reader = Footer::deserializer(bytes, session.clone()).with_size(file.len() as u64);
    let DeserializeStep::Done(footer) = reader.deserialize().unwrap() else {
        panic!("the file is whole")
    };
    visit(footer.layout(), seen);
}

shards::tests!(matches_what_was_written, 300);

fn matches_what_was_written(seeds: std::ops::Range<u64>) {
    let session = session();
    let count = seeds.end - seeds.start;
    let (mut skipped, mut away, mut selected, mut seen) = (0, 0, 0, BTreeMap::new());
    let types: Vec<_> = types()
        .into_iter()
        .filter(|dtype| !matches!(dtype, DataType::FixedSizeBinary(_)))
        .collect();
    for seed in seeds {
        eprintln!("SCANDAL_SEED={seed}");
        let mut rng = Rng(seed);
        let rows = rng.pick(&[1, 300, 3000, 6000]);
        let (mut fields, mut columns) = (vec![], vec![]);
        for i in 0..1 + rng.below(4) {
            let (dtype, nullable) = (rng.pick(&types), rng.below(3) > 0);
            columns.push(column(&mut rng, &dtype, rows, nullable));
            fields.push(Field::new(format!("c{i}"), dtype, nullable));
        }
        if rng.below(2) == 0 {
            fields.push(Field::new("nulls", DataType::Float64, true));
            columns.push(Arc::new(Float64Array::new_null(rows)));
            fields.push(Field::new("nans", DataType::Float64, true));
            columns.push(Arc::new(Float64Array::from(vec![f64::NAN; rows])));
        }
        // Columns that do not compress, so that the others do not all come with the footer.
        for i in 0..if rng.below(2) == 0 {
            60_000_usize.div_ceil(rows * 8).min(40)
        } else {
            0
        } {
            let noise: Int64Array = (0..rows).map(|_| Some(rng.next() as i64)).collect();
            columns.push(Arc::new(noise));
            fields.push(Field::new(format!("noise{i}"), DataType::Int64, false));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let file = write(&mut rng, &batch, &session).unwrap();
        common::audit(open, &file, &batch, &session, seed);
        layouts(&file, &session, &mut seen);
        for _ in 0..4 {
            let filter = (rng.below(8) > 0).then(|| predicate(&mut rng, &batch, &session, 2));
            let mut projection: Vec<_> = (0..batch.num_columns())
                .filter(|_| rng.below(3) > 0)
                .collect();
            if projection.is_empty() {
                projection.push(0);
            }
            let context = format!(
                "seed {seed}, filter {filter:?}, projection {projection:?}\n{:?}",
                batch.schema()
            );
            let want = expected(&batch, filter.as_ref(), &projection, &session);
            let (got, stats) = scan(
                &mut rng,
                open,
                &file,
                filter.as_ref(),
                &projection,
                &session,
            )
            .unwrap_or_else(|e| panic!("{e}\n{context}"));
            let got = concat(got, &want, &session);
            assert_eq!(got.len(), want.len(), "{context}");
            assert!(same_rows(&got, &want), "{context}");
            assert_eq!(stats.bytes_overlapping, 0, "{context}");
            selected += usize::from(!want.is_empty() && want.len() < rows);
            skipped += usize::from(stats.pages_decoded == 0 && filter.is_some());
            away += usize::from(stats.bytes_read > 0);
        }
    }
    println!(
        "{count} files: {selected} selective queries, {skipped} that opened no data, {away} that read after the footer; {seen:?}"
    );
}

#[test]
fn a_list_in_a_flat_layout_is_like_any_other_array() {
    let session = session();
    let list = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([
        Some(vec![Some(1)]),
        None,
        Some(vec![]),
    ]);
    let batch = RecordBatch::try_from_iter([("list", Arc::new(list) as ArrayRef)]).unwrap();
    let file = write(&mut Rng(1), &batch, &session).unwrap();
    common::audit(open, &file, &batch, &session, 1);
    let (rows, _) = scan(&mut Rng(0), open, &file, None, &[0], &session).unwrap();
    let want = expected(&batch, None, &[0], &session);
    let got = concat(rows, &want, &session);
    assert_eq!(
        got.as_struct().column(0).as_list::<i32>(),
        want.as_struct().column(0).as_list::<i32>()
    );
}

#[test]
fn ordered_limit_crosses_file_boundaries() {
    let session = session();
    let mut rng = Rng(1);
    let values: ArrayRef = Arc::new(Int32Array::from_iter_values(0..12));
    let batch = RecordBatch::try_from_iter([("x", values)]).unwrap();
    let files = [(0, 2), (2, 3), (5, 7)].map(|(start, len)| {
        let part = batch.slice(start, len);
        let file = write(&mut rng, &part, &session).unwrap();
        common::audit(open, &file, &part, &session, 1);
        file
    });
    let filter = gt(col("x"), lit(2_i32));
    let want = expected(&batch, Some(&filter), &[0], &session).slice(0, 4);
    let (got, _) = common::scan_directory(
        &mut rng,
        open,
        &files,
        Some(&filter),
        &[0],
        Some(4),
        &session,
    )
    .unwrap();
    let got = concat(
        got.into_iter().map(|batch| batch.array).collect(),
        &want,
        &session,
    );
    assert!(same_rows(&got, &want));
}

/// A field somewhere in a table.
struct Node {
    path: Vec<FieldOrdinal>,
    name: String,
    expr: Expression,
    values: ArrayRef,
}

/// Random fields below `above`, and all that are in them.
fn nested(
    rng: &mut Rng,
    types: &[DataType],
    rows: usize,
    depth: usize,
    above: Option<(&[FieldOrdinal], &Expression)>,
    out: &mut Vec<Node>,
) -> StructArray {
    let (mut fields, mut columns) = (vec![], vec![]);
    for i in 0..1 + rng.below(3) {
        let path = [above.map_or(&[][..], |(path, _)| path), &[FieldOrdinal(i)]].concat();
        // Names are unique, because an output may have fields of several structs.
        let name = path
            .iter()
            .map(|step| format!("c{}", step.0))
            .collect::<String>();
        let expr = above.map_or_else(
            || col(name.clone()),
            |(_, above)| get_item(name.clone(), above.clone()),
        );
        let nullable = rng.below(3) > 0;
        let values: ArrayRef = if depth > 0 && rng.below(5) > 1 {
            let inner = nested(rng, types, rows, depth - 1, Some((&path, &expr)), out);
            let (parts, arrays, _) = inner.into_parts();
            // What is below a null is not null itself.
            let nulls = nullable
                .then(|| column(rng, &DataType::Int32, rows, true).logical_nulls())
                .flatten();
            Arc::new(StructArray::new(parts, arrays, nulls))
        } else {
            let dtype = rng.pick(types);
            column(rng, &dtype, rows, nullable)
        };
        fields.push(Field::new(&name, values.data_type().clone(), nullable));
        out.push(Node {
            path,
            name,
            expr,
            values: Arc::clone(&values),
        });
        columns.push(values);
    }
    StructArray::new(fields.into(), columns, None)
}

/// The same query in Vortex's own reader.
fn existing(
    file: &Bytes,
    filter: Option<&Expression>,
    projection: &Expression,
    session: &VortexSession,
) -> VortexResult<Vec<vortex_array::ArrayRef>> {
    let bytes = vortex_buffer::ByteBuffer::from(file.clone());
    let runtime = SingleThreadRuntime::default();
    let file = session
        .clone()
        .with_handle(runtime.handle())
        .open_options()
        .open_buffer(bytes)?;
    let filter = filter.map(|filter| filter.bind(file.dtype())).transpose()?;
    let scan = file
        .scan()?
        .with_some_filter(filter)
        .with_projection(projection.bind(file.dtype())?);
    scan.into_array_iter(&runtime)?.collect()
}

#[test]
fn flat_structs_match_the_existing_reader() -> VortexResult<()> {
    let session = session();
    let batch = nested_stats::batch(true);
    let schema = Field::new("", DataType::Struct(batch.schema().fields().clone()), false);
    let input = session
        .arrow()
        .from_arrow_array(Arc::new(StructArray::from(batch.clone())), &schema)?;
    for root in [true, false] {
        let file = block_on(|handle| async {
            let session = session.clone().with_handle(handle);
            let flat = || Arc::new(FlatLayoutStrategy::default());
            let mut out = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .with_strategy(if root {
                    flat()
                } else {
                    Arc::new(StructStrategy::new(flat(), flat()))
                })
                .write(&mut out, input.clone().to_array_stream())
                .await?;
            VortexResult::Ok(Bytes::copy_from_slice(out.freeze().as_slice()))
        })?;
        let mut seen = BTreeMap::new();
        layouts(&file, &session, &mut seen);
        assert_eq!(seen.get("vortex.flat"), Some(&1), "{seen:?}");
        assert_eq!(seen.len() == 1, root, "{seen:?}");
        common::audit(open, &file, &batch, &session, 0);
        let projection = pack([("s", col("s"))], Nullability::NonNullable);
        let filter = gt(get_item("x", col("s")), lit(4_i64));
        let want = existing(&file, Some(&filter), &projection, &session)?;
        let (got, stats) = scan(&mut Rng(0), open, &file, Some(&filter), &[0], &session)?;
        assert_eq!(stats.bytes_overlapping, 0);
        let form = arrow(want[0].clone(), &session);
        assert!(same_rows(
            &concat(got, &form, &session),
            &concat(want, &form, &session)
        ));
    }
    Ok(())
}

shards::tests!(nested_structs_match_the_existing_reader, 60);

fn nested_structs_match_the_existing_reader(seeds: std::ops::Range<u64>) {
    let session = session();
    let count = seeds.end - seeds.start;
    let (mut selected, mut skipped, mut below, mut seen) = (0, 0, 0, BTreeMap::new());
    let types: Vec<_> = types()
        .into_iter()
        .filter(|dtype| !matches!(dtype, DataType::FixedSizeBinary(_)))
        .collect();
    for seed in seeds {
        eprintln!("SCANDAL_SEED={seed}");
        let mut rng = Rng(seed ^ 0x5E57);
        let (rows, mut nodes) = (rng.pick(&[1, 300, 3000, 6000]), vec![]);
        let batch = RecordBatch::from(nested(&mut rng, &types, rows, 3, None, &mut nodes));
        let file = write(&mut rng, &batch, &session).unwrap();
        let audited = scandal::audit::file(open(0, file.len() as u64, &session), &file, &session)
            .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert_eq!(audited.len(), batch.num_rows(), "seed {seed}");
        layouts(&file, &session, &mut seen);
        let leaves: Vec<_> = nodes
            .iter()
            .filter(|node| !node.values.data_type().is_nested())
            .collect();
        for _ in 0..4 {
            let filter = (0..rng.below(4))
                .map(|_| {
                    let part = |rng: &mut Rng| {
                        let node = if rng.below(6) == 0 {
                            &nodes[rng.below(nodes.len())]
                        } else {
                            rng.pick(&leaves)
                        };
                        if node.values.data_type().is_nested() {
                            return is_not_null(node.expr.clone());
                        }
                        comparison(rng, node.expr.clone(), &node.values, &session)
                    };
                    let one = part(&mut rng);
                    if rng.below(3) == 0 {
                        or(one, part(&mut rng))
                    } else {
                        one
                    }
                })
                .reduce(and);
            let mut wanted: Vec<_> = nodes.iter().filter(|_| rng.below(4) == 0).collect();
            if wanted.is_empty() {
                wanted.push(&nodes[rng.below(nodes.len())]);
            }
            let paths = wanted
                .iter()
                .map(|node| Path::from(&node.path[..]))
                .collect();
            let output = pack(
                wanted
                    .iter()
                    .map(|node| (node.name.clone(), node.expr.clone())),
                Nullability::NonNullable,
            );
            let context = format!(
                "seed {seed}, filter {filter:?}, projection {output:?}\n{:?}",
                batch.schema()
            );
            let (got, stats) = scan_paths(&mut rng, open, &file, filter.as_ref(), paths, &session)
                .unwrap_or_else(|e| panic!("{e}\n{context}"));
            let want = existing(&file, filter.as_ref(), &output, &session)
                .unwrap_or_else(|e| panic!("existing reader: {e}\n{context}"));
            assert_eq!(stats.bytes_overlapping, 0, "{context}");
            let len = |batches: &[vortex_array::ArrayRef]| {
                batches.iter().map(|batch| batch.len()).sum::<usize>()
            };
            assert_eq!(len(&got), len(&want), "{context}");
            if len(&want) > 0 {
                got.iter()
                    .for_each(|batch| assert_eq!(batch.dtype(), want[0].dtype(), "{context}"));
                let form = arrow(want[0].clone(), &session);
                assert!(
                    same_rows(
                        &concat(got, &form, &session),
                        &concat(want.clone(), &form, &session)
                    ),
                    "{context}"
                );
            }
            selected += usize::from(len(&want) > 0 && len(&want) < rows);
            skipped += usize::from(stats.pages_decoded == 0 && filter.is_some());
            below += usize::from(wanted.iter().any(|node| node.path.len() > 1));
        }
    }
    println!(
        "{count} files: {selected} selective queries, {skipped} that opened no data, {below} that return a nested field; {seen:?}"
    );
}

#[test]
fn a_nested_field_reads_only_its_own_bytes() {
    let session = session();
    let mut rng = Rng(3);
    let mut noise = || {
        Arc::new(
            (0..50_000)
                .map(|_| Some(rng.next() as i64))
                .collect::<Int64Array>(),
        ) as ArrayRef
    };
    let fields = ["a", "b", "c"].map(|name| Arc::new(Field::new(name, DataType::Int64, false)));
    let inner = StructArray::new(
        fields.to_vec().into(),
        vec![noise(), noise(), noise()],
        None,
    );
    let last = noise();
    let batch =
        RecordBatch::try_from_iter([("s", Arc::new(inner) as ArrayRef), ("last", last)]).unwrap();
    let file = write(&mut Rng(1), &batch, &session).unwrap();
    common::audit(open, &file, &batch, &session, 1);
    let bytes = |path: &[usize]| {
        let path: Vec<_> = path.iter().map(|step| FieldOrdinal(*step)).collect();
        scan_paths(
            &mut Rng(0),
            open,
            &file,
            None,
            vec![Path::from(&path[..])],
            &session,
        )
        .unwrap()
        .1
        .bytes_read
    };
    let (one, all) = (bytes(&[0, 1]), bytes(&[0]));
    println!("s.b {one} bytes, s {all} bytes, file {}", file.len());
    assert!(
        (400_000..500_000).contains(&one) && all > 2 * one,
        "{one} of {all}"
    );
}

/// Codes and values have the same type here, so nothing but the layout tells them apart.
#[test]
fn a_zone_map_of_codes_says_nothing_about_the_values() {
    let session = session();
    let values: UInt16Array = (0..4096_u16)
        .map(|row| Some([1000, 5, 700, 2000][usize::from(row) * 7 % 4]))
        .collect();
    let batch = RecordBatch::try_from_iter([("a", Arc::new(values) as ArrayRef)]).unwrap();
    let schema = Field::new("", DataType::Struct(batch.schema().fields().clone()), false);
    let array = session
        .arrow()
        .from_arrow_array(Arc::new(StructArray::from(batch.clone())), &schema)
        .unwrap();
    let file = block_on(|handle| async {
        let session = session.clone().with_handle(handle);
        let flat = || ChunkedLayoutStrategy::new(FlatLayoutStrategy::default());
        let codes = ZonedStrategy::new(
            flat(),
            FlatLayoutStrategy::default(),
            ZonedLayoutOptions::default(),
        );
        let probe = Arc::new(
            BtrBlocksCompressorBuilder::from_session(&session)
                .disable_editions()
                .build(),
        );
        let dict = DictStrategy::new(
            codes,
            FlatLayoutStrategy::default(),
            flat(),
            DictLayoutOptions::default(),
            probe,
        );
        let options = session
            .write_options()
            .disable_editions()
            .with_file_statistics(vec![]);
        let options = options.with_strategy(Arc::new(TableStrategy::new(
            Arc::new(flat()),
            Arc::new(dict),
        )));
        let mut out = ByteBufferMut::empty();
        options
            .write(&mut out, array.to_array_stream())
            .await
            .unwrap();
        Bytes::copy_from_slice(out.freeze().as_slice())
    });
    let mut seen = BTreeMap::new();
    layouts(&file, &session, &mut seen);
    assert_eq!(
        scandal::audit::file(open(0, file.len() as u64, &session), &file, &session)
            .unwrap()
            .len(),
        batch.num_rows()
    );
    assert!(
        seen.contains_key("vortex.dict") && seen.contains_key("vortex.zoned"),
        "{seen:?}"
    );
    let (answers, _) = exact::aggregate(open, &file, &session, "a", None, false);
    assert_eq!(answers, [vec![5u16.into(), 2000u16.into(), 4096u64.into()]]);
    for filter in [
        eq(col("a"), lit(1000_u16)),
        lt(col("a"), lit(10_u16)),
        gt(col("a"), lit(3_u16)),
    ] {
        let want = expected(&batch, Some(&filter), &[0], &session);
        let (got, _) = scan(&mut Rng(0), open, &file, Some(&filter), &[0], &session).unwrap();
        assert!(same_rows(&concat(got, &want, &session), &want), "{filter}");
    }
}

#[path = "../../scandal-parquet/tests/common/exact.rs"]
mod exact;

#[test]
fn exact_constant_i32() {
    let session = session();
    exact::constant(open, &session, |_seed, batch| {
        write(&mut Rng(_seed), batch, &session).unwrap()
    });
}

#[test]
fn exact_random_files() {
    let session = session();
    exact::random(open, &session, |_rng, batch| {
        write(_rng, batch, &session).unwrap()
    });
}

#[test]
#[ignore = "requires EXACT_FILE, EXACT_FIELD and EXACT_MID"]
fn exact_reads() {
    exact::measure(open, &session())
}

fn with_statistics(
    batch: &RecordBatch,
    session: &VortexSession,
    sum: Option<AggregateFnRef>,
) -> Bytes {
    let mut stats = [Stat::Min, Stat::Max, Stat::NullCount]
        .map(|s| s.aggregate_fn().unwrap())
        .to_vec();
    if batch.column(0).data_type() == &DataType::Float64 {
        stats.push(Stat::NaNCount.aggregate_fn().unwrap());
    }
    stats.extend(sum);
    write_statistics(batch, session, stats)
}

fn write_statistics(
    batch: &RecordBatch,
    session: &VortexSession,
    stats: Vec<AggregateFnRef>,
) -> Bytes {
    let schema = Field::new("", DataType::Struct(batch.schema().fields().clone()), false);
    let array = session
        .arrow()
        .from_arrow_array(Arc::new(StructArray::from(batch.clone())), &schema)
        .unwrap();
    block_on(|handle| async {
        let session = session.clone().with_handle(handle);
        let options = session
            .write_options()
            .disable_editions()
            .include_nested_statistics()
            .with_file_statistics(stats);
        let mut out = ByteBufferMut::empty();
        options
            .write(&mut out, array.to_array_stream())
            .await
            .unwrap();
        Bytes::copy_from_slice(out.freeze().as_slice())
    })
}

#[test]
fn stored_float_sums_require_reassociation() {
    let session = session();
    let batch = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Float64Array::from(vec![
            Some(1.5),
            None,
            Some(f64::NAN),
            Some(2.0),
        ])) as ArrayRef,
    )])
    .unwrap();
    let skip = NumericalAggregateOpts::skip_nans();
    let include = NumericalAggregateOpts::include_nans();
    for (file, options, avoids_decode) in [
        (
            write_statistics(&batch, &session, vec![SumV2.bind(skip)]),
            skip,
            true,
        ),
        (
            with_statistics(&batch, &session, Some(Sum.bind(skip))),
            include,
            true,
        ),
        (
            with_statistics(&batch, &session, Some(SumV2.bind(include))),
            skip,
            false,
        ),
    ] {
        common::audit(open, &file, &batch, &session, 0);
        let run = |relaxed| {
            let plan = common::load(&mut Rng(9), open, &file, &session).unwrap();
            let mut request =
                AggRequest::top_field(plan.dtype(), FieldOrdinal(0), SumV2.bind(options)).unwrap();
            if relaxed {
                request = request.with_float_reassociation();
            }
            let (values, stats) = aggregate::reduce(
                plan,
                &session,
                std::slice::from_ref(&file),
                vec![request],
                None,
                None,
            );
            (
                values[0].as_primitive().as_::<f64>().unwrap(),
                stats.pages_decoded,
            )
        };
        let (strict, pages) = run(false);
        assert!(pages > 0);
        let (relaxed, pages) = run(true);
        assert_eq!(pages == 0, avoids_decode);
        if options.skip_nans {
            assert_eq!(strict, 3.5);
            assert_eq!(relaxed, strict);
        } else {
            assert!(strict.is_nan() && relaxed.is_nan());
        }
    }
}

#[test]
fn exact_stored_sums_and_overflow() -> VortexResult<()> {
    let session = session();
    for (a, b, overflow) in [(7i64, -7i64, false), (i64::MAX, 1, true)] {
        let batch = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from(vec![Some(a), None, Some(b)])) as ArrayRef,
        )])
        .unwrap();
        for sum in [
            Sum.bind(Default::default()),
            Sum.bind(NumericalAggregateOpts::include_nans()),
            SumV2.bind(Default::default()),
        ] {
            let file = with_statistics(&batch, &session, Some(sum));
            let (answers, stats) = exact::aggregate(open, &file, &session, "x", None, true);
            assert_eq!(
                answers[0][3]
                    .as_decimal()
                    .decimal_value()
                    .unwrap()
                    .cast::<i128>(),
                Some(i128::from(a) + i128::from(b))
            );
            assert_eq!(stats.pages_decoded > 0, overflow);
        }
    }
    Ok(())
}

#[path = "../../scandal/tests/support/aggregate.rs"]
mod aggregate;
#[path = "../../scandal/tests/support/extremes.rs"]
mod extremes;

#[test]
fn exact_extremes_and_repeated_file() {
    let session = session();
    extremes::check(&session, |batch| {
        let sum = matches!(
            batch.column(0).data_type(),
            DataType::Int32 | DataType::Int64 | DataType::UInt64 | DataType::Decimal128(..)
        )
        .then(|| SumV2.bind(Default::default()));
        let file = with_statistics(&batch, &session, sum);
        let plan = common::load(&mut Rng(9), open, &file, &session).unwrap();
        (plan, file.to_vec())
    });
}

#[path = "../../scandal-parquet/tests/common/nested_stats.rs"]
mod nested_stats;

#[test]
fn footer_requires_valid_ancestors_for_leaf_statistics() {
    let session = session();
    for nullable in [false, true] {
        let file = with_statistics(&nested_stats::batch(nullable), &session, None);
        nested_stats::check(open, file, &session, nullable, !nullable);
    }
}
