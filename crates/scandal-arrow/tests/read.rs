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
mod dictionary;
#[path = "../../scandal/tests/support/shards.rs"]
mod shards;

use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::types::Int8Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, DictionaryArray, Float64Array, Int8Array,
    Int32Array, Int64Array, NullArray, RecordBatch, StringArray, StringViewArray, StructArray,
    UInt64Array,
};
use arrow_buffer::NullBuffer;
use arrow_cast::cast;
use arrow_ipc::reader::FileReader;
use arrow_ipc::writer::{DictionaryHandling, FileWriter, IpcWriteOptions};
use arrow_ipc::{CompressionType, root_as_footer, root_as_message};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};
use scandal::audit::Tracking;
use scandal::fields::Path;
use scandal::plan::AggRequest;
use scandal::plan::FieldOrdinal;
use scandal::plan::{Directory, Span};
use scandal::scan::{Config, LinkEstimate, Progress, Query, Scan, Stats, Wanted};
use scandal_arrow::open;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min};
use vortex_array::dtype::DType;
use vortex_array::memory::MemorySessionExt;
use vortex_arrow::{
    ArrowImport, ArrowImportVTable, ArrowSession, ArrowSessionExt, ExecuteArrowExt,
};
use vortex_buffer::BufferAllocatorRef;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{Expression, col, eq, get_item, gt, is_not_null, lit, not};
use vortex_session::VortexSession;
use vortex_session::registry::{CachedId, Id};

fn audit(file: &[u8]) -> RecordBatch {
    let session = VortexSession::empty();
    session.arrow().register_importer(Arc::new(Absolute));
    let cell = open(0, file.len() as u64, session.clone()).unwrap();
    let rows = scandal::audit::file(cell, file, &session).unwrap();
    let array = rows
        .execute_arrow(None, &mut session.create_execution_ctx())
        .unwrap();
    RecordBatch::from(
        array
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .clone(),
    )
}

fn write(batches: &[RecordBatch], compression: Option<CompressionType>) -> Vec<u8> {
    let mut file = Vec::new();
    let options = IpcWriteOptions::default()
        .with_dictionary_handling(DictionaryHandling::Delta)
        .try_with_compression(compression)
        .unwrap();
    let mut writer =
        FileWriter::try_new_with_options(&mut file, &batches[0].schema(), options).unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
    }
    writer.finish().unwrap();
    drop(writer);
    file
}

fn scan(
    file: &[u8],
    schema: &Schema,
    projection: Vec<Path>,
    filter: Option<Expression>,
) -> (Vec<RecordBatch>, Vec<Span>, Stats) {
    drive(file, schema, projection, filter, 0)
}

fn drive(
    file: &[u8],
    schema: &Schema,
    projection: Vec<Path>,
    filter: Option<Expression>,
    tick: u64,
) -> (Vec<RecordBatch>, Vec<Span>, Stats) {
    let now = AtomicU64::new(0);
    let session = VortexSession::empty();
    session.arrow().register_importer(Arc::new(Absolute));
    let dtype = session.arrow().from_arrow_schema(schema).unwrap();
    let filter = filter.map(|expr| expr.bind(&dtype).unwrap());
    let query = Query {
        rows: None,
        filter,
        emit: scandal::fields::Path::project(&dtype, projection).unwrap(),
        ordered: true,
        wanted: Wanted::All,
    };
    let config = Config {
        memory: 1 << 24,
        link: LinkEstimate {
            latency_ns: tick,
            ..LinkEstimate::LOCAL_DISK
        },

        objects: (0..8u8)
            .map(|i| scandal::plan::Object {
                name: vec![i],
                revision: vec![],
            })
            .collect(),
        ..Config::new(session.clone())
    };
    let cell = open(7, file.len() as u64, session.clone()).unwrap();
    let plan = Directory::plan(dtype, vec![cell]);
    let scan = Scan::open(Arc::new(plan), query, config).unwrap();
    let mut worker = scan.worker();
    let clock = || now.fetch_add(tick, Ordering::Relaxed);
    let mut ctx = session.create_execution_ctx();
    let mut out = vec![];
    let mut spans = vec![];
    for _ in 0..10000 {
        let action = worker.step(clock).unwrap();
        if matches!(action, Progress::Continue | Progress::Idle)
            && let Some(read) = scan.next_read(clock())
        {
            let s = read.span();
            assert_eq!(s.object, 7);
            spans.push(s);
            let at = s.offset as usize;
            read.complete(
                clock(),
                Ok(ByteBuffer::copy_from(&file[at..at + s.len as usize])),
            );
            continue;
        }
        match action {
            Progress::Output(batch) => {
                let array = batch.array.execute_arrow(None, &mut ctx).unwrap();
                out.push(RecordBatch::from(
                    array
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .unwrap()
                        .clone(),
                ));
            }
            Progress::Continue => {}
            Progress::Done => return (out, spans, scan.stats()),
            Progress::Idle => panic!("stalled with no reads in flight"),
        }
    }
    panic!("scan did not finish")
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let fields: Vec<_> = columns
        .iter()
        .map(|(name, a)| Field::new(*name, a.data_type().clone(), true))
        .collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns.into_iter().map(|(_, a)| a).collect(),
    )
    .unwrap()
}

fn table(rng: &mut StdRng, n: usize) -> RecordBatch {
    let rate = [0.0, 0.01, 0.5, 0.99, 1.0][rng.random_range(0..5)];
    let ints = Int32Array::from_iter(
        (0..n).map(|_| rng.random_bool(rate).then(|| rng.random_range(-30..30))),
    );
    let strings: Vec<_> = (0..n)
        .map(|_| match rng.random_range(0..5) {
            0 => None,
            1 => Some(String::new()),
            2 => Some("短".to_owned()),
            _ => Some(format!("payload {:016x}", rng.random::<u64>())),
        })
        .collect();
    let flags =
        BooleanArray::from_iter((0..n).map(|_| rng.random_bool(0.7).then(|| rng.random_bool(0.5))));
    let keys =
        Int8Array::from_iter((0..n).map(|_| rng.random_bool(0.8).then(|| rng.random_range(0..3))));
    let dict = DictionaryArray::<Int8Type>::try_new(
        keys,
        Arc::new(StringArray::from(vec![Some("a"), None, Some("other")])),
    )
    .unwrap();
    let nested = StructArray::new(
        vec![
            Field::new("x", DataType::Int32, true),
            Field::new("y", DataType::Boolean, true),
        ]
        .into(),
        vec![Arc::new(ints.clone()), Arc::new(flags.clone())],
        Some(NullBuffer::from_iter((0..n).map(|_| rng.random_bool(0.65)))),
    );
    batch(vec![
        ("i", Arc::new(ints)),
        (
            "s",
            Arc::new(StringArray::from_iter(strings.iter().map(Option::as_deref))),
        ),
        (
            "v",
            Arc::new(StringViewArray::from_iter(
                strings.iter().map(Option::as_deref),
            )),
        ),
        ("b", Arc::new(flags)),
        ("d", Arc::new(dict)),
        ("nested", Arc::new(nested)),
        ("nothing", Arc::new(NullArray::new(n))),
        (
            "u",
            Arc::new(UInt64Array::from_iter_values((0..n).map(|_| rng.random()))),
        ),
        (
            "f",
            Arc::new(Float64Array::from_iter_values((0..n).map(|_| rng.random()))),
        ),
    ])
}

fn path(index: usize) -> Path {
    Path::from(FieldOrdinal(index))
}

shards::tests!(differential, 2000);

fn differential(seeds: std::ops::Range<u64>) {
    for seed in seeds {
        eprintln!("SCANDAL_SEED={seed}");
        let mut rng = StdRng::seed_from_u64(seed);
        let count = if seed % 50 == 0 {
            rng.random_range(32..=64)
        } else {
            rng.random_range(1..=4)
        };
        let long = "z".repeat(rng.random_range(2048..=8192));
        let groups: Vec<_> = (0..count)
            .map(|index| {
                let n = rng.random_range(1..=128);
                let group = table(&mut rng, n);
                let mut fields = group.schema().fields().to_vec();
                let mut columns = group.columns().to_vec();
                let values = StringViewArray::from_iter((0..=index).map(|i| match i {
                    0 => Some(long.clone()),
                    1 => None,
                    _ => Some(format!("dictionary value {i}")),
                }));
                let keys = Int8Array::from_iter((0..n).map(|_| {
                    rng.random_bool(0.9)
                        .then(|| rng.random_range(0..=index as i8))
                }));
                let views = DictionaryArray::<Int8Type>::new(keys, Arc::new(values));
                fields.push(Arc::new(Field::new(
                    "views",
                    views.data_type().clone(),
                    true,
                )));
                columns.push(Arc::new(views));
                fields.push(Arc::new(extension(Field::new(
                    "absolute",
                    DataType::Int32,
                    true,
                ))));
                columns.push(columns[0].clone());
                RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
            })
            .collect();
        let codec = [
            None,
            Some(CompressionType::LZ4_FRAME),
            Some(CompressionType::ZSTD),
        ][seed as usize % 3];
        let file = write(&groups, codec);
        let reader = FileReader::try_new(Cursor::new(&file), None).unwrap();
        let schema = reader.schema();
        // Normalize each batch before concatenation so the oracle never has to
        // unify different dictionaries or dispatch a Vortex importer.
        let decoded: Vec<_> = reader
            .map(|item| {
                let batch = item.unwrap();
                let mut columns = batch.columns().to_vec();
                columns[9] = cast(&columns[9], &DataType::Utf8).unwrap();
                let ints = columns[10].as_any().downcast_ref::<Int32Array>().unwrap();
                let absolute: Int32Array = ints.unary(i32::wrapping_abs);
                columns[10] = Arc::new(absolute);
                let mut fields = schema.fields().to_vec();
                fields[9] = Arc::new(Field::new("views", DataType::Utf8, true));
                RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
            })
            .collect();
        let oracle = concat_batches(&decoded[0].schema(), &decoded).unwrap();
        let audited = audit(&file);
        assert_eq!(audited.num_rows(), oracle.num_rows(), "seed {seed}");
        for (k, actual) in audited.columns().iter().enumerate() {
            let expected = cast(oracle.column(k), actual.data_type()).unwrap();
            assert_eq!(
                actual.as_ref(),
                expected.as_ref(),
                "audit seed {seed} column {k}"
            );
        }
        let i = oracle
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let b = oracle
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let d = cast(oracle.column(4), &DataType::Utf8).unwrap();
        let nested = oracle.column(5);
        let cutoff = rng.random_range(-31..=31);
        let kind = rng.random_range(0..9);
        let expr = match kind {
            0 => Some(gt(col("i"), lit(cutoff))),
            1 => Some(eq(col("b"), lit(true))),
            2 => Some(not(is_not_null(col("i")))),
            3 => Some(is_not_null(col("d"))),
            4 => Some(gt(get_item("x", col("nested")), lit(cutoff))),
            5 => Some(eq(col("s"), lit("短"))),
            6 => Some(gt(col("absolute"), lit(cutoff))),
            7 => Some(is_not_null(col("views"))),
            _ => None,
        };
        let s = oracle
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let keep = BooleanArray::from_iter((0..oracle.num_rows()).map(|r| {
            Some(match kind {
                0 => i.is_valid(r) && i.value(r) > cutoff,
                1 => b.is_valid(r) && b.value(r),
                2 => i.is_null(r),
                3 => d.is_valid(r),
                4 => nested.is_valid(r) && i.is_valid(r) && i.value(r) > cutoff,
                5 => s.is_valid(r) && s.value(r) == "短",
                6 => i.is_valid(r) && i.value(r).abs() > cutoff,
                7 => oracle.column(9).is_valid(r),
                _ => true,
            })
        }));
        let expected = filter_record_batch(&oracle, &keep).unwrap();
        let mut indices: Vec<_> = (0..oracle.num_columns()).collect();
        indices.shuffle(&mut rng);
        indices.truncate(rng.random_range(0..=indices.len()));
        let (out, _, stats) = scan(
            &file,
            &schema,
            indices.iter().copied().map(path).collect(),
            expr,
        );
        assert_eq!(stats.bytes_overlapping, 0, "seed {seed}");
        let mut start = 0;
        for result in out {
            assert_eq!(result.num_columns(), indices.len());
            for (j, &k) in indices.iter().enumerate() {
                let actual = result.column(j);
                let expected = expected.column(k).slice(start, result.num_rows());
                if matches!(k, 1 | 2 | 4 | 9) {
                    assert!(matches!(
                        actual.data_type(),
                        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                    ));
                } else {
                    assert_eq!(
                        expected.data_type(),
                        actual.data_type(),
                        "seed {seed} column {k}"
                    );
                }
                let expected = cast(&expected, actual.data_type()).unwrap();
                assert_eq!(actual.as_ref(), expected.as_ref(), "seed {seed} column {k}");
            }
            start += result.num_rows();
        }
        assert_eq!(start, expected.num_rows(), "seed {seed}");
    }
}

#[test]
fn projection_reads_only_nested_child_and_parent_validity() {
    let mut rng = StdRng::seed_from_u64(99);
    let group = table(&mut rng, 1000);
    for codec in [
        None,
        Some(CompressionType::LZ4_FRAME),
        Some(CompressionType::ZSTD),
    ] {
        let file = write(std::slice::from_ref(&group), codec);
        let end = file.len() - 10;
        let len = u32::from_le_bytes(file[end..end + 4].try_into().unwrap()) as usize;
        let footer = root_as_footer(&file[end - len..end]).unwrap();
        let block = footer.recordBatches().unwrap().get(0);
        let start = block.offset() as usize;
        let body = start + block.metaDataLength() as usize;
        let header = root_as_message(&file[start + 8..body]).unwrap();
        let record = header.header_as_record_batch().unwrap();
        let buffers = record.buffers().unwrap();
        // i, s, v, b and d precede nested. v has a variable number of data buffers.
        let parent = 2 + 3 + 2 + record.variadicBufferCounts().unwrap().get(0) as usize + 2 + 2;
        let wanted = [FieldOrdinal(5), FieldOrdinal(0)];
        let (out, spans, stats) = scan(&file, &group.schema(), vec![Path::from(&wanted[..])], None);
        let rows: usize = out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 1000);
        assert_eq!(stats.bytes_bridged, 0);
        for block in footer
            .dictionaries()
            .unwrap()
            .iter()
            .chain(footer.recordBatches().unwrap().iter())
        {
            let base = block.offset() as u64 + block.metaDataLength() as u64;
            let end = base + block.bodyLength() as u64;
            for span in &spans {
                let lo = span.offset.max(base);
                let hi = (span.offset + span.len as u64).min(end);
                if lo >= hi {
                    continue;
                }
                assert_eq!(base, body as u64, "dictionary body read");
                let covered: u64 = (parent..parent + 3)
                    .map(|i| {
                        let buffer = buffers.get(i);
                        let from = base + buffer.offset() as u64;
                        hi.min(from + buffer.length() as u64)
                            .saturating_sub(lo.max(from))
                    })
                    .sum();
                assert_eq!(covered, hi - lo, "unexpected read {span:?}");
            }
        }
        eprintln!(
            "{codec:?} reads {} bytes {} of {}",
            stats.reads,
            stats.bytes_read,
            file.len()
        );
    }
}

#[test]
fn all_null_filter_skips_payload() {
    let group = batch(vec![
        ("i", Arc::new(Int32Array::new_null(32))),
        ("payload", Arc::new(UInt64Array::from_iter_values(0..32))),
    ]);
    let file = write(std::slice::from_ref(&group), None);
    assert_eq!(audit(&file).num_rows(), group.num_rows());
    let (out, _, stats) = scan(
        &file,
        &group.schema(),
        vec![path(1)],
        Some(is_not_null(col("i"))),
    );
    assert!(out.is_empty());
    assert_eq!(stats.pages_decoded, 0);
}

#[test]
fn nested_projection_propagates_both_parent_masks() {
    let inner = StructArray::new(
        vec![
            Field::new("value", DataType::Int32, false),
            Field::new("optional", DataType::Int32, true),
        ]
        .into(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            Arc::new(Int32Array::from(vec![None, Some(2), Some(3), Some(4)])),
        ],
        Some(NullBuffer::from(vec![true, false, true, true])),
    );
    let outer = StructArray::new(
        vec![Field::new("inner", inner.data_type().clone(), true)].into(),
        vec![Arc::new(inner)],
        Some(NullBuffer::from(vec![true, true, false, true])),
    );
    let group = batch(vec![("outer", Arc::new(outer))]);
    let file = write(std::slice::from_ref(&group), Some(CompressionType::ZSTD));
    assert_eq!(audit(&file).num_rows(), group.num_rows());
    let value = [FieldOrdinal(0), FieldOrdinal(0), FieldOrdinal(0)];
    let (out, _, _) = scan(&file, &group.schema(), vec![Path::from(&value[..])], None);
    let actual = out[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(
        actual,
        &Int32Array::from(vec![Some(1), None, None, Some(4)])
    );
}

#[test]
fn two_columns_exclude_unused_buffer_from_needs() {
    let group = batch(vec![
        ("a", Arc::new(UInt64Array::from_iter_values(0..1024))),
        ("unused", Arc::new(BooleanArray::from(vec![true; 1024]))),
        ("c", Arc::new(UInt64Array::from_iter_values(0..1024))),
    ]);
    let file = write(std::slice::from_ref(&group), None);
    let (_, spans, exact) = scan(&file, &group.schema(), vec![path(0), path(2)], None);
    assert_eq!(exact.bytes_bridged, 0);
    assert_eq!(spans.iter().filter(|s| s.len == 8192).count(), 2);
    let (_, _, disk) = drive(
        &file,
        &group.schema(),
        vec![path(0), path(2)],
        None,
        100_000,
    );
    eprintln!(
        "exact {} disk {} bridged {}",
        exact.bytes_read, disk.bytes_read, disk.bytes_bridged
    );
    // With latency the engine can bridge gaps. The format still names the same bytes.
    assert_eq!(disk.bytes_read - disk.bytes_bridged, exact.bytes_read);
}

#[derive(Debug)]
struct Absolute;
impl ArrowImportVTable for Absolute {
    fn arrow_ext_id(&self) -> Id {
        static NAME: CachedId = CachedId::new("test.absolute");
        *NAME
    }
    fn from_arrow_field(
        &self,
        field: &Field,
        session: &ArrowSession,
    ) -> VortexResult<Option<DType>> {
        session
            .from_arrow_datatype(field.data_type(), field.is_nullable().into())
            .map(Some)
    }
    fn from_arrow_array(
        &self,
        array: ArrayRef,
        field: &Field,
        _: &DType,
        session: &ArrowSession,
    ) -> VortexResult<ArrowImport> {
        let ints = array.as_any().downcast_ref::<Int32Array>().unwrap();
        let absolute: Int32Array = ints.unary(i32::wrapping_abs);
        session
            .from_arrow_array(Arc::new(absolute), field.is_nullable())
            .map(ArrowImport::Imported)
    }
}

fn extension(field: Field) -> Field {
    field.with_metadata(arrow_schema::Metadata::from_iter([(
        "ARROW:extension:name".to_owned(),
        "test.absolute".to_owned(),
    )]))
}

#[test]
fn extension_filter() {
    let schema = Arc::new(Schema::new(vec![extension(Field::new(
        "x",
        DataType::Int32,
        false,
    ))]));
    let group =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![-1]))]).unwrap();
    let (out, _, _) = scan(
        &write(&[group], None),
        &schema,
        vec![path(0)],
        Some(eq(col("x"), lit(1i32))),
    );
    assert_eq!(out.len(), 1);
}

#[test]
fn large_dictionary_selection() {
    let keys = Int8Array::from(vec![0; 2048]);
    let value = "x".repeat(1 << 20);
    let dict =
        DictionaryArray::<Int8Type>::new(keys, Arc::new(StringArray::from(vec![value.as_str()])));
    let group = batch(vec![
        ("d", Arc::new(dict)),
        ("i", Arc::new(Int32Array::from_iter_values(0..2048))),
    ]);
    let (out, _, _) = scan(
        &write(std::slice::from_ref(&group), None),
        &group.schema(),
        vec![path(0)],
        Some(eq(col("i"), lit(1i32))),
    );
    assert_eq!(out[0].num_rows(), 1);
    let actual = cast(out[0].column(0), &DataType::Utf8).unwrap();
    assert_eq!(actual.as_ref(), &StringArray::from(vec![value.as_str()]));
}

#[test]
fn plain_projection() {
    let group = table(&mut StdRng::seed_from_u64(99), 1000);
    let file = write(std::slice::from_ref(&group), None);
    let (_, spans, stats) = scan(&file, &group.schema(), vec![path(7)], None);
    eprintln!(
        "{} reads {} bytes of {} {spans:?}",
        stats.reads,
        stats.bytes_read,
        file.len()
    );
    assert_eq!(stats.reads, 4);
    assert_eq!(
        spans.iter().map(|s| s.len).collect::<Vec<_>>(),
        [10, 688, 640, 8000]
    );
}

#[path = "../../scandal/tests/support/aggregate.rs"]
mod aggregate;
#[path = "../../scandal/tests/support/extremes.rs"]
mod extremes;

#[test]
fn exact_extremes_and_repeated_file() {
    let session = scandal::session::new_scan_session();
    extremes::check(&session, |batch| {
        let file = write(std::slice::from_ref(&batch), None);
        let dtype = session.arrow().from_arrow_schema(&batch.schema()).unwrap();
        let cell = open(0, file.len() as u64, session.clone()).unwrap();
        (Arc::new(Directory::plan(dtype, vec![cell])), file)
    });
}

#[test]
fn exact_dictionary_and_parent_nulls() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let entries = Int32Array::from(vec![Some(-99), Some(7), None, Some(99)]);
    let codes = Int8Array::from(vec![Some(1), Some(2), None, Some(1)]);
    let dict = DictionaryArray::<Int8Type>::new(codes, Arc::new(entries));
    let parent = StructArray::new(
        vec![Field::new("x", DataType::Int32, false)].into(),
        vec![Arc::new(Int32Array::from(vec![2, -100, 9, 100]))],
        Some(NullBuffer::from(vec![true, false, true, false])),
    );
    let batch = batch(vec![("d", Arc::new(dict)), ("s", Arc::new(parent))]);
    let dtype = session.arrow().from_arrow_schema(&batch.schema())?;
    let file = write(&[batch], None);
    let cell = open(0, file.len() as u64, session.clone())?;
    let count = Count.bind(Default::default());
    let mut requests = vec![];
    for expr in [col("d"), get_item("x", col("s"))] {
        for func in [
            count.clone(),
            Min.bind(Default::default()),
            Max.bind(Default::default()),
        ] {
            requests.push(AggRequest::expr(expr.bind(&dtype)?, func));
        }
    }
    let plan = Arc::new(Directory::plan(dtype, vec![cell]));
    let (v, _) = aggregate::reduce(plan, &session, &[file], requests, None, None);
    assert_eq!(
        v,
        [
            2u64.into(),
            7i32.into(),
            7i32.into(),
            2u64.into(),
            2i32.into(),
            9i32.into()
        ]
    );
    Ok(())
}

#[path = "../../scandal/tests/support/shares.rs"]
mod shares;

#[test]
fn shares_match_source() {
    let session = scandal::session::new_scan_session();
    let groups: Vec<_> = (0..3)
        .map(|g| {
            batch(vec![
                (
                    "k",
                    Arc::new(arrow_array::Int64Array::from_iter_values(
                        (g * 3000..(g + 1) * 3000).map(|x| x * 7919 % 9001),
                    )) as ArrayRef,
                ),
                (
                    "s",
                    Arc::new(StringArray::from_iter(
                        (0..3000).map(|x| (x % 5 != 0).then(|| format!("text {}", x % 700))),
                    )),
                ),
            ])
        })
        .collect();
    for compression in [None, Some(CompressionType::ZSTD)] {
        let file = write(&groups, compression);
        let dtype = session
            .arrow()
            .from_arrow_schema(&groups[0].schema())
            .unwrap();
        let plan = || {
            Arc::new(Directory::plan(
                dtype.clone(),
                vec![open(0, file.len() as u64, session.clone()).unwrap()],
            ))
        };
        shares::check(
            plan,
            &shares::file(&file),
            &session,
            "k",
            &[0, 1],
            (0..9000i64).map(|i| {
                (
                    i as u64,
                    vec![
                        (i * 7919 % 9001).into(),
                        (i % 5 != 0)
                            .then(|| format!("text {}", i % 3000 % 700))
                            .into(),
                    ],
                )
            }),
        );
    }
}

#[test]
fn compressed_codes_entries_and_values_use_session_storage() -> VortexResult<()> {
    let n = 4096;
    let entries = Arc::new(Int32Array::from(vec![42; 128]));
    let dict = DictionaryArray::<Int8Type>::new(Int8Array::from(vec![0; n]), entries);
    let group = batch(vec![
        ("d", Arc::new(dict)),
        ("i", Arc::new(Int32Array::from(vec![7; n]))),
    ]);
    for codec in [CompressionType::ZSTD, CompressionType::LZ4_FRAME] {
        let file = write(std::slice::from_ref(&group), Some(codec));
        let tracker = Tracking(Default::default(), usize::MAX);
        let session =
            VortexSession::empty().with_allocator(BufferAllocatorRef::new(tracker.clone()));
        let cell = open(0, file.len() as u64, session.clone())?;
        let rows = scandal::audit::file(cell, &file, &session)?;
        assert_eq!(rows.len(), n);
        assert_eq!(tracker.0.load(Ordering::Relaxed), n + 4 * (n + 128) + 6);
    }
    Ok(())
}

#[test]
fn empty_compressed_batches_keep_their_types() {
    let decimals = Decimal128Array::from(Vec::<i128>::new());
    let group = batch(vec![
        ("i", Arc::new(Int64Array::from(Vec::<i64>::new())) as _),
        ("d", Arc::new(decimals) as _),
        ("s", Arc::new(StringArray::from(Vec::<&str>::new())) as _),
    ]);
    for codec in [CompressionType::ZSTD, CompressionType::LZ4_FRAME] {
        let file = write(std::slice::from_ref(&group), Some(codec));
        let session = scandal::session::new_scan_session();
        let cell = open(0, file.len() as u64, session.clone()).unwrap();
        assert_eq!(
            scandal::audit::file(cell, &file, &session).unwrap().len(),
            0
        );
    }
}
