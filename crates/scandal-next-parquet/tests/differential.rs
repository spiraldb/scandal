//! Random files and queries against parquet-rs.

use std::any::Any;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::*;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use scandal::compile::apply_bound_rebound;
use scandal::plan::FieldOrdinal;
use scandal_next::condition::Conditions;
use scandal_next::plan::{AnyCell, Input, Inputs, Need, Plan, Span, Step};
use scandal_next::scan::{Config, LinkEstimate, Lookahead, Progress, Query, Scan, Stats};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, StructArray as VortexStruct};
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{Expression, and, col, eq, gt, gt_eq, is_not_null, lit, not, lt, lt_eq, not_eq, or};
use vortex_session::VortexSession;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn pick<T: Clone>(&mut self, of: &[T]) -> T {
        of[self.below(of.len())].clone()
    }
}

fn types() -> Vec<DataType> {
    use DataType::*;
    vec![
        Int32,
        Int64,
        Int8,
        UInt16,
        UInt64,
        Float32,
        Float64,
        Boolean,
        Utf8,
        Binary,
        FixedSizeBinary(5),
        Date32,
        Timestamp(TimeUnit::Microsecond, None),
        Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        Decimal128(7, 2),
        Decimal128(15, 2),
        Decimal128(30, 5),
    ]
}

/// Values that rise with the row, so that pages differ, or that do not.
fn column(rng: &mut Rng, dtype: &DataType, rows: usize, nullable: bool) -> ArrayRef {
    let nulls = if nullable { rng.pick(&[0, 1, 50, 97, 100]) } else { 0 };
    let (sorted, distinct) = (rng.below(2) == 0, rng.pick(&[1_i64, 5, 100, 100_000]));
    let ints: Int64Array = (0..rows)
        .map(|row| {
            let noise = (rng.next() % distinct as u64) as i64;
            let value = if sorted { row as i64 / 10 + noise % 3 } else { noise };
            (rng.below(100) >= nulls).then_some(value)
        })
        .collect();
    match dtype {
        DataType::Float32 | DataType::Float64 => {
            let odd = rng.below(2) == 0;
            let floats: Float64Array = ints
                .iter()
                .map(|v| {
                    v.map(|v| match rng.below(if odd { 40 } else { 1 }) {
                        1 => f64::NAN,
                        2 => -0.0,
                        3 => f64::NEG_INFINITY,
                        _ => v as f64 * 0.5 - 7.0,
                    })
                })
                .collect();
            arrow_cast::cast(&floats, dtype).unwrap()
        }
        DataType::Boolean => Arc::new(ints.iter().map(|v| v.map(|v| v % 3 == 0)).collect::<BooleanArray>()),
        DataType::Utf8 | DataType::Binary => {
            // Some are too long for a statistic or a string view.
            let text = |v: i64| format!("{}{v:06}", if v % 7 == 0 { "é".repeat(60) } else { String::new() });
            let strings: StringArray = ints.iter().map(|v| v.map(text)).collect();
            arrow_cast::cast(&strings, dtype).unwrap()
        }
        DataType::FixedSizeBinary(5) => {
            let bytes = ints.iter().map(|v| v.map(|v| format!("{:05}", v % 100_000).into_bytes()));
            Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(bytes, 5).unwrap())
        }
        DataType::Decimal128(precision, scale) => {
            let values: Decimal128Array = ints.iter().map(|v| v.map(|v| i128::from(v % 90_000) - 40)).collect();
            Arc::new(values.with_precision_and_scale(*precision, *scale).unwrap())
        }
        DataType::Int8 => arrow_cast::cast(&ints.iter().map(|v| v.map(|v| v % 100 - 50)).collect::<Int64Array>(), dtype).unwrap(),
        DataType::UInt16 => arrow_cast::cast(&ints.iter().map(|v| v.map(|v| v % 60_000)).collect::<Int64Array>(), dtype).unwrap(),
        DataType::Date32 => {
            arrow_cast::cast(&arrow_cast::cast(&ints, &DataType::Int32).unwrap(), dtype).unwrap()
        }
        _ => arrow_cast::cast(&ints, dtype).unwrap(),
    }
}

fn write(rng: &mut Rng, batch: &RecordBatch) -> (Bytes, String) {
    let mut properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rng.pick(&[97, 1000, 5000])))
        .set_data_page_row_count_limit(rng.pick(&[13, 200, 1500]))
        .set_write_batch_size(rng.pick(&[7, 64]))
        .set_dictionary_page_size_limit(rng.pick(&[40, 2000, 1 << 20]))
        .set_dictionary_enabled(rng.below(4) > 0)
        .set_statistics_truncate_length(rng.pick(&[None, Some(9)]))
        .set_column_index_truncate_length(rng.pick(&[None, Some(9)]))
        .set_compression(rng.pick(&[
            Compression::UNCOMPRESSED,
            Compression::SNAPPY,
            Compression::ZSTD(ZstdLevel::try_new(1).unwrap()),
        ]))
        .set_writer_version(rng.pick(&[WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0]))
        .set_statistics_enabled(rng.pick(&[EnabledStatistics::None, EnabledStatistics::Chunk, EnabledStatistics::Page, EnabledStatistics::Page]))
        .set_offset_index_disabled(rng.below(3) == 0);
    for field in batch.schema().fields() {
        let encoding = match field.data_type() {
            DataType::Int32 | DataType::Int64 => Encoding::DELTA_BINARY_PACKED,
            DataType::Utf8 => rng.pick(&[Encoding::DELTA_BYTE_ARRAY, Encoding::DELTA_LENGTH_BYTE_ARRAY]),
            DataType::Float64 => Encoding::BYTE_STREAM_SPLIT,
            _ => continue,
        };
        if rng.below(6) == 0 {
            let path = ColumnPath::from(field.name().as_str());
            properties = properties.set_column_dictionary_enabled(path.clone(), false).set_column_encoding(path, encoding);
        }
    }
    let properties = properties.build();
    let label = format!("{properties:?}");
    let mut out = vec![];
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(properties)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    (out.into(), label)
}

/// Vortex has no fixed-size binary type.
fn plain(batch: &RecordBatch) -> RecordBatch {
    let convert = |(field, column): (&Arc<Field>, &ArrayRef)| match field.data_type() {
        DataType::FixedSizeBinary(_) => {
            let binary = arrow_cast::cast(column, &DataType::Binary).unwrap();
            (Arc::new(Field::new(field.name(), DataType::Binary, field.is_nullable())), binary)
        }
        _ => (Arc::clone(field), Arc::clone(column)),
    };
    let (fields, columns): (Vec<_>, Vec<_>) = batch.schema().fields().iter().zip(batch.columns()).map(convert).unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

fn predicate(rng: &mut Rng, batch: &RecordBatch, session: &VortexSession, depth: usize) -> Expression {
    if depth > 0 && rng.below(3) > 0 {
        let sides = (predicate(rng, batch, session, depth - 1), predicate(rng, batch, session, depth - 1));
        return if rng.below(3) == 0 { or(sides.0, sides.1) } else { and(sides.0, sides.1) };
    }
    let field = rng.below(batch.num_columns());
    let name = batch.schema().field(field).name().clone();
    match rng.below(12) {
        0 => return not(is_not_null(col(name))),
        1 => return is_not_null(col(name)),
        _ => {}
    }
    let schema = batch.schema();
    let field_type = Field::new("", schema.field(field).data_type().clone(), true);
    let array = session.arrow().from_arrow_array(Arc::clone(batch.column(field)), &field_type).unwrap();
    let mut ctx = session.create_execution_ctx();
    let values: Vec<_> = (0..20)
        .map(|_| array.execute_scalar(rng.below(array.len()), &mut ctx).unwrap())
        .filter(|value| !value.is_null())
        .collect();
    let Some(value) = values.first() else { return is_not_null(col(name)) };
    let compare = rng.pick(&[eq as fn(_, _) -> _, not_eq, lt, lt_eq, gt, gt_eq]);
    compare(col(name), lit(value.clone()))
}

fn slice(file: &Bytes, span: Span) -> ByteBuffer {
    ByteBuffer::from(file.slice(span.offset as usize..span.offset as usize + span.len as usize))
}

fn resolve(cell: &dyn AnyCell, file: &Bytes) -> VortexResult<Arc<dyn Any + Send + Sync>> {
    let (mut inputs, mut needs) = (vec![], cell.inputs().to_vec());
    loop {
        for need in &needs {
            inputs.push(match need {
                Need::Bytes(span) => Input::Bytes(slice(file, *span)),
                Need::Value(cell) => Input::Value(resolve(cell.as_ref(), file)?),
            });
        }
        match cell.parse(&Inputs(&inputs))? {
            Step::Ready(value, _) => return Ok(value),
            Step::More(more) => needs = more,
        }
    }
}

fn open(file: &Bytes, session: &VortexSession) -> VortexResult<Arc<Plan>> {
    let cell = scandal_next_parquet::open(0, file.len() as u64, session);
    let plan = resolve(cell.erase().as_ref(), file)?;
    Ok(Arc::clone(plan.downcast_ref::<Arc<Plan>>().unwrap()))
}

fn scan(rng: &mut Rng, file: &Bytes, filter: Option<&Expression>, projection: &[usize], session: &VortexSession) -> VortexResult<(Vec<vortex_array::ArrayRef>, Stats)> {
    let plan = open(file, session)?;
    let filter = filter.map(|filter| filter.bind(&plan.dtype)).transpose()?;
    let query = Query {
        conditions: Arc::new(Conditions::compile(&plan.dtype, filter.as_ref(), session)?),
        projection: projection.iter().map(|&field| FieldOrdinal(field)).collect(),
        ordered: true,
        limit: None,
    };
    let lookahead = rng.pick(&[Lookahead::Adaptive, Lookahead::Fixed(0), Lookahead::Fixed(1 << 20)]);
    let config = Config { workers: 2, memory: 1 << 24, lookahead, clock: Arc::new(|| 0), link: LinkEstimate::LOCAL_DISK };
    let scan = Scan::open(plan, query, config)?;
    let mut ctx = session.create_execution_ctx();
    let (mut batches, mut flying) = (vec![], vec![]);
    loop {
        let mut idle = false;
        match scan.step(&mut ctx)? {
            Progress::Batch(batch) => batches.push(batch.array),
            Progress::Continue => {}
            Progress::Idle => idle = true,
            Progress::Done => return Ok((batches, scan.stats())),
        }
        flying.extend(scan.take_reads(8));
        if idle {
            assert!(!flying.is_empty(), "idle with nothing in flight");
        }
        while !flying.is_empty() && (idle || rng.below(3) == 0) {
            let read = flying.swap_remove(rng.below(flying.len()));
            scan.complete(read.id, Ok(slice(file, read.span)));
            idle = false;
        }
    }
}

fn arrow(array: vortex_array::ArrayRef, session: &VortexSession) -> ArrayRef {
    let schema = session.arrow().to_arrow_schema(array.dtype()).unwrap();
    let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
    array.execute_arrow(Some(&target), &mut session.create_execution_ctx()).unwrap()
}

#[test]
fn matches_parquet_rs() {
    let env = |name: &str, or: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(or);
    let session = scandal::session::new_scan_session();
    let (first, count) = (env("SCANDAL_SEED", 0), env("SCANDAL_CASE_COUNT", 300));
    let (mut skipped, mut refined, mut selected, mut fallback) = (0, 0, 0, 0);
    for seed in first..first + count {
        let mut rng = Rng(seed);
        let rows = rng.pick(&[1, 300, 3000, 6000]);
        let mut fields = vec![];
        let mut columns = vec![];
        for i in 0..1 + rng.below(4) {
            let (dtype, nullable) = (rng.pick(&types()), rng.below(3) > 0);
            columns.push(column(&mut rng, &dtype, rows, nullable));
            fields.push(Field::new(format!("c{i}"), dtype, nullable));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let (file, label) = write(&mut rng, &batch);
        let batch = plain(&batch);
        for _ in 0..4 {
            let filter = (rng.below(8) > 0).then(|| predicate(&mut rng, &batch, &session, 2));
            let mut projection: Vec<_> = (0..batch.num_columns()).filter(|_| rng.below(3) > 0).collect();
            if projection.is_empty() {
                projection.push(0);
            }
            let context = format!("seed {seed}, filter {filter:?}, projection {projection:?}\n{:?}\n{label}", batch.schema());

            let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap();
            let groups = reader.metadata().num_row_groups();
            let reader = reader.with_batch_size(rows).build().unwrap();
            let whole = plain(&reader.map(Result::unwrap).next().unwrap());
            let target = Field::new("", DataType::Struct(whole.schema().fields().clone()), false);
            let mut ctx = session.create_execution_ctx();
            let whole = session.arrow().from_arrow_array(Arc::new(StructArray::from(whole)), &target).unwrap();
            let names: Vec<_> = projection.iter().map(|&c| whole.dtype().as_struct_fields().names()[c].clone()).collect();
            let mut want = whole.clone().execute::<VortexStruct>(&mut ctx).unwrap().project(&names).unwrap().into_array();
            if let Some(filter) = &filter {
                let keep = apply_bound_rebound(whole.clone(), &filter.bind(whole.dtype()).unwrap()).unwrap();
                let keep = keep.execute::<BoolArray>(&mut ctx).unwrap().to_mask_fill_null_false(&mut ctx).unwrap();
                want = want.filter(keep).unwrap();
            }
            let want = arrow(want, &session);

            let (got, stats) = scan(&mut rng, &file, filter.as_ref(), &projection, &session).unwrap_or_else(|e| panic!("{e}\n{context}"));
            let got: Vec<_> = got.into_iter().map(|batch| arrow(batch, &session)).collect();
            let got: Vec<_> = got.iter().map(|batch| batch.as_ref()).collect();
            let got = if got.is_empty() { want.slice(0, 0) } else { arrow_select::concat::concat(&got).unwrap() };
            assert_eq!(got.len(), want.len(), "{context}");
            assert!(same_rows(&got, &want), "{context}");
            selected += usize::from(want.len() > 0 && want.len() < rows);
            skipped += usize::from(stats.bytes_read == 0 && filter.is_some());
            refined += usize::from(stats.leaves_opened as usize > batch.num_columns() * groups);
            assert_eq!(stats.bytes_overlapping, 0, "{context}");
            fallback += usize::from(label.contains("DELTA") || label.contains("STREAM_SPLIT"));
        }
    }
    println!("{count} files: {selected} selective queries, {skipped} answered from the footer, {refined} by page, {fallback} with other encodings");
}

#[test]
fn a_nested_column_fails_only_when_read() {
    let session = scandal::session::new_scan_session();
    let list = ListArray::from_iter_primitive::<types::Int32Type, _, _>([Some(vec![Some(1)]), None, Some(vec![])]);
    let flat = Int32Array::from(vec![1, 2, 3]);
    let batch = RecordBatch::try_from_iter([("flat", Arc::new(flat) as ArrayRef), ("list", Arc::new(list) as ArrayRef)]).unwrap();
    let mut file = vec![];
    let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let file = Bytes::from(file);
    let filter = gt(col("flat"), lit(1_i32));
    let (rows, _) = scan(&mut Rng(0), &file, Some(&filter), &[0], &session).unwrap();
    assert_eq!(rows.iter().map(|batch| batch.len()).sum::<usize>(), 2);
    let error = scan(&mut Rng(0), &file, None, &[1], &session).unwrap_err().to_string();
    assert!(error.contains("column list is nested, which is not supported"), "{error}");
}

/// Unlike `==`, NaN equals itself and the zeros differ.
fn same_rows(a: &ArrayRef, b: &ArrayRef) -> bool {
    let rows = |array: &ArrayRef| {
        let columns = array.as_struct().columns().to_vec();
        let fields = columns.iter().map(|c| arrow_row::SortField::new(c.data_type().clone())).collect();
        arrow_row::RowConverter::new(fields).unwrap().convert_columns(&columns).unwrap()
    };
    rows(a).iter().eq(rows(b).iter())
}
