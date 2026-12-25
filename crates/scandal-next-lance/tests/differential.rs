//! Random files and queries against the rows that were written.

#[path = "../../scandal-next-parquet/tests/common/mod.rs"]
mod common;
mod support;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::*;
use arrow_schema::{DataType, Field, Schema};
use lance_file::version::ConcreteFileVersion;
use scandal_next_lance::open;
use vortex_expr::{col, gt, lit};
use vortex_session::VortexSession;

use crate::common::{Rng, column, concat, expected, predicate, same_rows, scan, types};
use crate::support::{Options, layouts, write};

fn session() -> VortexSession { scandal::session::new_scan_session() }

fn settings(rng: &mut Rng) -> HashMap<String, String> {
    let mut settings = HashMap::new();
    for (key, values) in [
        ("structural-encoding", &["", "", "miniblock", "fullzip"][..]),
        ("compression", &["", "", "none", "zstd", "lz4", "fsst"]),
        ("dict-divisor", &["", "2", "100000"]),
    ] {
        let value = rng.pick(values);
        if !value.is_empty() {
            settings.insert(format!("lance-encoding:{key}"), value.to_string());
        }
    }
    settings
}

#[test]
fn matches_what_was_written() {
    let env = |name: &str, or: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(or);
    let session = session();
    let (first, count) = (env("SCANDAL_SEED", 0), env("SCANDAL_CASE_COUNT", 300));
    let (mut skipped, mut away, mut selected, mut seen) = (0, 0, 0, BTreeMap::new());
    // Vortex has no array for the type.
    let types: Vec<_> = types().into_iter().filter(|dtype| !matches!(dtype, DataType::FixedSizeBinary(_))).collect();
    for seed in first..first + count {
        let mut rng = Rng(seed);
        let rows = rng.pick(&[1, 300, 5000, 20_000]);
        let (mut fields, mut columns) = (vec![], vec![]);
        for i in 0..1 + rng.below(4) {
            let (dtype, nullable) = (rng.pick(&types), rng.below(3) > 0);
            columns.push(column(&mut rng, &dtype, rows, nullable));
            fields.push(Field::new(format!("c{i}"), dtype, nullable));
        }
        // Values that are large enough to be stored one by one.
        if rng.below(3) == 0 {
            let (size, nulls) = (rng.pick(&[300, 2000]), rng.pick(&[0, 30, 95]));
            let texts = (0..rows.min(5000)).map(|_| (rng.below(100) >= nulls).then(|| format!("{:x}", rng.next()).repeat(1 + rng.below(size / 16))));
            let mut texts: Vec<_> = texts.collect();
            texts.resize(rows, Some("the same ".repeat(30)));
            let texts: ArrayRef = Arc::new(StringArray::from(texts));
            let dtype = rng.pick(&[DataType::Utf8, DataType::LargeUtf8, DataType::Binary]);
            fields.push(Field::new("body", dtype.clone(), true));
            columns.push(arrow_cast::cast(&texts, &dtype).unwrap());
        }
        if rng.below(2) == 0 {
            // So that the others do not all come with the footer.
            let noise: Int64Array = (0..rows).map(|_| Some(rng.next() as i64)).collect();
            columns.push(Arc::new(noise));
            fields.push(Field::new("noise", DataType::Int64, false));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let options = Options {
            version: rng.pick(&[ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2]),
            rows: rng.pick(&[100, 1000, 100_000]),
            page: rng.pick(&[2000, 60_000, 8 << 20]),
            settings: (0..batch.num_columns()).map(|_| settings(&mut rng)).collect(),
        };
        let file = write(&batch, &options);
        layouts(&file, &mut seen);
        for _ in 0..4 {
            let filter = (rng.below(8) > 0).then(|| predicate(&mut rng, &batch, &session, 2));
            let mut projection: Vec<_> = (0..batch.num_columns()).filter(|_| rng.below(3) > 0).collect();
            if projection.is_empty() {
                projection.push(0);
            }
            let mut kinds = BTreeMap::new();
            layouts(&file, &mut kinds);
            let context = format!("seed {seed}, {rows} rows, {kinds:?}, {:?}, version {}, filter {filter:?}, projection {projection:?}\n{:?}", options.settings, options.version, batch.schema());
            let want = expected(&batch, filter.as_ref(), &projection, &session);
            let (got, stats) = scan(&mut rng, open, &file, filter.as_ref(), &projection, &session).unwrap_or_else(|e| panic!("{e}\n{context}"));
            let got = concat(got, &want, &session);
            assert_eq!(got.len(), want.len(), "{context}");
            assert!(same_rows(&got, &want), "{context}");
            assert_eq!(stats.bytes_overlapping, 0, "{context}");
            selected += usize::from(want.len() > 0 && want.len() < rows);
            skipped += usize::from(stats.leaves_opened == 0 && filter.is_some());
            away += usize::from(stats.bytes_read > 0);
        }
    }
    println!("{count} files: {selected} selective queries, {skipped} that opened no data, {away} that read after the footer; {seen:#?}");
}

#[test]
fn vectors() {
    let session = session();
    let mut rng = Rng(3);
    for (size, nulls) in [(2, 0), (2, 30), (200, 0), (200, 30)] {
        let rows: Vec<_> = (0..3000).map(|_| (rng.below(100) >= nulls).then(|| (0..size).map(|_| Some(rng.below(1000) as f32)).collect::<Vec<_>>())).collect();
        let vectors: ArrayRef = Arc::new(FixedSizeListArray::from_iter_primitive::<arrow_array::types::Float32Type, _, _>(rows, size));
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..3000));
        let batch = RecordBatch::try_from_iter_with_nullable([("id", ids, false), ("vector", vectors, true)]).unwrap();
        for version in [ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2] {
            let file = write(&batch, &Options { version, rows: 1000, page: 8 << 20, settings: vec![] });
            for filter in [None, Some(gt(col("id"), lit(2_500_i64))), Some(vortex_expr::eq(col("id"), lit(1234_i64)))] {
                let want = expected(&batch, filter.as_ref(), &[1], &session);
                let (got, _) = scan(&mut rng, open, &file, filter.as_ref(), &[1], &session).unwrap();
                let got = concat(got, &want, &session);
                assert!(same_rows(&got, &want), "{size} values, {nulls}% null, version {version}, {filter:?}");
            }
        }
    }
}

#[test]
fn nested_fields_fail_only_when_read() {
    let session = session();
    let list = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([Some(vec![Some(1)]), None, Some(vec![])]);
    let flat: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let inner = StructArray::from(vec![(Arc::new(Field::new("x", DataType::Int32, false)), Arc::clone(&flat))]);
    let batch = RecordBatch::try_from_iter([("list", Arc::new(list) as ArrayRef), ("inner", Arc::new(inner) as ArrayRef), ("flat", flat)]).unwrap();
    for version in [ConcreteFileVersion::V2_0, ConcreteFileVersion::V2_2] {
        let file = write(&batch, &Options { version, rows: 10, page: 1000, settings: vec![] });
        let filter = gt(col("flat"), lit(1_i32));
        let read = |field| scan(&mut Rng(0), open, &file, Some(&filter), &[field], &session);
        if version == ConcreteFileVersion::V2_0 {
            let error = read(2).unwrap_err().to_string();
            assert!(error.contains("Lance 2.0"), "{error}");
            continue;
        }
        assert_eq!(read(2).unwrap().0.iter().map(|batch| batch.len()).sum::<usize>(), 2);
        for field in [0, 1] {
            let error = read(field).unwrap_err().to_string();
            assert!(error.contains("nested fields are not supported"), "{error}");
        }
    }
}
