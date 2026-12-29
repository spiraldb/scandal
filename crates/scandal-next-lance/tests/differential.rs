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

#[path = "../../scandal-next-parquet/tests/common/mod.rs"]
mod common;
#[path = "differential/layers.rs"]
mod layers;
#[path = "differential/metadata.rs"]
mod metadata;
#[path = "../../scandal-next-parquet/tests/common/nested.rs"]
mod nested;
mod support;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::*;
use arrow_schema::{DataType, Field, Schema};
use lance_encoding::decoder::{DecoderPlugins, EncodedBatchLayout, FilterExpression, decode_batch};
use lance_encoding::encoder::EncodedBatch;
use lance_file::reader::EncodedBatchReaderExt;
use lance_file::version::ConcreteFileVersion;
use scandal_next::plan::{Input, Inputs, Need, Shape};
use scandal_next_lance::open;
use vortex_buffer::ByteBuffer;
use vortex_expr::{col, gt, lit};
use vortex_session::VortexSession;

use crate::common::{Rng, column, concat, expected, predicate, same_rows, scan, types};
use crate::support::{Options, layouts, write};

fn session() -> VortexSession {
    scandal_next::session::new_scan_session()
}

#[expect(
    clippy::disallowed_types,
    reason = "Lance field metadata uses std HashMap."
)]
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
    let env = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(or)
    };
    let session = session();
    let (first, count) = (env("SCANDAL_SEED", 0), env("SCANDAL_CASE_COUNT", 300));
    let (mut skipped, mut away, mut selected, mut seen) = (0, 0, 0, BTreeMap::new());
    // Vortex has no array for the type.
    let types: Vec<_> = types()
        .into_iter()
        .filter(|dtype| !matches!(dtype, DataType::FixedSizeBinary(_)))
        .collect();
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
            let texts = (0..rows.min(5000)).map(|_| {
                (rng.below(100) >= nulls)
                    .then(|| format!("{:x}", rng.next()).repeat(1 + rng.below(size / 16)))
            });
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
            settings: (0..batch.num_columns())
                .map(|_| settings(&mut rng))
                .collect(),
        };
        let file = write(&batch, &options);
        common::audit(open, &file, &batch, &session, seed);
        layouts(&file, &mut seen);
        for _ in 0..4 {
            let filter = (rng.below(8) > 0).then(|| predicate(&mut rng, &batch, &session, 2));
            let mut projection: Vec<_> = (0..batch.num_columns())
                .filter(|_| rng.below(3) > 0)
                .collect();
            if projection.is_empty() {
                projection.push(0);
            }
            let mut kinds = BTreeMap::new();
            layouts(&file, &mut kinds);
            let context = format!(
                "seed {seed}, {rows} rows, {kinds:?}, {:?}, version {}, filter {filter:?}, projection {projection:?}\n{:?}",
                options.settings,
                options.version,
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
        "{count} files: {selected} selective queries, {skipped} that opened no data, {away} that read after the footer; {seen:#?}"
    );
}

#[test]
fn blob_layout_matches_lance() {
    let session = session();
    let payload = vec![42_u8; 100_000];
    let values = LargeBinaryArray::from(vec![
        Some(payload.as_slice()),
        None,
        Some(&[]),
        Some(b"last"),
    ]);
    let batch = RecordBatch::try_from_iter([
        ("image", Arc::new(values) as ArrayRef),
        ("id", Arc::new(Int64Array::from(vec![0, 1, 2, 3]))),
    ])
    .unwrap();
    for (version, rows) in [
        (ConcreteFileVersion::V2_1, 4),
        (ConcreteFileVersion::V2_2, 1),
    ] {
        let file = write(
            &batch,
            &Options {
                version,
                rows,
                page: 1 << 20,
                settings: vec![
                    [(String::from("lance-encoding:blob"), String::from("true"))].into(),
                ],
            },
        );
        let mut seen = BTreeMap::new();
        layouts(&file, &mut seen);
        assert!(seen.contains_key("blob"), "{seen:?}");
        common::audit(open, &file, &batch, &session, 0);
        let encoded = EncodedBatch::try_from_self_described_lance(file.clone()).unwrap();
        let native = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(decode_batch(
                &encoded,
                &FilterExpression::no_filter(),
                Arc::new(DecoderPlugins {}),
                true,
                EncodedBatchLayout::Structural,
                None,
            ))
            .unwrap();
        let native = native
            .column(0)
            .as_any()
            .downcast_ref::<arrow58::array::LargeBinaryArray>()
            .unwrap();
        let filter = gt(col("id"), lit(0_i64));
        for predicate in [None, Some(&filter)] {
            let (got, stats) = scan(&mut Rng(0), open, &file, predicate, &[0], &session).unwrap();
            assert_eq!(stats.bytes_overlapping, 0);
            if predicate.is_some() {
                assert!(stats.bytes_read < payload.len() as u64);
            }
            let rows = got
                .into_iter()
                .map(|a| common::arrow(a, &session))
                .collect::<Vec<_>>();
            let bytes = rows
                .iter()
                .flat_map(|a| a.as_struct().column(0).as_binary_view().iter());
            assert!(bytes.eq(native.iter().skip(usize::from(predicate.is_some()))));
        }
    }
}

#[test]
fn vectors() {
    let session = session();
    let mut rng = Rng(3);
    for (size, nulls) in [(2, 0), (2, 30), (200, 0), (200, 30)] {
        let rows: Vec<_> = (0..3000)
            .map(|_| {
                (rng.below(100) >= nulls).then(|| {
                    (0..size)
                        .map(|_| Some(rng.below(1000) as f32))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let vectors: ArrayRef = Arc::new(FixedSizeListArray::from_iter_primitive::<
            arrow_array::types::Float32Type,
            _,
            _,
        >(rows, size));
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..3000));
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("id", ids, false),
            ("vector", vectors, true),
        ])
        .unwrap();
        for version in [ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2] {
            let file = write(
                &batch,
                &Options {
                    version,
                    rows: 1000,
                    page: 8 << 20,
                    settings: vec![],
                },
            );
            common::audit(open, &file, &batch, &session, 0);
            for filter in [
                None,
                Some(gt(col("id"), lit(2_500_i64))),
                Some(vortex_expr::eq(col("id"), lit(1234_i64))),
            ] {
                let want = expected(&batch, filter.as_ref(), &[1], &session);
                let (got, _) =
                    scan(&mut rng, open, &file, filter.as_ref(), &[1], &session).unwrap();
                let got = concat(got, &want, &session);
                assert!(
                    same_rows(&got, &want),
                    "{size} values, {nulls}% null, version {version}, {filter:?}"
                );
            }
        }
    }
}

#[test]
fn nested_fields() {
    let session = session();
    let list = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([
        Some(vec![Some(1)]),
        None,
        Some(vec![]),
    ]);
    let flat: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let inner = StructArray::from(vec![(
        Arc::new(Field::new("x", DataType::Int32, false)),
        Arc::clone(&flat),
    )]);
    let batch = RecordBatch::try_from_iter([
        ("list", Arc::new(list) as ArrayRef),
        ("inner", Arc::new(inner) as ArrayRef),
        ("flat", flat),
    ])
    .unwrap();
    for version in [
        ConcreteFileVersion::V2_0,
        ConcreteFileVersion::V2_1,
        ConcreteFileVersion::V2_2,
    ] {
        let file = write(
            &batch,
            &Options {
                version,
                rows: 10,
                page: 1000,
                settings: vec![],
            },
        );
        let filter = gt(col("flat"), lit(1_i32));
        let read = |field| scan(&mut Rng(0), open, &file, Some(&filter), &[field], &session);
        if version == ConcreteFileVersion::V2_0 {
            let error = read(2).unwrap_err().to_string();
            assert!(error.contains("Lance 2.0"), "{error}");
            continue;
        }
        assert_eq!(
            read(2)
                .unwrap()
                .0
                .iter()
                .map(|batch| batch.len())
                .sum::<usize>(),
            2
        );
        for field in [0, 1] {
            nested::check(open, &file, &batch, &session, 0, &[field], 0);
        }
    }
}

#[test]
fn held_tail_serves_pages() {
    let session = session();
    for rows in [4, 9] {
        let (batch, file) = zipped(rows);
        common::audit(open, &file, &batch, &session, 0);
        let want = expected(&batch, None, &[0], &session);
        let (got, stats) = scan(&mut Rng(0), open, &file, None, &[0], &session).unwrap();
        assert!(same_rows(&concat(got, &want, &session), &want));
        let prefix = file
            .len()
            .saturating_sub(scandal_next::plan::Span::TRAILER_BYTES as usize)
            as u64;
        assert_eq!(
            (stats.reads, stats.bytes_read),
            (u64::from(prefix > 0), prefix)
        );
        let (_, stats) = common::scan_directory(
            &mut Rng(0),
            open,
            std::slice::from_ref(&file),
            None,
            &[0],
            None,
            &session,
        )
        .unwrap();
        assert_eq!(stats.bytes_read, file.len() as u64);
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "Lance field metadata uses std HashMap."
)]
fn zipped(rows: usize) -> (RecordBatch, bytes::Bytes) {
    let data = StringArray::from_iter_values(
        (0..rows).map(|i| char::from(b'A' + i as u8).to_string().repeat(9996)),
    );
    let batch =
        RecordBatch::try_from_iter_with_nullable([("text", Arc::new(data) as ArrayRef, false)])
            .unwrap();
    let settings = HashMap::from([
        (
            "lance-encoding:structural-encoding".into(),
            "fullzip".into(),
        ),
        ("lance-encoding:compression".into(), "none".into()),
    ]);
    let file = write(
        &batch,
        &Options {
            version: ConcreteFileVersion::V2_1,
            rows,
            page: 1 << 20,
            settings: vec![settings],
        },
    );
    (batch, file)
}

#[test]
fn damaged_full_zip_run() {
    let (_, file) = zipped(4);
    // Force refinement independently of scan policy. Replace just the index at its input.
    let session = session();
    let mut rng = Rng(0);
    let root = common::load(&mut rng, open, &file, &session).unwrap();
    let column = common::resolve(
        root.field(0).unwrap().refinement().unwrap(),
        &file,
        &mut rng,
        &session,
    )
    .unwrap();
    let page = column.get(0).unwrap();
    let refine = page.refinement().unwrap().erase();
    let [Need::Value(words)] = refine.inputs() else {
        unreachable!()
    };
    let [Need::Bytes(index)] = words.inputs() else {
        unreachable!()
    };
    let width = index.len as usize / 5;
    let offsets = [0u64, 10000, 14000, 20000, 40000];
    let bad: Vec<_> = offsets
        .iter()
        .flat_map(|v| v.to_le_bytes().into_iter().take(width))
        .collect();
    let mut damaged = file.to_vec();
    let at = index.offset as usize;
    damaged[at..at + bad.len()].copy_from_slice(&bad);
    let plan = common::resolve(
        page.refinement().unwrap(),
        &damaged.into(),
        &mut rng,
        &session,
    )
    .unwrap();
    let Shape::Concat { row_ends, .. } = plan.shape() else {
        unreachable!()
    };
    assert_eq!(&**row_ends, &[1, 2, 3, 4]);
    let last = plan.get(3).unwrap();
    let Shape::Leaf(leaf) = last.shape() else {
        unreachable!()
    };
    let [Need::Bytes(span)] = leaf.inputs() else {
        unreachable!()
    };
    let start = span.offset as usize;
    let data = file.slice(start..start + span.len as usize);
    assert_eq!((data.len(), data[4], data[10004]), (20000, b'C', b'D'));
    assert!(
        leaf.open(&Inputs(&[Input::Bytes(ByteBuffer::from(data))]))
            .is_err(),
        "accepted C and D as row 3"
    );
}

#[path = "../../scandal-next-parquet/tests/common/exact.rs"]
mod exact;

#[test]
fn exact_constant_i32() {
    let session = session();
    exact::constant(open, &session, |_seed, batch| {
        write(
            batch,
            &Options {
                version: ConcreteFileVersion::V2_2,
                rows: 1000,
                page: 8 << 20,
                settings: vec![],
            },
        )
    });
}

#[test]
fn exact_random_files() {
    let session = session();
    exact::random(open, &session, |_rng, batch| {
        write(
            batch,
            &Options {
                version: ConcreteFileVersion::V2_2,
                rows: 1000,
                page: 8 << 20,
                settings: vec![],
            },
        )
    });
}

#[path = "../../scandal-next/tests/support/aggregate.rs"]
mod aggregate;
#[path = "../../scandal-next/tests/support/extremes.rs"]
mod extremes;

#[test]
fn exact_extremes_and_repeated_file() {
    let session = session();
    extremes::check(&session, |batch| {
        let file = write(
            &batch,
            &Options {
                version: ConcreteFileVersion::V2_2,
                rows: 1000,
                page: 8 << 20,
                settings: vec![],
            },
        );
        let plan = common::load(&mut Rng(9), open, &file, &session).unwrap();
        (plan, file.to_vec())
    });
}

#[test]
#[expect(
    clippy::disallowed_types,
    reason = "Lance field metadata uses std HashMap."
)]
fn random_nested() {
    let session = session();
    let count = std::env::var("NESTED_FILES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(32);
    let first = std::env::var("SCANDAL_SEED").map_or(0u64, |s| s.parse().unwrap());
    for seed in first..first + count {
        let mut rng = Rng(seed);
        let n = if seed < 2 { 8192 } else { 1 + rng.below(80) };
        let batch = nested::data(&mut rng, n);
        let version = [ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2][seed as usize % 2];
        let encoding = rng.pick(&["miniblock", "fullzip"]);
        let settings = vec![HashMap::from([(
            "lance-encoding:structural-encoding".into(),
            encoding.into(),
        )])];
        let file = write(
            &batch,
            &Options {
                version,
                rows: if seed < 2 { 512 } else { 32 },
                page: 4096,
                settings,
            },
        );
        common::audit(open, &file, &batch, &session, seed);
        nested::projections(open, &file, &batch, &session, seed, &mut rng, seed < 2);
    }
}

#[test]
fn nested_multiple_blocks() {
    let session = session();
    let batch = nested::data(&mut Rng(201), 8192);
    let DataType::List(item) = batch.column(0).data_type() else {
        unreachable!()
    };
    let lists = arrow_cast::cast(batch.column(0), &DataType::LargeList(item.clone())).unwrap();
    let batch = RecordBatch::try_from_iter([
        ("l", lists),
        ("s", batch.column(1).clone()),
        ("id", batch.column(2).clone()),
    ])
    .unwrap();
    for version in [ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2] {
        let file = write(
            &batch,
            &Options {
                version,
                rows: 8192,
                page: 8 << 20,
                settings: vec![],
            },
        );
        for p in [&[0][..], &[1]] {
            let work = nested::check(open, &file, &batch, &session, 201, p, 1023);
            println!("{version} {p:?} {work:?}");
        }
    }
}

#[path = "../../scandal-next/tests/support/shares.rs"]
mod shares;

#[test]
fn shares_match_source() {
    let session = scandal_next::session::new_scan_session();
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from_iter_values(
                (0..9000).map(|x| x * 7919 % 9001),
            )) as ArrayRef,
        ),
        (
            "s",
            Arc::new(StringArray::from_iter(
                (0..9000).map(|x| (x % 5 != 0).then(|| format!("text {}", x % 700))),
            )),
        ),
        (
            "d",
            Arc::new(Float64Array::from_iter_values(
                (0..9000).map(|x| f64::from(x) / 3.0),
            )),
        ),
    ])
    .unwrap();
    for version in [ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2] {
        let file = write(
            &batch,
            &Options {
                version,
                rows: 1000,
                page: 16384,
                settings: Default::default(),
            },
        );
        let plan = common::load(&mut Rng(0), open, &file, &session).unwrap();
        shares::check(
            || Arc::clone(&plan),
            &shares::file(&file),
            &session,
            "k",
            &[0, 1, 2],
            shares::triples(),
        );
    }
}

#[test]
fn all_null_items_and_empty_lists() {
    for item in [vec![None, None], vec![]] {
        let list =
            ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>(vec![
                Some(item);
                3
            ]);
        let batch = RecordBatch::try_from_iter([("l", Arc::new(list) as ArrayRef)]).unwrap();
        for version in [ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2] {
            let file = write(
                &batch,
                &Options {
                    version,
                    rows: 10,
                    page: 1000,
                    settings: vec![],
                },
            );
            nested::check(open, &file, &batch, &session(), 0, &[0], 0);
        }
    }
}

#[test]
fn nested_null_type() {
    let nulls: ArrayRef = Arc::new(NullArray::new(3));
    let field = Arc::new(Field::new("item", DataType::Null, true));
    let list = ListArray::new(
        field.clone(),
        arrow::buffer::OffsetBuffer::from_lengths([2, 1, 0]),
        nulls.clone(),
        None,
    );
    let object = arrow_array::StructArray::new(vec![field].into(), vec![nulls], None);
    let absent = arrow_array::new_null_array(
        &DataType::List(Arc::new(Field::new("item", DataType::Int32, false))),
        3,
    );
    for column in [absent, Arc::new(list) as ArrayRef, Arc::new(object)] {
        let batch = RecordBatch::try_from_iter([("l", column)]).unwrap();
        for version in [ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2] {
            let file = write(
                &batch,
                &Options {
                    version,
                    rows: 10,
                    page: 1000,
                    settings: vec![],
                },
            );
            nested::check(open, &file, &batch, &session(), 0, &[0], 0);
        }
    }
}
