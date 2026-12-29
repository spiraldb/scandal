//! Random structural files. The oracle projects and filters the original Arrow arrays.

use std::sync::Arc;

use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BooleanArray, FixedSizeListArray, Int32Array, LargeListArray, ListArray,
    MapArray, RecordBatch, StringArray, StructArray,
};
use arrow_schema::Field;
use arrow_select::{filter::filter, nullif::nullif};
use lance_file::version::ConcreteFileVersion;
use scandal_next::fields::Path;
use scandal_next::kernel::RowSet;
use scandal_next::plan::{Cell, FieldOrdinal, Object, Plan};
use scandal_next::scan::{Config, Progress, Query, Scan, Wanted};
use scandal_next_lance::open;
use vortex_expr::{col, gt_eq, lit};

use crate::common::{Rng, concat, drive, expected, load};
use crate::support::{Options, write};

fn field(name: &str, array: &ArrayRef) -> Arc<Field> {
    Arc::new(Field::new(name, array.data_type().clone(), true))
}

fn validity(rng: &mut Rng, rows: usize) -> NullBuffer {
    let nulls = rng.pick(&[0, 10, 25, 50]);
    (0..rows).map(|_| rng.below(100) >= nulls).collect()
}

fn numbers(rng: &mut Rng, rows: usize) -> ArrayRef {
    let values = validity(rng, rows);
    Arc::new(Int32Array::from_iter(
        values.iter().map(|ok| ok.then(|| rng.next() as i32)),
    ))
}

fn pair(rng: &mut Rng, child: ArrayRef) -> ArrayRef {
    let rows = child.len();
    let sibling = numbers(rng, rows);
    let mut columns = vec![child, sibling];
    if rng.below(2) == 0 {
        columns.reverse();
    }
    Arc::new(StructArray::new(
        vec![field("a", &columns[0]), field("b", &columns[1])].into(),
        columns,
        Some(validity(rng, rows)),
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Shape {
    Struct,
    List,
    LargeList,
    Vector,
    FixedStructs,
    Map,
}

fn array(
    rng: &mut Rng,
    version: ConcreteFileVersion,
    rows: usize,
    depth: usize,
    repeated: bool,
) -> ArrayRef {
    if depth == 0 {
        return if rng.below(3) == 0 {
            let values = validity(rng, rows);
            Arc::new(StringArray::from_iter(
                values
                    .iter()
                    .map(|ok| ok.then(|| format!("msg {}", rng.below(16)))),
            ))
        } else {
            numbers(rng, rows)
        };
    }
    // Lance 2.2 writes maps and fixed-size lists of structs. Its encoder panics
    // when expanding fixed-size struct elements under empty or null lists.
    let shapes = [
        Shape::Struct,
        Shape::Struct,
        Shape::List,
        Shape::LargeList,
        Shape::Vector,
        if repeated {
            Shape::Struct
        } else {
            Shape::FixedStructs
        },
        Shape::Map,
    ];
    let choices = if version == ConcreteFileVersion::V2_2 && depth >= 2 {
        7
    } else {
        5
    };
    let shape = rng.pick(&shapes[..choices]);
    match shape {
        Shape::Struct => {
            let child = array(rng, version, rows, depth - 1, repeated);
            pair(rng, child)
        }
        Shape::Vector | Shape::FixedStructs => {
            let size = rng.pick(&[2, 3, 5]);
            let items = rows * size;
            let child = if shape == Shape::FixedStructs {
                let values = array(rng, version, items, depth - 2, false);
                pair(rng, values)
            } else if depth >= 2 && rng.below(2) == 0 {
                let values = numbers(rng, 2 * items);
                Arc::new(FixedSizeListArray::new(
                    field("item", &values),
                    2,
                    values,
                    Some(validity(rng, items)),
                )) as ArrayRef
            } else {
                numbers(rng, items)
            };
            Arc::new(FixedSizeListArray::new(
                field("item", &child),
                size as i32,
                child,
                Some(validity(rng, rows)),
            ))
        }
        Shape::Map | Shape::List | Shape::LargeList => {
            let valid = validity(rng, rows);
            let lengths: Vec<_> = valid
                .iter()
                .map(|ok| if ok { rng.below(5) } else { 0 })
                .collect();
            let items = lengths.iter().sum();
            if shape == Shape::Map {
                let keys = Int32Array::from_iter_values(0..items as i32);
                let values = array(rng, version, items, depth - 2, true);
                let entries = StructArray::from(vec![
                    (
                        Arc::new(Field::new("key", keys.data_type().clone(), false)),
                        Arc::new(keys) as ArrayRef,
                    ),
                    (field("value", &values), values),
                ]);
                Arc::new(MapArray::new(
                    Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                    OffsetBuffer::from_lengths(lengths),
                    entries,
                    Some(valid),
                    false,
                ))
            } else {
                let values = array(rng, version, items, depth - 1, true);
                let child = field("item", &values);
                if shape == Shape::List {
                    Arc::new(ListArray::new(
                        child,
                        OffsetBuffer::from_lengths(lengths),
                        values,
                        Some(valid),
                    ))
                } else {
                    Arc::new(LargeListArray::new(
                        child,
                        OffsetBuffer::from_lengths(lengths),
                        values,
                        Some(valid),
                    ))
                }
            }
        }
    }
}

// The writer can expand fixed-size struct items under populated lists.
fn repeated_structs(rng: &mut Rng, rows: usize) -> ArrayRef {
    let lengths = (0..rows).map(|_| 1 + rng.below(4)).collect::<Vec<_>>();
    let items = lengths.iter().sum::<usize>();
    let values = numbers(rng, items * 2);
    let child = pair(rng, values);
    let fixed = Arc::new(FixedSizeListArray::new(
        field("item", &child),
        2,
        child,
        Some(validity(rng, items)),
    )) as ArrayRef;
    Arc::new(ListArray::new(
        field("item", &fixed),
        OffsetBuffer::from_lengths(lengths),
        fixed,
        None,
    ))
}

// Each long row exceeds the page target and spans many mini-blocks. Lance splits
// pages at row boundaries, so include rows on either side in separate writes.
fn long_lists(rng: &mut Rng, rows: usize) -> ArrayRef {
    let lengths: Vec<_> = (0..rows)
        .map(|i| if i == rows / 2 { 70_000 } else { rng.below(4) })
        .collect();
    let values = numbers(rng, lengths.iter().sum());
    Arc::new(ListArray::new(
        field("item", &values),
        OffsetBuffer::from_lengths(lengths),
        values,
        None,
    ))
}

/// Descending into a struct masks the child by every enclosing validity bitmap.
fn project(rng: &mut Rng, mut values: ArrayRef) -> (Vec<FieldOrdinal>, String, ArrayRef) {
    let mut path = vec![FieldOrdinal(0)];
    let mut name = "data".to_owned();
    while let Some(parent) = values.as_struct_opt() {
        let i = rng.below(parent.num_columns());
        path.push(FieldOrdinal(i));
        name = parent.fields()[i].name().clone();
        let absent = BooleanArray::from_iter((0..parent.len()).map(|i| parent.is_null(i)));
        values = nullif(parent.column(i).as_ref(), &absent).unwrap();
        if rng.below(4) == 0 {
            break;
        }
    }
    (path, name, values)
}

fn positions(flags: &[bool]) -> RowSet {
    RowSet::from_indices(
        flags
            .iter()
            .enumerate()
            .filter_map(|(i, &ok)| ok.then_some(i as u64))
            .collect(),
    )
    .unwrap()
}

#[test]
fn nested_schemas() {
    let session = super::session();
    let first = std::env::var("SCANDAL_SEED").map_or(0u64, |s| s.parse().unwrap());
    let count = std::env::var("SCANDAL_CASE_COUNT").map_or(300, |s| s.parse().unwrap());
    for seed in first..first + count {
        let mut rng = Rng(seed);
        let version = rng.pick(&[ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2]);
        let long = seed % 64 == 0;
        let rows = rng.pick(&[17, 63, 217]);
        let depth = 1 + rng.below(4);
        let values = if long {
            long_lists(&mut rng, rows)
        } else if version == ConcreteFileVersion::V2_2 && seed % 32 == 1 {
            repeated_structs(&mut rng, rows)
        } else {
            array(&mut rng, version, rows, depth, false)
        };
        let ids: ArrayRef = Arc::new(Int32Array::from_iter_values(0..rows as i32));
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("data", Arc::clone(&values), true),
            ("id", ids, false),
        ])
        .unwrap();
        let options = Options {
            version,
            rows: if long { 4 } else { rng.pick(&[13, rows]) },
            page: if long {
                1024
            } else {
                rng.pick(&[256, 4096, 1 << 20])
            },
            settings: vec![],
        };
        let context = format!(
            "seed {seed}, {version}, {rows} rows, {:?}",
            values.data_type()
        );
        let file = write(&batch, &options);
        let root = load(&mut rng, open, &file, &session).unwrap();
        for selected in [false, true] {
            let (path, name, column) = if selected {
                project(&mut rng, Arc::clone(&values))
            } else {
                (
                    vec![FieldOrdinal(0)],
                    "data".to_owned(),
                    Arc::clone(&values),
                )
            };
            let mut plan = Arc::clone(&root);
            let mut query = Query {
                rows: None,
                filter: None,
                ordered: true,
                wanted: Wanted::All,
                emit: Path::project(plan.dtype(), vec![path.as_slice().into()]).unwrap(),
            };
            let column = if selected {
                let start = rng.below(rows + 1);
                let deleted: Vec<_> = (0..rows).map(|_| rng.below(5) == 0).collect();
                let share = rng.pick(&[1, 50, 99, 100]);
                let picked: Vec<_> = (0..rows).map(|_| rng.below(100) < share).collect();
                plan = Arc::new(Plan::deleting(plan, Cell::ready(positions(&deleted))).unwrap());
                query.rows = Some(positions(&picked));
                query.filter = Some(
                    gt_eq(col("id"), lit(start as i32))
                        .bind(plan.dtype())
                        .unwrap(),
                );
                let keep = BooleanArray::from_iter(
                    (0..rows).map(|i| i >= start && picked[i] && !deleted[i]),
                );
                filter(column.as_ref(), &keep).unwrap()
            } else {
                column
            };
            let want = RecordBatch::try_from_iter_with_nullable([(name, column, true)]).unwrap();
            let want = expected(&want, None, &[0], &session);
            let config = Config {
                objects: vec![Object {
                    name: b"file".to_vec(),
                    revision: vec![],
                }]
                .into(),
                ..Config::new(session.clone())
            };
            let scan = Scan::open(plan, query, config).unwrap();
            let output = drive(|_| {}, &mut rng, &scan, std::slice::from_ref(&file))
                .unwrap_or_else(|err| panic!("{context}, {path:?}: {err}"));
            let got = concat(
                output.into_iter().map(|b| b.array).collect(),
                &want,
                &session,
            );
            assert!(
                got.as_ref() == want.as_ref(),
                "{context}, {path:?}\n{got:?} vs {want:?}"
            );
        }
    }
}

#[test]
fn nullable_struct_releases_page_bytes_before_end_of_file() {
    let session = super::session();
    let mut rng = Rng(99);
    let rows = 65536;
    let child = numbers(&mut rng, rows);
    let batch =
        RecordBatch::try_from_iter_with_nullable([("data", pair(&mut rng, child), true)]).unwrap();
    let file = write(
        &batch,
        &Options {
            version: ConcreteFileVersion::V2_2,
            rows: 1024,
            page: 4096,
            settings: vec![],
        },
    );
    let plan = load(&mut rng, open, &file, &session).unwrap();
    let query = Query {
        rows: None,
        filter: None,
        ordered: true,
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let scan = Scan::open(
        plan,
        query,
        Config {
            reads: 1,
            workers: 1,
            memory: 32768,
            ..Config::new(session)
        },
    )
    .unwrap();
    let mut worker = scan.worker();
    let mut delivered = 0;
    let mut sent = Vec::<bytes::Bytes>::new();
    let mut released = 0;
    loop {
        match worker.step(|| 0).unwrap() {
            Progress::Continue => (),
            Progress::Idle => {
                let read = scan.next_read(0).unwrap();
                let span = read.span();
                let start = span.offset as usize;
                let bytes = bytes::Bytes::copy_from_slice(&file[start..start + span.len as usize]);
                sent.push(bytes.clone());
                read.complete(0, Ok(bytes.into()));
            }
            Progress::Output(batch) => {
                delivered += batch.array.len();
                if delivered <= rows * 3 / 4 {
                    released = sent
                        .iter()
                        .filter(|b| b.is_unique())
                        .map(|b| b.len())
                        .sum::<usize>();
                }
            }
            Progress::Done => break,
        }
    }
    assert_eq!(delivered, rows);
    assert!(
        released > file.len() / 4,
        "{released} of {} bytes released",
        file.len()
    );
}
