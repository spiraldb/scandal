//! One file or table of any format against the rows used to write it. The rows and their
//! addresses must agree where a test keeps none, 0.1, 50, 99.9 or 100% of them, alone or with
//! rows that the host selects.
use std::sync::Arc;

use scandal_next::fields::Path;
use scandal_next::kernel::RowSet;
use scandal_next::plan::{Emit, FieldOrdinal, UnnestNullHandling, UnnestSpec};
use scandal_next::plan::{Object, Plan};
use scandal_next::scan::{Config, Progress, Query, Scan, Wanted};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::FieldPath;
use vortex_array::dtype::Nullability::NonNullable;
use vortex_array::scalar::Scalar;
use vortex_buffer::ByteBuffer;
use vortex_expr::{col, is_not_null, lit, lt, pack, root};
use vortex_session::VortexSession;

type Out = (Vec<Vec<Scalar>>, RowSet);

fn run(
    plan: Arc<Plan>,
    files: &[(Object, impl AsRef<[u8]>)],
    session: &VortexSession,
    fields: &[usize],
    below: Option<(&str, i64)>,
    rows: Option<RowSet>,
) -> Out {
    let filter = below.map(|(key, bound)| {
        let dtype = plan
            .dtype()
            .as_struct_fields()
            .field(key)
            .unwrap()
            .as_nonnullable();
        lt(
            col(key.to_owned()),
            lit(Scalar::from(bound).cast(&dtype).unwrap()),
        )
        .bind(plan.dtype())
        .unwrap()
    });
    let emit = Path::project(
        plan.dtype(),
        fields.iter().map(|&i| FieldOrdinal(i).into()).collect(),
    )
    .unwrap();
    let query = Query {
        rows,
        filter,
        emit,
        ordered: true,
        wanted: Wanted::All,
    };
    execute(plan, files, session, query, fields.len())
}

fn execute(
    plan: Arc<Plan>,
    files: &[(Object, impl AsRef<[u8]>)],
    session: &VortexSession,
    query: Query,
    width: usize,
) -> Out {
    let config = Config {
        objects: files.iter().map(|f| f.0.clone()).collect(),
        ..Config::new(session.clone())
    };
    let scan = Scan::open(plan, query, config).unwrap();
    let (mut worker, mut ctx, mut out, mut places) = (
        scan.worker(),
        session.create_execution_ctx(),
        vec![],
        vec![],
    );
    loop {
        let action = worker.step(|| 0).unwrap();
        if matches!(action, Progress::Continue | Progress::Idle)
            && let Some(read) = scan.next_read(0)
        {
            let span = read.span();
            let start = span.offset as usize;
            let bytes = &files[span.object as usize].1.as_ref()[start..start + span.len as usize];
            read.complete(0, Ok(ByteBuffer::copy_from(bytes)));
            continue;
        }
        match action {
            Progress::Output(batch) => {
                places.push(batch.rows.into_parents());
                let batch = batch.array.execute::<StructArray>(&mut ctx).unwrap();
                let columns: Vec<_> = (0..width)
                    .map(|i| batch.unmasked_field(i).clone())
                    .collect();
                out.extend((0..batch.as_ref().len()).map(|row| {
                    columns
                        .iter()
                        .map(|c| c.execute_scalar(row, &mut ctx).unwrap())
                        .collect::<Vec<_>>()
                }));
            }

            Progress::Continue => {}
            Progress::Idle => panic!("no outstanding reads"),
            Progress::Done => return (out, RowSet::union_all(places)),
        }
    }
}

/// Source address and values in projection order, after fixture deletes.
pub type Row = (u64, Vec<Scalar>);

/// The three-column fixture shared by the file writers.
#[allow(dead_code)]
pub fn triples() -> impl Iterator<Item = Row> {
    (0..9000i64).map(|i| {
        (
            i as u64,
            vec![
                (i * 7919 % 9001).into(),
                (i % 5 != 0).then(|| format!("text {}", i % 700)).into(),
                (i as f64 / 3.0).into(),
            ],
        )
    })
}

/// The first projected field is the integer key.
pub fn check(
    plan: impl Fn() -> Arc<Plan>,
    files: &[(Object, impl AsRef<[u8]>)],
    session: &VortexSession,
    key: &str,
    fields: &[usize],
    source: impl IntoIterator<Item = Row>,
) {
    let schema = plan();
    let types = schema.dtype().as_struct_fields();
    assert_eq!(types.find(key), Some(fields[0]));
    let source: Vec<_> = source
        .into_iter()
        .map(|(at, row)| {
            assert_eq!(row.len(), fields.len());
            let row = row
                .into_iter()
                .zip(fields)
                .map(|(v, &i)| v.cast(&types.field_by_index(i).unwrap()).unwrap())
                .collect::<Vec<_>>();
            (at, row[0].as_primitive().as_::<i64>(), row)
        })
        .collect();
    let places = RowSet::from_indices(source.iter().map(|r| r.0).collect()).unwrap();
    let mut keys: Vec<i64> = source.iter().filter_map(|r| r.1).collect();
    keys.sort_unstable();
    let last = *keys.last().expect("a key");
    let at = |share: usize| keys[(keys.len() * share).div_ceil(1000).min(keys.len() - 1)];
    // Each thousandth address, and all but these.
    let end = places.bounds().unwrap().end;
    let few = places.intersect(&RowSet::from_ranges(
        (0..end.min(1 << 20))
            .step_by(1000)
            .map(|i| i..i + 1)
            .collect::<Vec<_>>(),
    ));
    let sets = [
        None,
        Some(RowSet::empty()),
        Some(places.difference(&few)),
        Some(few),
    ];
    let mut kept = vec![];
    for bound in [
        None,
        Some(keys[0]),
        Some(at(1)),
        Some(at(500)),
        Some(at(999)),
        Some(last + 1),
    ] {
        for (i, rows) in sets.iter().enumerate() {
            let expected: Vec<_> = source
                .iter()
                .filter(|(at, k, _)| {
                    rows.as_ref().is_none_or(|set| set.contains(*at))
                        && bound.is_none_or(|b| k.is_some_and(|v| v < b))
                })
                .collect();
            let addresses = RowSet::from_indices(expected.iter().map(|r| r.0).collect()).unwrap();
            let actual = run(
                plan(),
                files,
                session,
                fields,
                bound.map(|b| (key, b)),
                rows.clone(),
            );
            assert_eq!(
                actual.0.len(),
                expected.len(),
                "{key} < {bound:?}, selection {i}"
            );
            for (got, (at, _, want)) in actual.0.iter().zip(expected) {
                assert_eq!(
                    got, want,
                    "source row {at}, {key} < {bound:?}, selection {i}"
                );
            }
            assert_eq!(actual.1, addresses, "{key} < {bound:?}, selection {i}");
            if i == 0 {
                kept.push(actual.0.len())
            }
        }
    }
    println!("{key}: kept {kept:?} of {}", keys.len());
    assert!(kept[1] == 0 && kept[5] == keys.len());
}

/// A file that its plan calls by number.
pub fn file<T: AsRef<[u8]>>(bytes: T) -> [(Object, T); 1] {
    [(
        Object {
            name: b"file".to_vec(),
            revision: vec![],
        },
        bytes,
    )]
}

/// Keep the list as a value, then expand it, including null and empty parents.
#[allow(dead_code)]
pub fn lists(
    plan: Arc<Plan>,
    bytes: impl AsRef<[u8]>,
    session: &VortexSession,
    name: &'static str,
    source: vortex_array::ArrayRef,
) {
    let files = file(bytes);
    let mut ctx = session.create_execution_ctx();
    let mut expected = [vec![], vec![], vec![]];
    let mut parents = vec![];
    for i in 0..source.len() {
        let list = source.execute_scalar(i, &mut ctx).unwrap();
        let items = list.as_list().elements().unwrap_or_default();
        let mut push = |q: usize, value| {
            expected[q].push(vec![value]);
        };
        push(0, list);
        if items.is_empty() {
            push(
                1,
                Scalar::null(source.dtype().as_list_element_opt().unwrap().as_nullable()),
            )
        }
        if items.iter().any(|item| !item.is_null()) {
            parents.push(i as u64);
        }
        for item in items {
            push(1, item.clone());
            if !item.is_null() {
                push(2, item)
            }
        }
    }
    let actual = {
        let dtype = plan.dtype();
        let path = FieldPath::from_name(name);
        let nulls = UnnestNullHandling::PreserveNullsAndEmpty;
        let row = UnnestSpec::virtual_row_dtype(dtype, &path, nulls).unwrap();
        let output = pack([("element", col(name))], NonNullable)
            .bind(&row)
            .unwrap();
        let element = UnnestSpec::elem_dtype(dtype, &path).unwrap();
        let expand = UnnestSpec::new(path, output).with_null_handling(nulls);
        let whole = Emit::Project(
            pack([("items", col(name))], NonNullable)
                .bind(dtype)
                .unwrap(),
        );
        [
            whole,
            Emit::unnest(expand.clone()),
            Emit::unnest(expand.with_element_filter(is_not_null(root()).bind(&element).unwrap())),
        ]
        .map(|emit| {
            let query = Query {
                rows: None,
                filter: None,
                emit,
                ordered: true,
                wanted: Wanted::All,
            };
            execute(plan.clone(), &files, session, query, 1)
        })
    };
    for (i, (rows, places)) in actual.into_iter().enumerate() {
        assert_eq!(rows, expected[i], "list query {i}");
        let addresses = if i < 2 {
            RowSet::from_range(0..source.len() as u64)
        } else {
            RowSet::from_indices(parents.clone()).unwrap()
        };
        assert_eq!(places, addresses, "list query {i}");
    }
}
