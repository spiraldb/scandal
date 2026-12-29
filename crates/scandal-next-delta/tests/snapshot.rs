#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::tests_outside_test_module
)]

#[path = "snapshot/generated.rs"]
mod generated;
#[path = "../../scandal-next/tests/support/image.rs"]
mod image;
#[path = "snapshot/mapping.rs"]
mod mapping;
#[path = "snapshot/visibility.rs"]
mod visibility;

use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;

use scandal_next::format::{Formats, Lookup, Options, TableFormat};
use scandal_next::lookup::{Entry, Host, Parser, Value};
use scandal_next::plan::{AggRequest, Cell, FieldOrdinal, Plan, Span};
use scandal_next::scan::{Query, Wanted};
use scandal_next::seam::load;
use scandal_next::session::new_scan_session;
use scandal_next_delta::Delta;
use std::cell::RefCell;
use std::process::Command;
use tempfile::tempdir;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::scalar::Scalar;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::{Expression, col, eq, is_not_null, lit};
use vortex_session::VortexSession;

fn bytes(path: &str, span: Span) -> VortexResult<ByteBuffer> {
    let mut file = fs::File::open(path).map_err(|e| vortex_err!("{path}: {e}"))?;
    file.seek(SeekFrom::Start(span.offset))?;
    let mut buf = vec![0; span.len as usize];
    file.read_exact(&mut buf)?;
    Ok(ByteBuffer::copy_from(&buf))
}

fn open(root: &Path, option: Option<(&str, String)>) -> VortexResult<Arc<Plan>> {
    open_with(root, option, |_| {})
}

fn open_with(
    root: &Path,
    option: Option<(&str, String)>,
    observe: impl FnMut(&[String]),
) -> VortexResult<Arc<Plan>> {
    let session = new_scan_session();
    let formats = Formats::new()
        .file(scandal_next_parquet::Parquet)
        .table(Delta);
    let options = Options::from_iter(option.map(|(k, v)| (k.to_owned(), v)));
    let next = Delta.open(
        root.to_str().unwrap(),
        &options,
        &formats,
        &session,
        Default::default(),
    )?;
    let host = Local {
        session: &session,
        observe: RefCell::new(observe),
    };
    let (table, _) = next.run(&host)?;
    let Lookup::Ready(plan) = table.plan(None)? else {
        panic!("incomplete snapshot")
    };
    assert_eq!(table.count(), plan.cardinality(&session));
    Ok(plan)
}

struct Local<'a, F> {
    session: &'a VortexSession,
    observe: RefCell<F>,
}

impl<F: FnMut(&[String])> Host for Local<'_, F> {
    type Metadata = ();
    fn list(&self, path: &str) -> VortexResult<Vec<Entry>> {
        fs::read_dir(path)?
            .map(|e| {
                let path = e?.path();
                let metadata = path.metadata()?;
                let modified_ms = metadata
                    .modified()?
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis()
                    .try_into()?;
                Ok(Entry {
                    path: path.to_str().unwrap().to_owned(),
                    size: Some(metadata.len()),
                    modified_ms: Some(modified_ms),
                    revision: None,
                })
            })
            .collect()
    }
    fn sizes(&self, paths: &[String]) -> VortexResult<Vec<Option<u64>>> {
        Ok(paths
            .iter()
            .map(|path| fs::metadata(path).ok().map(|s| s.len()))
            .collect())
    }
    fn whole(&self, path: String, parse: Parser) -> VortexResult<(Arc<Value>, ())> {
        let cell = parse(fs::metadata(&path)?.len(), Default::default())?;
        Ok((load(&cell, self.session, |s| bytes(&path, s))?, ()))
    }
    fn read(
        &self,
        paths: Vec<String>,
        cell: Cell<Value>,
        _: bool,
    ) -> VortexResult<(Arc<Value>, ())> {
        (self.observe.borrow_mut())(&paths);
        Ok((
            load(&cell, self.session, |s| bytes(&paths[s.object as usize], s))?,
            (),
        ))
    }
}

fn count(plan: Arc<Plan>, expected: u64) {
    let (counts, _) = image::reduce(
        plan,
        &new_scan_session(),
        &[] as &[Vec<u8>],
        |_| unreachable!(),
        vec![AggRequest::row_count()],
        None,
    );
    assert_eq!(counts, [expected.into()]);
}

#[test]
#[ignore = "set DELTA_TPCH to the SF10 table directory"]
fn sf10() -> VortexResult<()> {
    let dir = std::env::var("DELTA_TPCH").unwrap();
    for (name, rows) in [
        ("lineitem", 59_986_052),
        ("orders", 15_000_000),
        ("region", 5),
        ("nation", 25),
        ("part", 2_000_000),
        ("customer", 1_500_000),
        ("supplier", 100_000),
        ("partsupp", 8_000_000),
    ] {
        let plan = open(&Path::new(&dir).join(name), None)?;
        count(plan, rows);
    }
    Ok(())
}

type Row = (u64, i64, Option<i64>);
fn scan(plan: Arc<Plan>, filter: Option<Expression>) -> VortexResult<(Vec<Row>, Vec<String>)> {
    let (rows, reads) = values(plan, filter)?;
    Ok((
        rows.into_iter()
            .map(|(i, a, b)| {
                (
                    i,
                    a.as_primitive().typed_value::<i64>().unwrap(),
                    b.as_primitive().typed_value::<i64>(),
                )
            })
            .collect(),
        reads.into_iter().map(|(path, _)| path).collect(),
    ))
}

type Values = Vec<(u64, Scalar, Scalar)>;

type Reads = Vec<(String, u64)>;

fn values(plan: Arc<Plan>, filter: Option<Expression>) -> VortexResult<(Values, Reads)> {
    let session = new_scan_session();
    let query = Query {
        rows: None,
        ordered: true,
        wanted: Wanted::All,
        filter: filter.map(|f| f.bind(plan.dtype())).transpose()?,
        emit: scandal_next::fields::Path::project(
            plan.dtype(),
            vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()],
        )?,
    };
    let mut reads = vec![];
    let result = image::scan(plan, query, &session, Default::default(), |obj, range| {
        let path = std::str::from_utf8(&obj.name).unwrap();
        reads.push((path.to_owned(), range.start));
        bytes(
            path,
            Span {
                object: 0,
                offset: range.start,
                len: (range.end - range.start).try_into()?,
            },
        )
    })?;
    let mut rows = vec![];
    let mut ctx = ExecutionCtx::new(session);
    for batch in result.batches {
        let a = batch.array.execute::<StructArray>(&mut ctx)?;
        for (i, address) in batch.rows.to_runs_vec().into_iter().flatten().enumerate() {
            rows.push((
                address,
                a.unmasked_field(0).execute_scalar(i, &mut ctx)?,
                a.unmasked_field(1).execute_scalar(i, &mut ctx)?,
            ));
        }
    }
    Ok((rows, reads))
}

#[test]
#[ignore = "requires DELTA_PYTHON with deltalake and pyarrow"]
fn checkpoints() -> VortexResult<()> {
    let dir = tempdir()?;
    assert!(
        Command::new(std::env::var("DELTA_PYTHON").unwrap())
            .arg("tests/tables.py")
            .arg(dir.path())
            .arg(visibility::vector(dir.path(), "i")?.to_string())
            .status()?
            .success()
    );
    wide_null_count(dir.path())?;
    typed_partitions_and_bounds(dir.path())?;
    for variant in ["classic", "multipart", "json", "parquet", "parsed"] {
        eprintln!("{variant}");
        let root = dir.path().join(variant);
        let mut reads = Vec::new();
        let plan = open_with(&root, None, |paths| reads.push(paths.to_vec()))?;
        if matches!(variant, "json" | "parquet") {
            assert!(
                reads
                    .iter()
                    .any(|group| group.iter().any(|p| p.contains("_sidecars/"))
                        && group
                            .iter()
                            .any(|p| p.ends_with("00000000000000000002.json"))),
                "{reads:?}"
            );
        } else {
            assert_eq!(reads.len(), 1);
        }
        count(Arc::clone(&plan), 5);
        let (rows, _) = scan(Arc::clone(&plan), None)?;
        let mut values = rows
            .into_iter()
            .map(|(_, id, p)| (id, p))
            .collect::<Vec<_>>();
        values.sort();
        assert_eq!(
            values,
            [
                (1, Some(7)),
                (2, None),
                (3, Some(7)),
                (4, Some(9)),
                (5, Some(10))
            ]
        );
        let (rows, reads) = scan(Arc::clone(&plan), Some(eq(col("part"), lit(7i64))))?;
        assert_eq!(rows.len(), 2);
        assert!(reads.iter().all(|p| p.contains("part=7/")), "{reads:?}");
        let (rows, reads) = scan(plan, Some(eq(col("id"), lit(4i64))))?;
        assert_eq!(rows.len(), 1);
        assert!(reads.iter().all(|p| p.contains("part=9/")), "{reads:?}");
        count(open(&root, Some(("version", "1".into())))?, 4);
        if variant == "classic" {
            count(open(&root, Some(("timestamp", "100500".into())))?, 3);
        }
    }
    Ok(())
}

fn wide_null_count(root: &Path) -> VortexResult<()> {
    let plan = open(&root.join("wide"), None)?;
    count(Arc::clone(&plan), 8);
    let (rows, _) = scan(plan, Some(is_not_null(col("x"))))?;
    assert_eq!(rows, [(0, 0, Some(7)), (2, 2, Some(9))]);
    Ok(())
}

fn typed_partitions_and_bounds(root: &Path) -> VortexResult<()> {
    for unit in ["ms", "us", "ns", "plain"] {
        let plan = open(&root.join(unit), None)?;
        count(Arc::clone(&plan), 1);
        let dtype = plan.dtype().as_struct_fields().field_by_index(2).unwrap();
        let ts = Scalar::try_new(dtype, Scalar::from(1_234_500i64).into_value())?;
        let (rows, _) = values(plan, Some(eq(col("ts"), lit(ts))))?;
        assert_eq!(rows.len(), 1, "{unit}");
        assert_eq!(
            rows[0]
                .1
                .as_extension()
                .to_storage_scalar()
                .as_primitive()
                .as_::<i64>(),
            Some(-1_234_000),
            "{unit}"
        );
        assert_eq!(rows[0].2.as_binary().value().unwrap().as_slice(), &[255, 0]);
    }
    Ok(())
}
