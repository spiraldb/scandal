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
//! A local host that opens objects only on an issued read.
#[path = "table/nested.rs"]
mod nested;
use hashbrown::HashMap;
use std::fs::{self, File};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{Int64Array, StructArray, UInt32Array};
use arrow_schema::{DataType, Field};
use arrow58::array::{ArrayRef, Int64Array as Input, RecordBatchIterator};
use arrow58::record_batch::RecordBatch;
use lance::Dataset;
use lance::dataset::{ColumnAlteration, NewColumnTransform, WriteParams};
use lance_file::version::LanceFileVersion;
use lance_table::format::{DeletionFileType, Manifest};
use lance_table::io::commit::ManifestNamingScheme;
use lance_table::io::deletion::relative_deletion_file_path;
use scandal::format::{Cardinality, FileFormat, Formats, Lookup, TableFormat};
use scandal::lookup::Entry;
use scandal::plan::{Cell, Plan, Span};
use scandal::scan::{Config, LinkEstimate, Progress, Query, Scan, Wanted};
use scandal::seam::Load;
use scandal::session::new_scan_session;
use scandal::values::Store;
use scandal_lance_table::{Lance, Table};
use vortex_array::VortexSessionExecute;
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::vortex_err;
use vortex_expr::{gt, lit};
use vortex_session::VortexSession;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Default)]
struct Output {
    columns: Vec<Vec<Option<i64>>>,
    count: usize,
    reads: HashMap<String, usize>,
    bytes: u64,
}

fn object(root: &Path, path: &str) -> scandal::plan::Object {
    scandal::plan::Object {
        name: root.join(path).into_os_string().into_encoded_bytes(),
        revision: b"lance-table-immutable".to_vec(),
    }
}

fn formats() -> Formats {
    Formats::new()
        .file(scandal_lance_file::Lance)
        .file(scandal_arrow::Arrow)
        .file(scandal_tablet::Tablet)
}

#[derive(Debug)]
struct CountOpens<F>(F, Arc<AtomicUsize>);

impl<F: FileFormat> FileFormat for CountOpens<F> {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn extensions(&self) -> &[&str] {
        self.0.extensions()
    }
    fn dense(&self) -> bool {
        self.0.dense()
    }
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        self.1.fetch_add(1, Ordering::Relaxed);
        FileFormat::open(&self.0, tail, session)
    }
}

#[test]
fn manifest_lookup_and_shared_readers() -> Result<()> {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data");
    let session = new_scan_session();
    let data = Arc::new(AtomicUsize::new(0));
    let deletes = Arc::new(AtomicUsize::new(0));
    let formats = Formats::new()
        .file(CountOpens(scandal_lance_file::Lance, Arc::clone(&data)))
        .file(CountOpens(scandal_arrow::Arrow, Arc::clone(&deletes)))
        .table(Lance);
    let request = Lance.open(
        root,
        &Default::default(),
        &formats,
        &session,
        LinkEstimate::OBJECT_STORE,
    )?;
    let Lookup::List(dir, listed) = request else {
        panic!("expected a manifest listing")
    };
    let paths = fs::read_dir(dir)?
        .map(|p| {
            Ok(Entry {
                path: p?.path().to_str().unwrap().to_owned(),
                ..Default::default()
            })
        })
        .collect::<std::io::Result<_>>()?;
    let Lookup::Whole(path, cell, loaded) = listed(paths)? else {
        panic!("expected a manifest")
    };
    let bytes = fs::read(&path)?;
    let store = Store::new(usize::MAX);
    let cell = cell(bytes.len() as u64, LinkEstimate::OBJECT_STORE)?;
    let load = |name: &str, revision: &[u8], expected_reads| -> Result<_> {
        let manifest = scandal::plan::Object {
            name: name.as_bytes().to_vec(),
            revision: revision.to_vec(),
        };
        let mut reads = 0;
        let answer = Load::new(&cell, &session, &[manifest])
            .with_store(
                Some(Arc::clone(&store)),
                LinkEstimate::OBJECT_STORE,
                Arc::new(|| 0),
                Default::default(),
            )
            .run(
                |span| {
                    reads += 1;
                    assert_eq!(
                        (span.object, span.offset, span.len as usize),
                        (0, 0, bytes.len())
                    );
                    Ok(ByteBuffer::copy_from(&bytes))
                },
                || unreachable!(),
            )?;
        assert_eq!(reads, expected_reads);
        Ok(answer)
    };
    load(&path, b"first", 1)?;
    let manifest = load(&path, b"first", 0)?;
    load(&path, b"replacement", 1)?;
    load("another-dataset", b"first", 1)?;
    let Lookup::Sizes(paths, sized) = loaded(manifest)? else {
        panic!("missing deletion length")
    };
    assert_eq!(paths.len(), 1);
    assert!(paths[0].starts_with(&format!("{root}/_deletions/")));
    let Lookup::Ready(table) = sized(vec![Some(fs::metadata(&paths[0])?.len())])? else {
        panic!("unexpected metadata read")
    };
    assert_eq!(table.count(), Some(Cardinality::Exact(2)));
    let Lookup::Ready(plan) = table.plan(None)? else {
        panic!("unexpected planning request")
    };
    assert_eq!(plan.objects().len(), 3);
    for _ in 0..2 {
        plan.get(0)?;
    }
    assert_eq!(data.load(Ordering::Relaxed), 2);
    assert_eq!(deletes.load(Ordering::Relaxed), 0);
    for _ in 0..2 {
        let query = Query {
            rows: None,
            filter: None,
            emit: scandal::fields::Path::project(plan.dtype(), vec![])?,
            ordered: true,
            wanted: Wanted::All,
        };
        let (_, count) = by_name(Path::new(root), Arc::clone(&plan), query, 0, &session)?;
        assert_eq!(count, 2);
    }
    assert_eq!(deletes.load(Ordering::Relaxed), 1);
    Ok(())
}

fn listing(
    root: &Path,
    manifest: &Manifest,
    session: &vortex_session::VortexSession,
) -> Result<(Table, Vec<String>)> {
    let mut paths = vec![];
    let mut listing = HashMap::new();
    for dir in ["data", "_deletions"] {
        for file in root.join(dir).read_dir()? {
            let file = file?;
            let path = file.path().strip_prefix(root)?.to_str().unwrap().to_owned();
            listing.insert(path.clone(), (paths.len() as u32, file.metadata()?.len()));
            paths.push(path);
        }
    }
    let table = Table::with_formats(
        manifest,
        root.to_str().unwrap(),
        move |path| {
            listing
                .get(path)
                .copied()
                .ok_or_else(|| vortex_err!("unknown {path}"))
        },
        session,
        LinkEstimate::OBJECT_STORE,
        formats(),
    )?;
    Ok((table, paths))
}

fn scan(
    root: &Path,
    manifest: &Manifest,
    project: &[i32],
    filter: Option<(i32, i64)>,
) -> Result<Output> {
    scan_with(root, manifest, project, filter, None)
}

fn scan_with(
    root: &Path,
    manifest: &Manifest,
    project: &[i32],
    filter: Option<(i32, i64)>,
    store: Option<Arc<scandal::values::Store>>,
) -> Result<Output> {
    let session = new_scan_session();
    let (table, paths) = listing(root, manifest, &session)?;
    let predicate = filter
        .map(|(id, bound)| gt(table.column(id)?, lit(bound)).bind(table.plan.dtype()))
        .transpose()?;
    let query = || -> Result<Query> {
        Ok(Query {
            rows: None,
            filter: predicate.clone(),
            emit: scandal::fields::Path::project(table.plan.dtype(), table.projection(project)?)?,
            ordered: true,
            wanted: Wanted::All,
        })
    };
    let named = by_name(
        root,
        Arc::clone(&table.plan),
        query()?,
        project.len(),
        &session,
    );
    let query = query()?;
    let config = Config {
        memory: 1 << 20,
        link: LinkEstimate::OBJECT_STORE,
        store,
        ..Config::new(session.clone())
    };
    let scan = Scan::open(table.plan, query, config)?;
    let mut worker = scan.worker();
    let mut ctx = session.create_execution_ctx();
    let mut output = Output {
        columns: vec![vec![]; project.len()],
        ..Default::default()
    };
    let mut opened = HashMap::new();
    loop {
        let action = worker.step(|| 0)?;
        if matches!(action, Progress::Continue | Progress::Idle)
            && let Some(read) = scan.next_read(0)
        {
            let span = read.span();
            let path = &paths[span.object as usize];
            let file = opened
                .entry(span.object)
                .or_insert_with(|| File::open(root.join(path)).unwrap());
            let mut bytes = vec![0; span.len as usize];
            file.read_exact_at(&mut bytes, span.offset)?;
            *output.reads.entry(path.clone()).or_default() += 1;
            read.complete(0, Ok(ByteBuffer::copy_from(&bytes)));
            continue;
        }
        match action {
            Progress::Output(batch) => {
                if project.is_empty() {
                    continue;
                }
                let schema = session.arrow().to_arrow_schema(batch.array.dtype())?;
                let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
                let array = batch.array.execute_arrow(Some(&target), &mut ctx)?;
                let rows = array.as_any().downcast_ref::<StructArray>().unwrap();
                for (out, column) in output.columns.iter_mut().zip(rows.columns()) {
                    out.extend(column.as_any().downcast_ref::<Int64Array>().unwrap().iter());
                }
            }
            Progress::Continue => {}
            Progress::Done => {
                let stats = scan.stats();
                output.count = stats.rows_delivered as usize;
                output.bytes = stats.bytes_read;
                assert_eq!(opened.len(), output.reads.len());
                // The naive frontier skips statistics, so it may fail on a file that this engine
                // never read, and only then.
                match named {
                    Ok(named) => assert_eq!(named, (output.columns.clone(), output.count)),
                    Err(error) => assert!(output.reads.is_empty(), "{error}"),
                }
                return Ok(output);
            }
            Progress::Idle => panic!(
                "no outstanding reads for {project:?}, issued {:?}",
                output.reads
            ),
        }
    }
}

/// The table through the scan, which is given no object: every file is read by
/// the name that its fragment lists it under. The columns and the number of rows.
fn by_name(
    root: &Path,
    plan: Arc<Plan>,
    query: Query,
    columns: usize,
    session: &VortexSession,
) -> Result<(Vec<Vec<Option<i64>>>, usize)> {
    let answer = image::scan(plan, query, session, Default::default(), |name, span| {
        let file = File::open(root.join(std::str::from_utf8(name.name.as_slice()).unwrap()))
            .map_err(|e| vortex_err!("{e}"))?;
        let mut bytes = vec![0; (span.end - span.start) as usize];
        file.read_exact_at(&mut bytes, span.start)
            .map_err(|e| vortex_err!("{e}"))?;
        Ok(ByteBuffer::copy_from(&bytes))
    })?;
    let (mut out, mut count, mut ctx) = (vec![vec![]; columns], 0, session.create_execution_ctx());
    for batch in answer.batches {
        let array = batch.array;
        count += array.len();
        if columns == 0 {
            continue;
        }
        let schema = session.arrow().to_arrow_schema(array.dtype())?;
        let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
        let array = array.execute_arrow(Some(&target), &mut ctx)?;
        let rows = array.as_any().downcast_ref::<StructArray>().unwrap();
        for (out, column) in out.iter_mut().zip(rows.columns()) {
            out.extend(column.as_any().downcast_ref::<Int64Array>().unwrap().iter());
        }
    }
    Ok((out, count))
}

async fn write(root: &Path, keys: &[i64], size: usize, modulus: i64) -> Result<Manifest> {
    let array = |values: Vec<i64>| Arc::new(Input::from(values)) as ArrayRef;
    let batch = RecordBatch::try_from_iter_with_nullable([
        ("drop_me", array(vec![42; keys.len()]), false),
        ("id", array(keys.to_vec()), true),
        ("other", array(keys.iter().map(|x| x + 7).collect()), true),
    ])?;
    let schema = batch.schema();
    let mut dataset = Dataset::write(
        RecordBatchIterator::new([Ok(batch)], schema),
        root.to_str().unwrap(),
        Some(WriteParams {
            max_rows_per_file: size,
            max_rows_per_group: size,
            enable_v2_manifest_paths: modulus == 2,
            data_storage_version: Some(LanceFileVersion::V2_1),
            ..Default::default()
        }),
    )
    .await?;
    dataset.drop_columns(&["drop_me"]).await?;
    dataset
        .alter_columns(&[ColumnAlteration::new("id".into()).rename("key_id".into())])
        .await?;
    dataset
        .add_columns(
            NewColumnTransform::SqlExpressions(vec![("derived".into(), "key_id * 3".into())]),
            None,
            None,
        )
        .await?;
    dataset.delete(&format!("key_id % {modulus} = 0")).await?;
    let version = dataset.version_id();
    for entry in root.join("_versions").read_dir()? {
        let path = entry?.path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if ManifestNamingScheme::detect_scheme(name).and_then(|s| s.parse_version(name))
            == Some(version)
        {
            let bytes = fs::read(path)?;
            assert!(Table::manifest(&bytes, version + 1).is_err());
            return Ok(Table::manifest(&bytes, version)?);
        }
    }
    Err("missing manifest".into())
}

fn check_count(
    root: &Path,
    manifest: &Manifest,
    bounds: (u64, u64),
    expected: u64,
    needed: &[String],
) -> Result<()> {
    let session = new_scan_session();
    let (table, paths) = listing(root, manifest, &session)?;
    let count = table.plan.count(&session);
    assert_eq!((count.lower, count.upper), bounds);
    let files = paths
        .iter()
        .map(|path| fs::read(root.join(path)))
        .collect::<std::io::Result<Vec<_>>>()?;
    let (states, reads) = image::reduce(
        table.plan,
        &session,
        &files,
        |i| object(root, &paths[i]),
        vec![AggRequest::row_count()],
        None,
    );
    assert_eq!(states, vec![expected.into()]);
    for (path, reads) in paths.iter().zip(reads) {
        assert_eq!(
            reads > 0,
            needed.contains(path),
            "{path} read {reads} times"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_deletion_batch_keeps_every_row() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    let mut manifest = write(root, &[1, 2, 3, 4], 4, 2).await?;
    let fragment = &mut Arc::make_mut(&mut manifest.fragments)[0];
    let file = fragment.deletion_file.as_mut().unwrap();
    file.file_type = DeletionFileType::Array;
    file.num_deleted_rows = None;
    let path = relative_deletion_file_path(fragment.id, file);
    let offsets = Arc::new(UInt32Array::from(Vec::<u32>::new())) as arrow_array::ArrayRef;
    let batch = arrow_array::RecordBatch::try_from_iter([("row_id", offsets)])?;
    let mut writer =
        arrow_ipc::writer::FileWriter::try_new(File::create(root.join(&path))?, &batch.schema())?;
    writer.write(&batch)?;
    writer.finish()?;

    let result = scan(root, &manifest, &[manifest.schema.fields[0].id], None)?;
    assert_eq!(result.columns[0], [Some(1), Some(2), Some(3), Some(4)]);
    assert_eq!(result.reads[&path], 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn random_tables() -> Result<()> {
    let mut state = 17_u64;
    let mut random = || {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        (state >> 32) as usize
    };
    let mut totals = [0_u64; 5];
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(12, |s| s.parse().unwrap());
    let first = std::env::var("SCANDAL_SEED").map_or(0, |s| s.parse().unwrap());
    for case in 0..first + cases {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("events.lance");
        let size = 12000 + random() % 2000;
        let parts = 1 + random() % 3;
        let modulus = if case % 2 == 0 { 101 } else { 2 };
        let keys: Vec<_> = (0..size * parts)
            .map(|_| (random() % 50000) as i64)
            .collect();
        let bound = (random() % 50000) as i64;
        if case < first {
            continue;
        }
        let mut manifest = write(&root, &keys, size, modulus).await?;
        assert_eq!(manifest.fragments.len(), parts);
        let kind = if modulus == 2 {
            DeletionFileType::Bitmap
        } else {
            DeletionFileType::Array
        };
        for f in manifest.fragments.iter() {
            assert_eq!(f.files.len(), 2);
            assert_eq!(f.deletion_file.as_ref().unwrap().file_type, kind);
        }
        let [key, other, derived] = std::array::from_fn(|i| manifest.schema.fields[i].id);
        for (project, filter) in [
            (vec![], None),
            (vec![other, key], Some((key, bound))),
            (vec![derived], None),
            (vec![derived, key], Some((key, bound))),
            (vec![other], Some((derived, 3 * bound))),
        ] {
            let result = scan(&root, &manifest, &project, filter)?;
            let live: Vec<_> = keys
                .iter()
                .copied()
                .filter(|x| x % modulus != 0 && (filter.is_none() || *x > bound))
                .collect();
            assert_eq!(result.count, live.len());
            for (&id, column) in project.iter().zip(&result.columns) {
                let expected = live.iter().map(|&x| {
                    Some(if id == key {
                        x
                    } else if id == other {
                        x + 7
                    } else {
                        x * 3
                    })
                });
                assert!(
                    column.iter().copied().eq(expected),
                    "case {case} field {id}"
                );
            }
            for (f, fragment) in manifest.fragments.iter().zip(keys.chunks(size)) {
                // A filter can exclude an entire fragment before its deletes
                // or projected siblings are needed. Check that against source rows.
                let candidate = |x: i64| filter.is_none() || x > bound;
                let any = fragment.iter().any(|&x| candidate(x));
                let visible = fragment.iter().any(|&x| candidate(x) && x % modulus != 0);
                let path = relative_deletion_file_path(f.id, f.deletion_file.as_ref().unwrap());
                let reads = result.reads.get(&path).copied().unwrap_or(0);
                assert!(
                    (usize::from(any)..=1).contains(&reads),
                    "case {case} {path} read {reads} times"
                );
                for file in &f.files {
                    let wanted = file
                        .fields
                        .iter()
                        .any(|&id| project.contains(&id) || filter.is_some_and(|(k, _)| k == id));
                    let path = format!("data/{}", file.path);
                    let opened = result.reads.contains_key(&path);
                    let tested = file
                        .fields
                        .iter()
                        .any(|&id| filter.is_some_and(|(k, _)| k == id));
                    assert!(!opened || wanted, "case {case} read unrelated {path}");
                    assert!(
                        opened || !(tested || visible && wanted),
                        "case {case} skipped {path}"
                    );
                    totals[0] += 1;
                    totals[1] += u64::from(opened);
                }
                totals[2] += reads as u64;
            }
            totals[3] += result.reads.values().sum::<usize>() as u64;
            totals[4] += result.bytes;
        }

        // Drop selected cardinalities from the manifest. Only these fragments'
        // deletion files should be touched, for both array and bitmap deletes.
        let mut partial = manifest.clone();
        let mut needed = vec![];
        let mut known = 0;
        let mut expected = 0;
        for (i, (f, rows)) in Arc::make_mut(&mut partial.fragments)
            .iter_mut()
            .zip(keys.chunks(size))
            .enumerate()
        {
            let live = rows.iter().filter(|&&key| key % modulus != 0).count() as u64;
            expected += live;
            if (case / 2) & (1 << i) == 0 {
                known += live;
            } else {
                let file = f.deletion_file.as_mut().unwrap();
                file.num_deleted_rows = None;
                needed.push(relative_deletion_file_path(f.id, file));
            }
        }
        let upper = known + (size * needed.len()) as u64;
        check_count(&root, &partial, (known, upper), expected, &needed)?;

        // Model a fragment predating the nullable column, keeping the actual files on disk.
        Arc::make_mut(&mut manifest.fragments)[0].files.pop();
        let result = scan(&root, &manifest, &[derived], None)?;
        let expected = keys
            .iter()
            .enumerate()
            .filter(|(_, x)| **x % modulus != 0)
            .map(|(i, x)| (i >= size).then_some(x * 3));
        assert!(result.columns[0].iter().copied().eq(expected));
        let result = scan(&root, &manifest, &[key], Some((derived, 0)))?;
        let first = &manifest.fragments[0];
        assert!(!result.reads.contains_key(&relative_deletion_file_path(
            first.id,
            first.deletion_file.as_ref().unwrap()
        )));
        assert!(
            !result
                .reads
                .contains_key(&format!("data/{}", first.files[0].path))
        );
        let expected = keys[size..]
            .iter()
            .copied()
            .filter(|x| x % modulus != 0)
            .map(Some);
        assert!(result.columns[0].iter().copied().eq(expected));
    }
    eprintln!("{cases} tables [listed data, opened data, deletes, reads, bytes] {totals:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_footer_and_delete_across_batches() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("large.lance");
    let keys: Vec<i64> = (0..100_000).collect();
    let manifest = write(&root, &keys, keys.len(), 2).await?;
    let f = &manifest.fragments[0];
    let deletion = relative_deletion_file_path(f.id, f.deletion_file.as_ref().unwrap());
    let [key, other, added] = std::array::from_fn(|i| manifest.schema.fields[i].id);
    let store = scandal::values::Store::new(1 << 24);
    let run = || scan_with(&root, &manifest, &[key, other], None, Some(store.clone()));
    let result = run()?;
    let warm = run()?;
    assert_eq!(result.columns, warm.columns);
    assert!(!warm.reads.contains_key(&deletion));
    // Identical manifest and relative names under a different dataset root.
    let copy = tmp.path().join("copy.lance");
    for dir in ["data", "_deletions"] {
        fs::create_dir_all(copy.join(dir))?;
        for file in root.join(dir).read_dir()? {
            let file = file?;
            fs::hard_link(file.path(), copy.join(dir).join(file.file_name()))?;
        }
    }
    let other_root = scan_with(&copy, &manifest, &[key, other], None, Some(store.clone()))?;
    assert_eq!(other_root.reads, result.reads);
    assert_eq!(result.reads[&deletion], 1);
    assert_eq!(result.reads.len(), 2);
    assert!(
        result.columns[0]
            .iter()
            .copied()
            .eq((1..100_000).step_by(2).map(Some))
    );
    assert!(
        result.columns[1]
            .iter()
            .copied()
            .eq((1..100_000).step_by(2).map(|x| Some(x + 7)))
    );
    eprintln!(
        "two fields, one file: {} reads, {} bytes",
        result.reads.values().sum::<usize>(),
        result.bytes
    );
    let empty = scan(&root, &manifest, &[added], Some((key, 100_000)))?;
    assert_eq!(empty.count, 0);
    eprintln!(
        "row rejection: {} files, {} deletes, {} reads, {} bytes",
        empty.reads.len(),
        empty.reads.get(&deletion).copied().unwrap_or(0),
        empty.reads.values().sum::<usize>(),
        empty.bytes
    );
    // An inconsistent deletion count is visible only when the cell is needed.
    let mut missing = manifest;
    let first = &mut Arc::make_mut(&mut missing.fragments)[0];
    first.deletion_file.as_mut().unwrap().num_deleted_rows = Some(1);
    first.files.pop();
    assert!(scan(&root, &missing, &[], None).is_err());
    let skipped = scan(&root, &missing, &[key], Some((added, 0)))?;
    assert_eq!(skipped.count, 0);
    assert!(skipped.reads.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nullability_changes_without_rewriting_data() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("evolved.lance");
    let values = || Arc::new(Input::from(vec![3, 5, 8])) as ArrayRef;
    let batch = RecordBatch::try_from_iter_with_nullable([
        ("required", values(), false),
        ("optional", values(), true),
        (
            "empty",
            Arc::new(Input::from(vec![None; 3])) as ArrayRef,
            true,
        ),
    ])?;
    let schema = batch.schema();
    let mut dataset = Dataset::write(
        RecordBatchIterator::new([Ok(batch)], schema),
        root.to_str().unwrap(),
        Some(WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_1),
            ..Default::default()
        }),
    )
    .await?;
    fs::create_dir_all(root.join("_deletions"))?;
    let store = scandal::values::Store::new(1 << 20);
    let ids = [
        dataset.manifest().schema.fields[0].id,
        dataset.manifest().schema.fields[1].id,
    ];
    let before = scan_with(&root, dataset.manifest(), &ids, None, Some(store.clone()))?;
    assert!(before.bytes > 0);
    dataset
        .alter_columns(&[
            ColumnAlteration::new("required".into()).set_nullable(true),
            ColumnAlteration::new("optional".into()).set_nullable(false),
        ])
        .await?;
    fs::create_dir_all(root.join("_deletions"))?;
    let manifest = dataset.manifest();
    let [required, optional, empty] = std::array::from_fn(|i| manifest.schema.fields[i].id);
    let result = scan_with(&root, manifest, &[required, optional], None, Some(store))?;
    assert_eq!(result.bytes, 0);
    assert_eq!(result.columns, before.columns);
    assert_eq!(result.columns, vec![vec![Some(3), Some(5), Some(8)]; 2]);

    // A corrupt manifest must not turn an all-null page into required values.
    let mut invalid = manifest.clone();
    invalid.schema.fields[2].nullable = false;
    assert!(scan(&root, &invalid, &[empty], None).is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fragment_combines_arrow_with_lance_by_manifest_index() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    let keys = [1, 2, 3, 4, 5, 6];
    let mut manifest = write(root, &keys, keys.len(), 2).await?;
    let project = [1, 2, 3];
    let expected = scan(root, &manifest, &project, Some((1, 1)))?;
    let fragment = &mut Arc::make_mut(&mut manifest.fragments)[0];
    let file = &mut fragment.files[0];
    file.path = "foreign.arrow".into();
    let batch = arrow_array::RecordBatch::try_from_iter([
        (
            "unused",
            Arc::new(Int64Array::from(vec![42; keys.len()])) as arrow_array::ArrayRef,
        ),
        ("old", Arc::new(Int64Array::from(keys.to_vec()))),
        (
            "second",
            Arc::new(Int64Array::from_iter_values(keys.map(|k| k + 7))),
        ),
    ])?;
    let mut writer = arrow_ipc::writer::FileWriter::try_new(
        File::create(root.join("data").join(&file.path))?,
        &batch.schema(),
    )?;
    writer.write(&batch)?;
    writer.finish()?;
    fragment.physical_rows = None;
    let actual = scan(root, &manifest, &project, Some((1, 1)))?;
    assert_eq!(actual.columns, expected.columns);
    assert_eq!(actual.columns[0], [Some(3), Some(5)]);
    assert!(actual.reads.contains_key("data/foreign.arrow"));
    Ok(())
}

#[path = "../../scandal-tablet/tests/fixture/mod.rs"]
mod tablet;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fragment_deletes_reach_sibling_files_and_counts() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    let keys = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
    let mut manifest = write(root, &keys, 6, 2).await?;
    let rows = keys[..6]
        .iter()
        .map(|&id| tablet::Row {
            id,
            city: None,
            price: 0.,
            tags: vec![],
        })
        .collect::<Vec<_>>();
    let bytes = tablet::write(
        &[rows[..3].to_vec(), rows[3..].to_vec()],
        &[None, Some(vec![true, true, false])],
    );
    let file = &mut Arc::make_mut(&mut manifest.fragments)[0].files[0];
    file.path = "keys.tablet".into();
    file.fields = [manifest.schema.fields[0].id].into();
    file.column_indices = [0].into();
    fs::write(root.join("data").join(&file.path), bytes)?;
    // Lance deletes even keys. Tablet deletes 4 and 5 in the first fragment.
    // The other three survivors are known from the second fragment's manifest.
    let first = &manifest.fragments[0];
    let deletes = relative_deletion_file_path(first.id, first.deletion_file.as_ref().unwrap());
    check_count(
        root,
        &manifest,
        (3, 6),
        5,
        &["data/keys.tablet".into(), deletes],
    )?;
    let [key, derived] = [manifest.schema.fields[0].id, manifest.schema.fields[2].id];
    let expected = [1, 3, 7, 9, 11];
    assert_eq!(scan(root, &manifest, &[], None)?.count, expected.len());
    assert_eq!(
        scan(root, &manifest, &[derived], None)?.columns[0],
        expected.map(|key| Some(3 * key))
    );
    assert_eq!(
        scan(root, &manifest, &[key], None)?.columns[0],
        expected.map(Some)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manifest_columns_share_one_tail_read() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("small.lance");
    let keys: Vec<i64> = (0..100_000).collect();
    let manifest = write(&root, &keys, keys.len(), 2).await?;
    let path = format!("data/{}", manifest.fragments[0].files[0].path);
    assert!(root.join(&path).metadata()?.len() > 64 << 10);
    let fields = &manifest.schema.fields;
    let result = scan(&root, &manifest, &[fields[0].id, fields[1].id], None)?;
    assert_eq!(result.count, 50_000);
    assert_eq!(result.reads[&path], 1);
    Ok(())
}

#[path = "../../scandal/tests/support/aggregate.rs"]
mod aggregate;
#[path = "../../scandal/tests/support/image.rs"]
mod image;
use scandal::plan::{AggRequest, IntegerSum, SumWidth};
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::{max::Max, min::Min};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_renamed_column_after_deletes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let manifest = write(root, &[2, 3, 8, 5, 5, 5], 3, 2).await?;
    let session = new_scan_session();
    let (table, paths) = listing(root, &manifest, &session)?;
    let files = paths
        .iter()
        .map(|p| fs::read(root.join(p)))
        .collect::<std::io::Result<Vec<_>>>()?;
    let input = table.column(1)?.bind(table.plan.dtype())?;
    let requests = [
        Min.bind(Default::default()),
        Max.bind(Default::default()),
        IntegerSum.bind(SumWidth::Wide),
    ]
    .map(|func| AggRequest::expr(input.clone(), func));
    let (actual, _) = image::reduce(
        table.plan.clone(),
        &session,
        &files,
        |i| object(root, &paths[i]),
        requests.clone().into(),
        None,
    );
    let (v, _) = aggregate::reduce(table.plan, &session, &files, requests.into(), None, None);
    assert_eq!(actual, v);
    assert_eq!(v[..2], [3i64.into(), 5i64.into()]);
    assert_eq!(IntegerSum::wide_value(&v[2])?, Some(18));
    Ok(())
}

#[path = "../../scandal/tests/support/shares.rs"]
mod shares;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shares_match_source() -> Result<()> {
    let session = new_scan_session();
    for modulus in [2, 101] {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("events.lance");
        let keys: Vec<_> = (0..9000).map(|x| x * 7919 % 9001).collect();
        let mut manifest = write(&root, &keys, 3000, modulus).await?;
        // The last field of the first fragment is absent.
        Arc::make_mut(&mut manifest.fragments)[0].files.pop();
        let (table, paths) = listing(&root, &manifest, &session)?;
        let files = paths
            .iter()
            .map(|path| Ok((object(&root, path), fs::read(root.join(path))?)))
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(table.plan.rows(), 9000);
        shares::check(
            || Arc::clone(&table.plan),
            &files,
            &session,
            "key_id",
            &[0, 1, 2],
            keys.iter()
                .enumerate()
                .filter(|(_, k)| **k % modulus != 0)
                .map(|(i, &k)| {
                    (
                        i as u64,
                        vec![
                            k.into(),
                            (k + 7).into(),
                            (i >= 3000).then_some(k * 3).into(),
                        ],
                    )
                }),
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn count_extent_and_absent_physical_rows() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("counts.lance");
    let keys: Vec<i64> = (0..90).map(|i| i + 1).collect();
    let with_deletes = write(&root, &keys, 30, 3).await?;
    assert_eq!(with_deletes.fragments.len(), 3);
    let expected_live: Vec<i64> = keys.iter().copied().filter(|x| x % 3 != 0).collect();

    let session = new_scan_session();
    let read_files = |paths: &[String]| {
        paths
            .iter()
            .map(|p| fs::read(root.join(p)))
            .collect::<std::io::Result<Vec<_>>>()
    };

    // Without deletes: exact extent and COUNT(*) read zero files (no fragment footers).
    let mut no_deletes = with_deletes.clone();
    for f in Arc::make_mut(&mut no_deletes.fragments) {
        f.deletion_file = None;
    }
    let (table, paths) = listing(&root, &no_deletes, &session)?;
    assert_eq!(table.plan.rows(), keys.len() as u64);
    let files = read_files(&paths)?;
    let (states, reads) = image::reduce(
        Arc::clone(&table.plan),
        &session,
        &files,
        |i| object(&root, &paths[i]),
        vec![AggRequest::row_count()],
        None,
    );
    assert_eq!(states, vec![(keys.len() as u64).into()]);
    assert!(reads.iter().all(|&n| n == 0), "{reads:?}");
    let projected = scan(&root, &no_deletes, &[], None)?;
    assert_eq!(projected.count, keys.len());
    assert!(projected.reads.is_empty());

    // With deletes across three fragments: exact extent, zero fragment footer reads,
    // and zero deletion-file reads when num_deleted_rows is recorded on every fragment.
    let (table, paths) = listing(&root, &with_deletes, &session)?;
    assert_eq!(table.plan.rows(), keys.len() as u64);
    let files = read_files(&paths)?;
    let (states, reads) = image::reduce(
        Arc::clone(&table.plan),
        &session,
        &files,
        |i| object(&root, &paths[i]),
        vec![AggRequest::row_count()],
        None,
    );
    assert_eq!(states, vec![(expected_live.len() as u64).into()]);
    assert!(reads.iter().all(|&n| n == 0), "{reads:?}");

    // When num_deleted_rows equals physical_rows on a fragment, its deletion file is also skipped;
    // when num_deleted_rows is absent on another fragment, only that fragment's deletion file is read.
    let mut all_deleted_first = with_deletes.clone();
    Arc::make_mut(&mut all_deleted_first.fragments)[0]
        .deletion_file
        .as_mut()
        .unwrap()
        .num_deleted_rows = Some(30);
    Arc::make_mut(&mut all_deleted_first.fragments)[1]
        .deletion_file
        .as_mut()
        .unwrap()
        .num_deleted_rows = None;
    let second_del = relative_deletion_file_path(
        all_deleted_first.fragments[1].id,
        all_deleted_first.fragments[1]
            .deletion_file
            .as_ref()
            .unwrap(),
    );
    let (table, paths) = listing(&root, &all_deleted_first, &session)?;
    let files = read_files(&paths)?;
    let (states, reads) = image::reduce(
        Arc::clone(&table.plan),
        &session,
        &files,
        |i| object(&root, &paths[i]),
        vec![AggRequest::row_count()],
        None,
    );
    let remaining_live = keys[30..].iter().filter(|&&x| x % 3 != 0).count() as u64;
    assert_eq!(states, vec![remaining_live.into()]);
    for (path, &count) in paths.iter().zip(&reads) {
        if path == &second_del {
            assert_eq!(count, 1, "expected single delete read on {path}");
        } else {
            assert_eq!(count, 0, "unexpected read on {path}");
        }
    }

    // Absent physical_rows (None or Some(0)) falls back to the 2^40 lazy directory stride,
    // reads a footer for each fragment missing its count (to learn physical_rows), skips every
    // deletion file whose num_deleted_rows is recorded, and still returns exact rows and positions.
    let [key, other, derived] = std::array::from_fn(|i| with_deletes.schema.fields[i].id);
    for absent in [None, Some(0)] {
        let mut legacy = with_deletes.clone();
        Arc::make_mut(&mut legacy.fragments)[1].physical_rows = absent;
        let (table, paths) = listing(&root, &legacy, &session)?;
        assert_eq!(table.plan.rows(), 3 * scandal::plan::Directory::STRIDE);
        let files = read_files(&paths)?;
        let (states, reads) = image::reduce(
            Arc::clone(&table.plan),
            &session,
            &files,
            |i| object(&root, &paths[i]),
            vec![AggRequest::row_count()],
            None,
        );
        assert_eq!(states, vec![(expected_live.len() as u64).into()]);
        let probed = format!("data/{}", legacy.fragments[1].files[0].path);
        for (path, &count) in paths.iter().zip(&reads) {
            if path == &probed {
                assert_eq!(count, 1, "expected one read on {path}");
            } else {
                assert_eq!(count, 0, "unexpected read on {path}");
            }
        }
        let full = scan(&root, &legacy, &[key, other, derived], None)?;
        assert_eq!(full.count, expected_live.len());
        assert_eq!(
            full.columns[0],
            expected_live.iter().copied().map(Some).collect::<Vec<_>>()
        );
        assert_eq!(
            full.columns[1],
            expected_live
                .iter()
                .map(|&x| Some(x + 7))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            full.columns[2],
            expected_live
                .iter()
                .map(|&x| Some(x * 3))
                .collect::<Vec<_>>()
        );
        let share_files = paths
            .iter()
            .zip(&files)
            .map(|(path, bytes)| (object(&root, path), bytes.as_slice()))
            .collect::<Vec<_>>();
        shares::check(
            || Arc::clone(&table.plan),
            &share_files,
            &session,
            "key_id",
            &[0, 1, 2],
            keys.iter()
                .enumerate()
                .filter(|(_, k)| **k % 3 != 0)
                .map(|(i, &k)| {
                    let at = (i / 30) as u64 * scandal::plan::Directory::STRIDE + (i % 30) as u64;
                    (at, vec![k.into(), (k + 7).into(), (k * 3).into()])
                }),
        );
    }

    // Mixed fragment states in one table:
    // - fragment 0: partial deletes (10 of 30 deleted)
    // - fragment 1: all deleted (30 of 30 deleted)
    // - fragment 2: none deleted (deletion_file = None, 0 of 30 deleted)
    // Compare COUNT(*) (0 reads) against a row scan that reads partial deletes.
    let mut mixed = with_deletes.clone();
    {
        let frags = Arc::make_mut(&mut mixed.fragments);
        frags[1].deletion_file.as_mut().unwrap().num_deleted_rows = Some(30);
        frags[2].deletion_file = None;
    }
    let scanned_mixed = scan(&root, &mixed, &[], None)?;
    let expected_mixed = keys[..30].iter().filter(|&&x| x % 3 != 0).count() + 30;
    assert_eq!(scanned_mixed.count, expected_mixed);
    let frag0_del = relative_deletion_file_path(
        mixed.fragments[0].id,
        mixed.fragments[0].deletion_file.as_ref().unwrap(),
    );
    assert_eq!(scanned_mixed.reads.get(&frag0_del), Some(&1));
    let (table, paths) = listing(&root, &mixed, &session)?;
    let files = read_files(&paths)?;
    let (states, reads) = image::reduce(
        Arc::clone(&table.plan),
        &session,
        &files,
        |i| object(&root, &paths[i]),
        vec![AggRequest::row_count()],
        None,
    );
    assert_eq!(states, vec![(expected_mixed as u64).into()]);
    assert!(
        reads.iter().all(|&n| n == 0),
        "expected 0 reads, got {reads:?}"
    );

    // Drop `derived` from fragment 0 so fragment 0 has constant NULL `derived`,
    // while fragments 1 and 2 have `derived = key_id * 3` (non-null).
    let mut partial_null = with_deletes.clone();
    let mut sentinel = with_deletes.clone();
    let derived_file = Arc::make_mut(&mut sentinel.fragments)[0]
        .files
        .last_mut()
        .unwrap();
    Arc::make_mut(&mut derived_file.column_indices)[0] = -1;
    Arc::make_mut(&mut partial_null.fragments)[0].files.pop();
    let (table, paths) = listing(&root, &partial_null, &session)?;
    let files = read_files(&paths)?;

    // COUNT(nullable_col `derived`) over `partial_null` must read deletes on non-null fragments and match row count.
    let count_derived = AggRequest::expr(
        table.column(derived)?.bind(table.plan.dtype())?,
        vortex_array::aggregate_fn::fns::count::Count.bind(Default::default()),
    );
    let (states, reads) = image::reduce(
        Arc::clone(&table.plan),
        &session,
        &files,
        |i| object(&root, &paths[i]),
        vec![count_derived],
        None,
    );
    let scanned_derived = scan(&root, &partial_null, &[derived], None)?;
    assert_eq!(
        scan(&root, &sentinel, &[derived], None)?.columns,
        scanned_derived.columns
    );
    let expected_non_null = scanned_derived.columns[0]
        .iter()
        .filter(|v| v.is_some())
        .count() as u64;
    assert_eq!(states, vec![expected_non_null.into()]);
    let frag1_del = relative_deletion_file_path(
        partial_null.fragments[1].id,
        partial_null.fragments[1].deletion_file.as_ref().unwrap(),
    );
    assert_eq!(
        reads[paths.iter().position(|p| p == &frag1_del).unwrap()],
        1
    );

    // Two overlapping delete sources stacked on one Lance fragment (deleting row 2 in both):
    // must not double-subtract sums and must match a scan that reads both delete sources.
    let (frag0_table, frag0_paths) = {
        let mut one = with_deletes.clone();
        Arc::make_mut(&mut one.fragments).truncate(1);
        listing(&root, &one, &session)?
    };
    let frag0_files = read_files(&frag0_paths)?;
    let extra_zone = scandal::condition::ZoneTable::from_zones(
        vortex_array::dtype::DType::Bool(vortex_array::dtype::Nullability::NonNullable),
        [30].into(),
        &[scandal::condition::Zone {
            min: Some(false.into()),
            upper: Some(scandal::condition::InclusiveUpper(true.into())),
            min_exact: true,
            max_exact: true,
            null_count: Some(0),
            sum: Some(3u64.into()),
            ..Default::default()
        }],
        &mut session.create_execution_ctx(),
    )?;
    // Row index 2 has key 3 (already deleted by `% 3 == 0`), rows 0 and 1 have keys 1 and 2 (newly deleted).
    let extra_set = scandal::kernel::RowSet::from_indices(vec![0, 1, 2])?;
    let extra_flags = scandal::plan::ColumnPlan::flags(30, scandal::plan::Cell::ready(extra_set))
        .with_zones(scandal::plan::Cell::ready(extra_zone));
    let frag0 = Arc::try_unwrap(frag0_table.plan.get(0)?).unwrap();
    let objects = frag0.objects().to_vec();
    let stacked = Arc::new(
        scandal::plan::Plan::deletes(Arc::new(frag0.with_objects([])?), Arc::new(extra_flags))?
            .with_objects(objects)?,
    );
    let (states, reads) = image::reduce(
        Arc::clone(&stacked),
        &session,
        &frag0_files,
        |i| object(&root, &frag0_paths[i]),
        vec![AggRequest::row_count()],
        None,
    );
    let expected_stacked = (0..30usize)
        .filter(|&i| keys[i] % 3 != 0 && ![0, 1, 2].contains(&i))
        .count() as u64;
    assert_eq!(states, vec![expected_stacked.into()]);
    assert_eq!(
        reads[frag0_paths.iter().position(|p| p == &frag0_del).unwrap()],
        1,
        "overlapping delete sources must read the deletion file"
    );

    // Invalid num_deleted_rows > physical_rows is rejected as an error, never a wrong answer.
    let mut bad_manifest = with_deletes;
    Arc::make_mut(&mut bad_manifest.fragments)[0]
        .deletion_file
        .as_mut()
        .unwrap()
        .num_deleted_rows = Some(31);
    assert!(listing(&root, &bad_manifest, &session).is_err());

    Ok(())
}
