mod discovery;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;

use super::Directory;
use crate::format::{ExpansionRequest, FileFormat, OpenedFile, ScanHints};
use crate::io::{IoLimits, IoScheduler, ObjectSpec};
use crate::operator::scan::ScanRequest;
use crate::plan::{DeleteSource, IoContext, LazyNode, Plan, RowSet};
use crate::scan::{ScanOrder, ScanWorkerProgress};
use crate::split::{ResolvedDeleteSource, Splitter, SplitterProgress};

/// A format whose files open, with no reads, as `rows` rows of `dtype` that expand to nothing.
#[derive(Debug)]
struct StubFormat {
    dtype: DType,
    rows: u64,
    opened: AtomicUsize,
}

#[derive(Debug)]
struct StubFile {
    workers: AtomicUsize,
    reusable: bool,
    dtype: DType,
    rows: u64,
}

impl LazyNode for StubFile {
    fn accepts_root_deletes(&self) -> bool {
        true
    }

    fn is_reusable_metadata(&self) -> bool {
        self.reusable
    }

    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Exact(self.rows)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.workers
            .store(request.hints().expected_workers, Ordering::Relaxed);
        let plan = Arc::new(Plan::Empty {
            dtype: self.dtype.clone(),
        });
        async move { Ok(plan) }.boxed()
    }
}

impl FileFormat for StubFormat {
    fn name(&self) -> &'static str {
        "stub"
    }

    fn extension(&self) -> &'static str {
        "stub"
    }

    fn open<'a>(
        &'a self,
        _object: &'a ObjectSpec,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<OpenedFile>> {
        self.opened.fetch_add(1, Ordering::Relaxed);
        let file: Arc<dyn LazyNode> = Arc::new(StubFile {
            workers: AtomicUsize::new(0),
            reusable: true,
            dtype: self.dtype.clone(),
            rows: self.rows,
        });
        async move { OpenedFile::reusable(file) }.boxed()
    }
}

fn int(nullability: Nullability) -> DType {
    DType::Primitive(PType::I64, nullability)
}

fn expand(plan: &Arc<Plan>) -> VortexResult<Arc<Plan>> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(plan.dtype()));
    let expansion = request.for_expansion(crate::compile::EvidenceEvaluator::default_session());
    plan.expand_files(&expansion, &mut io, 4)
        .now_or_never()
        .unwrap_or_else(|| unreachable!("stub files expand without waiting"))
}

#[test]
fn direct_and_reusable_roots_validate_schema_extent_and_lifetime() -> VortexResult<()> {
    let dtype = int(Nullability::NonNullable);
    let opened = |dtype, rows, reusable| {
        Arc::new(StubFile {
            workers: AtomicUsize::new(0),
            dtype,
            rows,
            reusable,
        }) as Arc<dyn LazyNode>
    };
    let snapshot = Directory::new(dtype.clone())
        .opened(opened(dtype.clone(), 1, true))
        .into_snapshot()?;
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    snapshot.prepare(request, ScanOrder::Unordered)?;

    let transient = || Directory::new(dtype.clone()).opened(opened(dtype.clone(), 1, false));
    assert!(transient().into_snapshot().is_err());
    transient().into_plan()?;

    let mismatched =
        || Directory::new(dtype.clone()).opened(opened(int(Nullability::Nullable), 1, true));
    assert!(mismatched().into_snapshot().is_err());
    assert!(mismatched().into_plan().is_err());
    let overflow = || {
        Directory::new(dtype.clone())
            .opened(opened(dtype.clone(), u64::MAX, true))
            .opened(opened(dtype.clone(), 1, true))
    };
    assert!(overflow().into_snapshot().is_err());
    assert!(overflow().into_plan().is_err());
    Ok(())
}

#[test]
fn lazy_partitioning_uses_each_executions_worker_count() -> VortexResult<()> {
    let dtype = int(Nullability::NonNullable);
    let file = Arc::new(StubFile {
        reusable: true,
        dtype: dtype.clone(),
        rows: 10,
        workers: AtomicUsize::new(0),
    });
    let snapshot = Directory::new(dtype.clone())
        .opened(file.clone())
        .into_snapshot()?;
    let request =
        ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)).with_hints(ScanHints {
            expected_workers: 3,
            ..Default::default()
        });
    let prepared = snapshot.prepare(request, ScanOrder::Unordered)?;
    for workers in [Some(8), None, Some(0)] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let builder = prepared.builder(scheduler);
        let scan = match workers {
            Some(n) => builder
                .map_options(|opts| opts.with_expected_workers(n))
                .start(),
            None => builder.start(),
        };
        let mut worker = scan.worker();
        for _ in 0..32 {
            if !matches!(worker.step()?, ScanWorkerProgress::Yield) {
                break;
            }
        }
        let expected = workers.unwrap_or(3).max(1);
        assert_eq!(scan.expected_workers(), expected);
        assert_eq!(file.workers.swap(0, Ordering::Relaxed), expected);
    }
    Ok(())
}

/// Unopened files open once each when expanded; opened files are not opened again.
#[test]
fn unopened_files_open_on_expand() -> VortexResult<()> {
    let dtype = int(Nullability::NonNullable);
    let format = Arc::new(StubFormat {
        dtype: dtype.clone(),
        rows: 10,
        opened: AtomicUsize::new(0),
    });
    let opened: Arc<dyn LazyNode> = Arc::new(StubFile {
        workers: AtomicUsize::new(0),
        reusable: true,
        dtype: dtype.clone(),
        rows: 10,
    });
    let mut directory = Directory::new(dtype).with_unopened_rows(10).opened(opened);
    for i in 0..3 {
        directory = directory.unopened(
            ObjectSpec::nvme(format!("f{i}"), None),
            Arc::clone(&format) as Arc<dyn FileFormat>,
        );
    }
    let plan = directory.into_plan()?;
    assert_eq!(plan.row_domain().estimated_rows(), 40);

    let expanded = expand(&plan)?;
    assert!(matches!(expanded.as_ref(), Plan::Empty { .. }));
    assert_eq!(format.opened.load(Ordering::Relaxed), 3);
    Ok(())
}

/// A file whose type differs from the directory's fails the expansion rather than scanning
/// rows of the wrong type.
#[test]
fn unopened_file_of_another_type_is_rejected() -> VortexResult<()> {
    let format = Arc::new(StubFormat {
        dtype: int(Nullability::Nullable),
        rows: 10,
        opened: AtomicUsize::new(0),
    });
    let plan = Directory::new(int(Nullability::NonNullable))
        .unopened(ObjectSpec::nvme("f", None), format)
        .into_plan()?;

    let err = expand(&plan).err().map(|err| err.to_string());
    assert!(
        err.as_deref()
            .is_some_and(|err| err.contains("does not match the directory's type")),
        "{err:?}"
    );
    Ok(())
}

#[test]
fn splitting_distinguishes_empty_from_unopened_files() -> VortexResult<()> {
    let dtype = int(Nullability::NonNullable);
    let empty = Directory::new(dtype.clone()).into_plan()?;
    assert!(
        matches!(Splitter::builder(empty, 2).start()?.step()?, SplitterProgress::Done(splits) if splits.is_empty())
    );

    for estimate in [0, 17] {
        for prefix in [None, Some(0), Some(10)] {
            let mut directory = Directory::new(dtype.clone()).with_unopened_rows(estimate);
            if let Some(rows) = prefix {
                directory = directory.opened(Arc::new(StubFile {
                    workers: AtomicUsize::new(0),
                    reusable: true,
                    dtype: dtype.clone(),
                    rows,
                }));
            }
            let snapshot = directory
                .unopened(
                    ObjectSpec::nvme("unknown", None),
                    Arc::new(StubFormat {
                        dtype: dtype.clone(),
                        rows: 1000,
                        opened: AtomicUsize::new(0),
                    }),
                )
                .into_snapshot()?;
            let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
            for order in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
                assert!(snapshot.prepare(request.clone(), order).is_err());
            }
            if prefix.is_some() {
                let deleted = Arc::new(ResolvedDeleteSource::new(RowSet::from_range(0..1)));
                assert!(
                    snapshot
                        .prepare(request.clone().with_deletes(deleted), ScanOrder::Unordered)
                        .is_err()
                );
            }
            snapshot.prepare(request, ScanOrder::Unordered)?;
            let plan = Arc::clone(snapshot.root());
            assert!(
                matches!(Splitter::builder(plan, 2).start(), Err(error) if error.to_string().contains("exact physical row counts"))
            );
        }
    }
    Ok(())
}

#[derive(Debug)]
struct OneFile(Arc<StubFormat>, AtomicUsize);

impl super::FileCatalog for OneFile {
    fn file_count(&self) -> usize {
        1
    }

    fn file(&self, ordinal: usize) -> VortexResult<(ObjectSpec, Arc<dyn FileFormat>)> {
        assert_eq!(ordinal, 0);
        self.1.fetch_add(1, Ordering::Relaxed);
        Ok((ObjectSpec::nvme("single", None), self.0.clone()))
    }
}

#[test]
fn singleton_catalog_defers_its_descriptor_and_preserves_file_relative_deletes() -> VortexResult<()>
{
    let dtype = int(Nullability::NonNullable);
    let catalog = Arc::new(OneFile(
        Arc::new(StubFormat {
            dtype: dtype.clone(),
            rows: 5,
            opened: AtomicUsize::new(0),
        }),
        AtomicUsize::new(0),
    ));
    let snapshot = super::DirectorySnapshot::from_catalog(
        dtype.clone(),
        catalog.clone(),
        super::FileSchemaPolicy::Exact,
    );
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)).with_deletes(
        Arc::new(ResolvedDeleteSource::new(RowSet::from_range(1..3))),
    );
    let prepared = snapshot.prepare(request, ScanOrder::Unordered)?;
    let scan = prepared
        .builder(Arc::new(IoScheduler::new(IoLimits::unlimited(), None)))
        .start();
    assert_eq!(catalog.1.load(Ordering::Relaxed), 0);
    let mut worker = scan.worker();
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    assert_eq!(catalog.1.load(Ordering::Relaxed), 1);
    assert_eq!(catalog.0.opened.load(Ordering::Relaxed), 1);
    Ok(())
}

#[derive(Debug)]
struct ExecutionDeletes(crate::io::ObjectId);

impl DeleteSource for ExecutionDeletes {
    fn fetch_deleted<'a>(
        &'a self,
        _: &'a RowSet,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        panic!(
            "must not resolve host-local object {:?} while binding",
            self.0
        )
    }
}

#[test]
fn snapshot_cannot_replay_another_schedulers_object_slot() -> VortexResult<()> {
    let first = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let other = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let id = first.register(ObjectSpec::nvme("deletes", None));
    assert_eq!(id, other.register(ObjectSpec::nvme("other", None)));
    let dtype = int(Nullability::NonNullable);
    let snapshot = Directory::new(dtype.clone())
        .opened(Arc::new(StubFile {
            workers: AtomicUsize::new(0),
            reusable: true,
            dtype: dtype.clone(),
            rows: 4,
        }))
        .into_snapshot()?;
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype))
        .with_deletes(Arc::new(ExecutionDeletes(id)));
    let _builder = crate::scan::Scan::builder_with_scheduler(
        snapshot.root().clone(),
        request.clone(),
        first,
        ScanOrder::Unordered,
    )?;
    assert!(snapshot.prepare(request, ScanOrder::Unordered).is_err());
    Ok(())
}

#[test]
fn deferred_file_cannot_bypass_a_second_directorys_field_ids() -> VortexResult<()> {
    let evolution = crate::plan::SchemaEvolution::from_fields(
        vec![crate::plan::TargetField::new("key", int(Nullability::NonNullable)).with_field_id(7)],
        Nullability::NonNullable,
    );
    let dtype = evolution.table_dtype().clone();
    let format = Arc::new(StubFormat {
        dtype: dtype.clone(),
        rows: 1,
        opened: AtomicUsize::new(0),
    });
    let file = ObjectSpec::nvme("file", None);
    let root = Directory::new(dtype)
        .unopened(file.clone(), format.clone())
        .into_plan()?;
    let Plan::Lazy(descriptor) = root.as_ref() else {
        panic!("expected a single lazy file")
    };
    assert!(
        Directory::evolving(evolution.clone())
            .opened(descriptor.clone())
            .into_plan()
            .is_err()
    );
    Directory::evolving(evolution)
        .unopened(file, format.clone())
        .into_snapshot()?;
    assert_eq!(format.opened.load(Ordering::Relaxed), 0);
    Ok(())
}

#[derive(Debug)]
struct ScopedNode {
    scope: crate::plan::ExpansionScope,
    reusable: bool,
    dtype: DType,
}

impl LazyNode for ScopedNode {
    fn expansion_scope(&self) -> crate::plan::ExpansionScope {
        self.scope
    }

    fn is_reusable_metadata(&self) -> bool {
        self.reusable
    }

    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Exact(1)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        _request: &'a ExpansionRequest,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let plan = Arc::new(Plan::Empty {
            dtype: self.dtype.clone(),
        });
        async move { Ok(plan) }.boxed()
    }
}

#[derive(Debug)]
struct ExecutionScopedFormat {
    dtype: DType,
    opened: AtomicUsize,
}

impl FileFormat for ExecutionScopedFormat {
    fn is_reusable(&self) -> bool {
        false
    }

    fn open<'a>(
        &'a self,
        _object: &'a ObjectSpec,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<OpenedFile>> {
        self.opened.fetch_add(1, Ordering::Relaxed);
        let node: Arc<dyn LazyNode> = Arc::new(ScopedNode {
            scope: crate::plan::ExpansionScope::Independent,
            reusable: false,
            dtype: self.dtype.clone(),
        });
        async move { OpenedFile::scoped(node) }.boxed()
    }
}

#[test]
fn opened_file_enforces_scope_reusability_and_unopened_invariants() -> VortexResult<()> {
    use crate::plan::ExpansionScope;

    let dtype = int(Nullability::NonNullable);
    let reusable_node: Arc<dyn LazyNode> = Arc::new(ScopedNode {
        scope: ExpansionScope::Independent,
        reusable: true,
        dtype: dtype.clone(),
    });
    let opened = OpenedFile::reusable(reusable_node)?;
    assert!(opened.is_reusable());
    assert_eq!(opened.row_domain(), crate::RowDomain::Exact(1));

    let non_reusable: Arc<dyn LazyNode> = Arc::new(ScopedNode {
        scope: ExpansionScope::Independent,
        reusable: false,
        dtype: dtype.clone(),
    });
    assert!(OpenedFile::reusable(Arc::clone(&non_reusable)).is_err());
    let scoped = OpenedFile::scoped(non_reusable)?;
    assert!(!scoped.is_reusable());

    for bad_scope in [ExpansionScope::Inherited, ExpansionScope::Container] {
        let bad: Arc<dyn LazyNode> = Arc::new(ScopedNode {
            scope: bad_scope,
            reusable: true,
            dtype: dtype.clone(),
        });
        assert!(OpenedFile::reusable(Arc::clone(&bad)).is_err());
        assert!(OpenedFile::scoped(bad).is_err());
    }

    // An unopened descriptor (has internal metadata_source) cannot masquerade as an OpenedFile.
    let unopened_plan = Directory::new(dtype.clone())
        .unopened(
            ObjectSpec::nvme("unopened", None),
            Arc::new(StubFormat {
                dtype: dtype.clone(),
                rows: 1,
                opened: AtomicUsize::new(0),
            }),
        )
        .into_plan()?;
    let Plan::Lazy(unopened_node) = unopened_plan.as_ref() else {
        panic!("expected lazy unopened node");
    };
    assert!(OpenedFile::reusable(Arc::clone(unopened_node)).is_err());
    assert!(OpenedFile::scoped(Arc::clone(unopened_node)).is_err());

    // A non-reusable FileFormat is rejected by Directory::into_snapshot() but allowed by into_plan().
    let scoped_fmt = Arc::new(ExecutionScopedFormat {
        dtype: dtype.clone(),
        opened: AtomicUsize::new(0),
    });
    assert!(
        Directory::new(dtype.clone())
            .unopened(ObjectSpec::nvme("scoped", None), scoped_fmt.clone())
            .into_snapshot()
            .is_err()
    );
    let plan = Directory::new(dtype.clone())
        .unopened(ObjectSpec::nvme("scoped", None), scoped_fmt.clone())
        .into_plan()?;
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let scan = crate::scan::Scan::open(plan, request, ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    assert_eq!(scoped_fmt.opened.load(Ordering::Relaxed), 1);
    Ok(())
}
