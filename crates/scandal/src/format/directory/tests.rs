mod discovery;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;

use super::{Directory, KeepOpened};
use crate::compile::Blueprint;
use crate::format::{FileFormat, ScanRequest, ScanTuning};
use crate::io::{IoLimits, IoScheduler, ObjectSpec};
use crate::plan::{IoCx, LazyNode, Plan, RowSequence, RowSet};
use crate::scan::{OrderMode, Progress};
use crate::split::{ResolvedDeleteSource, SplitProgress, Splitter};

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
    fn is_reusable_metadata(&self) -> bool {
        self.reusable
    }

    fn has_exact_row_count(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.rows
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a ScanRequest,
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.workers
            .store(request.tuning.expected_workers, Ordering::Relaxed);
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
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        self.opened.fetch_add(1, Ordering::Relaxed);
        let file: Arc<dyn LazyNode> = Arc::new(StubFile {
            workers: AtomicUsize::new(0),
            reusable: true,
            dtype: self.dtype.clone(),
            rows: self.rows,
        });
        async move { Ok(file) }.boxed()
    }
}

#[derive(Debug, Default)]
struct CountKept(AtomicUsize);

impl KeepOpened for CountKept {
    fn keep(&self, _object: &ObjectSpec, _file: &Arc<dyn LazyNode>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn int(nullability: Nullability) -> DType {
    DType::Primitive(PType::I64, nullability)
}

fn expand(plan: &Arc<Plan>, kept: &Arc<CountKept>) -> VortexResult<Arc<Plan>> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
    let mut request = ScanRequest::new(Arc::new(Blueprint::project_all(plan.dtype(), None)));
    request.keep_opened = Some(Arc::clone(kept) as Arc<dyn KeepOpened>);
    plan.expand_files(&request, &mut io, 4)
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
    let layout = Directory::new(dtype.clone())
        .opened(opened(dtype.clone(), 1, true))
        .into_layout()?;
    let request = ScanRequest::new(Arc::new(Blueprint::project_all(&dtype, None)));
    let child = request.for_file(&dtype, true);
    assert!(!child.allows_open_pruning());
    assert!(layout.plan(child, OrderMode::Unordered).is_err());
    layout.plan(request, OrderMode::Unordered)?;

    let transient = || Directory::new(dtype.clone()).opened(opened(dtype.clone(), 1, false));
    assert!(transient().into_layout().is_err());
    transient().into_plan()?;

    let mismatched =
        || Directory::new(dtype.clone()).opened(opened(int(Nullability::Nullable), 1, true));
    assert!(mismatched().into_layout().is_err());
    assert!(mismatched().into_plan().is_err());
    let rebound = mismatched()
        .accepting_other_types()
        .opened(opened(dtype.clone(), 1, true))
        .into_plan()?;
    let Plan::RowSequence(RowSequence::Stored(files)) = rebound.as_ref() else {
        unreachable!("two opened files")
    };
    assert_ne!(files[0].dtype(), files[1].dtype());

    let overflow = || {
        Directory::new(dtype.clone())
            .opened(opened(dtype.clone(), u64::MAX, true))
            .opened(opened(dtype.clone(), 1, true))
    };
    assert!(overflow().into_layout().is_err());
    assert!(overflow().accepting_other_types().into_plan().is_err());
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
    let layout = Directory::new(dtype.clone())
        .opened(file.clone())
        .into_layout()?;
    let request =
        ScanRequest::new(Arc::new(Blueprint::project_all(&dtype, None))).with_tuning(ScanTuning {
            expected_workers: 3,
            ..Default::default()
        });
    let plan = layout.plan(request, OrderMode::Unordered)?;
    for workers in [Some(8), None, Some(0)] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let builder = plan.builder(scheduler);
        let scan = match workers {
            Some(n) => builder
                .map_options(|opts| opts.with_expected_workers(n))
                .start(),
            None => builder.start(),
        };
        let mut worker = scan.worker();
        for _ in 0..32 {
            if !matches!(worker.step()?, Progress::Yield) {
                break;
            }
        }
        let expected = workers.unwrap_or(3).max(1);
        assert_eq!(scan.expected_workers(), expected);
        assert_eq!(file.workers.swap(0, Ordering::Relaxed), expected);
    }
    Ok(())
}

#[test]
fn layout_releases_each_execution_cache_independently() -> VortexResult<()> {
    let dtype = int(Nullability::NonNullable);
    let format = Arc::new(StubFormat {
        dtype: dtype.clone(),
        rows: 10,
        opened: AtomicUsize::new(0),
    });
    let layout = Directory::new(dtype.clone())
        .unopened(ObjectSpec::nvme("f", None), format)
        .into_layout()?;

    let request = ScanRequest::new(Arc::new(Blueprint::project_all(&dtype, None)));
    let plan = layout.plan(request, OrderMode::Unordered)?;
    for _ in 0..2 {
        let kept = Arc::new(CountKept::default());
        let weak = Arc::downgrade(&kept);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scan = plan
            .builder(scheduler)
            .with_keep_opened(Arc::clone(&kept) as Arc<dyn KeepOpened>)
            .start();
        let mut worker = scan.worker();
        let mut progress = worker.step()?;
        for _ in 0..32 {
            if !matches!(progress, Progress::Yield) {
                break;
            }
            progress = worker.step()?;
        }
        assert!(matches!(progress, Progress::Done));
        assert_eq!(kept.0.load(Ordering::Relaxed), 1);
        drop(kept);
        drop(worker);
        drop(scan);
        assert!(weak.upgrade().is_none());
    }
    Ok(())
}

/// Unopened files open once each when expanded, and each opened file is handed to the host;
/// opened files are not opened again.
#[test]
fn unopened_files_open_on_expand_and_are_kept() -> VortexResult<()> {
    let dtype = int(Nullability::NonNullable);
    let format = Arc::new(StubFormat {
        dtype: dtype.clone(),
        rows: 10,
        opened: AtomicUsize::new(0),
    });
    let kept = Arc::new(CountKept::default());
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
    assert_eq!(plan.row_count(), 40);

    let expanded = expand(&plan, &kept)?;
    assert!(matches!(expanded.as_ref(), Plan::Empty { .. }));
    assert_eq!(format.opened.load(Ordering::Relaxed), 3);
    assert_eq!(kept.0.load(Ordering::Relaxed), 3);
    Ok(())
}

/// A file whose type differs from the directory's fails the expansion rather than scanning
/// rows of the wrong type, and is not kept.
#[test]
fn unopened_file_of_another_type_is_rejected() -> VortexResult<()> {
    let format = Arc::new(StubFormat {
        dtype: int(Nullability::Nullable),
        rows: 10,
        opened: AtomicUsize::new(0),
    });
    let kept = Arc::new(CountKept::default());
    let plan = Directory::new(int(Nullability::NonNullable))
        .unopened(ObjectSpec::nvme("f", None), format)
        .into_plan()?;

    let err = expand(&plan, &kept).err().map(|err| err.to_string());
    assert!(
        err.as_deref()
            .is_some_and(|err| err.contains("does not match the directory's type")),
        "{err:?}"
    );
    assert_eq!(kept.0.load(Ordering::Relaxed), 0);
    Ok(())
}

#[test]
fn splitting_distinguishes_empty_from_unopened_files() -> VortexResult<()> {
    let dtype = int(Nullability::NonNullable);
    let empty = Directory::new(dtype.clone()).into_plan()?;
    assert!(
        matches!(Splitter::new(empty, 2).step()?, SplitProgress::Done(splits) if splits.is_empty())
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
            let layout = directory
                .unopened(
                    ObjectSpec::nvme("unknown", None),
                    Arc::new(StubFormat {
                        dtype: dtype.clone(),
                        rows: 1000,
                        opened: AtomicUsize::new(0),
                    }),
                )
                .into_layout()?;
            let request = ScanRequest::new(Arc::new(Blueprint::project_all(&dtype, None)));
            for order in [OrderMode::RowOrdered, OrderMode::Reverse] {
                assert!(layout.plan(request.clone(), order).is_err());
            }
            if prefix.is_some() {
                let deleted = Arc::new(ResolvedDeleteSource::new(RowSet::from_range(0..1)));
                assert!(
                    layout
                        .plan(request.clone().with_deletes(deleted), OrderMode::Unordered)
                        .is_err()
                );
            }
            layout.plan(request, OrderMode::Unordered)?;
            let plan = Arc::clone(layout.root());
            assert!(
                matches!(Splitter::new(plan, 2).step(), Err(error) if error.to_string().contains("exact physical row counts"))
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
    let layout =
        super::Layout::from_catalog(dtype.clone(), catalog.clone(), super::FileSchema::Exact);
    let request = ScanRequest::new(Arc::new(Blueprint::project_all(&dtype, None))).with_deletes(
        Arc::new(ResolvedDeleteSource::new(RowSet::from_range(1..3))),
    );
    let plan = layout.plan(request, OrderMode::Unordered)?;
    let scan = plan
        .builder(Arc::new(IoScheduler::new(IoLimits::unlimited(), None)))
        .start();
    assert_eq!(catalog.1.load(Ordering::Relaxed), 0);
    let mut worker = scan.worker();
    assert!(matches!(worker.step()?, Progress::Done));
    assert_eq!(catalog.1.load(Ordering::Relaxed), 1);
    assert_eq!(catalog.0.opened.load(Ordering::Relaxed), 1);
    Ok(())
}
