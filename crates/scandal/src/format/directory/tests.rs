use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;

use super::{Directory, KeepOpened};
use crate::compile::Blueprint;
use crate::format::{FileFormat, ScanRequest};
use crate::io::{IoLimits, IoScheduler, ObjectSpec};
use crate::plan::{IoCx, LazyNode, Plan};
use crate::split::{SplitProgress, Splitter};

/// A format whose files open, with no reads, as `rows` rows of `dtype` that expand to nothing.
#[derive(Debug)]
struct StubFormat {
    dtype: DType,
    rows: u64,
    opened: AtomicUsize,
}

#[derive(Debug)]
struct StubFile {
    dtype: DType,
    rows: u64,
}

impl LazyNode for StubFile {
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
        _request: &'a ScanRequest,
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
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

fn expand(plan: &Arc<Plan>) -> VortexResult<Arc<Plan>> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scheduler.session(&scope);
    let mut io = IoCx::new(&scheduler, &mut session, Some(&scope));
    let request = ScanRequest::new(Arc::new(Blueprint::project_all(plan.dtype(), None)));
    plan.expand_files(&request, &mut io, 4)
        .now_or_never()
        .unwrap_or_else(|| unreachable!("stub files expand without waiting"))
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
        dtype: dtype.clone(),
        rows: 10,
    });
    let mut directory = Directory::new(dtype)
        .with_unopened_rows(10)
        .keeping_opened(Arc::clone(&kept) as Arc<dyn KeepOpened>)
        .opened(opened);
    for i in 0..3 {
        directory = directory.unopened(
            ObjectSpec::nvme(format!("f{i}"), None),
            Arc::clone(&format) as Arc<dyn FileFormat>,
        );
    }
    let plan = directory.into_plan();
    assert_eq!(plan.row_count(), 40);

    let expanded = expand(&plan)?;
    assert!(matches!(expanded.as_ref(), Plan::Empty { .. }));
    assert_eq!(format.opened.load(Ordering::Relaxed), 3);
    assert_eq!(kept.0.load(Ordering::Relaxed), 3);
    Ok(())
}

/// A file whose type differs from the directory's fails the expansion rather than scanning
/// rows of the wrong type, and is not kept.
#[test]
fn unopened_file_of_another_type_is_rejected() {
    let format = Arc::new(StubFormat {
        dtype: int(Nullability::Nullable),
        rows: 10,
        opened: AtomicUsize::new(0),
    });
    let kept = Arc::new(CountKept::default());
    let plan = Directory::new(int(Nullability::NonNullable))
        .keeping_opened(Arc::clone(&kept) as Arc<dyn KeepOpened>)
        .unopened(ObjectSpec::nvme("f", None), format)
        .into_plan();

    let err = expand(&plan).err().map(|err| err.to_string());
    assert!(
        err.as_deref()
            .is_some_and(|err| err.contains("does not match the directory's type")),
        "{err:?}"
    );
    assert_eq!(kept.0.load(Ordering::Relaxed), 0);
}

#[test]
fn splitting_distinguishes_empty_from_unopened_files() -> VortexResult<()> {
    let dtype = int(Nullability::NonNullable);
    let empty = Directory::new(dtype.clone()).into_plan();
    assert!(
        matches!(Splitter::new(empty, 2).step()?, SplitProgress::Done(splits) if splits.is_empty())
    );

    for estimate in [0, 17] {
        for prefix in [None, Some(0), Some(10)] {
            let mut directory = Directory::new(dtype.clone()).with_unopened_rows(estimate);
            if let Some(rows) = prefix {
                directory = directory.opened(Arc::new(StubFile {
                    dtype: dtype.clone(),
                    rows,
                }));
            }
            let plan = directory
                .unopened(
                    ObjectSpec::nvme("unknown", None),
                    Arc::new(StubFormat {
                        dtype: dtype.clone(),
                        rows: 1000,
                        opened: AtomicUsize::new(0),
                    }),
                )
                .into_plan();
            assert!(
                matches!(Splitter::new(plan, 2).step(), Err(error) if error.to_string().contains("exact physical row counts"))
            );
        }
    }
    Ok(())
}
