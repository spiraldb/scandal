//! Planning a [`Directory`] of N files: building the table plan, and expanding every file up
//! front as a host that splits the plan among partitions does. The files open with no reads,
//! so this measures the plan machinery alone: per-file nodes, sessions and the concatenation.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use divan::Bencher;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use scandal::format::{Directory, ExpansionRequest, FileFormat, OpenedFile};
use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
use scandal::operator::scan::ScanRequest;
use scandal::plan::{IoContext, LazyNode, Plan};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;

const FILES: &[usize] = &[16, 1_024, 16_384];
const ROWS: u64 = 1 << 20;

fn main() {
    divan::main();
}

/// A format whose files open, with no reads, as `ROWS` rows that expand to one empty plan.
#[derive(Debug)]
struct StubFormat(DType);

#[derive(Debug)]
struct StubFile(DType);

impl LazyNode for StubFile {
    fn accepts_root_deletes(&self) -> bool {
        true
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Estimated(ROWS)
    }

    fn dtype(&self) -> &DType {
        &self.0
    }

    fn expand<'a>(
        &'a self,
        _request: &'a ExpansionRequest,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let plan = Arc::new(Plan::Empty {
            dtype: self.0.clone(),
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
        let file: Arc<dyn LazyNode> = Arc::new(StubFile(self.0.clone()));
        async move { OpenedFile::reusable(file) }.boxed()
    }
}

fn dtype() -> DType {
    DType::Primitive(PType::I64, Nullability::NonNullable)
}

fn directory(files: usize, objects: &[ObjectSpec], format: &Arc<dyn FileFormat>) -> Arc<Plan> {
    objects[..files]
        .iter()
        .fold(
            Directory::new(dtype()).with_unopened_rows(ROWS),
            |directory, object| directory.unopened(object.clone(), Arc::clone(format)),
        )
        .into_plan()
        .expect("valid benchmark directory")
}

fn objects(files: usize) -> Vec<ObjectSpec> {
    (0..files)
        .map(|i| ObjectSpec::nvme(format!("s3://bench/{i}.stub"), Some(ROWS * 8)))
        .collect()
}

/// Building the table plan: what a host does once per table (or per query, for DuckDB).
#[divan::bench(args = FILES)]
fn build(bencher: Bencher<'_, '_>, files: usize) {
    let objects = objects(files);
    let format: Arc<dyn FileFormat> = Arc::new(StubFormat(dtype()));
    bencher.bench(|| directory(files, &objects, &format));
}

/// Opening and expanding every file of the table plan up front.
#[divan::bench(args = FILES)]
fn expand_files(bencher: Bencher<'_, '_>, files: usize) {
    let objects = objects(files);
    let format: Arc<dyn FileFormat> = Arc::new(StubFormat(dtype()));
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype()))
        .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    bencher
        .with_inputs(|| directory(files, &objects, &format))
        .bench_local_values(|plan| {
            let scope = scheduler.scope();
            let mut session = scope.session();
            let mut io = IoContext::new(&scope, &mut session);
            plan.expand_files(&request, &mut io, 16)
                .now_or_never()
                .expect("stub files expand without waiting")
                .unwrap()
        });
}
