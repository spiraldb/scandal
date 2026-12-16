//! Warm, CPU-only measurements. Run in isolation with an optimized profile:
//! cargo +ohm test -p scandal --test worker_matrix --profile samply -- --ignored --exact perf::subsystem_matrix --nocapture
//! Keep the raw CSV for paired comparisons across revisions. Timings start before
//! query binding and tree construction and include dispatch and materialization. Set SCANDAL_PERF_COPY=1 to include a growing row sink.
//! Exclude host startup, oracle sorting and printing. No storage or SQL adapters.
//! Direct here includes RowIdLeaf generation. See resident::resident_matrix for
//! prebuilt Vortex inputs. Both time first production on a worker, before collection.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use scandal::compile::EvidenceEvaluator;
use scandal::format::SubtreeDemand;
use scandal::morsel::{CanonicalSlots, ColumnCache};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorker, ScanWorkerProgress};
use scandal::plan::{
    ArrayExprExt, BoundExpression, DecodeContext, LeafNode, PartitionRowIndex, PartitionSource,
    Plan, ReadBuffers, RowIdLeaf, RowSet, gt_eq, lit, root,
};
use tokio::runtime::{Builder, Runtime};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

use super::{Host, ID, LIMIT, MillionChildren, run_fixed};

#[path = "perf/resident.rs"]
mod resident;

const GROUPS: usize = 256;
const ROWS: u64 = 4096;
const TOTAL: u64 = GROUPS as u64 * ROWS;

#[derive(Debug, Default)]
struct Groups(AtomicUsize);

impl PartitionSource for Groups {
    fn partition_count(&self) -> usize {
        GROUPS
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &ID
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(RowIdLeaf::new(self.partition_row_range(idx).start, ROWS).into_plan())
    }
}

impl PartitionRowIndex for Groups {
    fn row_count(&self) -> u64 {
        TOTAL
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        let start = idx as u64 * ROWS;
        start..start + ROWS
    }
}

type Task = BoxFuture<'static, ()>;

enum Pool {
    Fixed(Vec<(Sender<Task>, JoinHandle<()>)>),
    Tokio(Runtime),
}

impl Pool {
    fn new(host: Host, workers: usize) -> Self {
        match host {
            Host::Fixed => Self::Fixed(
                (0..workers)
                    .map(|_| {
                        let (tx, rx) = mpsc::channel::<Task>();
                        let handle = thread::spawn(move || {
                            for task in rx {
                                run_fixed(task);
                            }
                        });
                        (tx, handle)
                    })
                    .collect(),
            ),
            Host::Tokio => Self::Tokio(
                Builder::new_multi_thread()
                    .worker_threads(workers)
                    .build()
                    .expect("runtime"),
            ),
        }
    }

    fn submit(&self, index: usize, task: Task) {
        match self {
            Self::Fixed(threads) => threads[index].0.send(task).expect("fixed worker"),
            Self::Tokio(runtime) => {
                runtime.spawn(task);
            }
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        if let Self::Fixed(threads) = self {
            for (tx, handle) in threads.drain(..) {
                drop(tx);
                handle.join().expect("fixed worker");
            }
        }
    }
}

#[derive(Default)]
struct Output {
    ids: Vec<u64>,
    arrays: Vec<PrimitiveArray>,
    copy: bool,
    first: Option<Duration>,
    batches: usize,
    computes: usize,
    blocked: usize,
}

impl Output {
    fn push(
        &mut self,
        batch: ArrayRef,
        ctx: &mut ExecutionCtx,
        start: Instant,
    ) -> VortexResult<()> {
        let array = batch.execute::<PrimitiveArray>(ctx)?;
        if !array.as_slice::<u64>().is_empty() {
            self.first.get_or_insert_with(|| start.elapsed());
            self.batches += 1;
            if self.copy {
                self.ids.extend_from_slice(array.as_slice::<u64>());
            } else {
                self.arrays.push(array);
            }
        }
        Ok(())
    }

    fn scan(
        worker: ScanWorker,
        start: Instant,
        copy: bool,
    ) -> impl Future<Output = VortexResult<Self>> {
        Self::scan_with(worker, start, copy, |worker, _, _| worker.step())
    }

    async fn scan_with(
        mut worker: ScanWorker,
        start: Instant,
        copy: bool,
        mut next: impl FnMut(
            &mut ScanWorker,
            &mut ExecutionCtx,
            &mut usize,
        ) -> VortexResult<ScanWorkerProgress>,
    ) -> VortexResult<Self> {
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut out = Self {
            copy,
            ..Self::default()
        };
        loop {
            let batch = match next(&mut worker, &mut ctx, &mut out.computes)? {
                ScanWorkerProgress::Yield => continue,
                ScanWorkerProgress::Batch(batch) => Some(batch),
                ScanWorkerProgress::Compute(work) => {
                    out.computes += 1;
                    worker.complete(work.execute_with(&mut ctx))?;
                    continue;
                }
                ScanWorkerProgress::Blocked(waiter) => {
                    out.blocked += 1;
                    waiter.wait().await;
                    None
                }
                ScanWorkerProgress::Done => return Ok(out),
            };
            if let Some(batch) = batch {
                out.push(batch, &mut ctx, start)?;
            }
        }
    }

    // Static partitioning, same leaf decode, expression and output sink.
    // This is a kernel control. The scan can choose a different filter strategy.
    fn direct(
        index: usize,
        workers: usize,
        filter: Option<&BoundExpression>,
        copy: bool,
        start: Instant,
    ) -> VortexResult<Self> {
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let slots = CanonicalSlots::new();
        let mut cache = ColumnCache::new();
        let mut cx = DecodeContext::new(&slots, &mut cache);
        let rows = RowSet::from_range(0..ROWS);
        let bufs = ReadBuffers::empty();
        let mut out = Self {
            copy,
            ..Self::default()
        };
        for i in (index..GROUPS).step_by(workers) {
            let leaf = RowIdLeaf::new(i as u64 * ROWS, ROWS);
            let mut batch = leaf.decode(&rows, &bufs, &mut cx)?;
            if let Some(filter) = filter {
                let mask = batch
                    .clone()
                    .apply_bound(filter)?
                    .execute::<BoolArray>(&mut ctx)?
                    .to_mask_fill_null_false(&mut ctx)?;
                batch = batch.filter(mask)?;
            }
            out.push(batch, &mut ctx, start)?;
        }
        Ok(out)
    }
}

#[derive(Clone, Copy, Debug)]
enum Path {
    Direct,
    Flat,
    Lazy,
    MillionPrefix,
}

impl Path {
    fn sample(self, pool: &Pool, workers: usize, lower: u64, round: usize) -> VortexResult<()> {
        let copy = std::env::var("SCANDAL_PERF_COPY").as_deref() == Ok("1");
        let start = Instant::now();
        let filter = (lower != 0)
            .then(|| gt_eq(root(), lit(lower)).bind(&ID))
            .transpose()?;
        let groups = Arc::new(Groups::default());
        let million = Arc::new(MillionChildren::default());
        let prefix = matches!(self, Self::MillionPrefix);
        let root = match self {
            Self::Direct => None,
            Self::Flat => Some(Plan::try_from_partitions(
                ID.clone(),
                (0..GROUPS)
                    .map(|i| RowIdLeaf::new(i as u64 * ROWS, ROWS).into_plan())
                    .collect(),
            )?),
            Self::Lazy => Some(Plan::from_partition_source(Arc::<Groups>::clone(&groups))),
            Self::MillionPrefix => Some(Plan::from_partition_source(
                Arc::<MillionChildren>::clone(&million),
            )),
        };
        let scan = root.map(|root| {
            let request = ScanRequest::new(filter.clone(), scandal::plan::Emit::project_all(&ID));

            if prefix {
                Scan::builder(root, request, ScanOrder::RowOrdered)
                    .expect("valid scan")
                    .with_row_limit(LIMIT)
            } else {
                Scan::builder(root, request, ScanOrder::Unordered).expect("valid scan")
            }
            .with_expected_workers(workers)
            .start()
        });
        let tasks: Vec<_> = (0..workers)
            .map(|_| scan.as_ref().map(Scan::worker))
            .collect();
        let (tx, rx) = mpsc::channel();
        let setup = start.elapsed();
        for (index, worker) in tasks.into_iter().enumerate() {
            let tx = tx.clone();
            let filter = filter.clone();
            pool.submit(
                index,
                Box::pin(async move {
                    let result = match worker {
                        Some(worker) => Output::scan(worker, start, copy).await,
                        None => Output::direct(index, workers, filter.as_ref(), copy, start),
                    };
                    tx.send(result).expect("sample collector");
                }),
            );
        }
        drop(tx);
        let mut outputs = Vec::with_capacity(workers);
        for _ in 0..workers {
            outputs.push(
                rx.recv_timeout(Duration::from_secs(30))
                    .expect("worker stalled")?,
            );
        }
        let elapsed = start.elapsed();
        // The normal sink holds materialized Vortex batches. Keep the scalar
        // oracle outside the timer, including any flattening or reallocations.
        for out in &mut outputs {
            for batch in out.arrays.drain(..) {
                out.ids.extend_from_slice(batch.as_slice::<u64>());
            }
        }
        let first = outputs
            .iter()
            .filter_map(|o| o.first)
            .min()
            .expect("first batch");
        let batches: usize = outputs.iter().map(|o| o.batches).sum();
        let computes: usize = outputs.iter().map(|o| o.computes).sum();
        let blocked: usize = outputs.iter().map(|o| o.blocked).sum();
        let active = outputs.iter().filter(|o| o.batches != 0).count();
        if prefix {
            assert!(
                outputs
                    .iter()
                    .all(|out| out.ids.windows(2).all(|w| w[0] < w[1]))
            );
        }
        let mut ids: Vec<_> = outputs.into_iter().flat_map(|o| o.ids).collect();
        ids.sort_unstable();
        let end = if prefix { LIMIT } else { TOTAL };
        assert!(ids.into_iter().eq(lower..end), "{self:?} wrong output");
        let opened = groups.0.load(Ordering::Relaxed) + million.opened.load(Ordering::Relaxed);
        if prefix {
            assert_eq!(opened, 3);
        }
        if round != 0 {
            let host = match pool {
                Pool::Fixed(_) => "fixed",
                Pool::Tokio(_) => "tokio",
            };
            let rows = end - lower;
            println!(
                "perf,{host},{workers},{self:?},{lower},{round},{},{},{},{rows},{batches},{computes},{blocked},{active},{opened},{copy}",
                setup.as_nanos(),
                first.as_nanos(),
                elapsed.as_nanos(),
            );
        }
        Ok(())
    }
}

#[test]
#[ignore = "manual warm CPU benchmark"]
fn subsystem_matrix() -> VortexResult<()> {
    println!(
        "\nperf,host,workers,path,lower,round,setup_ns,first_ns,total_ns,output_rows,batches,compute_steps,blocked_steps,output_workers,lazy_opens,copy_rows"
    );
    for host in [Host::Fixed, Host::Tokio] {
        for workers in [1, 2, 4, 8] {
            let pool = Pool::new(host, workers);
            // Two warmups, then twelve paired samples. Rotate which variant
            // runs first so each occupies each position equally often.
            let mut paths = [Path::Direct, Path::Flat, Path::Lazy];
            for iteration in 0_usize..14 {
                let round = iteration.saturating_sub(1);
                for lower in [0, TOTAL / 2 + 17] {
                    for path in paths {
                        path.sample(&pool, workers, lower, round)?;
                    }
                }
                Path::MillionPrefix.sample(&pool, workers, 0, round)?;
                paths.rotate_left(1);
            }
        }
    }
    Ok(())
}
