//! Shared resident inputs, unordered output and a materialized Vortex sink.
//! Setup includes binding, plan construction and worker creation. First and total
//! are cumulative from that same start through first nonempty materialization
//! on any worker and receipt of all worker outputs, respectively.
//! `resident_dispatch` pairs same-thread handoff with inline driving. The
//! budgets count compute tasks per drive call, without yielding to the runtime.

use std::ops::Range;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use scandal::compile::EvidenceEvaluator;
use scandal::format::SubtreeDemand;
use scandal::io::IoRequest;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, WorkerExecutor};
use scandal::plan::Emit;
use scandal::plan::{
    ArrayExprExt, BoundExpression, DecodeContext, LeafNode, PartitionRowIndex, PartitionSource,
    Plan, ReadBuffers, RowSet, col, gt_eq, lit,
};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_err};

use super::{GROUPS, Host, Output, Pool, ROWS};

#[derive(Debug)]
struct Batch(ArrayRef);

impl LeafNode for Batch {
    fn row_count(&self) -> u64 {
        ROWS
    }

    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn reads(
        &self,
        _: &RowSet,
        _: &scandal::plan::ReadBuffers,
        _: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        if rows.len() == ROWS {
            return Ok(self.0.clone());
        }
        let mask = rows
            .slice_to_mask(0..ROWS)
            .ok_or_else(|| vortex_err!("unexpected empty resident decode"))?;
        self.0.filter(mask)
    }
}

#[derive(Debug)]
struct Input(Vec<ArrayRef>);

impl Input {
    fn new(groups: usize) -> VortexResult<Self> {
        let mut batches = Vec::with_capacity(groups);
        for i in 0..groups {
            let start = i as u64 * ROWS;
            let ids = start..start + ROWS;
            // Every batch has the same non-contiguous 50% selection.
            let key = PrimitiveArray::from_iter(ids.clone().map(|id| id % 2));
            let payload = PrimitiveArray::from_iter(ids);
            batches.push(
                StructArray::try_new(
                    FieldNames::from(["key", "payload"]),
                    vec![key.into_array(), payload.into_array()],
                    usize::try_from(ROWS).expect("batch fits usize"),
                    Validity::NonNullable,
                )?
                .into_array(),
            );
        }
        Ok(Self(batches))
    }

    fn leaf(&self, idx: usize) -> Arc<Plan> {
        Arc::new(Plan::Leaf(Arc::new(Batch(self.0[idx].clone()))))
    }

    fn direct(
        &self,
        index: usize,
        workers: usize,
        project: &BoundExpression,
        filter: Option<&BoundExpression>,
        start: Instant,
    ) -> VortexResult<Output> {
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut out = Output::default();
        for batch in self.0.iter().skip(index).step_by(workers) {
            let mut payload = batch.clone().apply_bound(project)?;
            if let Some(filter) = filter {
                let mask = batch
                    .clone()
                    .apply_bound(filter)?
                    .execute::<BoolArray>(&mut ctx)?
                    .to_mask_fill_null_false(&mut ctx)?;
                payload = payload.filter(mask)?;
            }
            out.push(payload, &mut ctx, start)?;
        }
        Ok(out)
    }
}

impl PartitionSource for Input {
    fn may_need_expansion_permit(&self) -> bool {
        false
    }

    fn partition_count(&self) -> usize {
        self.0.len()
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        self.0[0].dtype()
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        Ok(self.leaf(idx))
    }
}

impl PartitionRowIndex for Input {
    fn row_count(&self) -> u64 {
        self.partition_count() as u64 * ROWS
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        let start = idx as u64 * ROWS;
        start..start + ROWS
    }
}

#[derive(Debug, Clone, Copy)]
enum Path {
    Direct,
    Flat,
    Lazy,
}

#[derive(Clone, Copy, Debug)]
enum Dispatch {
    Step,
    Drive1,
    Drive16,
    DriveUnlimited,
}

impl Dispatch {
    fn budget(self) -> Option<usize> {
        match self {
            Self::Step => None,
            Self::Drive1 => Some(1),
            Self::Drive16 => Some(16),
            Self::DriveUnlimited => Some(usize::MAX),
        }
    }
}

struct CountingExecutor<'a> {
    budget: usize,
    computes: &'a mut usize,
}

impl WorkerExecutor for CountingExecutor<'_> {
    fn compute_budget(&self) -> usize {
        self.budget
    }

    fn before_compute(&mut self) -> VortexResult<()> {
        *self.computes += 1;
        Ok(())
    }
}

impl Path {
    fn sample(
        self,
        pool: &Pool,
        workers: usize,
        input: &Arc<Input>,
        filtered: bool,
        round: usize,
        mode: Option<Dispatch>,
    ) -> VortexResult<()> {
        let budget = mode.and_then(Dispatch::budget);
        let start = Instant::now();
        let project = col("payload").bind(input.dtype())?;
        let filter = filtered
            .then(|| gt_eq(col("key"), lit(1_u64)).bind(input.dtype()))
            .transpose()?;
        let root = match self {
            Self::Direct => None,
            Self::Flat => Some(Plan::try_from_partitions(
                input.dtype().clone(),
                (0..input.partition_count())
                    .map(|i| input.leaf(i))
                    .collect(),
            )?),
            Self::Lazy => Some(Plan::from_partition_source(Arc::<Input>::clone(input))),
        };
        let scan = if let Some(root) = root {
            let request = ScanRequest::new(filter.clone(), Emit::Project(project.clone()));
            Some(
                Scan::builder(root, request, ScanOrder::Unordered)?
                    .with_expected_workers(workers)
                    .start(),
            )
        } else {
            None
        };
        let tasks: Vec<_> = (0..workers)
            .map(|_| scan.as_ref().map(Scan::worker))
            .collect();
        let (tx, rx) = mpsc::channel();
        let setup = start.elapsed();
        for (index, worker) in tasks.into_iter().enumerate() {
            let tx = tx.clone();
            let input = Arc::clone(input);
            let project = project.clone();
            let filter = filter.clone();
            pool.submit(
                index,
                Box::pin(async move {
                    let result = match (worker, budget) {
                        (Some(worker), Some(budget)) => {
                            Output::scan_with(worker, start, false, |worker, ctx, computes| {
                                worker.drive(ctx, &mut CountingExecutor { budget, computes })
                            })
                            .await
                        }
                        (Some(worker), None) => Output::scan(worker, start, false).await,
                        (None, _) => input.direct(index, workers, &project, filter.as_ref(), start),
                    };
                    tx.send(result).expect("resident collector");
                }),
            );
        }
        drop(tx);
        let mut outputs = Vec::with_capacity(workers);
        for _ in 0..workers {
            outputs.push(
                rx.recv_timeout(Duration::from_secs(30))
                    .expect("resident worker stalled")?,
            );
        }
        let total = start.elapsed();
        if let Some(scan) = &scan {
            assert!(scan.is_drained()?);
        }

        let first = outputs
            .iter()
            .filter_map(|o| o.first)
            .min()
            .expect("output");
        let batches: usize = outputs.iter().map(|o| o.batches).sum();
        let active = outputs.iter().filter(|o| o.batches != 0).count();
        let computes: usize = outputs.iter().map(|o| o.computes).sum();
        let blocked: usize = outputs.iter().map(|o| o.blocked).sum();
        let mut ids = Vec::new();
        for batch in outputs.iter().flat_map(|o| &o.arrays) {
            assert_eq!(batch.dtype(), &crate::ID);
            ids.extend_from_slice(batch.as_slice::<u64>());
        }
        ids.sort_unstable();
        let rows = ids.len();
        let expected = (0..input.row_count()).filter(|id| !filtered || id % 2 == 1);
        assert!(ids.into_iter().eq(expected), "{self:?} wrong output");
        if round != 0 {
            let host = match pool {
                Pool::Fixed(_) => "fixed",
                Pool::Tokio(_) => "tokio",
            };
            let groups = input.partition_count();
            let run = (total - setup).as_nanos();
            let (setup, first, total) = (setup.as_nanos(), first.as_nanos(), total.as_nanos());
            let fields = format_args!(
                "{host},{workers},{self:?},{groups},{filtered},{round},{setup},{first},{total},{rows},{batches},{active},{computes},{blocked}"
            );
            match mode {
                None => println!("resident,{fields}"),
                Some(mode) => println!("resident_dispatch,{fields},{mode:?},{run}"),
            }
        }
        Ok(())
    }
}

#[test]
#[ignore = "manual warm resident Vortex benchmark"]
fn resident_matrix() -> VortexResult<()> {
    println!(
        "\nresident,host,workers,path,input_batches,filtered,round,setup_ns,first_worker_batch_ns,total_ns,output_rows,output_batches,output_workers,compute_steps,blocked_steps"
    );
    let inputs = [Arc::new(Input::new(1)?), Arc::new(Input::new(GROUPS)?)];
    for host in [Host::Fixed, Host::Tokio] {
        for workers in [1, 8] {
            let pool = Pool::new(host, workers);
            let mut paths = [Path::Direct, Path::Flat, Path::Lazy];
            for iteration in 0_usize..14 {
                let round = iteration.saturating_sub(1);
                for input in &inputs {
                    for filtered in [false, true] {
                        for path in paths {
                            path.sample(&pool, workers, input, filtered, round, None)?;
                        }
                    }
                }
                paths.rotate_left(1);
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "manual paired resident compute dispatch comparison"]
fn resident_dispatch() -> VortexResult<()> {
    println!(
        "\nresident_dispatch,host,workers,path,input_batches,filtered,round,setup_ns,first_worker_batch_ns,total_ns,output_rows,output_batches,output_workers,compute_steps,blocked_steps,mode,run_ns"
    );
    let inputs = [Arc::new(Input::new(1)?), Arc::new(Input::new(GROUPS)?)];
    for host in [Host::Fixed, Host::Tokio] {
        for workers in [1, 8] {
            let pool = Pool::new(host, workers);
            let mut modes = [
                Dispatch::Step,
                Dispatch::Drive1,
                Dispatch::Drive16,
                Dispatch::DriveUnlimited,
            ];
            // Two warmups, then twelve rounds. Each mode occupies each
            // position three times for every input, path and selectivity.
            for iteration in 0_usize..14 {
                let round = iteration.saturating_sub(1);
                for input in &inputs {
                    for filtered in [false, true] {
                        for path in [Path::Flat, Path::Lazy] {
                            for mode in modes {
                                path.sample(&pool, workers, input, filtered, round, Some(mode))?;
                            }
                        }
                    }
                }
                modes.rotate_left(1);
            }
        }
    }
    Ok(())
}
