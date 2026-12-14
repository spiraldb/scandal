//! Shared resident inputs, unordered output and a materialized Vortex sink.
//! Setup includes binding, plan construction and worker creation. First and total
//! are cumulative from that same start through first nonempty materialization
//! on any worker and receipt of all worker outputs, respectively.

use std::ops::Range;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use scandal::compile::{EvidenceEvaluator, ScanProgram};
use scandal::format::SubtreeDemand;
use scandal::io::IoRequest;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder};
use scandal::plan::{
    ArrayExprExt, BoundExpression, DecodeCx, LeafNode, PartitionRowIndex, PartitionSource, Plan,
    ReadBuffers, RowSet, col, gt_eq, lit,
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

    fn reads(&self, _: &RowSet, _: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeCx<'_>,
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

impl Path {
    fn sample(
        self,
        pool: &Pool,
        workers: usize,
        input: &Arc<Input>,
        filtered: bool,
        round: usize,
    ) -> VortexResult<()> {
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
            let query = ScanProgram::compile_project(filter.clone(), project.clone());
            Some(
                Scan::builder(
                    root,
                    ScanRequest::from(Arc::new(query)),
                    ScanOrder::Unordered,
                )?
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
                    let result = match worker {
                        Some(worker) => Output::scan(worker, start, false).await,
                        None => input.direct(index, workers, &project, filter.as_ref(), start),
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
            println!(
                "resident,{host},{workers},{self:?},{},{filtered},{round},{},{},{},{rows},{batches},{active},{computes},{blocked}",
                input.partition_count(),
                setup.as_nanos(),
                first.as_nanos(),
                total.as_nanos(),
            );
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
                            path.sample(&pool, workers, input, filtered, round)?;
                        }
                    }
                }
                paths.rotate_left(1);
            }
        }
    }
    Ok(())
}
