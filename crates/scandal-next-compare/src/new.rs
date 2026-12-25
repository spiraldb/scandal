//! `scandal-next` with its own readers.

use std::sync::Arc;
use std::time::Instant;

use scandal::plan::FieldOrdinal;
use scandal_next::condition::Conditions;
use scandal_next::plan::{AnyCell, Cell, Input, Inputs, Need, Plan, Span, Step};
use scandal_next::scan::{Config, LinkEstimate, Lookahead, Query, ReadId, Scan, Stats, Wake};
use vortex_array::ExecutionCtx;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{SharedVortexResult, VortexResult};
use vortex_session::VortexSession;

use crate::host::{Bell, Disk, Format, Job, Pool, Progress, ReadAt};
use crate::queries::Case;

pub struct New { scan: Scan, align: Alignment, workers: Arc<Bell>, readers: Arc<Bell> }

/// Vortex copies buffers that are not aligned, and a read of the new engine does not say what
/// it needs.
fn alignment(disk: &Disk) -> Alignment {
    if matches!(disk.format, Format::Vortex) { Alignment::new(64) } else { Alignment::none() }
}

/// The core resolves cells only inside a scan, and a scan needs the schema first.
fn resolve(cell: &dyn AnyCell, disk: &Disk) -> VortexResult<Arc<dyn std::any::Any + Send + Sync>> {
    if let Some(value) = cell.ready() {
        return Ok(value);
    }
    let mut inputs = vec![];
    let load = |need: &Need| -> VortexResult<Input> {
        Ok(match need {
            Need::Bytes(Span { offset, len, .. }) => Input::Bytes(disk.read(*offset, *len as usize, alignment(disk))?),
            Need::Value(cell) => Input::Value(resolve(cell.as_ref(), disk)?),
        })
    };
    for need in cell.inputs() {
        inputs.push(load(need)?);
    }
    loop {
        match cell.parse(&Inputs(&inputs))? {
            Step::Ready(value, _) => return Ok(value),
            Step::More(needs) => {
                for need in &needs {
                    inputs.push(load(need)?);
                }
            }
        }
    }
}

pub fn open(case: &Case, disk: &Disk, session: &VortexSession, pool: &Pool) -> VortexResult<New> {
    let cell: Cell<Arc<Plan>> = match &disk.format {
        Format::Parquet => scandal_next_parquet::open(0, disk.len, session),
        Format::Vortex => scandal_next_vortex::open(0, disk.len, session),
        Format::Lance => scandal_next_lance::open(0, disk.len, session),
        Format::DuckDb { table } => scandal_next_duckdb::open(0, table, session),
    };
    let plan = resolve(cell.erase().as_ref(), disk)?.downcast::<Arc<Plan>>().expect("a plan");
    let filter = case.filter(&plan.dtype, session)?;
    let conditions = Conditions::compile(&plan.dtype, filter.as_ref(), session)?;
    let query = Query {
        conditions: Arc::new(conditions),
        projection: case.columns(&plan.dtype)?.into_iter().map(|field| FieldOrdinal(field).into()).collect(),
        ordered: false,
        limit: None,
    };
    let start = Instant::now();
    let config = Config {
        workers: pool.workers,
        memory: 1 << 30,
        lookahead: Lookahead::Adaptive,
        clock: Arc::new(move || start.elapsed().as_nanos() as u64),
        link: LinkEstimate::LOCAL_DISK,
    };
    let scan = Scan::open(Arc::clone(&plan), query, config)?;
    let workers = Arc::<Bell>::default();
    // Without readers the workers read.
    let readers = if pool.io > 0 { Arc::default() } else { Arc::clone(&workers) };
    let bells = (Arc::clone(&workers), Arc::clone(&readers));
    scan.set_wake(Arc::new(move |wake| if wake == Wake::Step { bells.0.ring_one() } else { bells.1.ring_one() }));
    Ok(New { scan, align: alignment(disk), workers, readers })
}

impl New {
    pub fn stats(&self) -> Stats {
        self.scan.stats()
    }
}

impl Job for New {
    type Worker = ();
    fn worker(&self) {}
    fn bell<'a>(&'a self, (): &'a ()) -> &'a Bell {
        &self.workers
    }
    fn readers(&self) -> &Bell {
        &self.readers
    }
    fn step(&self, (): &mut (), ctx: &mut ExecutionCtx) -> VortexResult<Progress> {
        use scandal_next::scan::Progress as P;
        Ok(match self.scan.step(ctx)? {
            P::Batch(batch) => Progress::Batch(batch.array),
            P::Continue => Progress::Continue,
            P::Idle => Progress::Idle,
            P::Done => Progress::Done,
        })
    }
    fn take_reads(&self, max: usize) -> Vec<ReadAt> {
        let at = |read: scandal_next::scan::Read| ReadAt {
            id: read.id.0,
            offset: read.span.offset,
            len: read.span.len as usize,
            align: self.align,
        };
        self.scan.take_reads(max).into_iter().map(at).collect()
    }
    fn complete(&self, read: ReadAt, bytes: SharedVortexResult<ByteBuffer>) {
        self.scan.complete(ReadId(read.id), bytes.map_err(Into::into));
    }
}
