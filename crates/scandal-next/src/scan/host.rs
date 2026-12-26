//! What a host sees of a scan: the query it asks, what it gives the scan to work with, and what
//! comes back.

use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::Emit;
use vortex_array::ArrayRef;
use vortex_array::expr::BoundExpression;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult};
use vortex_session::VortexSession;

use crate::condition::Advice;
use crate::handle::WeakHandle;
use crate::plan::Span;
use crate::reads::{Flight, Lend};

/// Expressions are bound to the type of the plan that it is used on.
pub struct Query {
    /// Restrict the scan to these root positions before evaluating any filter.
    /// Addresses outside the plan or in gaps select nothing.
    pub rows: Option<RowSet>,
    /// Rows for which it is false or null are left out.
    pub filter: Option<BoundExpression>,
    /// Project, unnest or aggregate the surviving rows. Aggregates require exact input.
    pub emit: Emit,
    pub ordered: bool,
    pub wanted: Wanted,
}

/// Which of the rows that pass the filter the host needs.
pub enum Wanted {
    All,
    /// Any so many, or the first ones of ordered output.
    First(u64),
    /// Those that pass this as well, but the output may hold others too. The host cuts its own output,
    /// since a scan that counted rows which the host then throws away would end too early.
    Candidates(Vec<Advice>),
}

pub struct Config {
    pub session: VortexSession,
    /// Registered, in flight, arrived and opened bytes, and values shared by leaves. What is left is
    /// used to keep such values for later. Exceeded by at most the first live task.
    pub memory: usize,
    pub lookahead: Lookahead,
    /// What the host expects of the link, for the first round trips. Measurements replace it.
    pub link: LinkEstimate,
    /// Bytes that the host has in memory. It must neither block nor read. What it returns is never read.
    pub resident: Option<Lend>,
    /// Something may have changed for every worker that saw [`Progress::Idle`], and all of them have to
    /// step again. A worker gets ready to be notified, steps, and waits only if it was idle and has not
    /// been notified since. It is called on any thread that uses the scan, and must not call back in.
    pub notify: Arc<dyn Fn() + Send + Sync>,
}

impl Config {
    /// For a local disk, with 1 GiB of memory and nobody to notify.
    pub fn new(session: VortexSession) -> Self {
        Self {
            session,
            memory: 1 << 30,
            lookahead: Lookahead::Adaptive,
            link: LinkEstimate::LOCAL_DISK,
            resident: None,
            notify: Arc::new(|| {}),
        }
    }
}

/// What a single small read takes, and what all reads together get.
#[derive(Clone, Copy, Debug)]
pub struct LinkEstimate { pub latency_ns: u64, pub bytes_per_s: u64 }

impl LinkEstimate {
    /// An NVMe disk in the same machine.
    pub const LOCAL_DISK: Self = Self { latency_ns: 100_000, bytes_per_s: 3_000_000_000 };
    /// An object store in the same region.
    pub const OBJECT_STORE: Self = Self { latency_ns: 30_000_000, bytes_per_s: 1_000_000_000 };
}

#[derive(Clone, Copy, Debug)]
pub enum Lookahead {
    Adaptive,
    /// A fixed byte target, for comparison.
    Fixed(usize),
}

pub enum Progress {
    Output(Batch),
    /// To be done now, by anyone. Includes neighbours of the most urgent request.
    Reads(Vec<Read>),
    /// Did something. Call again.
    Continue,
    /// Nothing to do until the next notification. If the worker could not start a read, also call again
    /// once it can.
    Idle,
    /// There is no more output for any worker.
    Done,
}

pub struct Batch {
    /// Root positions in array order. Empty for aggregates and unnest.
    pub rows: RowSet,
    /// Projected fields, or a row per partial group with keys k0.. and
    /// states a0.. in request order. A global reduction over no surviving
    /// rows emits one identity row. The host merges before finalizing.
    pub array: ArrayRef,
    /// First row of the region the batch came from.
    pub start: u64,
    /// Counts the batches of a scan from zero without gaps. It is the output order, for a host whose
    /// workers get batches out of order.
    pub sequence: u64,
}

impl Batch {
    /// Materialize the virtual address column only when requested by a host.
    pub fn positions(&self) -> Vec<u64> {
        let mut ids = Vec::with_capacity(self.rows.len() as usize);
        self.rows.visit_runs(|run| ids.extend(run));
        ids
    }
}

/// One physical read, which the host has to do. It may cover several needs. Dropping it instead of
/// completing it is the same as an error, so that nobody waits for it. Either may call
/// [`Config::notify`], so not under a lock that this takes.
#[must_use = "a read that is dropped has failed"]
pub struct Read {
    pub(super) span: Span,
    pub(super) flight: Option<Flight>,
    pub(super) scan: WeakHandle,
}

impl Read {
    pub fn span(&self) -> Span { self.span }

    /// From any thread. The time is on the clock that is given to [`Worker::step`].
    pub fn complete(mut self, now_ns: u64, result: VortexResult<ByteBuffer>) { self.settle(now_ns, result) }

    fn settle(&mut self, now_ns: u64, result: VortexResult<ByteBuffer>) {
        if let Some(flight) = self.flight.take() {
            self.scan.enter(|shared| shared.complete(flight, now_ns, result));
        }
    }
}

impl Drop for Read {
    fn drop(&mut self) {
        if self.flight.is_some() {
            // Vortex may be set to panic wherever a message is made, and this may be a panic already.
            let error = VortexError::external(format!("a read of {:?} was dropped", self.span));
            self.settle(0, Err(error));
        }
    }
}

/// Counters for tests, the simulator and tuning.
#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub reads: u64,
    pub bytes_read: u64,
    /// Bytes read that no consumer used.
    pub bytes_wasted: u64,
    /// The part of these between spans that one read covers.
    pub bytes_bridged: u64,
    /// Bytes that two needs of one read name in different spans. A format should name each byte once.
    pub bytes_overlapping: u64,
    pub needs_withdrawn: u64,
    pub leaves_opened: u64,
    /// Leaves opened a second time in one scan.
    pub leaves_reopened: u64,
    pub nodes_explored: u64,
    /// Most tasks that explored at the same time.
    pub explorers: usize,
    pub peak_bytes: usize,
    pub lookahead_target: usize,
    /// Current link estimate, including the preset before the first measurement.
    pub link_bytes_per_s: u64,
    pub link_latency_ns: u64,
    /// Now: bytes registered and not issued, bytes on the way or arrived and not opened, and tasks that
    /// could run.
    pub queued_bytes: usize,
    pub unread_bytes: usize,
    pub ready: usize,
}
