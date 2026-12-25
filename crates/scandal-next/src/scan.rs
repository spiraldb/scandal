//! The loop. The scan owns all state. A worker is any thread that calls [`Scan::step`].

use std::sync::Arc;

use scandal::plan::FieldOrdinal;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use crate::condition::Conditions;
use crate::plan::{Plan, Retainer, Span};

pub struct Query {
    pub conditions: Arc<Conditions>,
    /// Output columns, as ordinals of the root struct.
    pub projection: Vec<FieldOrdinal>,
    pub ordered: bool,
    pub limit: Option<u64>,
}

pub struct Config {
    pub workers: usize,
    /// Registered, in flight, arrived and opened bytes. Exceeded by at most the first live task.
    pub memory: usize,
    pub lookahead: Lookahead,
    /// Nanoseconds. Supplied by the host, which may be a simulator.
    pub clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    pub retainer: Option<Arc<dyn Retainer>>,
}

#[derive(Clone, Copy, Debug)]
pub enum Lookahead {
    Adaptive,
    /// A fixed byte target, for comparison.
    Fixed(usize),
}

pub enum Progress {
    Batch(Batch),
    /// Did something. Call again.
    Continue,
    /// Only a completed read or another worker can make progress.
    Idle,
    Done,
}

pub struct Batch {
    /// A struct of the projected fields.
    pub array: ArrayRef,
    /// First row of the region the batch came from.
    pub start: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ReadId(pub u64);

/// One physical read. It may cover several needs.
#[derive(Clone, Copy, Debug)]
pub struct Read {
    pub id: ReadId,
    pub span: Span,
}

/// Counters for tests, the simulator and tuning.
#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub reads: u64,
    pub bytes_read: u64,
    /// Bytes read that no consumer used.
    pub bytes_wasted: u64,
    pub needs_withdrawn: u64,
    pub leaves_opened: u64,
    /// Leaves opened a second time in one scan.
    pub leaves_reopened: u64,
    pub nodes_explored: u64,
    pub peak_bytes: usize,
    pub lookahead_target: usize,
}

pub struct Scan {}

impl Scan {
    pub fn open(_plan: Arc<Plan>, _query: Query, _config: Config) -> VortexResult<Self> { todo!() }
    pub fn step(&self, _ctx: &mut ExecutionCtx) -> VortexResult<Progress> { todo!() }
    /// Up to `max` reads to start now. Asking for more than are returned tells the scan that the
    /// host had room.
    pub fn take_reads(&self, _max: usize) -> Vec<Read> { todo!() }
    pub fn complete(&self, _id: ReadId, _result: VortexResult<ByteBuffer>) { todo!() }
    /// Called whenever a worker that saw `Idle` should step again. Must not call back in.
    pub fn set_wake(&self, _wake: Arc<dyn Fn() + Send + Sync>) { todo!() }
    pub fn cancel(&self) { todo!() }
    pub fn stats(&self) -> Stats { todo!() }
}
