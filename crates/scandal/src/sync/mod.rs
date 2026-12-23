//! Concurrency, deduplication, and interval-ordered delivery primitives (`R1`, `R2`, `R20`, `S0`).

mod callbacks;
pub(crate) use callbacks::CallbackPanicGuard;
pub mod flight;
pub mod order_buffer;
pub(crate) mod sharded_fifo;
pub mod waiter;

pub use flight::{
    FlightAcquire, FlightFollower, FlightLeader, FlightPoll, FlightState, FlightTable,
};
pub use order_buffer::RowLimit;
pub(crate) use order_buffer::{ByteWeighted, OrderBuffer, OrderedStep};
pub use waiter::{WaitFuture, WaitQueue, WaitRegistration, Waiter};

/// Choose bits independent of hashbrown's low bucket bits and high control byte.
/// FxHasher's native word can be only 32 bits even though finish() returns u64.
#[inline]
pub(crate) fn shard_index(hash: u64, mask: usize) -> usize {
    ((hash >> (usize::BITS / 2)) as usize) & mask
}
