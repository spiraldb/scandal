//! Concurrency, deduplication, and interval-ordered delivery primitives (`R1`, `R2`, `R20`, `S0`).

mod callbacks;
pub(crate) use callbacks::CallbackPanicGuard;
pub mod flight;
pub mod order_buffer;
pub mod waiter;

pub use flight::{
    FlightAcquire, FlightFollower, FlightLeader, FlightPoll, FlightState, FlightTable,
};
pub use order_buffer::{
    ByteWeighted, OrderBuffer, OrderedSpan, OrderedSpanCompletion, OrderedStep, RowLimit,
};
pub use waiter::{WaitFuture, WaitQueue, WaitRegistration, Waiter};
