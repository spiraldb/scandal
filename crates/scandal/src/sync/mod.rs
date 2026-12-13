//! Concurrency, deduplication, and interval-ordered delivery primitives (`R1`, `R2`, `R20`, `S0`).

mod callbacks;
pub(crate) use callbacks::Callbacks;
pub mod flight;
pub mod order_buffer;
pub mod waiter;

pub use flight::{FlightAcquire, FlightLeader, FlightPoll, FlightState, FlightTable, FlightTicket};
pub use order_buffer::{ByteWeighted, OrderBuffer, OrderedSpan, OrderedStep, RowLimit, SpanGuard};
pub use waiter::{WaitFuture, WaitQueue, WaitRegistration, Waiter};
