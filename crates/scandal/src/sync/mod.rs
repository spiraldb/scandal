//! Concurrency, deduplication, and interval-ordered delivery primitives (`R1`, `R2`, `R20`, `S0`).

pub mod flight;
pub mod order_buffer;
pub mod waiter;

pub use flight::{FlightAcquire, FlightLeader, FlightPoll, FlightState, FlightTable, FlightTicket};
pub use order_buffer::{OrderBuffer, OrderedSpan, OrderedStep, RowLimit, SpanGuard};
pub use waiter::{WaitQueue, Waiter};
