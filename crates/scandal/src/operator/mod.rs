//! Concrete access patterns for host query engines.
//!
//! A host wraps each operation in its own stream, execution node or writer.
//! Step a worker for a [scan], or step a probe or merge directly. A batch
//! belongs to the caller. On Compute, kick committed I/O, execute the owned
//! [ComputeWork] on the chosen thread and pass the [ComputeResult] to the
//! issuing instance's `complete` method. Step again for output. On a yield, service I/O and reschedule. On a
//! blocked result, register the waiter and retry if its epoch advanced.
//! Each operator's stats() reports a snapshot without advancing it.
//! The host also owns upstream readiness, cancellation and finalization.
//!
//! The [physical plan](crate::plan::Plan), [format contracts](crate::format),
//! [scheduler](crate::io::IoScheduler) and [splitter](crate::split::Splitter)
//! are shared services and inputs.

mod compute;
#[cfg(any(feature = "probe", feature = "merge"))]
pub(crate) use compute::SerialCompute;
pub use compute::{ComputeResult, ComputeWork};

#[cfg(feature = "merge")]
pub mod merge;
#[cfg(any(feature = "probe", feature = "merge"))]
pub mod ordered;
#[cfg(feature = "probe")]
pub mod probe;
pub mod scan;
