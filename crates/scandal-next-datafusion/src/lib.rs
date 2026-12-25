//! DataFusion as a host of `scandal-next`.
//!
//! [`NextTable`] is a table over local files. Its [`NextExec`] has several partitions that share one
//! scan. The stream of each partition steps that scan on the thread that polls it, and reads run on
//! Tokio's blocking pool.

mod exec;
mod files;
mod host;
mod stats;
mod table;
#[cfg(test)]
mod tests;

pub use exec::NextExec;
pub use files::{Files, Format};
pub use table::NextTable;

fn to_df(error: vortex_error::VortexError) -> datafusion::common::DataFusionError {
    datafusion::common::DataFusionError::External(Box::new(error))
}
