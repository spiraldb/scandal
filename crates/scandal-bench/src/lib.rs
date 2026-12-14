//! Standalone benchmark, simulation, and dataset generation harness for `scandal`.

pub mod compat;
pub mod r#gen;
pub mod http_proxy;
pub mod open;
pub mod plan_metrics;
pub mod runner;
pub mod sim_s3;
pub mod throttled_store;
pub mod tpch_gen;

pub use r#gen::{DatasetGen, DatasetKind, DatasetPaths};
pub use http_proxy::{
    ClientMetrics, HttpRangeObjectStore, HttpRangeProxyServer, ProxyMetrics, ToxicConfig,
};
pub use runner::{RunMetrics, ScandalRunner};
pub use sim_s3::{SimMetrics, SimObjectStore};
pub use throttled_store::{ThrottledMetrics, ThrottledObjectStore};
