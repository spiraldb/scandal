//! Format lowerings into `scandal::Plan` and the 6 plug-in traits.

#[cfg(feature = "iceberg")]
pub mod iceberg;
#[cfg(feature = "orc")]
pub mod orc;
#[cfg(feature = "parquet")]
pub mod parquet;
#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "vortex")]
pub mod vortex;
