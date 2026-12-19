// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Thin C ABI crate (`scandal-ffi`) over the Arrow C Data Interface.
//!
//! Exposes opaque handles for `ScandalRuntime`, `ScandalTable`, `ScandalSplits`,
//! and `ScandalProbe`, plus `FFI_ArrowArrayStream` / `FFI_ArrowArray` / `FFI_ArrowSchema`
//! exports for non-Rust host engines (Spark, Trino, ClickHouse, Velox, PostgreSQL, Python).

#![allow(clippy::not_unsafe_ptr_arg_deref)]

pub mod error;
pub mod io;
pub mod probe;
pub mod runtime;
pub mod scan;
pub mod split;
pub mod table;

pub use error::{ScandalError, ScandalStatus, scandal_error_free};
pub use io::ScandalIoCallbacks;
pub use probe::{ScandalProbe, scandal_probe_free, scandal_probe_open, scandal_probe_row_ids};
pub use runtime::{
    ScandalRuntime, scandal_register_local_file, scandal_runtime_free, scandal_runtime_new,
    scandal_runtime_with_io_callbacks,
};
pub use scan::{
    ScandalScanOptions, ScandalScanOrder, scandal_scan_open, scandal_scan_open_split,
    scandal_scan_open_split_with_options, scandal_scan_open_with_options,
    scandal_scan_options_default,
};
pub use split::{ScandalSplits, scandal_splits_free, scandal_splits_len, scandal_table_split};
pub use table::{
    ScandalTable, scandal_open_parquet_file, scandal_open_vortex_file, scandal_table_free,
    scandal_table_schema,
};
