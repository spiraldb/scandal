//! Core ScanDAL scalar functions reusable across DataFusion, DuckDB, and C-FFI hosts.

pub mod utf8_prefix_in;
pub mod wrapping_math;

pub use utf8_prefix_in::{Utf8PrefixIn, Utf8PrefixInOptions, next_utf8_prefix};
pub use wrapping_math::{WrappingIntMath, WrappingIntOp, rewrite_wrapping_int_math};
