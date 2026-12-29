//! ScanDAL scalar functions shared by the DataFusion and DuckDB hosts.

use vortex_functions::like::LikeOptions;

pub mod utf8_prefix_in;
pub mod wrapping_math;

pub use utf8_prefix_in::{Utf8PrefixIn, Utf8PrefixInOptions, next_utf8_prefix};
pub use wrapping_math::{WrappingIntMath, WrappingIntOp, rewrite_wrapping_int_math};

/// A case-sensitive substring that can be searched verbatim in UTF-8 bytes.
pub fn like_substring(options: LikeOptions, pattern: &str) -> Option<&str> {
    if options.case_insensitive {
        return None;
    }
    pattern
        .strip_prefix('%')?
        .strip_suffix('%')
        .filter(|s| !s.is_empty() && !s.contains(['%', '_', '\\']))
}
