//! The readers shipped with both SQL hosts. Linking a reader brings its registration.
pub use scandal_next::format::Format;
use scandal_next_arrow as _;
use scandal_next_duckdb as _;
use scandal_next_lance as _;
use scandal_next_parquet as _;
use scandal_next_vortex as _;
