//! Typed descriptions for scandal-next readers.
mod input;
pub use input::*;
pub use scandal_next::condition::{InclusiveUpper, Zone, ZoneColumns, ZoneTable};
pub use scandal_next::plan::Cell;
mod ends;
pub use ends::*;
mod node;
pub use node::*;
pub use Count::*;
