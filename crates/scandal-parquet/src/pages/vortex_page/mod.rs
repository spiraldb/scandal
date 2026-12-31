//! A flat Parquet data page of values. Indices decode to the codes of a Vortex Dict.
pub(crate) mod codes;
mod data;
pub mod decode;
pub mod dict_array;
mod fixed;
mod plain;
#[cfg(test)]
mod tests;

use std::any::Any;
use std::sync::{Arc, Once};

use vortex_session::{SessionExt, SessionVar, VortexSession};

pub(crate) use data::PageValues;
pub use data::ParquetPageData;

/// Session marker guaranteeing [`initialize_session`] runs at most once per
/// [`VortexSession`].
#[derive(Clone, Debug, Default)]
struct ParquetSession {
    initialized: Arc<Once>,
}

impl SessionVar for ParquetSession {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Install Arrow extension types before looking up a cached footer.
pub fn initialize_session(session: &VortexSession) {
    let marker = session.get::<ParquetSession>();
    marker.initialized.call_once(|| {
        vortex_parquet_variant::initialize(session);
        vortex_uuid::initialize(session);
        codes::register(session);
    });
}
