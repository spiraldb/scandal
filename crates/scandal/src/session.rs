//! ScanDAL scalar functions for Vortex sessions.

pub use crate::decode::prepare::import_array;
use crate::expr::Utf8PrefixIn;
use parking_lot::RwLock;
use std::any::Any;
use vortex_array::ArrayId;
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::{ArrayKernelsExt, KernelSession};
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::{ArraySession, SessionRegisterExt};
use vortex_error::VortexResult;
use vortex_expr::stats::StatsSession;
use vortex_session::{SessionExt, SessionVar, VortexSession};

/// Registers ScanDAL's standard extensions and scalar kernels on an existing [`VortexSession`].
///
/// Hosts that start from `vortex::VortexSessionDefault::default()` (for full Vortex array
/// encodings and Arrow/File plugins) can call this or [`ScanSessionExt::with_scan_plugins`]
/// to inherit the exact same ScanDAL plugin stack.
pub fn register_scan_plugins(session: &VortexSession) {
    vortex_expr::initialize(session);
    vortex_functions::initialize(session);
    vortex_temporal::initialize(session);
    vortex_uuid::initialize(session);
    session.register_scalar_fn(crate::kernel::decimal::DecimalMath);
    session.register_scalar_fn(crate::kernel::minute::Minute);
    session.kernels().register_scalar_fn(Utf8PrefixIn);
}

/// Builds a fresh sans-IO core [`VortexSession`] with all standard ScanDAL registries
/// (`ArraySession`, `KernelSession`, `ScalarFnSession`, `AggregateFnSession`, `StatsSession`,
/// `temporal` and `Utf8PrefixIn`).
#[must_use]
pub fn new_scan_session() -> VortexSession {
    let session = VortexSession::empty()
        .with::<DTypeSession>()
        .with::<ArraySession>()
        .with::<KernelSession>()
        .with::<ScalarFnSession>()
        .with::<AggregateFnSession>()
        .with::<MemorySession>()
        .with::<StatsSession>();
    register_scan_plugins(&session);
    session
}

/// Returns a page of dictionary indices that decodes only indices below the
/// given number of entries, or `None` if the page cannot check them itself.
pub type BoundIndices = fn(&ArrayRef, usize) -> VortexResult<Option<ArrayRef>>;

#[derive(Debug, Default)]
pub(crate) struct ScanSession {
    index_pages: RwLock<Vec<(ArrayId, BoundIndices)>>,
}

impl SessionVar for ScanSession {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Declare that `id` is a page encoding that can hold dictionary indices.
/// The engine calls `bound` to join a page to its dictionary, and keeps it
/// encoded for tests and output. It decodes and checks all other indices.
pub fn register_index_page(session: &VortexSession, id: ArrayId, bound: BoundIndices) {
    let session = session.get::<ScanSession>();
    let mut pages = session.index_pages.write();
    if !pages.iter().any(|(page, _)| *page == id) {
        pages.push((id, bound));
    }
}

pub(crate) fn index_page(session: &VortexSession, id: ArrayId) -> Option<BoundIndices> {
    let session = session.get_opt::<ScanSession>()?;
    let pages = session.index_pages.read();
    pages.iter().find(|(page, _)| *page == id).map(|p| p.1)
}

/// Install the scan functions on a host session.
pub trait ScanSessionExt: SessionExt {
    /// Registers ScanDAL's standard plugins (`temporal`, `uuid`,
    /// and `Utf8PrefixIn`) on this session and returns it.
    fn with_scan_plugins(self) -> VortexSession {
        let session = self.session();
        register_scan_plugins(&session);
        session
    }
}
impl<S: SessionExt> ScanSessionExt for S {}
