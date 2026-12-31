//! ScanDAL scalar functions for Vortex sessions.

pub use crate::decode::prepare::import_array;
use crate::destination::Packed;
use crate::expr::Utf8PrefixIn;
use parking_lot::RwLock;
use std::any::Any;
use std::sync::Once;
use vortex_array::ArrayId;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::{ArrayKernelsExt, KernelSession};
use vortex_array::scalar_fn::builtin::cast::{Cast, CastReduceAdaptor};
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::{ArraySession, SessionRegisterExt};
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
    let kernels = session.kernels();
    session.get::<ScanSession>().array_rules_once.call_once(|| {
        kernels.register_reduce_parent_rule(Cast, Packed, &CastReduceAdaptor(Packed));
    });
    kernels.register_scalar_fn(Utf8PrefixIn);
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

/// Register rules once per session, including across concurrent scans.
#[derive(Debug, Default)]
pub(crate) struct ScanSession {
    array_rules_once: Once,
    index_pages: RwLock<Vec<ArrayId>>,
}

impl SessionVar for ScanSession {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Declare that `id` is a page encoding whose kernels under a `Dict` check
/// every index against the entries they look up. The engine then keeps such
/// pages encoded for tests. It decodes and checks all other indices first.
pub fn register_index_page(session: &VortexSession, id: ArrayId) {
    let session = session.get::<ScanSession>();
    let mut pages = session.index_pages.write();
    if !pages.contains(&id) {
        pages.push(id);
    }
}

pub(crate) fn is_index_page(session: &VortexSession, id: ArrayId) -> bool {
    session
        .get_opt::<ScanSession>()
        .is_some_and(|s| s.index_pages.read().contains(&id))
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
