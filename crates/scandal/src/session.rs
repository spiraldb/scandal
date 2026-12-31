//! ScanDAL scalar functions for Vortex sessions.

pub use crate::decode::prepare::import_array;
use crate::expr::Utf8PrefixIn;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::{ArrayKernelsExt, KernelSession};
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::{ArraySession, SessionRegisterExt};
use vortex_expr::stats::StatsSession;
use vortex_session::{SessionExt, VortexSession};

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
    let aggregates = session.get::<AggregateFnSession>();
    aggregates.register(crate::plan::IntegerSum);
    aggregates.register(crate::plan::NullableSum);
    aggregates.register(crate::plan::TotalOrderFloatExtremum);
    aggregates.register(crate::plan::CanonicalFloatExtremum);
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
