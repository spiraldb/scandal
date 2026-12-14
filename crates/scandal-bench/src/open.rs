//! Inspecting physical layout through the format API in a benchmark
//! with a [`ScanRequest`].
//!
//! Benches that look at a plan before scanning it (its morsels, its zones, a deletion vector
//! sliced over it) expand the node here; those that only scan it hand [`Plan::Lazy`] of the node
//! to [`scandal::operator::scan::Scan`] with their request and let the scan expand it.

use std::sync::Arc;

use scandal::compile::ScanProgram;
use scandal::format::{FileFormat, LayoutHints};
use scandal::io::ObjectSpec;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{ColMask, LazyNode, NodeIo, Plan};
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex_session::VortexSession;

/// Use the same program for expansion, read announcements and scanning.
/// A projection without a precompiled query needs the newly opened file's schema.
pub async fn expand_program(
    node: &dyn LazyNode,
    session: &VortexSession,
    program: Option<Arc<ScanProgram>>,
    projection: ColMask,
    hints: LayoutHints,
    io: &mut NodeIo<'_>,
) -> VortexResult<(ScanRequest, Arc<Plan>)> {
    let program = match program {
        Some(program) => program,
        None => Arc::new(ScanProgram::compile(node.dtype(), None, projection)?),
    };
    let request = ScanRequest::from(program).with_hints(hints);
    let plan = node.expand(&request.for_expansion(session), io).await?;
    Ok((request, plan))
}

/// Opens the file `object` through `format`, then expands it for the request `request` builds
/// from the file's type. Return the request for scans over the same projection.
pub async fn open_planned(
    session: &VortexSession,
    format: &dyn FileFormat,
    object: &ObjectSpec,
    request: impl FnOnce(&DType) -> VortexResult<ScanRequest>,
    io: &mut NodeIo<'_>,
) -> VortexResult<(Arc<dyn LazyNode>, Arc<Plan>, ScanRequest)> {
    let node = format.open(object, io).await?;
    let request = request(node.dtype())?;
    let plan = node.expand(&request.for_expansion(session), io).await?;
    Ok((node, plan, request))
}

/// Opens the file `object` through `format` and plans every row of every column, laid out as
/// `hints` asks.
pub async fn open_full(
    session: &VortexSession,
    format: &dyn FileFormat,
    object: &ObjectSpec,
    hints: LayoutHints,
    io: &mut NodeIo<'_>,
) -> VortexResult<(Arc<dyn LazyNode>, Arc<Plan>)> {
    let (node, plan, _) = open_planned(
        session,
        format,
        object,
        |dtype| Ok(full_request(dtype)?.with_hints(hints)),
        io,
    )
    .await?;
    Ok((node, plan))
}

/// A request for every row of every column of `dtype`.
pub fn full_request(dtype: &DType) -> VortexResult<ScanRequest> {
    ScanRequest::project_columns(dtype, None, ColMask::all())
}
