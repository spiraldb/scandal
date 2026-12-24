//! Inspecting physical layout through the format API in a benchmark
//! with a [`ScanRequest`].
//!
//! Benches that look at a plan before scanning it (its morsels, its zones, a deletion vector
//! sliced over it) expand the node here; those that only scan it hand [`Plan::Lazy`] of the node
//! to [`scandal::operator::scan::Scan`] with their request and let the scan expand it.

use std::sync::Arc;

use scandal::format::{FileFormat, ScanHints};
use scandal::io::ObjectSpec;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{ColumnSelection, IoContext, LazyNode, Plan};
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex_session::VortexSession;

/// Use the same request for expansion, read announcements and scanning.
/// A projection without a precompiled query needs the newly opened file's schema.
pub async fn expand_request(
    node: &dyn LazyNode,
    session: &VortexSession,
    request: Option<ScanRequest>,
    projection: ColumnSelection,
    hints: ScanHints,
    io: &mut IoContext<'_>,
) -> VortexResult<(ScanRequest, Arc<Plan>)> {
    let request = match request {
        Some(request) => request,
        None => ScanRequest::project_columns(node.dtype(), None, projection)?,
    };
    let request = request.with_hints(hints);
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
    io: &mut IoContext<'_>,
) -> VortexResult<(Arc<dyn LazyNode>, Arc<Plan>, ScanRequest)> {
    let node = format.open(object, io).await?.into_node();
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
    hints: ScanHints,
    io: &mut IoContext<'_>,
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
    ScanRequest::project_columns(dtype, None, ColumnSelection::all())
}
