//! Inspecting physical layout through the format API in a benchmark
//! with a [`ScanRequest`].
//!
//! Benches that look at a plan before scanning it (its morsels, its zones, a deletion vector
//! sliced over it) expand the node here; those that only scan it hand [`Plan::Lazy`] of the node
//! to [`scandal::operator::scan::Scan`] with their request and let the scan expand it.

use std::sync::Arc;

use scandal::format::{FileFormat, LayoutHints};
use scandal::io::ObjectSpec;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{ColMask, LazyNode, NodeIo, Plan};
use vortex::dtype::DType;
use vortex::error::VortexResult;

/// Opens the file `object` through `format`, then expands it for the request `request` builds
/// from the file's type.
pub async fn open_planned(
    format: &dyn FileFormat,
    object: &ObjectSpec,
    request: impl FnOnce(&DType) -> VortexResult<ScanRequest>,
    io: &mut NodeIo<'_>,
) -> VortexResult<(Arc<dyn LazyNode>, Arc<Plan>)> {
    let node = format.open(object, io).await?;
    let request = request(node.dtype())?
        .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let plan = node.expand(&request, io).await?;
    Ok((node, plan))
}

/// Opens the file `object` through `format` and plans every row of every column, laid out as
/// `tuning` asks.
pub async fn open_full(
    format: &dyn FileFormat,
    object: &ObjectSpec,
    hints: LayoutHints,
    io: &mut NodeIo<'_>,
) -> VortexResult<(Arc<dyn LazyNode>, Arc<Plan>)> {
    open_planned(
        format,
        object,
        |dtype| Ok(full_request(dtype)?.with_hints(hints)),
        io,
    )
    .await
}

/// A request for every row of every column of `dtype`.
pub fn full_request(dtype: &DType) -> VortexResult<ScanRequest> {
    ScanRequest::project_columns(dtype, None, ColMask::all())
}
