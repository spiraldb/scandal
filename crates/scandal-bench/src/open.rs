//! Opening a file the way a host does: through its [`FileFormat`], then planning the opened node
//! for a [`ScanRequest`].
//!
//! Benches that look at a plan before scanning it (its morsels, its zones, a deletion vector
//! sliced over it) expand the node here; those that only scan it hand [`Plan::Lazy`] of the node
//! to [`scandal::scan::Scan`] with their request and let the scan expand it.

use std::sync::Arc;

use scandal::compile::Blueprint;
use scandal::format::{FileFormat, ScanRequest, ScanTuning};
use scandal::io::ObjectSpec;
use scandal::plan::{ColMask, IoCx, LazyNode, Plan};
use vortex::dtype::DType;
use vortex::error::VortexResult;

/// Opens the file `object` through `format`, then expands it for the request `request` builds
/// from the file's type.
pub async fn open_planned(
    format: &dyn FileFormat,
    object: &ObjectSpec,
    request: impl FnOnce(&DType) -> VortexResult<ScanRequest>,
    io: &mut IoCx<'_>,
) -> VortexResult<(Arc<dyn LazyNode>, Arc<Plan>)> {
    let node = format.open(object, io).await?;
    let request = request(node.dtype())?;
    let plan = node.expand(&request, io).await?;
    Ok((node, plan))
}

/// Opens the file `object` through `format` and plans every row of every column, laid out as
/// `tuning` asks.
pub async fn open_full(
    format: &dyn FileFormat,
    object: &ObjectSpec,
    tuning: ScanTuning,
    io: &mut IoCx<'_>,
) -> VortexResult<(Arc<dyn LazyNode>, Arc<Plan>)> {
    open_planned(
        format,
        object,
        |dtype| Ok(full_request(dtype)?.with_tuning(tuning)),
        io,
    )
    .await
}

/// A request for every row of every column of `dtype`.
pub fn full_request(dtype: &DType) -> VortexResult<ScanRequest> {
    Ok(ScanRequest::new(Arc::new(Blueprint::compile(
        dtype,
        None,
        ColMask::all(),
    )?)))
}
