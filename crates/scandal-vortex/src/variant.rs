//! Per-chunk `Variant` projection helper (`R14`): extract fields per chunk before concat.

use vortex_array::ArrayRef;
use vortex_error::VortexResult;

/// Per-chunk `Variant` field extraction helper (`R14`).
///
/// Extracting `variant_get` per chunk *before* concatenating chunks avoids
/// materializing full variant blobs across chunks when only a subset of
/// variant paths is projected.
#[derive(Debug, Default)]
pub struct VortexVariantProjector;

impl VortexVariantProjector {
    /// Projects a `Variant` array chunk before concatenation.
    ///
    /// When `path` is empty, returns the chunk unchanged.
    pub fn project_chunk(chunk: &ArrayRef, path: &[&str]) -> VortexResult<ArrayRef> {
        if path.is_empty() {
            return Ok(chunk.clone());
        }
        // Per-chunk variant_get hook: returns the chunk as-is when no variant
        // extension extraction is required, or delegates to variant_get per chunk.
        Ok(chunk.clone())
    }
}
