//! `OrcGroup` (`NestedNode` strictly in `0..N_parent`) seeking 10K-parent strides via `RowIndex`.

use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use scandal::plan::{FieldMask, NestedNode, NodeIo, RowSet};

use super::block_cache::OrcBlockCache;
use super::stats::ORC_ROW_INDEX_STRIDE;

/// ORC `OrcGroup` (`NestedNode` strictly in `0..N_parent`), sharing decompressed blocks via `OrcBlockCache`.
#[derive(Debug)]
pub struct OrcGroup {
    row_count: u64,
    dtype: DType,
    block_cache: Arc<OrcBlockCache>,
}

impl OrcGroup {
    /// Creates a new `OrcGroup` with a shared `OrcBlockCache`.
    #[must_use]
    pub fn new(row_count: u64, dtype: DType, block_cache: Arc<OrcBlockCache>) -> Self {
        Self {
            row_count,
            dtype,
            block_cache,
        }
    }

    /// Computes the 10K-parent `RowIndex` stride index for `parent_row`.
    #[must_use]
    pub fn stride_for_row(parent_row: u64) -> usize {
        usize::try_from(parent_row / ORC_ROW_INDEX_STRIDE).unwrap_or(usize::MAX)
    }

    /// Returns the shared `OrcBlockCache`.
    #[must_use]
    pub fn block_cache(&self) -> &Arc<OrcBlockCache> {
        &self.block_cache
    }
}

impl NestedNode for OrcGroup {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute(
        &self,
        _rows: &RowSet,
        _masks: &[FieldMask],
        _io: &mut NodeIo<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>> {
        Box::pin(async move {
            vortex_error::vortex_bail!("OrcGroup::execute requires wired ORC stream decoder")
        })
    }
}
