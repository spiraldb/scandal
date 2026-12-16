// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::Arc;

use vortex::array::ArrayRef;
use vortex::array::ExecutionCtx;
use vortex::error::VortexResult;

use crate::duckdb::ReusableDict;
use crate::duckdb::SelectionVector;
use crate::duckdb::VectorRef;
use crate::exporter::ColumnExporter;
use crate::exporter::ConversionCache;
use crate::exporter::cached_values_dict;

/// Zero-copy exporter for a lazily-selected subset of rows over an underlying [`ArrayRef`].
///
/// Instead of copying filtered rows into dense buffers, this exports the underlying values into a
/// shared [`ReusableDict`] and emits DuckDB dictionary vectors backed by a [`SelectionVector`].
pub struct SelectionExporter {
    values_dict: ReusableDict,
    selected_indices: Arc<[u32]>,
}

/// Creates a [`SelectionExporter`] for `values` at `selected_indices`.
pub fn new_selection_exporter(
    values: ArrayRef,
    selected_indices: Arc<[u32]>,
    cache: &ConversionCache,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Box<dyn ColumnExporter>> {
    let values_dict = cached_values_dict(values, cache, ctx)?;
    Ok(Box::new(SelectionExporter {
        values_dict,
        selected_indices,
    }))
}

impl ColumnExporter for SelectionExporter {
    fn export(
        &self,
        offset: usize,
        len: usize,
        vector: &mut VectorRef,
        _ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let mut sel_vec = SelectionVector::with_capacity(len);
        let dst = unsafe { sel_vec.as_slice_mut(len) };
        dst.copy_from_slice(&self.selected_indices[offset..offset + len]);
        vector.reuse_dictionary(&self.values_dict, &sel_vec);
        Ok(())
    }
}
