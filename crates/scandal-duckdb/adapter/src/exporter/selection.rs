// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::Arc;

use vortex::array::ArrayRef;
use vortex::array::ExecutionCtx;
use vortex::error::VortexResult;
use vortex::error::vortex_ensure;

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
    vortex_ensure!(
        !values.dtype().is_struct(),
        "DuckDB does not support dictionary-encoded Struct vectors"
    );
    vortex_ensure!(
        selected_indices
            .iter()
            .all(|&idx| (idx as usize) < values.len()),
        "Selection index out of bounds for values array of len {}",
        values.len()
    );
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
        vortex_ensure!(
            offset
                .checked_add(len)
                .is_some_and(|end| end <= self.selected_indices.len()),
            "SelectionExporter::export range {}..{} out of bounds for len {}",
            offset,
            offset.saturating_add(len),
            self.selected_indices.len()
        );
        let mut sel_vec = SelectionVector::with_capacity(len);
        let dst = unsafe { sel_vec.as_slice_mut(len) };
        dst.copy_from_slice(&self.selected_indices[offset..offset + len]);
        vector.reuse_dictionary(&self.values_dict, &sel_vec, len)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex::array::IntoArray;
    use vortex::array::VortexSessionExecute;
    use vortex::array::arrays::PrimitiveArray;
    use vortex::error::VortexResult;

    use super::new_selection_exporter;
    use crate::duckdb::DataChunk;
    use crate::duckdb::LogicalType;
    use crate::exporter::ConversionCache;

    #[test]
    fn selection_exporter_exports_selected_rows_and_rejects_oob() -> VortexResult<()> {
        let mut ctx = crate::SESSION.create_execution_ctx();
        let cache = ConversionCache::default();
        let values = PrimitiveArray::from_iter([10i32, 20, 30, 40]).into_array();

        let oob = new_selection_exporter(values.clone(), Arc::from([0u32, 4u32]), &cache, &mut ctx);
        assert!(oob.is_err());

        let exporter = new_selection_exporter(values, Arc::from([3u32, 1u32]), &cache, &mut ctx)?;
        let mut chunk = DataChunk::new([LogicalType::int32()]);
        let vec = chunk.get_vector_mut(0);
        exporter.export(0, 2, vec, &mut ctx)?;
        chunk.set_len(2);
        let formatted = String::try_from(&*chunk)?;
        assert!(formatted.contains("40"));
        assert!(formatted.contains("20"));
        Ok(())
    }
}
