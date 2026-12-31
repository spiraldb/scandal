// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use vortex::array::ArrayRef;
use vortex::array::ExecutionCtx;
use vortex::array::IntoArray;
use vortex::array::arrays::ChunkedArray;
use vortex::array::arrays::Dict;
use vortex::array::arrays::DictArray;
use vortex::array::arrays::Primitive;
use vortex::array::arrays::PrimitiveArray;
use vortex::array::arrays::chunked::ChunkedArrayExt;
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::error::VortexResult;

use crate::duckdb::SelectionVector;
use crate::duckdb::VectorRef;
use crate::exporter::ColumnExporter;
use crate::exporter::ConversionCache;
use crate::exporter::canonical;
use crate::exporter::new_array_exporter_with_flatten;
use std::ptr;

/// Exports a chunked array with one exporter per chunk.
///
/// A range inside one chunk goes to that chunk's exporter and keeps its encoding. A range that
/// crosses chunk boundaries is exported as follows:
///
/// - If every chunk in the range is a dictionary over the same values, the range becomes one
///   dictionary vector over those values, with no copy. DuckDB sees the same dictionary as for
///   the single-chunk ranges, so its dictionary caches still apply.
/// - Otherwise, the range is sliced and canonicalized, and exported as a flat vector. Joining
///   different dictionaries would give each range a new dictionary, which DuckDB cannot cache.
struct ChunkedExporter {
    array: ArrayRef,
    chunk_offsets: Vec<usize>,
    chunks: Vec<Box<dyn ColumnExporter>>,
}

pub(crate) fn new_exporter_with_flatten(
    array: ChunkedArray,
    cache: &ConversionCache,
    ctx: &mut ExecutionCtx,
    flatten: bool,
) -> VortexResult<Box<dyn ColumnExporter>> {
    // The flat fallback reads the retained chunks too. Decode the codes once
    // for both, so a vector that crosses dictionaries does not decode them again.
    let chunks = array
        .iter_chunks()
        .map(|chunk| match chunk.as_opt::<Dict>() {
            Some(dict) if !dict.codes().is::<Primitive>() => {
                let codes = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
                // SAFETY: the codes and entries are those of a valid dictionary.
                let dict =
                    unsafe { DictArray::new_unchecked(codes.into_array(), dict.values().clone()) };
                Ok(dict.into_array())
            }
            _ => Ok(chunk.clone()),
        })
        .collect::<VortexResult<Vec<_>>>()?;
    let array = ChunkedArray::try_new(chunks, array.dtype().clone())?;
    let chunk_offsets = array.chunk_offset_values().to_vec();
    let chunks = array
        .chunks()
        .iter()
        .map(|chunk| new_array_exporter_with_flatten(chunk.clone(), cache, ctx, flatten))
        .collect::<VortexResult<Vec<_>>>()?;

    Ok(Box::new(ChunkedExporter {
        array: array.into_array(),
        chunk_offsets,
        chunks,
    }))
}

impl ChunkedExporter {
    fn chunk_index(&self, offset: usize) -> usize {
        self.chunk_offsets
            .partition_point(|&chunk_offset| chunk_offset <= offset)
            .saturating_sub(1)
    }

    fn export_dictionary(
        &self,
        first: usize,
        offset: usize,
        len: usize,
        vector: &mut VectorRef,
    ) -> VortexResult<bool> {
        let Some(dict) = self.chunks[first].as_dictionary() else {
            return Ok(false);
        };
        // Only nonempty chunks contribute. Compare the live dictionaries
        // themselves, including any extra slot for nullable selection codes.
        let last = self.chunk_index(offset + len - 1);
        let pieces = (first..=last).filter(|&i| self.chunk_offsets[i] < self.chunk_offsets[i + 1]);
        if !pieces.clone().all(|i| {
            self.chunks[i]
                .as_dictionary()
                .is_some_and(|part| ptr::eq(part.values(), dict.values()))
        }) {
            return Ok(false);
        }
        let mut sel_vec = SelectionVector::with_capacity(len);
        // SAFETY: the selection vector has capacity for the complete range.
        let codes = unsafe { sel_vec.as_slice_mut(len) };
        for i in pieces {
            let start = self.chunk_offsets[i].max(offset);
            let end = self.chunk_offsets[i + 1].min(offset + len);
            let Some(part) = self.chunks[i].as_dictionary() else {
                return Ok(false);
            };
            part.write_codes(
                start - self.chunk_offsets[i],
                &mut codes[start - offset..end - offset],
            )?;
        }
        vector.reuse_dictionary(dict.values(), &sel_vec, len)?;
        Ok(true)
    }
}

impl ColumnExporter for ChunkedExporter {
    fn export(
        &self,
        offset: usize,
        len: usize,
        vector: &mut VectorRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        if len == 0 {
            return Ok(());
        }

        let first = self.chunk_index(offset);
        if offset + len <= self.chunk_offsets[first + 1] {
            return self.chunks[first].export(offset - self.chunk_offsets[first], len, vector, ctx);
        }

        if self.export_dictionary(first, offset, len, vector)? {
            return Ok(());
        }

        // Vortex joins canonical chunks without copying string data, so canonicalizing the range
        // costs less than exporting each chunk and copying it into the target. The sliced range
        // is a new array that the scan's cache cannot hold, so it gets its own cache.
        let range = self.array.slice(offset..offset + len)?;
        canonical::new_exporter(range, &ConversionCache::default(), ctx)?
            .export(0, len, vector, ctx)
    }
}

#[cfg(test)]
mod tests {
    use vortex::array::IntoArray;
    use vortex::array::VortexSessionExecute;
    use vortex::array::arrays::ChunkedArray;
    use vortex::array::arrays::DictArray;
    use vortex::array::arrays::PrimitiveArray;
    use vortex::array::arrays::StructArray;
    use vortex::array::arrays::VarBinViewArray;
    use vortex::buffer::buffer;
    use vortex::error::VortexResult;

    use crate::SESSION;
    use crate::duckdb::DataChunk;
    use crate::duckdb::LogicalType;
    use crate::exporter::ArrayExporter;
    use crate::exporter::ConversionCache;
    use crate::exporter::new_array_exporter;

    fn dict_chunks() -> VortexResult<ChunkedArray> {
        let values0 = VarBinViewArray::from_iter_str(["a", "b"]).into_array();
        let chunk0 = DictArray::try_new(buffer![0u8, 1].into_array(), values0)?.into_array();
        let dtype = chunk0.dtype().clone();

        let values1 = VarBinViewArray::from_iter_str(["c", "d", "e"]).into_array();
        let chunk1 = DictArray::try_new(buffer![0u8, 1, 2].into_array(), values1)?.into_array();

        ChunkedArray::try_new(vec![chunk0, chunk1], dtype)
    }

    /// The scan fills each DuckDB vector to its capacity, so a batch can cross chunk boundaries.
    /// The chunks have different dictionaries, so the batch is canonicalized.
    #[test]
    fn chunked_exporter_fills_batch_across_chunks() -> VortexResult<()> {
        let array = StructArray::from_fields(&[("field", dict_chunks()?.into_array())])?;
        let mut exporter = ArrayExporter::try_new(
            &array,
            &ConversionCache::default(),
            SESSION.create_execution_ctx(),
        )?;
        let mut chunk = DataChunk::new([LogicalType::varchar()]);

        assert!(exporter.export(&mut chunk, None)?);
        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- FLAT VARCHAR: 5 = [ a, b, c, d, e]
"#
        );

        assert!(!exporter.export(&mut chunk, None)?);
        Ok(())
    }

    /// A range inside one chunk keeps the encoding of that chunk.
    #[test]
    fn chunked_exporter_keeps_encoding_inside_chunk() -> VortexResult<()> {
        let mut ctx = SESSION.create_execution_ctx();
        let exporter = new_array_exporter(
            dict_chunks()?.into_array(),
            &ConversionCache::default(),
            &mut ctx,
        )?;
        let mut chunk = DataChunk::new([LogicalType::varchar()]);

        exporter.export(2, 3, chunk.get_vector_mut(0), &mut ctx)?;
        chunk.set_len(3);

        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- DICTIONARY VARCHAR: 3 = [ c, d, e]
"#
        );
        Ok(())
    }

    /// Chunks over the same values export a range across them as one dictionary over those values.
    ///
    /// Each chunk has at least as many codes as values. A chunk with fewer codes than values is
    /// exported as plain values, not as a dictionary.
    #[test]
    fn chunked_exporter_shares_dictionary_across_chunks() -> VortexResult<()> {
        let values = VarBinViewArray::from_iter_str(["x", "y", "z"]).into_array();
        let chunk0 =
            DictArray::try_new(buffer![2u8, 0, 1].into_array(), values.clone())?.into_array();
        let chunk1 = DictArray::try_new(buffer![1u8, 2, 0].into_array(), values)?.into_array();
        let dtype = chunk0.dtype().clone();
        let array = ChunkedArray::try_new(vec![chunk0, chunk1], dtype)?.into_array();

        let mut ctx = SESSION.create_execution_ctx();
        let exporter = new_array_exporter(array, &ConversionCache::default(), &mut ctx)?;
        let mut chunk = DataChunk::new([LogicalType::varchar()]);

        exporter.export(1, 4, chunk.get_vector_mut(0), &mut ctx)?;
        chunk.set_len(4);

        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- DICTIONARY VARCHAR: 4 = [ x, y, y, z]
"#
        );
        Ok(())
    }

    #[test]
    fn nullable_selection_keeps_shared_long_strings_after_exporter_drop() -> VortexResult<()> {
        let mut chunk = DataChunk::new([LogicalType::varchar()]);
        {
            let values =
                VarBinViewArray::from_iter_str(["first long string", "second long string"])
                    .into_array();
            let left = PrimitiveArray::from_option_iter([Some(0u8), None, Some(1)]);
            let right = PrimitiveArray::from_option_iter([Some(0u8), None, Some(0)]);
            let left = DictArray::try_new(left.into_array(), values.clone())?.into_array();
            let right = DictArray::try_new(right.into_array(), values)?.into_array();
            let dtype = left.dtype().clone();
            let array = ChunkedArray::try_new([left, right], dtype)?.into_array();
            let mut ctx = SESSION.create_execution_ctx();
            let exporter = new_array_exporter(array, &ConversionCache::default(), &mut ctx)?;
            exporter.export(1, 4, chunk.get_vector_mut(0), &mut ctx)?;
            chunk.set_len(4);
        }
        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- DICTIONARY VARCHAR: 4 = [ NULL, second long string, first long string, NULL]
"#
        );
        Ok(())
    }

    /// A range across chunks with different dictionaries is canonicalized and exported as a flat
    /// vector.
    #[test]
    fn chunked_exporter_exports_range_across_chunks() -> VortexResult<()> {
        let mut ctx = SESSION.create_execution_ctx();
        let exporter = new_array_exporter(
            dict_chunks()?.into_array(),
            &ConversionCache::default(),
            &mut ctx,
        )?;
        let mut chunk = DataChunk::new([LogicalType::varchar()]);

        exporter.export(1, 3, chunk.get_vector_mut(0), &mut ctx)?;
        chunk.set_len(3);

        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- FLAT VARCHAR: 3 = [ b, c, d]
"#
        );
        Ok(())
    }
}
