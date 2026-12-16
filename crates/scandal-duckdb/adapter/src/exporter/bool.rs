// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use vortex::array::ExecutionCtx;
use vortex::array::arrays::BoolArray;
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::buffer::BitBuffer;
use vortex::error::VortexResult;

use crate::duckdb::VectorRef;
use crate::exporter::ColumnExporter;
use crate::exporter::all_invalid;
use crate::exporter::validity;

struct BoolExporter {
    bit_buffer: BitBuffer,
}

pub(crate) fn new_exporter(
    array: BoolArray,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Box<dyn ColumnExporter>> {
    let bits = array.to_bit_buffer();

    let validity = array.validity()?;
    if validity.definitely_all_null() {
        return Ok(all_invalid::new_exporter());
    }
    let bool_exporter = Box::new(BoolExporter { bit_buffer: bits });
    validity::new_exporter(validity, array.len(), bool_exporter, ctx)
}

impl ColumnExporter for BoolExporter {
    fn export(
        &self,
        offset: usize,
        len: usize,
        vector: &mut VectorRef,
        _ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        // DuckDB uses byte bools, not bit bools.
        // maybe we can convert into these from a compressed array sometimes?.
        // Unpack the bits directly into the destination byte slice, avoiding the
        // throwaway `Vec<bool>` allocation and the extra copy pass. The sliced
        // iterator already accounts for the buffer's bit offset.
        let dst = unsafe { vector.as_slice_mut(len) };
        let slice = self.bit_buffer.slice(offset..(offset + len));
        let bit_offset = slice.offset();
        if bit_offset.is_multiple_of(8) {
            let bytes = &slice.inner().as_slice()[bit_offset / 8..];
            let (chunks, rem) = dst.as_chunks_mut::<8>();
            for (chunk, &byte) in chunks.iter_mut().zip(bytes.iter()) {
                chunk[0] = (byte & 1) != 0;
                chunk[1] = (byte & 2) != 0;
                chunk[2] = (byte & 4) != 0;
                chunk[3] = (byte & 8) != 0;
                chunk[4] = (byte & 16) != 0;
                chunk[5] = (byte & 32) != 0;
                chunk[6] = (byte & 64) != 0;
                chunk[7] = (byte & 128) != 0;
            }
            let aligned_len = chunks.len() * 8;
            for (slot, bit) in rem.iter_mut().zip(slice.slice(aligned_len..len).iter()) {
                *slot = bit;
            }
        } else {
            for (slot, bit) in dst.iter_mut().zip(slice.iter()) {
                *slot = bit;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::iter;

    use vortex_array::VortexSessionExecute;

    use super::*;
    use crate::SESSION;
    use crate::cpp;
    use crate::duckdb::DataChunk;
    use crate::duckdb::LogicalType;

    #[test]
    fn test_bool() {
        let arr = BoolArray::from_iter([true, false, true]);
        let mut chunk = DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_BOOLEAN)]);
        let mut ctx = SESSION.create_execution_ctx();

        new_exporter(arr, &mut ctx)
            .unwrap()
            .export(1, 2, chunk.get_vector_mut(0), &mut ctx)
            .unwrap();
        chunk.set_len(2);

        assert_eq!(
            String::try_from(&*chunk).unwrap(),
            r#"Chunk - [1 Columns]
- FLAT BOOLEAN: 2 = [ false, true]
"#
        );
    }

    #[test]
    fn test_bool_long() {
        let arr = BoolArray::from_iter([true; 128]);

        let mut chunk = DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_BOOLEAN)]);
        let mut ctx = SESSION.create_execution_ctx();

        new_exporter(arr, &mut ctx)
            .unwrap()
            .export(1, 66, chunk.get_vector_mut(0), &mut ctx)
            .unwrap();
        chunk.set_len(66);

        assert_eq!(
            String::try_from(&*chunk).unwrap(),
            format!(
                r#"Chunk - [1 Columns]
- FLAT BOOLEAN: 66 = [ {}]
"#,
                iter::repeat_n("true", 66).collect::<Vec<&str>>().join(", ")
            )
        );
    }

    #[test]
    fn test_bool_nullable() {
        let arr = BoolArray::from_iter([Some(true), None, Some(false)]);

        let mut chunk = DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_BOOLEAN)]);
        let mut ctx = SESSION.create_execution_ctx();

        new_exporter(arr, &mut ctx)
            .unwrap()
            .export(1, 2, chunk.get_vector_mut(0), &mut ctx)
            .unwrap();
        chunk.set_len(2);

        assert_eq!(
            String::try_from(&*chunk).unwrap(),
            r#"Chunk - [1 Columns]
- FLAT BOOLEAN: 2 = [ NULL, false]
"#
        );
    }

    #[test]
    fn test_bool_all_invalid() {
        let arr = BoolArray::from_iter([None; 3]);

        let mut chunk = DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_BOOLEAN)]);
        let mut ctx = SESSION.create_execution_ctx();

        new_exporter(arr, &mut ctx)
            .unwrap()
            .export(1, 2, chunk.get_vector_mut(0), &mut ctx)
            .unwrap();
        chunk.set_len(2);

        assert_eq!(
            String::try_from(&*chunk).unwrap(),
            r#"Chunk - [1 Columns]
- CONSTANT BOOLEAN: 2 = [ NULL]
"#
        );
    }
}
