// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use vortex::array::ExecutionCtx;
use vortex::array::arrays::BoolArray;
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::buffer::{BitBuffer, BitChunks};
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
        // Unpack a word at a time into DuckDB byte booleans. BitChunks
        // accounts for sliced input and never reads beyond a partial word.
        const BOOL_LUT: [u64; 256] = {
            let mut lut = [0u64; 256];
            let mut b = 0usize;
            while b < 256 {
                let mut word = 0u64;
                let mut bit = 0usize;
                while bit < 8 {
                    if (b & (1 << bit)) != 0 {
                        word |= 1u64 << (bit * 8);
                    }
                    bit += 1;
                }
                lut[b] = word;
                b += 1;
            }
            lut
        };
        let bits = &self.bit_buffer;
        let words = BitChunks::new(bits.inner().as_slice(), bits.offset() + offset, len);
        let tail = words.remainder_bits();
        let dst = unsafe { vector.as_slice_mut::<u8>(len) };
        let (blocks, remainder) = dst.as_chunks_mut::<64>();
        for (block, word) in blocks.iter_mut().zip(words) {
            for (k, chunk) in block.as_chunks_mut::<8>().0.iter_mut().enumerate() {
                *chunk = BOOL_LUT[((word >> (k * 8)) & 0xFF) as usize].to_le_bytes();
            }
        }
        for (i, byte) in remainder.iter_mut().enumerate() {
            *byte = u8::from(tail & (1 << i) != 0);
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
    fn unpack_shifted_words_and_tail() {
        let bits = (0..150)
            .map(|i| i % 3 == 0 || i % 17 == 1)
            .collect::<Vec<_>>();
        let arr = BoolArray::from_iter(bits.iter().copied());
        let mut chunk = DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_BOOLEAN)]);
        let mut ctx = SESSION.create_execution_ctx();
        let exporter = new_exporter(arr, &mut ctx).unwrap();
        for start in 0..8 {
            exporter
                .export(start, 137, chunk.get_vector_mut(0), &mut ctx)
                .unwrap();
            assert_eq!(
                chunk.get_vector(0).as_slice_with_len::<bool>(137),
                &bits[start..start + 137]
            );
        }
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
