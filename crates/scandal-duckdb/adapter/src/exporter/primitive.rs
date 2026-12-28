// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::marker::PhantomData;

use vortex::array::arrays::PrimitiveArray;
use vortex::array::arrays::scalar_fn::ScalarFnArrayExt;
use vortex::array::arrays::{Primitive, ScalarFn};
use vortex::array::match_each_native_ptype;
use vortex::array::{ArrayRef, ExecutionCtx};
use vortex::buffer::Buffer;
use vortex::dtype::NativePType;
use vortex::dtype::{DType, PType};
use vortex::error::VortexResult;
use vortex::scalar_fn::builtin::cast::Cast;

use crate::duckdb::VectorBuffer;
use crate::duckdb::VectorRef;
use crate::exporter::ColumnExporter;
use crate::exporter::all_invalid;
use crate::exporter::validity;

/// Widen straight into the host chunk. This retains the narrow input
/// instead of allocating an entire batch of temporary BIGINTs.
struct Widen<T: NativePType>(Buffer<T>);

impl<T: NativePType + Into<i64>> ColumnExporter for Widen<T> {
    fn export(
        &self,
        offset: usize,
        len: usize,
        vector: &mut VectorRef,
        _: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        // SAFETY: the cast result is BIGINT, and the caller supplies a fresh
        // flat vector with space for the requested chunk.
        let target = unsafe { vector.as_slice_mut::<i64>(len) };
        for (dst, &src) in target.iter_mut().zip(&self.0[offset..offset + len]) {
            *dst = src.into();
        }
        Ok(())
    }
}

pub(super) fn try_widen(
    array: &ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<Box<dyn ColumnExporter>>> {
    if !matches!(array.dtype(), DType::Primitive(PType::I64, _)) {
        return Ok(None);
    }
    let Some(expr) = array.as_opt::<ScalarFn>() else {
        return Ok(None);
    };
    if !expr.scalar_fn().is::<Cast>() {
        return Ok(None);
    }
    let Some(input) = expr.child_at(0).as_opt::<Primitive>() else {
        return Ok(None);
    };
    let input = input.into_owned();
    if input.dtype().is_nullable() && !array.dtype().is_nullable() {
        return Ok(None);
    }
    let exporter: Box<dyn ColumnExporter> = match input.ptype() {
        PType::I8 => Box::new(Widen(input.to_buffer::<i8>())),
        PType::I16 => Box::new(Widen(input.to_buffer::<i16>())),
        PType::I32 => Box::new(Widen(input.to_buffer::<i32>())),
        PType::U8 => Box::new(Widen(input.to_buffer::<u8>())),
        PType::U16 => Box::new(Widen(input.to_buffer::<u16>())),
        PType::U32 => Box::new(Widen(input.to_buffer::<u32>())),
        _ => return Ok(None),
    };
    validity::new_exporter(input.validity()?, input.len(), exporter, ctx).map(Some)
}

struct PrimitiveExporter<T: NativePType> {
    len: usize,
    start: *const T,
    shared_buffer: VectorBuffer,
    _phantom_type: PhantomData<T>,
}

pub fn new_exporter(
    array: PrimitiveArray,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Box<dyn ColumnExporter>> {
    let len = array.len();
    let validity = array.validity()?;
    if validity.definitely_all_null() {
        return Ok(all_invalid::new_exporter());
    };
    match_each_native_ptype!(array.ptype(), |T| {
        let buffer = array.to_buffer::<T>();
        let prim = Box::new(PrimitiveExporter {
            len: buffer.len(),
            start: buffer.as_ptr(),
            shared_buffer: VectorBuffer::new(buffer),
            _phantom_type: Default::default(),
        });
        validity::new_exporter(validity, len, prim, ctx)
    })
}

impl<T: NativePType> ColumnExporter for PrimitiveExporter<T> {
    fn export(
        &self,
        offset: usize,
        len: usize,
        vector: &mut VectorRef,
        _ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        assert!(self.len >= offset + len);

        let pos = unsafe { self.start.add(offset) };
        unsafe { vector.set_vector_buffer(&self.shared_buffer, pos, len) };

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::dtype::Nullability::Nullable;
    use vortex_array::{IntoArray, VortexSessionExecute, builtins::ArrayBuiltins};

    use super::*;
    use crate::SESSION;
    use crate::cpp;
    use crate::duckdb::DataChunk;
    use crate::duckdb::LogicalType;
    use crate::duckdb::duckdb_vector_size;

    #[test]
    fn widening_preserves_offsets_and_nulls() {
        let input =
            PrimitiveArray::from_option_iter([Some(9i16), Some(i16::MIN), None, Some(i16::MAX)]);
        let cast = input
            .into_array()
            .cast(DType::Primitive(PType::I64, Nullable))
            .unwrap();
        let mut ctx = SESSION.create_execution_ctx();
        let exporter = try_widen(&cast, &mut ctx).unwrap().unwrap();
        let mut chunk = DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_BIGINT)]);
        exporter
            .export(1, 3, chunk.get_vector_mut(0), &mut ctx)
            .unwrap();
        chunk.set_len(3);
        let v = chunk.get_vector(0);
        assert_eq!(v.as_slice_with_len::<i64>(3)[0], i64::from(i16::MIN));
        assert_eq!(v.as_slice_with_len::<i64>(3)[2], i64::from(i16::MAX));
        assert!(
            String::try_from(&*chunk)
                .unwrap()
                .contains("-32768, NULL, 32767")
        );
    }

    #[test]
    fn test_primitive_exporter_with_nulls() {
        let arr = PrimitiveArray::from_option_iter([Some(10i32), None, Some(30), None, Some(50)]);

        let mut chunk = DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_INTEGER)]);
        let mut ctx = SESSION.create_execution_ctx();

        new_exporter(arr, &mut ctx)
            .unwrap()
            .export(0, 5, chunk.get_vector_mut(0), &mut ctx)
            .unwrap();
        chunk.set_len(5);

        assert_eq!(
            String::try_from(&*chunk).unwrap(),
            r#"Chunk - [1 Columns]
- FLAT INTEGER: 5 = [ 10, NULL, 30, NULL, 50]
"#
        );
    }

    /// Export a large nullable primitive array over many chunks to exercise the
    /// zero-copy value and validity paths.
    #[test]
    fn test_primitive_exporter_with_nulls_zero_copy() {
        let vector_size = duckdb_vector_size();
        const NUM_CHUNKS: usize = 8;
        let len = vector_size * NUM_CHUNKS;

        // Every 3rd element is null — guarantees mixed validity in every chunk.
        #[expect(clippy::cast_possible_truncation, reason = "test data fits in i32")]
        let arr = PrimitiveArray::from_option_iter(
            (0..len).map(|i| if i % 3 == 1 { None } else { Some(i as i32) }),
        );

        let mut ctx = SESSION.create_execution_ctx();
        let values_ptr = arr.to_buffer::<i32>().as_ptr();
        let mask = arr.validity().unwrap().execute_mask(len, &mut ctx).unwrap();
        let validity_ptr = mask.values().unwrap().bit_buffer().inner().as_ptr();
        let exporter = new_exporter(arr, &mut ctx).unwrap();

        for chunk_idx in 0..NUM_CHUNKS {
            let mut chunk =
                DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_INTEGER)]);

            exporter
                .export(
                    chunk_idx * vector_size,
                    vector_size,
                    chunk.get_vector_mut(0),
                    &mut ctx,
                )
                .unwrap();
            chunk.set_len(vector_size);

            let vec = chunk.get_vector(0);
            assert_eq!(
                vec.as_slice_with_len::<i32>(vector_size).as_ptr(),
                values_ptr.wrapping_add(chunk_idx * vector_size)
            );
            assert_eq!(
                unsafe { cpp::duckdb_vector_get_validity(vec.as_ptr()) }.cast::<u8>(),
                validity_ptr
                    .wrapping_add(chunk_idx * vector_size / 8)
                    .cast_mut()
            );
            for i in 0..vector_size {
                let global_idx = chunk_idx * vector_size + i;
                if global_idx % 3 == 1 {
                    assert!(
                        vec.row_is_null(i as u64),
                        "expected null at global index {global_idx}"
                    );
                } else {
                    assert!(
                        !vec.row_is_null(i as u64),
                        "expected non-null at global index {global_idx}"
                    );
                    assert_eq!(
                        i64::from(vec.as_slice_with_len::<i32>(vector_size)[i]),
                        global_idx as i64
                    );
                }
            }
        }
    }

    #[test]
    fn test_long_primitive_exporter() {
        let vector_size = duckdb_vector_size();
        const ARRAY_COUNT: usize = 2;
        let len = vector_size * ARRAY_COUNT;
        #[expect(clippy::cast_possible_truncation, reason = "test data fits in i32")]
        let arr = PrimitiveArray::from_iter(0..len as i32);

        {
            let mut chunk: Vec<DataChunk> = (0..ARRAY_COUNT)
                .map(|_| DataChunk::new([LogicalType::new(cpp::duckdb_type::DUCKDB_TYPE_INTEGER)]))
                .collect();

            for i in 0..ARRAY_COUNT {
                let mut ctx = SESSION.create_execution_ctx();
                new_exporter(arr.clone(), &mut ctx)
                    .unwrap()
                    .export(
                        i * vector_size,
                        vector_size,
                        chunk[i].get_vector_mut(0),
                        &mut ctx,
                    )
                    .unwrap();
                chunk[i].set_len(vector_size);

                assert_eq!(
                    String::try_from(&*chunk[i]).unwrap(),
                    format!(
                        r#"Chunk - [1 Columns]
- FLAT INTEGER: {vector_size} = [ {}]
"#,
                        (i * vector_size..(i + 1) * vector_size)
                            .map(|i| i.to_string())
                            .collect::<Vec<String>>()
                            .join(", ")
                    )
                );
            }
        }
    }
}
