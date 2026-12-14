// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::ffi::c_char;
use std::sync::Arc;

use vortex::array::ExecutionCtx;
use vortex::array::arrays::VarBinViewArray;
use vortex::array::arrays::varbinview::BinaryView;
use vortex::array::arrays::varbinview::Inlined;
use vortex::array::arrays::varbinview::VarBinViewDataParts;
use vortex::buffer::Buffer;
use vortex::buffer::ByteBuffer;
use vortex::error::VortexResult;

use crate::duckdb::VectorBuffer;
use crate::duckdb::VectorRef;
use crate::exporter::ColumnExporter;
use crate::exporter::all_invalid;
use crate::exporter::validity;

struct VarBinViewExporter {
    views: Buffer<BinaryView>,
    buffers: Arc<[ByteBuffer]>,
    vector_buffers: Vec<VectorBuffer>,
}

pub(crate) fn new_exporter(
    array: VarBinViewArray,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Box<dyn ColumnExporter>> {
    let len = array.len();
    let VarBinViewDataParts {
        validity,
        dtype: _dtype,
        views,
        buffers,
    } = array.into_data_parts();

    if validity.definitely_all_null() {
        return Ok(all_invalid::new_exporter());
    }
    let buffers: Vec<_> = buffers.iter().cloned().map(|b| b.unwrap_host()).collect();
    let buffers: Arc<[ByteBuffer]> = Arc::from(buffers);

    let views = Buffer::<BinaryView>::from_byte_buffer(views.unwrap_host());
    let vector_buffers = buffers.iter().cloned().map(VectorBuffer::new).collect();
    let exporter = Box::new(VarBinViewExporter {
        views,
        buffers,
        vector_buffers,
    });
    validity::new_exporter(validity, len, exporter, ctx)
}

impl ColumnExporter for VarBinViewExporter {
    fn export(
        &self,
        offset: usize,
        len: usize,
        vector: &mut VectorRef,
        _ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let views = &self.views[offset..offset + len];
        let out = unsafe { vector.as_slice_mut::<PtrBinaryView>(len) };

        if self.vector_buffers.len() <= 64 {
            let mut used_mask: u64 = 0;
            for (mut_view, view) in out.iter_mut().zip(views.iter()) {
                if !view.is_inlined() {
                    used_mask |= 1u64 << view.as_view().buffer_index;
                }
                *mut_view = to_ptr_binary_view_one(view, &self.buffers);
            }
            while used_mask != 0 {
                let idx = used_mask.trailing_zeros() as usize;
                used_mask &= used_mask - 1;
                vector.add_string_vector_buffer(&self.vector_buffers[idx]);
            }
        } else {
            let mut used = vec![false; self.vector_buffers.len()];
            for (mut_view, view) in out.iter_mut().zip(views.iter()) {
                if !view.is_inlined() {
                    used[view.as_view().buffer_index as usize] = true;
                }
                *mut_view = to_ptr_binary_view_one(view, &self.buffers);
            }
            for (idx, is_used) in used.into_iter().enumerate() {
                if is_used {
                    vector.add_string_vector_buffer(&self.vector_buffers[idx]);
                }
            }
        }

        Ok(())
    }
}

#[derive(Clone, Copy)]
#[repr(C, align(16))]
// See `BinaryView`
union PtrBinaryView {
    // Numeric representation. This is logically `u128`, but we split it into the high and low
    // bits to preserve the alignment.
    le_bytes: [u8; 16],

    // Inlined representation: strings <= 12 bytes
    inlined: Inlined,

    // Reference type: strings > 12 bytes.
    _ref: PtrRef,
}

#[derive(Clone, Copy, Debug)]
#[repr(C, align(8))]
struct PtrRef {
    size: u32,
    prefix: [u8; 4],
    ptr: *const c_char,
}

fn to_ptr_binary_view_one(v: &BinaryView, buffers: &[ByteBuffer]) -> PtrBinaryView {
    if v.is_inlined() {
        PtrBinaryView {
            inlined: *v.as_inlined(),
        }
    } else {
        let view = v.as_view();
        PtrBinaryView {
            _ref: PtrRef {
                size: v.len(),
                prefix: view.prefix,
                // TODO(joe) verify this.
                ptr: unsafe {
                    buffers[view.buffer_index as usize]
                        .as_ptr()
                        .add(view.offset as usize)
                        .cast()
                },
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use Nullability::Nullable;
    use vortex::array::VortexSessionExecute;
    use vortex::dtype::DType;
    use vortex::dtype::Nullability;
    use vortex::error::VortexResult;
    use vortex_array::arrays::VarBinViewArray;

    use crate::SESSION;
    use crate::duckdb::DataChunk;
    use crate::duckdb::LogicalType;
    use crate::exporter::varbinview::new_exporter;

    #[test]
    fn all_invalid_varbinview() -> VortexResult<()> {
        let arr = VarBinViewArray::from_iter([Option::<&str>::None; 4], DType::Utf8(Nullable));

        let mut chunk = DataChunk::new([LogicalType::varchar()]);
        let mut ctx = SESSION.create_execution_ctx();

        new_exporter(arr, &mut ctx)?.export(0, 3, chunk.get_vector_mut(0), &mut ctx)?;
        chunk.set_len(3);

        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- CONSTANT VARCHAR: 3 = [ NULL]
"#
        );
        Ok(())
    }

    #[test]
    fn all_invalid_varbinview_section() -> VortexResult<()> {
        let arr =
            VarBinViewArray::from_iter([None, None, None, Some("Hey")], DType::Utf8(Nullable));

        let mut chunk = DataChunk::new([LogicalType::varchar()]);
        let mut ctx = SESSION.create_execution_ctx();

        new_exporter(arr, &mut ctx)?.export(0, 3, chunk.get_vector_mut(0), &mut ctx)?;
        chunk.set_len(3);

        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- CONSTANT VARCHAR: 3 = [ NULL]
"#
        );
        Ok(())
    }

    #[test]
    fn partial_invalid_varbinview_section() -> VortexResult<()> {
        let arr = VarBinViewArray::from_iter(
            [None, None, Some("Hi"), Some("Hey")],
            DType::Utf8(Nullable),
        );

        let mut chunk = DataChunk::new([LogicalType::varchar()]);
        let mut ctx = SESSION.create_execution_ctx();

        new_exporter(arr, &mut ctx)?.export(0, 3, chunk.get_vector_mut(0), &mut ctx)?;
        chunk.set_len(3);

        assert_eq!(
            String::try_from(&*chunk)?,
            r#"Chunk - [1 Columns]
- FLAT VARCHAR: 3 = [ NULL, NULL, Hi]
"#
        );
        Ok(())
    }
}
