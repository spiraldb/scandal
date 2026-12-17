// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::cell::Cell;
use std::ffi::c_char;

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
    buffers: Vec<(ByteBuffer, VectorBuffer)>,
    // Larger batches reuse this scratch. One word lives on the stack.
    used: Vec<Cell<u64>>,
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
    let buffers: Vec<_> = buffers
        .iter()
        .cloned()
        .map(|handle| {
            let bytes = handle.unwrap_host();
            let keeper = VectorBuffer::new(bytes.clone());
            (bytes, keeper)
        })
        .collect();
    let used = if buffers.len() > 64 {
        vec![Cell::new(0); buffers.len().div_ceil(64)]
    } else {
        Vec::new()
    };
    let exporter = Box::new(VarBinViewExporter {
        views: Buffer::<BinaryView>::from_byte_buffer(views.unwrap_host()),
        buffers,
        used,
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

        if self.used.is_empty() {
            let mut used = 0u64;
            for (dst, view) in out.iter_mut().zip(views) {
                *dst = if view.is_inlined() {
                    PtrBinaryView {
                        inlined: *view.as_inlined(),
                    }
                } else {
                    let data = view.as_view();
                    let index = data.buffer_index as usize;
                    used |= 1 << index;
                    let bytes =
                        &self.buffers[index].0[data.offset as usize..][..view.len() as usize];
                    PtrBinaryView {
                        _ref: PtrRef {
                            size: view.len(),
                            prefix: data.prefix,
                            ptr: bytes.as_ptr().cast(),
                        },
                    }
                };
            }
            while used != 0 {
                let index = used.trailing_zeros() as usize;
                vector.add_string_vector_buffer(&self.buffers[index].1);
                used &= used - 1;
            }
        } else {
            for (dst, view) in out.iter_mut().zip(views) {
                *dst = if view.is_inlined() {
                    PtrBinaryView {
                        inlined: *view.as_inlined(),
                    }
                } else {
                    let data = view.as_view();
                    let index = data.buffer_index as usize;
                    let word = &self.used[index / 64];
                    word.set(word.get() | (1 << (index % 64)));
                    let bytes =
                        &self.buffers[index].0[data.offset as usize..][..view.len() as usize];
                    PtrBinaryView {
                        _ref: PtrRef {
                            size: view.len(),
                            prefix: data.prefix,
                            ptr: bytes.as_ptr().cast(),
                        },
                    }
                };
            }
            // DuckDB keeps each referenced buffer alive independently of the
            // exporter. Empty and inline-only batches retain no backing buffers.
            for (base, word) in self.used.iter().enumerate() {
                let mut mask = word.replace(0);
                while mask != 0 {
                    let index = base * 64 + mask.trailing_zeros() as usize;
                    vector.add_string_vector_buffer(&self.buffers[index].1);
                    mask &= mask - 1;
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

#[cfg(test)]
mod tests {
    use Nullability::Nullable;
    use vortex::array::VortexSessionExecute;
    use vortex::array::arrays::varbinview::BinaryView;
    use vortex::array::validity::Validity;
    use vortex::buffer::ByteBuffer;
    use vortex::dtype::DType;
    use vortex::dtype::Nullability;
    use vortex::error::VortexResult;
    use vortex_array::arrays::VarBinViewArray;

    use crate::SESSION;
    use crate::duckdb::DataChunk;
    use crate::duckdb::LogicalType;
    use crate::exporter::varbinview::new_exporter;

    #[test]
    fn batches_keep_independent_buffers_across_bitmap_words() -> VortexResult<()> {
        let mut ctx = SESSION.create_execution_ctx();
        let buffers: Vec<_> = (0..66)
            .map(|i| ByteBuffer::copy_from(format!("long string number {i}").as_bytes()))
            .collect();
        let views = [63u32, 64, 65, 0]
            .into_iter()
            .map(|i| BinaryView::make_view(&buffers[i as usize], i, 0))
            .collect();
        let array = VarBinViewArray::try_new(
            views,
            buffers.into(),
            DType::Utf8(Nullability::NonNullable),
            Validity::NonNullable,
            &mut ctx,
        )?;
        let exporter = new_exporter(array, &mut ctx)?;
        let mut first = DataChunk::new([LogicalType::varchar()]);
        let mut next = DataChunk::new([LogicalType::varchar()]);
        exporter.export(0, 2, first.get_vector_mut(0), &mut ctx)?;
        exporter.export(2, 2, next.get_vector_mut(0), &mut ctx)?;
        drop(exporter);
        first.set_len(2);
        next.set_len(2);
        assert!(
            String::try_from(&*first)?.contains("[ long string number 63, long string number 64]")
        );
        assert!(
            String::try_from(&*next)?.contains("[ long string number 65, long string number 0]")
        );
        Ok(())
    }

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
