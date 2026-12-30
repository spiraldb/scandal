use super::*;
use smallvec::smallvec;
use std::alloc::System;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, ExtensionArray, PrimitiveArray};
use vortex_array::arrays::{
    ChunkedArray, DictArray, FilterArray, Struct, StructArray, VarBinViewArray,
};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::memory::MemorySessionExt;
use vortex_array::scalar::Scalar;
use vortex_array::{Array, ArrayParts, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BufferAllocatorRef;
use vortex_temporal::datetime::{Date, TimeUnit};

#[derive(Debug)]
struct Bytes(Arc<AtomicUsize>);

impl IndexStream for Bytes {
    fn write(&self, page: &[u8], _: usize, sink: &mut dyn IndexSink) -> VortexResult<()> {
        self.0.fetch_add(1, Ordering::Relaxed);
        for &value in page {
            sink.repeat(u32::from(value), 1)?;
        }
        Ok(())
    }
}

#[test]
fn releasing_a_packed_page_reads_the_selected_values_once() -> VortexResult<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let codes = Packed::encode(
        Bytes(calls.clone()),
        vec![EncodedPage {
            bytes: ByteBuffer::from(vec![1; 4096]),
            selection: Mask::from_indices(4096, [1, 17, 4095]),
        }],
        DType::Primitive(PType::U32, Nullability::NonNullable),
    )?;
    for entries in [
        PrimitiveArray::from_iter([3i64, 7]).into_array(),
        VarBinViewArray::from_iter_str(["short", "a long shared dictionary value"]).into_array(),
    ] {
        let field = Packed::bind(&codes, &entries)?.unwrap();
        let rows = StructArray::from_fields(&[("k", field)])?.into_array();
        let result = crate::decode::prepare::survivors(rows, &mut ctx)?;
        let fields = result.as_::<Struct>();
        let field = fields.unmasked_field(0);
        assert!(field.nbytes() < 4096);
        assert_eq!(field.len(), 3);
        for i in 0..3 {
            assert_eq!(
                field.execute_scalar(i, &mut ctx)?,
                entries.execute_scalar(1, &mut ctx)?
            );
        }
        assert_eq!(calls.swap(0, Ordering::Relaxed), 1);
    }
    Ok(())
}

#[test]
fn mixed_survivors_decode_once_even_with_a_late_null() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let calls = Arc::new(AtomicUsize::new(0));
    let codes = Packed::encode(
        Bytes(calls.clone()),
        vec![EncodedPage {
            bytes: ByteBuffer::from(vec![1; 4096]),
            selection: Mask::from_indices(4096, [0, 4095]),
        }],
        DType::Primitive(PType::U32, Nullability::Nullable),
    )?;
    let entries = PrimitiveArray::from_iter([3i64, 7]).into_array();
    for last in [Some(11i64), None] {
        let prefix = Packed::bind(&codes, &entries)?.unwrap();
        let tail = PrimitiveArray::from_option_iter([Some(9), last]).into_array();
        let ty = tail.dtype().clone();
        let column = ChunkedArray::try_new([prefix, tail], ty)?.into_array();
        let rows = StructArray::from_fields(&[("k", column)])?.into_array();
        let result = crate::decode::prepare::survivors(rows, &mut ctx)?;
        let fields = result.as_::<Struct>();
        let field = fields.unmasked_field(0);
        assert!(field.nbytes() < 4096);
        for (i, value) in [Some(7), Some(7), Some(9), last].into_iter().enumerate() {
            assert_eq!(field.execute_scalar(i, &mut ctx)?, Scalar::from(value));
        }
        assert_eq!(calls.swap(0, Ordering::Relaxed), 1);
    }
    Ok(())
}

#[test]
fn split_page_decodes_once_and_rejects_incompatible_dictionary_slots() -> VortexResult<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let codes = Packed::encode(
        Bytes(calls.clone()),
        vec![EncodedPage {
            bytes: ByteBuffer::from(vec![2, 3, 0, 1, 2, 1, 0]),
            selection: Mask::from_iter([true, false, true, true, true, true, true]),
        }],
        DType::Primitive(PType::U32, Nullability::NonNullable),
    )?;
    let entries = PrimitiveArray::from_iter([-1i32, 5, 13]).into_array();
    let values = Packed::bind(&codes, &entries)?.unwrap();
    let flags = ConstantArray::new(true, values.len()).into_array();
    let mut values = crate::plan::ColumnPlan::mask(values, flags, &mut ctx)?;
    assert_eq!(values.dtype(), &entries.dtype().as_nullable());
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let data = values.as_::<Packed>().data().clone();
    for invalid in [
        PrimitiveArray::from_option_iter([Some(-1i32), None, Some(13)]).into_array(),
        ConstantArray::new(Scalar::from(1i32), 3).into_array(),
    ] {
        assert!(
            Array::try_from_parts(ArrayParts::new(
                Packed,
                values.dtype().clone(),
                values.len(),
                data.clone(),
                smallvec![Some(invalid)]
            ))
            .is_err()
        );
    }
    crate::decode::prepare::split_runs(&mut values, false, &mut ctx)?;
    let mut result = Vec::new();
    for start in (0..values.len()).step_by(2) {
        let part = values
            .slice(start..start + 2)?
            .execute::<PrimitiveArray>(&mut ctx)?;
        result.extend_from_slice(part.as_slice::<i32>());
    }
    assert_eq!(result, [13, -1, 5, 13, 5, -1]);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let values = Packed::bind(&codes, &entries)?.unwrap();
    let dict = Packed::dictionary(&values, &ctx)?.unwrap();
    assert_eq!(dict.dtype(), values.dtype());
    assert_eq!(
        dict.codes()
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<u32>(),
        [2, 0, 1, 2, 1, 0]
    );
    Ok(())
}

#[test]
fn nullable_dates_preserve_packed_storage_only_for_all_valid_rows() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let codes = Packed::encode(
        Bytes(Arc::default()),
        vec![EncodedPage {
            bytes: ByteBuffer::from(vec![1, 0, 1]),
            selection: Mask::new_true(3),
        }],
        DType::Primitive(PType::U32, Nullability::NonNullable),
    )?;
    let date = Date::new(TimeUnit::Days, Nullability::NonNullable).erased();
    let entries =
        ExtensionArray::try_new(date, PrimitiveArray::from_iter([-7i32, 19]).into_array())?
            .into_array();
    let values = Packed::bind(&codes, &entries)?.unwrap();
    for (flags, middle) in [
        (ConstantArray::new(true, 3).into_array(), Some(-7)),
        (BoolArray::from_iter([true, false, true]).into_array(), None),
    ] {
        let masked = crate::plan::ColumnPlan::mask(values.clone(), flags, &mut ctx)?;
        assert_eq!(masked.is::<Packed>(), middle.is_some());
        let output = masked.execute::<Canonical>(&mut ctx)?.into_array();
        assert_eq!(output.dtype(), &entries.dtype().as_nullable());
        for (row, day) in [Some(19i32), middle, Some(19)].into_iter().enumerate() {
            let expected = Scalar::extension::<Date>(TimeUnit::Days, Scalar::from(day));
            assert_eq!(output.execute_scalar(row, &mut ctx)?, expected);
        }
    }
    Ok(())
}

#[test]
fn dictionary_selection_requires_the_whole_code_stream() -> VortexResult<()> {
    let ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let codes = PrimitiveArray::from_iter([0u32, 1]).into_array();
    let filter = FilterArray::new(codes, Mask::from_indices(3, [0, 2]));
    let entries = PrimitiveArray::from_iter([3i64, 5]).into_array();
    let array = DictArray::try_new(filter.into_array(), entries)?.into_array();
    assert!(Column(&array, ctx.allocator()).native().unwrap().is_err());
    Ok(())
}

#[test]
fn ignored_sink_failure_cannot_publish_a_short_output() {
    let mut out = BufferMut::<u32>::empty();
    let result = Destination::new(&mut out, &Mask::new_true(2)).indexed(
        |i| (i == 0).then_some(i),
        |sink| {
            let _ = sink.indices(&[0, 1]);
            Ok(())
        },
    );
    assert!(result.is_err());
}

#[cfg(feature = "arrow")]
mod arrow {
    use super::*;
    use crate::kernel::arrow::ScanArrowExt;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, UInt32Type};
    use arrow_schema::{DataType, Field};
    use vortex_array::arrays::{DecimalArray, StructArray};
    use vortex_array::dtype::DecimalDType;
    use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, ExecuteArrowExt};

    #[test]
    fn arrow_dictionary_keeps_unused_entries_and_selected_codes() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let entries = PrimitiveArray::from_iter([-1i32, 5, 13]).into_array();
        let codes = Packed::encode(
            Bytes(Arc::default()),
            vec![EncodedPage {
                bytes: ByteBuffer::from(vec![2, 3, 0, 2]),
                selection: Mask::from_iter([true, false, true, true]),
            }],
            DType::Primitive(PType::U32, Nullability::NonNullable),
        )?;
        let values = Packed::bind(&codes, &entries)?.unwrap();
        let target = DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Int32));
        let field = Field::new_struct("", vec![Field::new("x", target, false)], false);
        let rows = StructArray::from_fields(&[("x", values.clone())])?.into_array();
        let out = rows.export_struct(&field, &ArrowExportOptions::default(), &mut ctx)?;
        let dict = out.as_struct().column(0).as_dictionary::<UInt32Type>();
        assert_eq!(dict.keys().values().as_ref(), &[2, 0, 2]);
        assert_eq!(
            dict.values().as_primitive::<Int32Type>().values().as_ref(),
            &[-1, 5, 13]
        );

        // Joined keys must be shifted by the table size, including unused entries.
        let join = |entries| -> VortexResult<_> {
            let next = Packed::bind(&codes, &entries)?.unwrap();
            let joined = ChunkedArray::try_new(vec![values.clone(), next], values.dtype().clone())?;
            Ok(StructArray::from_fields(&[("x", joined.into_array())])?.into_array())
        };
        let rows = join(PrimitiveArray::from_iter([4i32, 6, 8]).into_array())?;
        let out = rows.export_struct(&field, &ArrowExportOptions::default(), &mut ctx)?;
        let dict = out.as_struct().column(0).as_dictionary::<UInt32Type>();
        assert_eq!(dict.keys().values().as_ref(), &[2, 0, 2, 5, 3, 5]);

        let bad = join(PrimitiveArray::from_iter([4i32, 6]).into_array())?;
        assert!(
            bad.export_struct(&field, &ArrowExportOptions::default(), &mut ctx)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn packed_and_plain_decimals_match_canonical_output_at_each_width() -> VortexResult<()> {
        let session = crate::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let opts = ArrowExportOptions::default();
        for precision in [2, 4, 9, 15, 38] {
            let ty = DecimalDType::new(precision, 2);
            let entries = DecimalArray::from_iter([-17i64, 0, 5], ty).into_array();
            let codes = Packed::encode(
                Bytes(Arc::default()),
                vec![EncodedPage {
                    bytes: ByteBuffer::from(vec![2, 3, 1, 0]),
                    selection: Mask::from_iter([true, false, true, true]),
                }],
                DType::Primitive(PType::U32, Nullability::NonNullable),
            )?;
            let packed = Packed::bind(&codes, &entries)?.unwrap();
            let mixed = ChunkedArray::try_new([packed, entries.clone()], entries.dtype().clone())?
                .into_array();
            let actual = StructArray::from_fields(&[("x", mixed)])?.into_array();
            let plain = DecimalArray::from_iter([5i64, 0, -17, -17, 0, 5], ty).into_array();
            let rows = StructArray::from_fields(&[("x", plain)])?.into_array();
            let field = session.arrow().default_arrow_export_field(rows.dtype())?;
            let expected = rows
                .execute_arrow_with_options(Some(&field), &opts, &mut ctx)?
                .to_data();
            assert_eq!(
                actual
                    .clone()
                    .export_struct(&field, &opts, &mut ctx)?
                    .to_data(),
                expected
            );
            assert_eq!(
                actual
                    .execute_arrow_with_options(Some(&field), &opts, &mut ctx)?
                    .to_data(),
                expected
            );
        }
        Ok(())
    }
}

#[test]
fn encoded_column_owns_its_stream_until_materialization() -> VortexResult<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let session =
        crate::session::new_scan_session().with_allocator(BufferAllocatorRef::new(System));
    let mut ctx = ExecutionCtx::new(session);
    let codes = Packed::encode(
        Bytes(calls.clone()),
        vec![EncodedPage {
            bytes: ByteBuffer::from(vec![1, 0, 1]),
            selection: Mask::from_indices(3, [0, 2]),
        }],
        DType::Primitive(PType::U32, Nullability::NonNullable),
    )?;
    let entries = crate::kernel::output::primitive(ctx.allocator(), [3i64, 7]).into_array();
    let part = Packed::bind(&codes, &entries)?.unwrap();
    let input = ChunkedArray::try_new([part], entries.dtype().clone())?.into_array();
    drop(codes);
    drop(entries);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let values = input.execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(values.as_slice::<i64>(), &[7, 7]);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    Ok(())
}
