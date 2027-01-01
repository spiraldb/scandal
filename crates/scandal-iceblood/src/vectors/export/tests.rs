use super::Values;
use super::dictionary::scandal_iceblood_codes;
use crate::vectors::{
    Column, ibq_copy, ibq_vectors, owned, scandal_batch, scandal_iceblood_column,
    scandal_iceblood_release, scandal_iceblood_vectors_export,
};
use allocator_api2::alloc::{AllocError, Allocator, Global};
use scandal::{kernel::RowSet, scan::Batch};
use std::alloc::Layout;
use std::ops::Range;
use std::ptr::NonNull;
use std::ptr::null_mut;
use std::sync::{Arc, Mutex};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::{
    BoolArray, ConstantArray, DictArray, ExtensionArray, PrimitiveArray, VarBinViewArray,
};
use vortex_array::memory::MemorySessionExt;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_buffer::BufferAllocatorRef;
use vortex_expr::{ArrayExprExt, root};
use vortex_functions::expr::byte_length;
use vortex_temporal::datetime::{TimeUnit, Timestamp, TimestampOptions};

#[derive(Clone, Debug, Default)]
#[allow(
    clippy::disallowed_types,
    reason = "test-only tracking of allocation addresses"
)]
struct Tracking(Arc<Mutex<Vec<Range<usize>>>>);

// SAFETY: all allocation and deallocation requests pass through to Global.
unsafe impl Allocator for Tracking {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let bytes = Global.allocate(layout)?;
        let start = bytes.as_ptr().cast::<u8>() as usize;
        self.0.lock().unwrap().push(start..start + bytes.len());
        Ok(bytes)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.0
            .lock()
            .unwrap()
            .retain(|range| range.start != ptr.as_ptr() as usize);
        // SAFETY: ptr and layout came from the corresponding Global allocation.
        unsafe { Global.deallocate(ptr, layout) };
    }
}

#[test]
fn nullable_dictionary_falls_back_to_flat_bytes_with_distinct_empty_values() {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let entries = VarBinViewArray::from_iter_nullable_bin([Some(&b""[..]), Some(b"abc"), None]);
    let codes = PrimitiveArray::from_option_iter([Some(1_u8), None, Some(0), Some(2)]);
    let dict = DictArray::try_new(codes.into_array(), entries.into_array())
        .unwrap()
        .into_array();
    let input = StructArray::from_fields(&[("text", dict)])
        .unwrap()
        .into_array();
    let packed = super::batch::<false>(input.clone(), 1, true, None, &mut ctx).unwrap();
    let direct = super::batch::<true>(input, 1, true, None, &mut ctx).unwrap();
    for out in [packed, direct] {
        let Values::NullableBytes(bytes, offsets) = &out[0] else {
            panic!()
        };
        assert_eq!(bytes.as_slice(), b"abc");
        assert_eq!(offsets.as_slice(), &[0, 3, 3, 3, 3, 0b0101]);
    }
}

#[test]
fn nullable_integer_view_packs_validity_across_words() {
    let session = scandal::session::new_scan_session();
    let input = PrimitiveArray::from_option_iter(
        (0..67_i32).map(|i| matches!(i, 0 | 63 | 65).then_some(i)),
    );
    let ptr = input.as_slice::<i32>().as_ptr();
    let array = StructArray::from_fields(&[("x", input.into_array())])
        .unwrap()
        .into_array();
    let mut request = crate::Builder::default();
    request.projections.push(Vec::new());
    for (physical, array) in [(false, array.clone()), (true, array)] {
        let batch = owned(scandal_batch {
            session: session.clone(),
            batch: Batch::new(0, RowSet::empty(), array),
        });
        // SAFETY: the view borrows buffers until the exclusive handle is released.
        unsafe {
            let h = if physical {
                ibq_vectors(Some(&request), batch, 1, false, null_mut())
            } else {
                scandal_iceblood_vectors_export(batch, 1, false, null_mut())
            };
            assert!(!h.is_null());
            let mut view = Column::default();
            assert!(scandal_iceblood_column(h, 0, &mut view, null_mut()));
            assert!(!view.offsets.is_null());
            assert_eq!(
                std::slice::from_raw_parts(view.offsets, 2),
                &[1 | (1 << 63), 2]
            );
            if physical {
                assert_eq!((view.kind, view.bytes), (8, 67 * 4));
                assert_eq!(view.values, ptr.cast());
                assert_eq!(*view.values.cast::<i32>().add(65), 65);
            } else {
                assert_eq!((view.kind, view.bytes), (1, 67 * 8));
                assert_eq!(*view.values.cast::<i64>().add(65), 65);
            }
            scandal_iceblood_release(h);
        }
    }
}

#[test]
fn signed_projection_buffers_use_the_host_allocator() {
    let tracking = Tracking::default();
    let session = scandal::session::new_scan_session()
        .with_allocator(BufferAllocatorRef::new(tracking.clone()));
    let mut ctx = session.create_execution_ctx();
    let strings = VarBinViewArray::from_iter_str(["", "é", "é", "💡"]).into_array();
    let input = StructArray::from_fields(&[("x", strings)])
        .unwrap()
        .into_array();
    for (wire, expected) in [
        ("bytes col 1:x", [0, 2, 2, 4]),
        ("eq bytes col 1:x int 2", [0, 1, 1, 0]),
    ] {
        let expr = crate::descriptor::project(wire.as_bytes(), input.dtype()).unwrap();
        let array = input.clone().apply(&expr).unwrap();
        let Values::Int(out) = Values::export::<false>(array, false, &mut ctx).unwrap() else {
            panic!()
        };
        assert_eq!(out.as_slice(), expected);
        let start = out.as_ptr() as usize;
        let end = start + size_of_val(out.as_slice());
        let live = || {
            tracking
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|range| range.start <= start && end <= range.end)
        };
        assert!(live(), "{wire}");
        drop(out);
        assert!(!live());
    }
}

#[test]
fn projected_byte_lengths_live_in_host_storage_until_release() {
    let tracking = Tracking::default();
    let session = scandal::session::new_scan_session()
        .with_allocator(BufferAllocatorRef::new(tracking.clone()));
    let mut ctx = session.create_execution_ctx();
    let strings = VarBinViewArray::from_iter_str(["", "é", "é", "💡"]).into_array();
    let lengths = strings.apply(&byte_length(root())).unwrap();
    let Values::UInt(out) = Values::export::<false>(lengths, false, &mut ctx).unwrap() else {
        panic!()
    };
    assert_eq!(out.as_slice(), &[0, 2, 2, 4]);
    let start = out.as_ptr() as usize;
    let end = start + size_of_val(out.as_slice());
    let live = || {
        tracking
            .0
            .lock()
            .unwrap()
            .iter()
            .any(|range| range.start <= start && end <= range.end)
    };
    assert!(live());
    drop(out);
    assert!(!live());
}

#[test]
fn constants_export_in_host_storage_until_release() {
    let tracking = Tracking::default();
    let session = scandal::session::new_scan_session()
        .with_allocator(BufferAllocatorRef::new(tracking.clone()));
    let mut ctx = session.create_execution_ctx();
    let counts = ConstantArray::new(Scalar::from(u64::MAX), 3).into_array();
    let Values::UInt(out) = Values::export::<false>(counts, false, &mut ctx).unwrap() else {
        panic!()
    };
    assert_eq!(out.as_slice(), &[u64::MAX; 3]);
    let addr = out.as_ptr() as usize;
    let live = || tracking.0.lock().unwrap().iter().any(|r| r.contains(&addr));
    assert!(live());
    drop(out);
    assert!(!live());
    let value = Scalar::from(-7i64);
    let timestamp = Scalar::extension::<Timestamp>(
        TimestampOptions {
            unit: TimeUnit::Microseconds,
            tz: None,
        },
        value.clone(),
    );
    let storage = ConstantArray::new(value, 3).into_array();
    let wrapped =
        ExtensionArray::new(timestamp.dtype().as_extension().clone(), storage.clone()).into_array();
    for input in [
        storage,
        wrapped,
        ConstantArray::new(timestamp, 3).into_array(),
    ] {
        let Values::Int(out) = Values::export::<false>(input, true, &mut ctx).unwrap() else {
            panic!()
        };
        assert_eq!(out.as_slice(), &[-7; 3]);
        let start = out.as_ptr() as usize;
        let end = start + size_of_val(out.as_slice());
        let live = || {
            tracking
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|range| range.start <= start && end <= range.end)
        };
        assert!(live());
        drop(out);
        assert!(!live());
    }
}

#[test]
fn integer_export_borrows_the_page_until_release() {
    let tracking = Tracking::default();
    let session = scandal::session::new_scan_session()
        .with_allocator(BufferAllocatorRef::new(tracking.clone()));
    let mut ctx = session.create_execution_ctx();
    let page = ctx.allocator().copy_from([10i64, 20, 30]).freeze();
    let ptr = page.as_ptr();
    let input = PrimitiveArray::new(page.slice(1..), Validity::NonNullable).into_array();
    drop(page);
    let Values::Int(out) = Values::export::<false>(input, true, &mut ctx).unwrap() else {
        panic!()
    };
    assert_eq!(out.as_ptr(), ptr.wrapping_add(1));
    assert_eq!(out.as_slice(), &[20, 30]);
    let live = || {
        tracking
            .0
            .lock()
            .unwrap()
            .iter()
            .any(|range| range.contains(&(ptr as usize)))
    };
    assert!(live());
    drop(out);
    assert!(!live());
}

#[test]
fn borrowed_dictionary_retains_host_buffers_until_release() {
    let tracking = Tracking::default();
    let session = scandal::session::new_scan_session()
        .with_allocator(BufferAllocatorRef::new(tracking.clone()));
    let strings = VarBinViewArray::from_iter_nullable_bin([Some(&b"x"[..]), Some(b"yz")]);
    let codes = PrimitiveArray::from_iter([1u8, 0, 1]);
    let input = DictArray::try_new(codes.into_array(), strings.into_array())
        .unwrap()
        .into_array();
    let array = StructArray::from_fields(&[("x", input)])
        .unwrap()
        .into_array();
    let batch = owned(scandal_batch {
        session,
        batch: Batch::new(0, RowSet::empty(), array),
    });
    // SAFETY: this handle is exclusive, outputs are disjoint and we only
    // dereference borrowed pointers before releasing the batch.
    unsafe {
        let h = scandal_iceblood_vectors_export(batch, 1, true, null_mut());
        assert!(!h.is_null());
        let mut view = Column::default();
        let mut indices = std::ptr::null();
        let mut entries = 0;
        assert!(scandal_iceblood_column(h, 0, &mut view, null_mut()));
        assert!(scandal_iceblood_codes(
            h,
            0,
            &mut indices,
            &mut entries,
            null_mut()
        ));
        assert_eq!((view.kind, entries, view.bytes), (3, 2, 3));
        assert_eq!(std::slice::from_raw_parts(indices, 3), &[1, 0, 1]);
        assert_eq!(std::slice::from_raw_parts(view.offsets, 3), &[0, 1, 3]);
        assert_eq!(std::slice::from_raw_parts(view.values, 3), b"xyz");
        let tracked = |start: usize, len: usize| {
            tracking
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.start <= start && start + len <= r.end)
        };
        let buffers = [
            (indices as usize, 12),
            (view.offsets as usize, 24),
            (view.values as usize, 3),
        ];
        assert!(buffers.iter().all(|&(p, n)| tracked(p, n)));
        scandal_iceblood_release(h);
        assert!(buffers.iter().all(|&(p, n)| !tracked(p, n)));
    }
}

#[test]
fn physical_and_negated_booleans_share_integer_validity() {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let b = BoolArray::from_iter([Some(true), None, Some(false)]).into_array();
    let input = StructArray::from_fields(&[("b", b.clone())])
        .unwrap()
        .into_array();
    let negated = crate::descriptor::project(b"not col 1:b", input.dtype()).unwrap();
    let rows = StructArray::from_fields(&[("b", b), ("negated", input.apply(&negated).unwrap())])
        .unwrap()
        .into_array();
    let out = super::batch::<false>(rows, 2, false, None, &mut ctx).unwrap();
    for (column, expected) in out.iter().zip([[1, 0], [0, 1]]) {
        let Values::Nullable(data, valid) = column else {
            panic!()
        };
        assert_eq!(valid.as_slice(), &[0b101]);
        assert_eq!([data[0], data[2]], expected);
    }
}

#[test]
fn private_text_slices_and_whole_dictionary_match_packed_export() {
    let entries = VarBinViewArray::from_iter_nullable_bin([
        Some(&b"discard"[..]),
        Some(b""),
        Some(b"outside inline storage"),
        Some(b"\0\xff"),
        Some(b""),
        Some(b"discard"),
    ])
    .into_array()
    .slice(1..5)
    .unwrap();
    let codes = PrimitiveArray::from_iter([2u8, 0, 1, 2, 3, 0]);
    let dict = DictArray::try_new(codes.into_array(), entries.clone())
        .unwrap()
        .into_array();
    for (input, kind) in [(entries, 2), (dict, 3)] {
        let array = StructArray::from_fields(&[("text", input)])
            .unwrap()
            .into_array();
        let batch = || {
            owned(scandal_batch {
                session: scandal::session::new_scan_session(),
                batch: Batch::new(0, RowSet::empty(), array.clone()),
            })
        };
        // SAFETY: both handles own their batches until release. Each copy has
        // a disjoint destination bounded by the matching public offsets.
        unsafe {
            let public = scandal_iceblood_vectors_export(batch(), 1, true, null_mut());
            let private = ibq_vectors(None, batch(), 1, true, null_mut());
            assert!(!public.is_null() && !private.is_null());
            let mut packed = Column::default();
            let mut direct = Column::default();
            assert!(scandal_iceblood_column(public, 0, &mut packed, null_mut()));
            assert!(scandal_iceblood_column(private, 0, &mut direct, null_mut()));
            assert_eq!((packed.kind, direct.kind), (kind, kind));
            assert!(direct.values.is_null());
            assert_eq!(packed.bytes, direct.bytes);
            let offsets = std::slice::from_raw_parts(packed.offsets, 5);
            assert_eq!(offsets, std::slice::from_raw_parts(direct.offsets, 5));
            let bytes =
                std::slice::from_raw_parts(packed.values, usize::try_from(packed.bytes).unwrap());
            for start in 0..4 {
                for end in start + 1..=4 {
                    if kind == 3 && (start != 0 || end != 4) {
                        continue;
                    }
                    let expected = &bytes[usize::try_from(offsets[start]).unwrap()
                        ..usize::try_from(offsets[end]).unwrap()];
                    let mut out = vec![0xaa; expected.len() + 2];
                    // The first host slice requests the entire dictionary even for one row.
                    let n = if kind == 3 { 1 } else { end - start };
                    assert!(ibq_copy(
                        private,
                        0,
                        start,
                        n,
                        out.as_mut_ptr().add(1),
                        expected.len(),
                        null_mut()
                    ));
                    assert_eq!(&out[1..out.len() - 1], expected);
                    assert_eq!((out[0], out[out.len() - 1]), (0xaa, 0xaa));
                }
            }
            scandal_iceblood_release(private);
            scandal_iceblood_release(public);
        }
    }
}

#[test]
fn temporal_constants_preserve_nulls_and_reject_zoned_wall_times() {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let timestamp = |unit, tz| {
        Scalar::extension::<Timestamp>(TimestampOptions { unit, tz }, Scalar::from(-7i64))
    };
    for (unit, expected) in [
        (TimeUnit::Seconds, -7_000_000),
        (TimeUnit::Milliseconds, -7_000),
        (TimeUnit::Microseconds, -7),
    ] {
        let value = timestamp(unit, None);
        let nulls = ConstantArray::new(Scalar::null(value.dtype().as_nullable()), 65).into_array();
        let Values::Nullable(data, valid) = Values::export::<true>(nulls, true, &mut ctx).unwrap()
        else {
            panic!()
        };
        assert_eq!(data.len(), 65);
        assert_eq!(valid.as_slice(), &[0, 0]);
        let input = ConstantArray::new(value, 2).into_array();
        let Values::Int(data) = Values::export::<true>(input, true, &mut ctx).unwrap() else {
            panic!()
        };
        assert_eq!(data.as_slice(), &[expected; 2]);
    }
    let zoned = timestamp(TimeUnit::Microseconds, Some("UTC".into()));
    let input = ConstantArray::new(zoned, 1).into_array();
    assert!(Values::export::<true>(input, true, &mut ctx).is_err());
}
