//! Check the actual addresses, including sliced reads, variable-length
//! payloads and child buffers, while the batch and its export are alive.
use super::common::{Rng, drive, resolve};
use allocator_api2::alloc::{AllocError, Allocator, Global, Layout};
use arrow_array::types::Int64Type;
use arrow_array::{
    ArrayRef, BooleanArray, Decimal128Array, Int16Array, Int32Array, ListArray, RecordBatch,
    StringArray,
};
use arrow_schema::DataType;
use parking_lot::Mutex;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::kernel::arrow::ScanArrowExt;
use scandal::plan::{Emit, Inputs, Object, Piece, RowSet, Shape, Step};
use scandal::scan::{Config, Query, Scan, Wanted};
use scandal::session::new_scan_session;
use std::collections::BTreeMap;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use vortex_array::arrays::scalar_fn::ScalarFnArrayExt;
use vortex_array::arrays::{Constant, Primitive, PrimitiveArray, ScalarFn};
use vortex_array::dtype::Nullability;
use vortex_array::memory::MemorySessionExt;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::stats::{Precision, Stat, StatsProvider};
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::VortexResult;
use vortex_expr::{col, pack};
use vortex_session::VortexSession;

#[derive(Debug, Clone, Default)]
struct Tracking(Arc<Mutex<BTreeMap<usize, usize>>>, Arc<AtomicUsize>);

// SAFETY: each block comes from Global and is returned to it with its original layout.
unsafe impl Allocator for Tracking {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let block = Global.allocate(layout)?;
        self.1.fetch_add(1, Ordering::Relaxed);
        let start = block.cast::<u8>().as_ptr() as usize;
        self.0.lock().insert(start, start + block.len());
        Ok(block)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.0.lock().remove(&(ptr.as_ptr() as usize));
        // SAFETY: the caller returns a live block of this allocator.
        unsafe { Global.deallocate(ptr, layout) }
    }
}

impl Tracking {
    fn owns(&self, bytes: &[u8]) -> bool {
        let start = bytes.as_ptr() as usize;
        bytes.is_empty()
            || self
                .0
                .lock()
                .range(..=start)
                .next_back()
                .is_some_and(|(_, &end)| start + bytes.len() <= end)
    }
}

#[test]
fn one_value_allocation_for_selected_rows_across_pages() -> VortexResult<()> {
    let input = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int32Array::from_iter(
            (0..512).map(|i| (i < 128 || i % 3 != 0).then_some(i % 17)),
        )) as ArrayRef,
    )])?;
    for dictionary in [false, true] {
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(dictionary)
            .set_data_page_row_count_limit(128)
            .set_write_batch_size(128)
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), input.schema(), Some(properties)).unwrap();
        writer.write(&input).unwrap();
        let file = bytes::Bytes::from(writer.into_inner().unwrap());
        let tracker = Tracking::default();
        let session = new_scan_session().with_allocator(BufferAllocatorRef::new(tracker.clone()));
        let mut rng = Rng(0);
        let plan = resolve(
            &scandal_parquet::open(0, file.len() as u64, &session),
            &file,
            &mut rng,
            &session,
        )?;
        let column = plan.get(0)?.field(0)?;
        let data = match column.shape() {
            Shape::Dict { codes, .. } if dictionary => codes,
            _ if !dictionary => &column,
            _ => panic!("expected dictionary"),
        };
        let Shape::Packed(parts) = data.shape() else {
            panic!("expected a packed chunk")
        };
        let coarse = resolve(parts, &file, &mut rng, &session)?;
        assert!(coarse.refinement().is_some());
        let Shape::Leaf(leaf) = coarse.shape() else {
            panic!("expected a page run")
        };
        let Step::Ready(opened, _) = leaf.open(&Inputs(&[]))? else {
            panic!("expected resident pages")
        };
        let pieces = [Piece {
            opened,
            rows: 0..512,
            mask: RowSet::from_indices((0..512).step_by(2).collect())?,
        }];
        let mut ctx = ExecutionCtx::new(session);
        let before = tracker.1.load(Ordering::Relaxed);
        let result = leaf.codec().decode_erased(&pieces, &mut ctx)?;
        assert_eq!(
            tracker.1.load(Ordering::Relaxed) - before,
            2 + usize::from(dictionary),
            "one values buffer, one validity buffer and one scratch buffer for dictionary codes"
        );
        let values = result.as_opt::<vortex_array::arrays::Primitive>().unwrap();
        assert_eq!(values.len(), 256);
        for i in 0..256 {
            assert_eq!(result.is_valid(i, &mut ctx)?, i < 64 || i % 3 != 0);
        }
    }
    Ok(())
}

// Page header lengths vary. Align the physical INT32 words in the host read.
#[cfg(target_endian = "little")]
fn aligned_read(session: &VortexSession, raw: &[u8], offset: usize) -> bytes::Bytes {
    let pad = offset.next_multiple_of(align_of::<i32>()) - offset;
    let mut read = session.allocator().with_capacity(pad + raw.len());
    read.push_n(0, pad);
    read.extend_from_slice(raw);
    read.freeze().into_bytes().slice(pad..)
}

#[test]
#[cfg(target_endian = "little")]
fn narrow_cast_borrows_only_bounded_dense_pages() -> Result<(), Box<dyn std::error::Error>> {
    let input = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int16Array::from_iter_values(-64..64)) as ArrayRef,
    )])?;
    let session = new_scan_session();
    let mut rng = Rng(0);
    for stats in [EnabledStatistics::Chunk, EnabledStatistics::None] {
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_encoding(Encoding::PLAIN)
            .set_compression(Compression::UNCOMPRESSED)
            .set_statistics_enabled(stats)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), input.schema(), Some(props))?;
        writer.write(&input)?;
        let raw = writer.into_inner()?;
        let magic = b"PAR1".len();
        let page = scandal_parquet::FastPageDecompressor::page_head(&raw[magic..]).unwrap();
        let start = magic + page.len - input.num_rows() * size_of::<i32>();
        let file = aligned_read(&session, &raw, start);
        let root = scandal_parquet::open(0, file.len() as u64, &session);
        let column = resolve(&root, &file, &mut rng, &session)?
            .get(0)?
            .field(0)?;
        let Shape::Packed(parts) = column.shape() else {
            panic!("expected packed chunk")
        };
        let pages = resolve(parts, &file, &mut rng, &session)?;
        let Shape::Leaf(leaf) = pages.shape() else {
            panic!("expected one page")
        };
        let Step::Ready(opened, _) = leaf.open(&Inputs(&[]))? else {
            panic!("expected resident page")
        };
        let mut ctx = session.create_execution_ctx();
        // Exclude both extrema so the chunk bounds are strictly conservative.
        for mask in [
            RowSet::from_range(1..127),
            RowSet::from_indices(vec![1, 63, 126])?,
        ] {
            let lazy = stats == EnabledStatistics::Chunk && mask.len() == 126;
            let pieces = [Piece {
                opened: Arc::clone(&opened),
                rows: 1..127,
                mask,
            }];
            let eager = leaf
                .codec()
                .decode_erased(&pieces, &mut ctx)?
                .execute::<PrimitiveArray>(&mut ctx)?;
            let result = leaf
                .codec()
                .decode_erased_with_preference(&pieces, true, &mut ctx)?;
            if lazy {
                let cast = result.as_opt::<ScalarFn>().unwrap();
                assert!(cast.scalar_fn().is::<Cast>());
                let child = cast.child_at(0);
                let words = child.as_opt::<Primitive>().unwrap();
                assert_eq!(
                    words.as_slice::<i32>().as_ptr().cast::<u8>(),
                    file[start + size_of::<i32>()..].as_ptr()
                );
                for stat in [Stat::Min, Stat::Max] {
                    assert!(matches!(
                        child.statistics().get(stat),
                        Precision::Inexact(_)
                    ));
                }
            } else {
                assert!(result.is::<Primitive>());
            }
            let actual = result.execute::<PrimitiveArray>(&mut ctx)?;
            assert_eq!(actual.as_slice::<i16>(), eager.as_slice::<i16>());
        }
    }
    Ok(())
}

#[test]
#[cfg(target_endian = "little")]
fn plain_values_borrow_the_host_read_or_decompressed_page() -> Result<(), Box<dyn std::error::Error>>
{
    // One run of 8192 present values puts eight bytes of definition levels
    // before the aligned values. Their offset distinguishes a borrowed page
    // from a fresh allocation containing just the values.
    let column = Int32Array::from_iter_values(0..8192);
    let expected = column.values().inner().as_slice();
    let input = RecordBatch::try_from_iter_with_nullable([(
        "x",
        Arc::new(column.clone()) as ArrayRef,
        true,
    )])?;
    for compression in [
        Compression::UNCOMPRESSED,
        Compression::ZSTD(Default::default()),
    ] {
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_compression(compression)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), input.schema(), Some(properties))?;
        writer.write(&input)?;
        let raw = writer.into_inner()?;
        let magic = b"PAR1".len();
        let page = scandal_parquet::FastPageDecompressor::page_head(&raw[magic..]).unwrap();
        let levels = page.uncompressed_len - expected.len();
        assert_eq!(levels, 8);

        let tracker = Tracking::default();
        let session = new_scan_session().with_allocator(BufferAllocatorRef::new(tracker.clone()));
        let end = magic + page.len;
        let file = aligned_read(&session, &raw, end);
        let (batches, _) = super::common::scan(
            &mut Rng(0),
            scandal_parquet::open,
            &file,
            None,
            &[0],
            &session,
        )?;
        let mut found = false;
        for batch in batches {
            for array in batch.depth_first_traversal() {
                for handle in array.buffer_handles() {
                    let buf = handle.as_host();
                    assert!(tracker.owns(buf.as_slice()), "foreign {array} buffer");
                    if buf.as_slice() == expected {
                        assert!(buf.backing_capacity() >= page.uncompressed_len);
                        found = true;
                        let ptr = buf.as_ptr() as usize;
                        if compression == Compression::UNCOMPRESSED {
                            assert_eq!(ptr, file.as_ptr() as usize + end - expected.len());
                        } else {
                            let blocks = tracker.0.lock();
                            let (&base, _) = blocks.range(..=ptr).next_back().unwrap();
                            let align = vortex_buffer::Alignment::DEFAULT_ALIGNMENT.as_usize();
                            assert_eq!(ptr, base.next_multiple_of(align) + levels);
                        }
                    }
                }
            }
        }
        assert!(found, "missing PLAIN values for {compression:?}");
    }
    Ok(())
}

#[test]
fn host_owns_nested_buffers() -> Result<(), Box<dyn std::error::Error>> {
    let rows = 0..512;
    let input = RecordBatch::try_from_iter([
        (
            "plain",
            Arc::new(StringArray::from_iter_values(
                rows.clone().map(|i| format!("plain string value {i}")),
            )) as ArrayRef,
        ),
        (
            "dict",
            Arc::new(StringArray::from_iter_values(
                rows.clone().map(|i| format!("dictionary value {}", i % 3)),
            )),
        ),
        (
            "number",
            Arc::new(Int32Array::from_iter(
                rows.clone().map(|i| (i % 3 != 0).then_some(i)),
            )),
        ),
        (
            "amount",
            Arc::new(
                Decimal128Array::from_iter_values(rows.clone().map(i128::from))
                    .with_precision_and_scale(15, 2)?,
            ),
        ),
        (
            "flag",
            Arc::new(BooleanArray::from_iter(
                rows.clone().map(|i| (i % 7 != 0).then_some(i % 2 == 0)),
            )),
        ),
        (
            "items",
            Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(rows.map(
                |i| (i % 5 != 0).then_some([Some(i64::from(i)), None, Some(2)]),
            ))),
        ),
    ])?;
    for compression in [
        Compression::UNCOMPRESSED,
        Compression::ZSTD(Default::default()),
    ] {
        let properties = WriterProperties::builder()
            .set_compression(compression)
            .set_column_dictionary_enabled(ColumnPath::from("plain"), false)
            .set_dictionary_enabled(true)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), input.schema(), Some(properties))?;
        writer.write(&input)?;
        let tracker = Tracking::default();
        let session = new_scan_session().with_allocator(BufferAllocatorRef::new(tracker.clone()));
        let file = session
            .allocator()
            .copy_from(writer.into_inner()?)
            .freeze()
            .into_bytes();
        let mut rng = Rng(42);
        let plan = resolve(
            &scandal_parquet::open(0, file.len() as u64, &session),
            &file,
            &mut rng,
            &session,
        )?;
        let fields = ["plain", "dict", "number", "amount", "flag", "items"]
            .map(|s| (s, col(s)))
            .to_vec();
        let query = Query {
            rows: None,
            filter: None,
            emit: Emit::Project(pack(fields, Nullability::NonNullable).bind(plan.dtype())?),
            ordered: true,
            wanted: Wanted::All,
        };
        let mut config = Config::new(session.clone());
        config.objects = vec![Object {
            name: vec![0],
            revision: vec![],
        }]
        .into();
        let scan = Scan::open(plan, query, config)?;
        let mut ctx = session.create_execution_ctx();
        let opts = ArrowExportOptions::default().with(CompactBuffers(false));
        let mut exports = vec![];
        let mut n = 0;
        for batch in drive(|_| {}, &mut rng, &scan, &[file])? {
            n += batch.array.len();
            for array in batch.array.depth_first_traversal() {
                // Constant serializes its inline scalar on demand.
                if array.is::<Constant>() {
                    continue;
                }
                for handle in array.buffer_handles() {
                    let buf = handle.as_host();
                    assert!(
                        tracker.owns(buf.as_slice()),
                        "foreign {array} buffer of {} bytes",
                        buf.len()
                    );
                }
            }
            let target = session
                .arrow()
                .default_arrow_export_field(batch.array.dtype())?;
            exports.push(batch.array.export_struct(&target, &opts, &mut ctx)?);
        }
        drop(scan);
        drop(ctx);
        drop(session);
        // Foreign conversions (list offsets, dictionary expansion, validity)
        // own their storage through Arrow. Direct values use the host allocator.
        let mut count = 0;
        for out in exports {
            let data = out.to_data();
            data.validate_full()?;
            let mut stack = vec![data];
            while let Some(data) = stack.pop() {
                stack.extend_from_slice(data.child_data());
                for buffer in data.buffers().iter().filter(|b| !b.is_empty()) {
                    if matches!(
                        data.data_type(),
                        DataType::Int32 | DataType::Decimal128(..) | DataType::Boolean
                    ) {
                        assert!(
                            tracker.owns(buffer.as_slice()),
                            "foreign {} values",
                            data.data_type()
                        );
                    }
                    count += usize::from(tracker.owns(buffer.as_slice()));
                }
            }
        }
        assert_eq!(n, input.num_rows());
        assert!(count > input.num_columns());
    }
    Ok(())
}
