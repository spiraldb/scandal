// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! End-to-end C ABI tests for `scandal-ffi` over the Arrow C Data Interface.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::tests_outside_test_module
)]

use std::ffi::{CStr, CString, c_char, c_void};
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi};
use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::{Array, Int64Array, RecordBatch, RecordBatchReader, StringArray, StructArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal_ffi::{
    ScandalError, ScandalIoCallbacks, ScandalProbe, ScandalRuntime, ScandalScanOptions,
    ScandalScanOrder, ScandalSplits, ScandalStatus, ScandalTable, scandal_error_free,
    scandal_open_parquet_file, scandal_open_vortex_file, scandal_probe_free, scandal_probe_open,
    scandal_probe_row_ids, scandal_register_local_file, scandal_runtime_free, scandal_runtime_new,
    scandal_runtime_with_io_callbacks, scandal_scan_open, scandal_scan_open_split,
    scandal_scan_open_split_with_options, scandal_scan_open_with_options,
    scandal_scan_options_default, scandal_splits_free, scandal_splits_len, scandal_table_free,
    scandal_table_schema, scandal_table_split,
};
use tempfile::NamedTempFile;
use vortex::VortexSessionDefault;
use vortex_array::IntoArray;
use vortex_array::arrays::{PrimitiveArray, StructArray as VxStructArray, VarBinArray};
use vortex_file::WriteOptionsSessionExt;
use vortex_io::runtime::BlockingRuntime;
use vortex_io::runtime::single::SingleThreadRuntime;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

fn make_test_batch(num_rows: usize) -> RecordBatch {
    let ids: Vec<i64> = (0..i64::try_from(num_rows).unwrap()).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let names: Vec<String> = ids.iter().map(|i| format!("row_{i}")).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

fn write_parquet_temp(batch: &RecordBatch) -> NamedTempFile {
    let file = NamedTempFile::new().unwrap();
    let mut writer = ArrowWriter::try_new(file.reopen().unwrap(), batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    file
}

fn write_vortex_temp(batch: &RecordBatch) -> NamedTempFile {
    let file = NamedTempFile::new().unwrap();
    let session = VortexSession::default();
    let ids: Vec<i64> = (0..i64::try_from(batch.num_rows()).unwrap()).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let names: Vec<String> = ids.iter().map(|i| format!("row_{i}")).collect();
    let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let vx_arr = VxStructArray::from_fields(&[
        ("id", PrimitiveArray::from_iter(ids).into_array()),
        ("val", PrimitiveArray::from_iter(vals).into_array()),
        (
            "name",
            VarBinArray::from_iter(
                name_refs.into_iter().map(Some),
                vortex_array::dtype::DType::Utf8(vortex_array::dtype::Nullability::NonNullable),
            )
            .into_array(),
        ),
    ])
    .unwrap()
    .into_array();

    let mut buf = Vec::new();
    let vx_rt = SingleThreadRuntime::default();
    let session = session.with_handle(vx_rt.handle());
    vx_rt.block_on(async {
        session
            .write_options()
            .write(&mut buf, vx_arr.to_array_stream())
            .await
            .unwrap();
    });
    std::fs::write(file.path(), &buf).unwrap();
    file
}

#[test]
fn test_scan_parquet_and_vortex_with_projection_and_limit() {
    let batch = make_test_batch(200);
    let pq_file = write_parquet_temp(&batch);
    let vx_file = write_vortex_temp(&batch);

    let mut err = ScandalError {
        code: ScandalStatus::Ok,
        message: ptr::null_mut(),
    };
    let mut rt: *mut ScandalRuntime = ptr::null_mut();
    assert_eq!(
        scandal_runtime_new(64 * 1024 * 1024, 0, 0, &raw mut rt, &raw mut err),
        ScandalStatus::Ok
    );
    assert!(!rt.is_null());

    for path in [pq_file.path(), vx_file.path()] {
        let c_path = CString::new(path.to_str().unwrap()).unwrap();
        let mut tbl: *mut ScandalTable = ptr::null_mut();
        let status = if path == pq_file.path() {
            scandal_open_parquet_file(rt, c_path.as_ptr(), &raw mut tbl, &raw mut err)
        } else {
            scandal_open_vortex_file(rt, c_path.as_ptr(), &raw mut tbl, &raw mut err)
        };
        assert_eq!(status, ScandalStatus::Ok);
        assert!(!tbl.is_null());

        // Check schema export.
        let mut ffi_schema = FFI_ArrowSchema::empty();
        assert_eq!(
            scandal_table_schema(tbl, &raw mut ffi_schema, &raw mut err),
            ScandalStatus::Ok
        );
        let exported_schema = Schema::try_from(&ffi_schema).unwrap();
        assert_eq!(exported_schema.fields().len(), 3);

        // Scan with projection ["id", "name"] and limit 50.
        let c_id = CString::new("id").unwrap();
        let c_name = CString::new("name").unwrap();
        let proj = [c_id.as_ptr(), c_name.as_ptr()];
        let mut ffi_stream = FFI_ArrowArrayStream::empty();
        assert_eq!(
            scandal_scan_open(
                rt,
                tbl,
                proj.as_ptr(),
                proj.len(),
                50,
                &raw mut ffi_stream,
                &raw mut err,
            ),
            ScandalStatus::Ok
        );

        scandal_table_free(tbl);
        let reader = RecordBatchStreamReader::try_new(ffi_stream).unwrap();
        assert_eq!(reader.schema().fields().len(), 2);
        let mut total_rows = 0usize;
        for b in reader {
            let b = b.unwrap();
            assert_eq!(b.num_columns(), 2);
            total_rows += b.num_rows();
        }
        assert_eq!(total_rows, 50);
    }

    scandal_runtime_free(rt);
}

struct MemCallbackCtx {
    bytes: Vec<u8>,
    read_calls: AtomicUsize,
    dropped: Arc<AtomicBool>,
}

unsafe extern "C" fn mem_read_range(
    ctx: *mut c_void,
    _path: *const c_char,
    offset: u64,
    len: usize,
    out_buf: *mut u8,
) -> i32 {
    let ctx = unsafe { &*(ctx as *const MemCallbackCtx) };
    ctx.read_calls.fetch_add(1, Ordering::Relaxed);
    let start = usize::try_from(offset).unwrap();
    let end = start + len;
    if end > ctx.bytes.len() {
        return -1;
    }
    unsafe {
        ptr::copy_nonoverlapping(ctx.bytes[start..end].as_ptr(), out_buf, len);
    }
    0
}

unsafe extern "C" fn mem_file_size(
    ctx: *mut c_void,
    _path: *const c_char,
    out_size: *mut u64,
) -> i32 {
    let ctx = unsafe { &*(ctx as *const MemCallbackCtx) };
    unsafe {
        *out_size = u64::try_from(ctx.bytes.len()).unwrap();
    }
    0
}

unsafe extern "C" fn mem_drop_ctx(ctx: *mut c_void) {
    let boxed = unsafe { Box::from_raw(ctx as *mut MemCallbackCtx) };
    boxed.dropped.store(true, Ordering::SeqCst);
}

#[test]
fn test_custom_io_callbacks_and_drop() {
    let batch = make_test_batch(64);
    let pq_file = write_parquet_temp(&batch);
    let bytes = std::fs::read(pq_file.path()).unwrap();
    let dropped = Arc::new(AtomicBool::new(false));

    let ctx = Box::into_raw(Box::new(MemCallbackCtx {
        bytes,
        read_calls: AtomicUsize::new(0),
        dropped: Arc::clone(&dropped),
    }));

    let callbacks = ScandalIoCallbacks {
        ctx: ctx.cast::<c_void>(),
        read_range_fn: Some(mem_read_range),
        file_size_fn: Some(mem_file_size),
        drop_ctx_fn: Some(mem_drop_ctx),
    };

    let mut err = ScandalError {
        code: ScandalStatus::Ok,
        message: ptr::null_mut(),
    };
    let mut rt: *mut ScandalRuntime = ptr::null_mut();
    assert_eq!(
        scandal_runtime_with_io_callbacks(
            32 * 1024 * 1024,
            0,
            0,
            callbacks,
            &raw mut rt,
            &raw mut err,
        ),
        ScandalStatus::Ok
    );

    let c_path = CString::new("mem://test.parquet").unwrap();
    let mut tbl: *mut ScandalTable = ptr::null_mut();
    assert_eq!(
        scandal_open_parquet_file(rt, c_path.as_ptr(), &raw mut tbl, &raw mut err),
        ScandalStatus::Ok
    );

    let mut ffi_stream = FFI_ArrowArrayStream::empty();
    assert_eq!(
        scandal_scan_open(
            rt,
            tbl,
            ptr::null(),
            0,
            -1,
            &raw mut ffi_stream,
            &raw mut err
        ),
        ScandalStatus::Ok
    );

    let reader = RecordBatchStreamReader::try_new(ffi_stream).unwrap();
    let total_rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(total_rows, 64);

    let calls = unsafe { &*ctx }.read_calls.load(Ordering::Relaxed);
    assert!(calls > 0);

    scandal_table_free(tbl);
    scandal_runtime_free(rt);
    assert!(dropped.load(Ordering::SeqCst));
}

#[test]
fn test_table_splitter_and_split_scans() {
    let batch = make_test_batch(256);
    let vx_file = write_vortex_temp(&batch);
    let c_path = CString::new(vx_file.path().to_str().unwrap()).unwrap();

    let mut err = ScandalError {
        code: ScandalStatus::Ok,
        message: ptr::null_mut(),
    };
    let mut rt: *mut ScandalRuntime = ptr::null_mut();
    assert_eq!(
        scandal_runtime_new(64 * 1024 * 1024, 0, 0, &raw mut rt, &raw mut err),
        ScandalStatus::Ok
    );

    let mut tbl: *mut ScandalTable = ptr::null_mut();
    assert_eq!(
        scandal_open_vortex_file(rt, c_path.as_ptr(), &raw mut tbl, &raw mut err),
        ScandalStatus::Ok
    );

    let mut splits: *mut ScandalSplits = ptr::null_mut();
    assert_eq!(
        scandal_table_split(tbl, 4, &raw mut splits, &raw mut err),
        ScandalStatus::Ok
    );
    let n_splits = scandal_splits_len(splits);
    assert!(n_splits >= 1);

    let mut total_rows = 0usize;
    for idx in 0..n_splits {
        let mut ffi_stream = FFI_ArrowArrayStream::empty();
        assert_eq!(
            scandal_scan_open_split(
                rt,
                tbl,
                splits,
                idx,
                ptr::null(),
                0,
                -1,
                &raw mut ffi_stream,
                &raw mut err,
            ),
            ScandalStatus::Ok
        );
        let reader = RecordBatchStreamReader::try_new(ffi_stream).unwrap();
        for b in reader {
            total_rows += b.unwrap().num_rows();
        }
    }
    assert_eq!(total_rows, 256);

    scandal_splits_free(splits);
    scandal_table_free(tbl);
    scandal_runtime_free(rt);
}

#[test]
fn test_probe_random_row_ids() {
    let vx = write_vortex_temp(&make_test_batch(100));
    probe_rows(&vx, false, 99);

    // The first projected offset index lies outside the opening suffix.
    // A positional scan can leave this group lazy. A probe must see its fields.
    let batch = make_test_batch(32_768);
    let pq = NamedTempFile::new().unwrap();
    let props = WriterProperties::builder()
        .set_data_page_row_count_limit(8)
        .set_write_batch_size(8)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut writer =
        ArrowWriter::try_new(pq.reopen().unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let meta = writer.close().unwrap();
    let start = meta
        .row_group(0)
        .column(0)
        .offset_index_range()
        .unwrap()
        .start;
    assert!(pq.as_file().metadata().unwrap().len() - start > 65_536);
    probe_rows(&pq, true, 32_767);
}

fn probe_rows(file: &NamedTempFile, parquet: bool, last: u64) {
    let c_path = CString::new(file.path().to_str().unwrap()).unwrap();

    let mut err = ScandalError {
        code: ScandalStatus::Ok,
        message: ptr::null_mut(),
    };
    let mut rt: *mut ScandalRuntime = ptr::null_mut();
    assert_eq!(
        scandal_runtime_new(64 * 1024 * 1024, 0, 0, &raw mut rt, &raw mut err),
        ScandalStatus::Ok
    );

    let mut tbl: *mut ScandalTable = ptr::null_mut();
    let status = if parquet {
        scandal_open_parquet_file(rt, c_path.as_ptr(), &raw mut tbl, &raw mut err)
    } else {
        scandal_open_vortex_file(rt, c_path.as_ptr(), &raw mut tbl, &raw mut err)
    };
    assert_eq!(status, ScandalStatus::Ok);

    let c_id = CString::new("id").unwrap();
    let c_val = CString::new("val").unwrap();
    let proj = [c_id.as_ptr(), c_val.as_ptr()];
    let mut probe: *mut ScandalProbe = ptr::null_mut();
    assert_eq!(
        scandal_probe_open(
            rt,
            tbl,
            proj.as_ptr(),
            proj.len(),
            &raw mut probe,
            &raw mut err
        ),
        ScandalStatus::Ok
    );

    scandal_table_free(tbl);
    // Both waves use the same handle after the table has been freed.
    for row_ids in [[5u64, 42, last], [last, 0, last]] {
        let mut ffi_arr = FFI_ArrowArray::empty();
        let mut ffi_schema = FFI_ArrowSchema::empty();
        assert_eq!(
            scandal_probe_row_ids(
                probe,
                row_ids.as_ptr(),
                row_ids.len(),
                &raw mut ffi_arr,
                &raw mut ffi_schema,
                &raw mut err,
            ),
            ScandalStatus::Ok
        );

        let data = unsafe { from_ffi(ffi_arr, &ffi_schema) }.unwrap();
        let struct_arr = StructArray::from(data);
        let probed = RecordBatch::from(&struct_arr);
        assert_eq!(probed.num_rows(), 3);
        let ids = probed
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &row_ids.map(|id| i64::try_from(id).unwrap()));
    }

    scandal_probe_free(probe);
    scandal_runtime_free(rt);
}

#[test]
fn test_error_handling_null_and_missing_file() {
    let mut err = ScandalError {
        code: ScandalStatus::Ok,
        message: ptr::null_mut(),
    };

    // Null out_runtime -> InvalidArg.
    assert_eq!(
        scandal_runtime_new(1024, 0, 0, ptr::null_mut(), &raw mut err),
        ScandalStatus::InvalidArg
    );
    assert_eq!(err.code, ScandalStatus::InvalidArg);
    assert!(!err.message.is_null());
    let msg = unsafe { CStr::from_ptr(err.message) }.to_str().unwrap();
    assert!(msg.contains("out_runtime"));
    scandal_error_free(&raw mut err);
    assert!(err.message.is_null());

    // Missing file -> NotFound.
    let mut rt: *mut ScandalRuntime = ptr::null_mut();
    assert_eq!(
        scandal_runtime_new(1024 * 1024, 0, 0, &raw mut rt, &raw mut err),
        ScandalStatus::Ok
    );
    let c_missing = CString::new("/nonexistent/path/to/file.vortex").unwrap();
    let mut tbl: *mut ScandalTable = ptr::null_mut();
    assert_eq!(
        scandal_open_vortex_file(rt, c_missing.as_ptr(), &raw mut tbl, &raw mut err),
        ScandalStatus::NotFound
    );
    scandal_error_free(&raw mut err);

    // Register local file helper with an existing file.
    let tmp = NamedTempFile::new().unwrap();
    let c_tmp = CString::new(tmp.path().to_str().unwrap()).unwrap();
    let mut obj_id: u64 = 0;
    assert_eq!(
        scandal_register_local_file(rt, c_tmp.as_ptr(), &raw mut obj_id, &raw mut err),
        ScandalStatus::Ok
    );
    assert!(obj_id > 0);

    scandal_runtime_free(rt);
}

#[test]
fn test_reordered_duplicate_and_null_projection_guard() {
    let batch = make_test_batch(64);
    let vx_file = write_vortex_temp(&batch);
    let mut err = ScandalError {
        code: ScandalStatus::Ok,
        message: ptr::null_mut(),
    };
    let mut rt: *mut ScandalRuntime = ptr::null_mut();
    assert_eq!(
        scandal_runtime_new(64 * 1024 * 1024, 0, 0, &raw mut rt, &raw mut err),
        ScandalStatus::Ok
    );
    let c_path = CString::new(vx_file.path().to_str().unwrap()).unwrap();
    let mut tbl: *mut ScandalTable = ptr::null_mut();
    assert_eq!(
        scandal_open_vortex_file(rt, c_path.as_ptr(), &raw mut tbl, &raw mut err),
        ScandalStatus::Ok
    );

    // 1. Reordered projection ["name", "id"] must emit schema & columns in caller order!
    let c_name = CString::new("name").unwrap();
    let c_id = CString::new("id").unwrap();
    let reordered = [c_name.as_ptr(), c_id.as_ptr()];
    let mut ffi_stream = FFI_ArrowArrayStream::empty();
    assert_eq!(
        scandal_scan_open(
            rt,
            tbl,
            reordered.as_ptr(),
            reordered.len(),
            10,
            &raw mut ffi_stream,
            &raw mut err,
        ),
        ScandalStatus::Ok
    );
    let reader = RecordBatchStreamReader::try_new(ffi_stream).unwrap();
    assert_eq!(reader.schema().field(0).name(), "name");
    assert_eq!(reader.schema().field(1).name(), "id");
    let mut total_rows = 0usize;
    for rb in reader {
        let rb = rb.unwrap();
        assert_eq!(rb.schema().field(0).name(), "name");
        assert_eq!(rb.schema().field(1).name(), "id");
        let ids = rb.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ids.len(), rb.num_rows());
        total_rows += rb.num_rows();
    }
    assert_eq!(total_rows, 10);

    // 2. Duplicate projection ["id", "id"] -> InvalidArg.
    let dup = [c_id.as_ptr(), c_id.as_ptr()];
    let mut dup_stream = FFI_ArrowArrayStream::empty();
    assert_eq!(
        scandal_scan_open(
            rt,
            tbl,
            dup.as_ptr(),
            dup.len(),
            -1,
            &raw mut dup_stream,
            &raw mut err,
        ),
        ScandalStatus::InvalidArg
    );
    scandal_error_free(&raw mut err);

    // 3. NULL projected_cols with num_cols > 0 -> InvalidArg.
    let mut null_stream = FFI_ArrowArrayStream::empty();
    assert_eq!(
        scandal_scan_open(
            rt,
            tbl,
            ptr::null(),
            2,
            -1,
            &raw mut null_stream,
            &raw mut err,
        ),
        ScandalStatus::InvalidArg
    );
    scandal_error_free(&raw mut err);

    scandal_table_free(tbl);
    scandal_runtime_free(rt);
}

#[test]
fn test_ordered_scan_with_options_limit_zero_and_split_options() {
    let batch = make_test_batch(200);
    let pq_file = write_parquet_temp(&batch);
    let vx_file = write_vortex_temp(&batch);

    let mut err = ScandalError {
        code: ScandalStatus::Ok,
        message: ptr::null_mut(),
    };
    let mut rt: *mut ScandalRuntime = ptr::null_mut();
    assert_eq!(
        scandal_runtime_new(64 * 1024 * 1024, 0, 0, &raw mut rt, &raw mut err),
        ScandalStatus::Ok
    );

    for (path, is_parquet) in [(pq_file.path(), true), (vx_file.path(), false)] {
        let c_path = CString::new(path.to_str().unwrap()).unwrap();
        let mut tbl: *mut ScandalTable = ptr::null_mut();
        let status = if is_parquet {
            scandal_open_parquet_file(rt, c_path.as_ptr(), &raw mut tbl, &raw mut err)
        } else {
            scandal_open_vortex_file(rt, c_path.as_ptr(), &raw mut tbl, &raw mut err)
        };
        assert_eq!(status, ScandalStatus::Ok);

        // 0. Default options helper avoids the `{0}` limit=0 footgun.
        let defaults = scandal_scan_options_default();
        assert_eq!(defaults.order, ScandalScanOrder::Unordered as u32);
        assert_eq!(defaults.limit, -1);
        assert_eq!(defaults.num_workers, 0);

        // 1. Row-ordered scan with explicit num_workers = 2 preserves physical row order [0..200).
        let opts = ScandalScanOptions {
            order: ScandalScanOrder::RowOrdered as u32,
            limit: -1,
            num_workers: 2,
        };
        let mut ffi_stream = FFI_ArrowArrayStream::empty();
        assert_eq!(
            scandal_scan_open_with_options(
                rt,
                tbl,
                ptr::null(),
                0,
                &raw const opts,
                &raw mut ffi_stream,
                &raw mut err,
            ),
            ScandalStatus::Ok
        );
        let reader = RecordBatchStreamReader::try_new(ffi_stream).unwrap();
        let mut seen_ids = Vec::with_capacity(200);
        for rb in reader {
            let rb = rb.unwrap();
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            seen_ids.extend_from_slice(ids.values());
        }
        let expected: Vec<i64> = (0..200).collect();
        assert_eq!(seen_ids, expected);

        // 1b. Reverse row-ordered scan with limit = 5 emits [199, 198, 197, 196, 195].
        let rev_opts = ScandalScanOptions {
            order: ScandalScanOrder::ReverseRowOrdered as u32,
            limit: 5,
            num_workers: 2,
        };
        let mut rev_stream = FFI_ArrowArrayStream::empty();
        assert_eq!(
            scandal_scan_open_with_options(
                rt,
                tbl,
                ptr::null(),
                0,
                &raw const rev_opts,
                &raw mut rev_stream,
                &raw mut err,
            ),
            ScandalStatus::Ok
        );
        let reader = RecordBatchStreamReader::try_new(rev_stream).unwrap();
        let mut rev_ids = Vec::with_capacity(5);
        for rb in reader {
            let rb = rb.unwrap();
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            rev_ids.extend_from_slice(ids.values());
        }
        assert_eq!(rev_ids, vec![199, 198, 197, 196, 195]);

        // 2. limit = 0 emits 0 rows with valid projected schema.
        let c_name = CString::new("name").unwrap();
        let proj = [c_name.as_ptr()];
        let zero_opts = ScandalScanOptions {
            order: ScandalScanOrder::Unordered as u32,
            limit: 0,
            num_workers: 1,
        };
        let mut zero_stream = FFI_ArrowArrayStream::empty();
        assert_eq!(
            scandal_scan_open_with_options(
                rt,
                tbl,
                proj.as_ptr(),
                proj.len(),
                &raw const zero_opts,
                &raw mut zero_stream,
                &raw mut err,
            ),
            ScandalStatus::Ok
        );
        let reader = RecordBatchStreamReader::try_new(zero_stream).unwrap();
        assert_eq!(reader.schema().fields().len(), 1);
        assert_eq!(reader.schema().field(0).name(), "name");
        let rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(rows, 0);

        // 3. Split scan with explicit options.
        let mut splits: *mut ScandalSplits = ptr::null_mut();
        assert_eq!(
            scandal_table_split(tbl, 2, &raw mut splits, &raw mut err),
            ScandalStatus::Ok
        );
        let split_opts = ScandalScanOptions {
            order: ScandalScanOrder::RowOrdered as u32,
            limit: 5,
            num_workers: 1,
        };
        let mut split_stream = FFI_ArrowArrayStream::empty();
        assert_eq!(
            scandal_scan_open_split_with_options(
                rt,
                tbl,
                splits,
                0,
                proj.as_ptr(),
                proj.len(),
                &raw const split_opts,
                &raw mut split_stream,
                &raw mut err,
            ),
            ScandalStatus::Ok
        );
        let reader = RecordBatchStreamReader::try_new(split_stream).unwrap();
        let split_rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        assert!(split_rows <= 5);

        scandal_splits_free(splits);
        scandal_table_free(tbl);
    }

    scandal_runtime_free(rt);
}

#[test]
fn test_ffi_edge_cases_null_cross_runtime_and_callback_errors() {
    let mut err = ScandalError {
        code: ScandalStatus::Ok,
        message: ptr::null_mut(),
    };

    // NULL safety no-ops.
    assert_eq!(scandal_splits_len(ptr::null()), 0);
    scandal_splits_free(ptr::null_mut());
    scandal_probe_free(ptr::null_mut());
    scandal_table_free(ptr::null_mut());
    scandal_runtime_free(ptr::null_mut());
    scandal_error_free(ptr::null_mut());

    // Invalid callback registration must NOT invoke drop_ctx_fn.
    let dropped = Arc::new(AtomicBool::new(false));
    let ctx = Box::into_raw(Box::new(MemCallbackCtx {
        bytes: Vec::new(),
        read_calls: AtomicUsize::new(0),
        dropped: Arc::clone(&dropped),
    }));
    let bad_callbacks = ScandalIoCallbacks {
        ctx: ctx.cast::<c_void>(),
        read_range_fn: None,
        file_size_fn: Some(mem_file_size),
        drop_ctx_fn: Some(mem_drop_ctx),
    };
    let mut bad_rt: *mut ScandalRuntime = ptr::null_mut();
    assert_eq!(
        scandal_runtime_with_io_callbacks(
            1024 * 1024,
            0,
            0,
            bad_callbacks,
            &raw mut bad_rt,
            &raw mut err,
        ),
        ScandalStatus::InvalidArg
    );
    assert!(bad_rt.is_null());
    assert!(!dropped.load(Ordering::SeqCst));
    scandal_error_free(&raw mut err);
    // Clean up ctx manually since ownership did not transfer.
    unsafe { mem_drop_ctx(ctx.cast::<c_void>()) };
    assert!(dropped.load(Ordering::SeqCst));

    // Callback returning error on file_size_fn surfaces SCANDAL_IO.
    unsafe extern "C" fn failing_file_size(
        _ctx: *mut c_void,
        _path: *const c_char,
        _out_size: *mut u64,
    ) -> i32 {
        -42
    }
    let fail_cb = ScandalIoCallbacks {
        ctx: ptr::null_mut(),
        read_range_fn: Some(mem_read_range),
        file_size_fn: Some(failing_file_size),
        drop_ctx_fn: None,
    };
    let mut fail_rt: *mut ScandalRuntime = ptr::null_mut();
    assert_eq!(
        scandal_runtime_with_io_callbacks(
            1024 * 1024,
            0,
            0,
            fail_cb,
            &raw mut fail_rt,
            &raw mut err,
        ),
        ScandalStatus::Ok
    );
    let c_mem = CString::new("mem://fail.parquet").unwrap();
    let mut fail_tbl: *mut ScandalTable = ptr::null_mut();
    assert_eq!(
        scandal_open_parquet_file(fail_rt, c_mem.as_ptr(), &raw mut fail_tbl, &raw mut err),
        ScandalStatus::Io
    );
    scandal_error_free(&raw mut err);
    scandal_runtime_free(fail_rt);

    // Cross-runtime scan/probe, mismatched splits, out-of-bounds split_idx, empty probe wave.
    let batch = make_test_batch(32);
    let vx1 = write_vortex_temp(&batch);
    let vx2 = write_vortex_temp(&batch);
    let mut rt1: *mut ScandalRuntime = ptr::null_mut();
    let mut rt2: *mut ScandalRuntime = ptr::null_mut();
    assert_eq!(
        scandal_runtime_new(16 * 1024 * 1024, 0, 0, &raw mut rt1, &raw mut err),
        ScandalStatus::Ok
    );
    assert_eq!(
        scandal_runtime_new(16 * 1024 * 1024, 0, 0, &raw mut rt2, &raw mut err),
        ScandalStatus::Ok
    );
    let c_vx1 = CString::new(vx1.path().to_str().unwrap()).unwrap();
    let c_vx2 = CString::new(vx2.path().to_str().unwrap()).unwrap();
    let mut tbl1: *mut ScandalTable = ptr::null_mut();
    let mut tbl2: *mut ScandalTable = ptr::null_mut();
    assert_eq!(
        scandal_open_vortex_file(rt1, c_vx1.as_ptr(), &raw mut tbl1, &raw mut err),
        ScandalStatus::Ok
    );
    assert_eq!(
        scandal_open_vortex_file(rt1, c_vx2.as_ptr(), &raw mut tbl2, &raw mut err),
        ScandalStatus::Ok
    );

    // Null options -> InvalidArg.
    let mut stream = FFI_ArrowArrayStream::empty();
    assert_eq!(
        scandal_scan_open_with_options(
            rt1,
            tbl1,
            ptr::null(),
            0,
            ptr::null(),
            &raw mut stream,
            &raw mut err,
        ),
        ScandalStatus::InvalidArg
    );
    scandal_error_free(&raw mut err);

    // Invalid scan order discriminant (99) -> InvalidArg (must not be UB).
    let invalid_opts = ScandalScanOptions {
        order: 99,
        limit: -1,
        num_workers: 1,
    };
    assert_eq!(
        scandal_scan_open_with_options(
            rt1,
            tbl1,
            ptr::null(),
            0,
            &raw const invalid_opts,
            &raw mut stream,
            &raw mut err,
        ),
        ScandalStatus::InvalidArg
    );
    scandal_error_free(&raw mut err);

    // Cross-runtime scan -> InvalidArg.
    assert_eq!(
        scandal_scan_open(rt2, tbl1, ptr::null(), 0, -1, &raw mut stream, &raw mut err),
        ScandalStatus::InvalidArg
    );
    scandal_error_free(&raw mut err);

    // num_splits == 0 -> InvalidArg.
    let mut splits: *mut ScandalSplits = ptr::null_mut();
    assert_eq!(
        scandal_table_split(tbl1, 0, &raw mut splits, &raw mut err),
        ScandalStatus::InvalidArg
    );
    scandal_error_free(&raw mut err);

    // Mismatched table/splits and out-of-bounds split_idx -> InvalidArg.
    assert_eq!(
        scandal_table_split(tbl1, 2, &raw mut splits, &raw mut err),
        ScandalStatus::Ok
    );
    assert_eq!(
        scandal_scan_open_split(
            rt1,
            tbl2,
            splits,
            0,
            ptr::null(),
            0,
            -1,
            &raw mut stream,
            &raw mut err,
        ),
        ScandalStatus::InvalidArg
    );
    scandal_error_free(&raw mut err);
    assert_eq!(
        scandal_scan_open_split(
            rt1,
            tbl1,
            splits,
            scandal_splits_len(splits),
            ptr::null(),
            0,
            -1,
            &raw mut stream,
            &raw mut err,
        ),
        ScandalStatus::InvalidArg
    );
    scandal_error_free(&raw mut err);
    assert_eq!(
        scandal_scan_open_split_with_options(
            rt1,
            tbl1,
            splits,
            0,
            ptr::null(),
            0,
            &raw const invalid_opts,
            &raw mut stream,
            &raw mut err,
        ),
        ScandalStatus::InvalidArg
    );
    scandal_error_free(&raw mut err);

    // Empty probe wave with reordered projection returns 0-row batch with caller schema order.
    let c_name = CString::new("name").unwrap();
    let c_id = CString::new("id").unwrap();
    let reordered = [c_name.as_ptr(), c_id.as_ptr()];
    let mut probe: *mut ScandalProbe = ptr::null_mut();
    assert_eq!(
        scandal_probe_open(
            rt1,
            tbl1,
            reordered.as_ptr(),
            reordered.len(),
            &raw mut probe,
            &raw mut err,
        ),
        ScandalStatus::Ok
    );
    let mut ffi_arr = FFI_ArrowArray::empty();
    let mut ffi_sch = FFI_ArrowSchema::empty();
    assert_eq!(
        scandal_probe_row_ids(
            probe,
            ptr::null(),
            0,
            &raw mut ffi_arr,
            &raw mut ffi_sch,
            &raw mut err,
        ),
        ScandalStatus::Ok
    );
    let data = unsafe { from_ffi(ffi_arr, &ffi_sch) }.unwrap();
    let empty_batch = RecordBatch::from(&StructArray::from(data));
    assert_eq!(empty_batch.num_rows(), 0);
    assert_eq!(empty_batch.schema().field(0).name(), "name");
    assert_eq!(empty_batch.schema().field(1).name(), "id");

    scandal_probe_free(probe);
    scandal_splits_free(splits);
    scandal_table_free(tbl2);
    scandal_table_free(tbl1);
    scandal_runtime_free(rt2);
    scandal_runtime_free(rt1);
}
