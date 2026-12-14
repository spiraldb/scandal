// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use num_traits::AsPrimitive;
use std::ffi::CStr;
use std::ffi::c_char;
use std::ffi::c_void;
use std::ptr;

use vortex::error::VortexExpect;
use vortex::error::vortex_err;
use vortex::file::Footer;

use crate::copy::CopyFunctionBind;
use crate::copy::CopyFunctionGlobal;
use crate::copy::CopyPreparedBatch;
use crate::copy::copy_to_bind;
use crate::copy::copy_to_finalize;
use crate::copy::copy_to_initialize_global;
use crate::copy::copy_to_sink;
use crate::copy::flush_batch;
use crate::copy::prepare_batch_push;
use crate::copy::request_tasks;
use crate::copy::run_tasks;
use crate::copy::written_column_stats;
use crate::copy::written_file_stats;
use crate::cpp;
use crate::duckdb::BindResult;
use crate::duckdb::Data;
use crate::duckdb::DataChunk;
use crate::duckdb::Expression;
use crate::duckdb::LogicalType;
use crate::duckdb::LogicalTypeRef;
use crate::duckdb::TableInitInput;
use crate::duckdb::Value;
use crate::duckdb::try_or;
use crate::duckdb::try_or_null;
use crate::file_reader::OpenFileReader;
use crate::file_reader::can_get_partition_stats;
use crate::file_reader::footer_get_cached;
use crate::file_reader::footer_get_statistics;
use crate::file_reader::reader_bind;
use crate::file_reader::reader_get_progress_in_file;
use crate::file_reader::reader_get_statistics;
use crate::file_reader::reader_initialize;
use crate::file_reader::reader_open;
use crate::file_reader::reader_scan;
use crate::file_reader::reader_try_initialize_scan;
use crate::native_io::DuckDbTask;
use crate::native_io::IoWait;
use crate::native_io::ReaderScan;
use crate::native_io::Waiting;
use crate::table_function::BindState;
use crate::table_function::GlobalState;
use crate::table_function::LocalState;
use crate::table_function::finalize_scan;
use crate::table_function::finish_reading;
use crate::table_function::init_global;
use crate::table_function::init_local;
use crate::table_function::pushdown_unnest;
use crate::table_function::pushdown_unnest_filter;
use crate::table_function::set_unnest_projected_subfields;
use scandal_duckdb_adapter::extension::push_io_task;

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_function_init_global(
    init_input: *const cpp::duckdb_vx_tfunc_init_input,
    error: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_data {
    let init_input = unsafe { TableInitInput::new(&*init_input) };
    try_or_null(unsafe { &mut *error }, || {
        Ok(Data::from(Box::new(init_global(&init_input)?)).as_ptr())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_function_init_local(
    bind: *const c_void,
    global: *const c_void,
) -> cpp::duckdb_vx_data {
    let bind = unsafe { bind.cast::<BindState>().as_ref() }.vortex_expect("null pointer");
    let global = unsafe { global.cast::<GlobalState>().as_ref() }.vortex_expect("null pointer");
    let local = init_local(bind, global);
    Data::from(Box::new(local)).as_ptr()
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_function_bind_empty() -> cpp::duckdb_vx_data {
    Data::from(Box::new(BindState::empty())).as_ptr()
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_bind(
    first_file: *const c_void,
    result: cpp::duckdb_bind_result,
    error_out: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_data {
    let first_file =
        unsafe { first_file.cast::<OpenFileReader>().as_ref() }.vortex_expect("null pointer");
    let mut result = unsafe { BindResult::own(result) };

    try_or_null(unsafe { &mut *error_out }, || {
        let bind_data = reader_bind(first_file, &mut result)?;
        Ok(Data::from(Box::new(bind_data)).as_ptr())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_open(
    file_path: *const c_char,
    file_path_len: usize,
    error: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_data {
    let path = unsafe { std::slice::from_raw_parts(file_path.cast::<u8>(), file_path_len) };

    try_or_null(unsafe { &mut *error }, || {
        let path = str::from_utf8(path).map_err(|_| vortex_err!("invalid utf-8"))?;
        let file = reader_open(path)?;
        Ok(Data::from(Box::new(file)).as_ptr())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_get_statistics(
    file: *const c_void,
    bind: *const c_void,
    column_name: *const c_char,
    column_name_len: usize,
    stats_out: *mut cpp::duckdb_column_statistics,
) -> bool {
    let file = unsafe { file.cast::<OpenFileReader>().as_ref() }.vortex_expect("null pointer");
    let name_bytes =
        unsafe { std::slice::from_raw_parts(column_name.cast::<u8>(), column_name_len) };
    let bind = unsafe { bind.cast::<BindState>().as_ref() }.vortex_expect("null pointer");
    let name = String::from_utf8_lossy(name_bytes);

    let Some(stats) = reader_get_statistics(file, bind, &name) else {
        return false;
    };
    let stats_out = unsafe { &mut *stats_out };
    stats_out.row_count = file.reader().row_count();
    stats_out.min = stats.min.map_or(ptr::null_mut(), |v| v.into_ptr());
    stats_out.max = stats.max.map_or(ptr::null_mut(), |v| v.into_ptr());
    stats_out.max_string_length = stats.max_string_length;
    stats_out.has_null = stats.has_null;
    stats_out.type_ = stats.logical_type.into_ptr();
    true
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_function_can_get_partition_stats(
    bind: *const c_void,
) -> bool {
    let bind = unsafe { bind.cast::<BindState>().as_ref() }.vortex_expect("null pointer");
    can_get_partition_stats(bind)
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_footer_get_cached(
    path: *const c_char,
    len: usize,
    row_count_out: *mut u64,
    error: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_data {
    let path = unsafe { std::slice::from_raw_parts(path.cast::<u8>(), len) };
    try_or_null(unsafe { &mut *error }, || {
        let path = str::from_utf8(path).map_err(|_| vortex_err!("invalid utf-8"))?;
        Ok(match footer_get_cached(path)? {
            Some(footer) => {
                unsafe { *row_count_out = footer.row_count() };
                Data::from(Box::new(footer)).as_ptr()
            }
            None => ptr::null_mut(),
        })
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_footer_get_statistics(
    footer: *const c_void,
    column_name: *const c_char,
    column_name_len: usize,
    stats_out: *mut cpp::duckdb_column_statistics,
) -> bool {
    let footer = unsafe { footer.cast::<Footer>().as_ref() }.vortex_expect("null pointer");
    let name_bytes =
        unsafe { std::slice::from_raw_parts(column_name.cast::<u8>(), column_name_len) };
    let name = String::from_utf8_lossy(name_bytes);
    let Some(stats) = footer_get_statistics(footer, &name) else {
        return false;
    };
    let stats_out = unsafe { &mut *stats_out };
    stats_out.min = stats.min.map_or(ptr::null_mut(), |v| v.into_ptr());
    stats_out.max = stats.max.map_or(ptr::null_mut(), |v| v.into_ptr());
    stats_out.max_string_length = stats.max_string_length;
    stats_out.has_null = stats.has_null;
    stats_out.type_ = stats.logical_type.into_ptr();
    true
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_initialize(
    global: *const c_void,
    file: *mut c_void,
    error: *mut cpp::duckdb_vx_error,
) -> bool {
    let global = unsafe { global.cast::<GlobalState>().as_ref() }.vortex_expect("null pointer");
    let file = unsafe { file.cast::<OpenFileReader>().as_mut() }.vortex_expect("null pointer");
    try_or(unsafe { &mut *error }, || reader_initialize(file, global))
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_bind_column_type(
    bind: *const c_void,
    index: usize,
) -> cpp::duckdb_logical_type {
    let bind = unsafe { bind.cast::<BindState>().as_ref() }.vortex_expect("null pointer");
    bind.columns[index].logical_type.as_ptr()
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_has_projection_expression(
    bind: *const c_void,
    index: usize,
) -> bool {
    let bind = unsafe { bind.cast::<BindState>().as_ref() }.vortex_expect("null pointer");
    bind.columns[index].projection_expr.is_some()
        || bind.unnest.as_ref().is_some_and(|u| u.storage_idx == index)
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_is_aggregate(bind: *const c_void) -> bool {
    let bind = unsafe { bind.cast::<BindState>().as_ref() }.vortex_expect("null pointer");
    !bind.aggregates.is_empty()
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_try_initialize_scan(
    local: *mut c_void,
    file: *mut c_void,
) -> bool {
    let file = unsafe { file.cast::<OpenFileReader>().as_mut() }.vortex_expect("null pointer");
    let local = unsafe { local.cast::<LocalState>().as_mut() }.vortex_expect("null pointer");
    reader_try_initialize_scan(file, local)
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_scan(
    file: *const c_void,
    global: *const c_void,
    local: *mut c_void,
    chunk: cpp::duckdb_data_chunk,
    tasks: cpp::duckdb_vx_async_tasks,
    interrupt: cpp::duckdb_vx_interrupt,
    error: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_scan_status {
    // The local state holds the scan state of its current file, so the file is not needed.
    let _ = file;
    let global = unsafe { global.cast::<GlobalState>().as_ref() }.vortex_expect("null pointer");
    let local = unsafe { local.cast::<LocalState>().as_mut() }.vortex_expect("null pointer");
    let chunk = unsafe { DataChunk::borrow_mut(chunk) };
    // SAFETY: `interrupt` is borrowed from the calling DuckDB task for the duration of this call.
    let task = unsafe { DuckDbTask::from_raw(interrupt) };
    let waiting = match &task {
        Some(task) => Waiting::Park(task),
        None => Waiting::Block,
    };
    let scan = match reader_scan(global, local, chunk, waiting) {
        Ok(scan) => scan,
        Err(err) => {
            let msg = err.to_string();
            unsafe { error.write(cpp::duckdb_vx_error_create(msg.as_ptr().cast(), msg.len())) };
            return cpp::duckdb_vx_scan_status::DUCKDB_VX_SCAN_FINISHED;
        }
    };
    match scan {
        ReaderScan::Finished => cpp::duckdb_vx_scan_status::DUCKDB_VX_SCAN_FINISHED,
        ReaderScan::HaveMoreOutput => cpp::duckdb_vx_scan_status::DUCKDB_VX_SCAN_HAVE_MORE_OUTPUT,
        ReaderScan::Blocked(IoWait::Reads(reads)) => {
            for read in reads {
                let io_size = read.io_size();
                unsafe { push_io_task(tasks, read, io_size) };
            }
            cpp::duckdb_vx_scan_status::DUCKDB_VX_SCAN_BLOCKED_ON_READS
        }
        ReaderScan::Blocked(IoWait::Parked) => cpp::duckdb_vx_scan_status::DUCKDB_VX_SCAN_PARKED,
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_get_progress_in_file(file: *const c_void) -> f64 {
    let file = unsafe { file.cast::<OpenFileReader>().as_ref() }.vortex_expect("null pointer");
    reader_get_progress_in_file(file)
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_finalize_scan(
    global: *const c_void,
    chunk: cpp::duckdb_data_chunk,
    error: *mut cpp::duckdb_vx_error,
) -> bool {
    let global = unsafe { global.cast::<GlobalState>().as_ref() }.vortex_expect("null pointer");
    let chunk = unsafe { DataChunk::borrow_mut(chunk) };
    try_or(unsafe { &mut *error }, || finalize_scan(global, chunk))
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_finish_reading(
    global: *const c_void,
    local: *mut c_void,
) {
    let global = unsafe { global.cast::<GlobalState>().as_ref() }.vortex_expect("null pointer");
    let local = unsafe { local.cast::<LocalState>().as_mut() }.vortex_expect("null pointer");
    finish_reading(global, local);
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_function_bind_data_clone(
    bind: *const c_void,
) -> cpp::duckdb_vx_data {
    let bind = unsafe { bind.cast::<BindState>().as_ref() }.vortex_expect("null pointer");
    let copied_data = bind.clone();
    Data::from(Box::new(copied_data)).as_ptr()
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_copy_function_copy_to_bind(
    column_names: *const *const c_char,
    column_name_count: usize,
    column_types: *const cpp::duckdb_logical_type,
    column_type_count: usize,
    error_out: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_data {
    let column_names: Vec<String> =
        unsafe { std::slice::from_raw_parts(column_names, column_name_count.as_()) }
            .iter()
            .map(|name| {
                unsafe { CStr::from_ptr(name.cast()) }
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();

    let column_types: Vec<&LogicalTypeRef> =
        unsafe { std::slice::from_raw_parts(column_types, column_type_count.as_()) }
            .iter()
            .map(|c| unsafe { LogicalType::borrow(*c) })
            .collect();

    try_or_null(unsafe { &mut *error_out }, || {
        let bind_data = copy_to_bind(&column_names, &column_types)?;
        Ok(Data::from(Box::new(bind_data)).as_ptr())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_copy_function_copy_to_initialize_global(
    bind_data: *const c_void,
    file_path: *const c_char,
    error_out: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_data {
    let file_path = unsafe { CStr::from_ptr(file_path) }
        .to_string_lossy()
        .into_owned();
    let bind_data = unsafe { bind_data.cast::<CopyFunctionBind>().as_ref() }
        .vortex_expect("bind_data null pointer");
    try_or_null(unsafe { &mut *error_out }, || {
        let bind_data = copy_to_initialize_global(bind_data, file_path)?;
        Ok(Data::from(Box::new(bind_data)).as_ptr())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_copy_function_copy_to_sink(
    bind_data: *const c_void,
    global_data: *const c_void,
    data_chunk: cpp::duckdb_data_chunk,
    error_out: *mut cpp::duckdb_vx_error,
) {
    let bind_data = unsafe { bind_data.cast::<CopyFunctionBind>().as_ref() }
        .vortex_expect("bind_data null pointer");
    let global_data = unsafe { global_data.cast::<CopyFunctionGlobal>().as_ref() }
        .vortex_expect("bind_data null pointer");
    let data_chunk = unsafe { DataChunk::borrow_mut(data_chunk) };
    try_or(unsafe { &mut *error_out }, || {
        copy_to_sink(bind_data, global_data, data_chunk)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_copy_function_copy_to_finalize(
    global_data: *mut c_void,
    error_out: *mut cpp::duckdb_vx_error,
) {
    let global_data = unsafe { global_data.cast::<CopyFunctionGlobal>().as_mut() }
        .vortex_expect("bind_data null pointer");
    try_or(unsafe { &mut *error_out }, || copy_to_finalize(global_data))
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_copy_function_prepare_batch_new() -> cpp::duckdb_vx_data {
    Data::from(Box::new(CopyPreparedBatch::default())).as_ptr()
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_copy_function_prepare_batch_push(
    bind: *const c_void,
    global: *const c_void,
    batch: *mut c_void,
    chunk: cpp::duckdb_data_chunk,
    error: *mut cpp::duckdb_vx_error,
) {
    let bind = unsafe { bind.cast::<CopyFunctionBind>().as_ref() }.vortex_expect("null pointer");
    let global =
        unsafe { global.cast::<CopyFunctionGlobal>().as_ref() }.vortex_expect("null pointer");
    let batch = unsafe { batch.cast::<CopyPreparedBatch>().as_mut() }.vortex_expect("null pointer");
    let chunk = unsafe { DataChunk::borrow_mut(chunk) };
    try_or(unsafe { &mut *error }, || {
        prepare_batch_push(bind, global, batch, chunk)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_copy_function_request_tasks(
    global: *const c_void,
    count: usize,
) -> usize {
    let global =
        unsafe { global.cast::<CopyFunctionGlobal>().as_ref() }.vortex_expect("null pointer");
    request_tasks(global, count)
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_copy_function_run_tasks(global: *const c_void) {
    let global =
        unsafe { global.cast::<CopyFunctionGlobal>().as_ref() }.vortex_expect("null pointer");
    run_tasks(global)
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_copy_function_flush_batch(
    global: *const c_void,
    batch: *const c_void,
    error: *mut cpp::duckdb_vx_error,
) {
    let global =
        unsafe { global.cast::<CopyFunctionGlobal>().as_ref() }.vortex_expect("null pointer");
    let batch = unsafe { batch.cast::<CopyPreparedBatch>().as_ref() }.vortex_expect("null pointer");
    try_or(unsafe { &mut *error }, || flush_batch(global, batch))
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_copy_function_get_written_file_statistics(
    global_data: *const c_void,
    out: *mut cpp::duckdb_vx_written_file_statistics,
) -> bool {
    let global_data = unsafe { global_data.cast::<CopyFunctionGlobal>().as_ref() }
        .vortex_expect("global_data null pointer");
    let Some(stats) = written_file_stats(global_data) else {
        return false;
    };
    let out = unsafe { &mut *out };
    out.row_count = stats.row_count;
    out.file_size_bytes = stats.file_size_bytes;
    out.footer_size_bytes = stats.footer_size_bytes;
    out.num_columns = stats.num_columns as u64;
    true
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_copy_function_get_written_column_statistics(
    global_data: *const c_void,
    column_index: usize,
    out: *mut cpp::duckdb_vx_written_column_statistics,
    error_out: *mut cpp::duckdb_vx_error,
) -> bool {
    let global_data = unsafe { global_data.cast::<CopyFunctionGlobal>().as_ref() }
        .vortex_expect("global_data null pointer");
    try_or(unsafe { &mut *error_out }, || {
        let Some(stats) = written_column_stats(global_data, column_index)? else {
            return Ok(false);
        };
        let out = unsafe { &mut *out };
        out.column_key = Value::from(stats.column_key.as_str()).into_ptr();
        out.min = stats.min.map_or(ptr::null_mut(), |v| v.into_ptr());
        out.max = stats.max.map_or(ptr::null_mut(), |v| v.into_ptr());
        out.has_null_count = stats.null_count.is_some();
        out.null_count = stats.null_count.unwrap_or(0);
        out.num_values = stats.num_values;
        out.has_column_size = stats.column_size_bytes.is_some();
        out.column_size_bytes = stats.column_size_bytes.unwrap_or(0);
        out.has_nan_stat = stats.has_nan.is_some();
        out.contains_nan = stats.has_nan.unwrap_or(false);
        Ok(true)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_vx_unnest_pushdown(
    bind_data: *mut c_void,
    storage_idx: usize,
    list_col_name: *const c_char,
    elem_type: cpp::duckdb_logical_type,
) -> bool {
    if !crate::scan_v3_opt()
        || bind_data.is_null()
        || list_col_name.is_null()
        || elem_type.is_null()
    {
        return false;
    }
    let Ok(name) = unsafe { CStr::from_ptr(list_col_name) }.to_str() else {
        return false;
    };
    let bind = unsafe { &mut *bind_data.cast::<BindState>() };
    let elem_type = unsafe { LogicalType::borrow(elem_type) }.to_owned();
    pushdown_unnest(bind, storage_idx, name, elem_type)
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_vx_unnest_pushdown_filter(
    bind_data: *mut c_void,
    expr: cpp::duckdb_vx_expr,
    error_out: *mut cpp::duckdb_vx_error,
) -> bool {
    if bind_data.is_null() || expr.is_null() {
        return false;
    }
    let bind = unsafe { &mut *bind_data.cast::<BindState>() };
    let expr = unsafe { Expression::borrow(expr) };
    try_or(unsafe { &mut *error_out }, || {
        pushdown_unnest_filter(bind, expr)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_vx_unnest_set_projected_subfields(
    bind_data: *mut c_void,
    names: *const *const c_char,
    lens: *const usize,
    count: usize,
) {
    if bind_data.is_null() || (count > 0 && (names.is_null() || lens.is_null())) {
        return;
    }
    let bind = unsafe { &mut *bind_data.cast::<BindState>() };
    let mut subfields = Vec::with_capacity(count);
    for i in 0..count {
        let ptr = unsafe { *names.add(i) };
        let len = unsafe { *lens.add(i) };
        let bytes = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) };
        let Ok(name) = std::str::from_utf8(bytes) else {
            return;
        };
        subfields.push(name.to_owned());
    }
    set_unnest_projected_subfields(bind, subfields);
}
