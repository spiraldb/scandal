// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::ffi::c_char;
use std::ffi::c_void;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

use crate::convert::can_push_expression;
use crate::cpp;
use crate::duckdb::AggregatePushdownInput;
use crate::duckdb::BindResult;
use crate::duckdb::Data;
use crate::duckdb::DataChunk;
use crate::duckdb::DuckdbStringMap;
use crate::duckdb::Expression;
use crate::duckdb::LogicalType;
use crate::duckdb::TableFilterSet;
use crate::duckdb::TableInitInput;
use crate::duckdb::try_or;
use crate::duckdb::try_or_else;
use crate::duckdb::try_or_null;
use crate::native_io::DuckDbTask;
use crate::native_io::Waiting;
use crate::table_function::BindState;
use crate::table_function::Cardinality;
use crate::table_function::cardinality;
use crate::table_function::deserialize;
use crate::table_function::pushdown_complex_filter;
use crate::table_function::pushdown_grouped_aggregates;
use crate::table_function::pushdown_projection_aggregates;
use crate::table_function::pushdown_projection_expression;
use crate::table_function::serialize;
use crate::table_function::to_string;
use crate::table_function::{Ranking, SortKey};
use crate::table_function::{
    pushdown_unnest, pushdown_unnest_filter, set_unnest_projected_subfields,
};
use crate::table_scan::Reader;
use crate::table_scan::TableBindState;
use crate::table_scan::TableGlobalState;
use crate::table_scan::TableLocalState;
use crate::table_scan::table_scan_bind;
use crate::table_scan::table_scan_init_global;
use crate::table_scan::table_scan_init_local;
use crate::table_scan::table_scan_scan;
use scandal::scan::OrderKey;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_err;
use vortex::expr::proto::ExprSerializeProtoExt;
use vortex::scan::selection::Selection;

use crate::TableScan;
use crate::native_io::ReaderScan;
#[unsafe(no_mangle)]
unsafe extern "C-unwind" fn duckdb_table_function_to_string(
    bind: *const c_void,
    map: cpp::duckdb_vx_string_map,
) {
    let bind = unsafe { bind.cast::<BindState>().as_ref() }.vortex_expect("null pointer");
    let map = unsafe { DuckdbStringMap::borrow_mut(map) };
    to_string(bind, map);
}

#[unsafe(no_mangle)]
unsafe extern "C-unwind" fn duckdb_table_function_pushdown_complex_filter(
    bind: *mut c_void,
    expr: cpp::duckdb_vx_expr,
    error: *mut cpp::duckdb_vx_error,
) -> bool {
    let bind = unsafe { bind.cast::<BindState>().as_mut() }.vortex_expect("null pointer");
    let expr = unsafe { Expression::borrow(expr) };
    try_or(unsafe { &mut *error }, || {
        pushdown_complex_filter(bind, expr)
    })
}

#[unsafe(no_mangle)]
unsafe extern "C-unwind" fn duckdb_table_function_pushdown_projection_expression(
    bind: *mut c_void,
    expr: cpp::duckdb_vx_expr,
    column_id: usize,
    error: *mut cpp::duckdb_vx_error,
) -> bool {
    let bind = unsafe { bind.cast::<BindState>().as_mut() }.vortex_expect("null pointer");
    let expr = unsafe { Expression::borrow(expr) };
    try_or(unsafe { &mut *error }, || {
        pushdown_projection_expression(bind, expr, column_id)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_function_pushdown_projection_aggregates(
    bind: *mut c_void,
    input: cpp::duckdb_vx_agg_input,
    error: *mut cpp::duckdb_vx_error,
) -> bool {
    let bind = unsafe { bind.cast::<BindState>().as_mut() }.vortex_expect("null pointer");
    let input = unsafe { AggregatePushdownInput::borrow(input) };
    try_or(unsafe { &mut *error }, || {
        pushdown_projection_aggregates(bind, input)
    })
}

/// Push grouped / DISTINCT / COUNT(DISTINCT) aggregate specification onto a ScanDAL scan.
///
/// Output columns emitted by the scan are `[k0..k(K-1), a0..a(M-1)]`.
///
/// # Safety
/// Pointer/length pairs must be valid for the duration of the call.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C-unwind" fn duckdb_table_function_pushdown_grouped_aggregates(
    bind: *mut c_void,
    keys: *const cpp::duckdb_vx_expr,
    keys_len: usize,
    measure_kinds: *const *const c_char,
    measure_exprs: *const cpp::duckdb_vx_expr,
    measures_len: usize,
    table_filters: cpp::duckdb_vx_table_filter_set,
    column_ids: *const u64,
    column_ids_len: usize,
    offset: u64,
    limit: u64,
    predicates: *const cpp::duckdb_vx_expr,
    predicates_len: usize,
    having: cpp::duckdb_vx_expr,
    error: *mut cpp::duckdb_vx_error,
) -> bool {
    let bind = unsafe { bind.cast::<BindState>().as_mut() }.vortex_expect("null pointer");
    let table_filters = unsafe { TableFilterSet::borrow(table_filters) };
    try_or(unsafe { &mut *error }, || {
        let key_slice = if keys_len == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(keys, keys_len) }
        };
        let key_exprs: Vec<_> = key_slice
            .iter()
            .map(|&e| unsafe { Expression::borrow(e) })
            .collect();

        let kind_slice = if measures_len == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(measure_kinds, measures_len) }
        };
        let expr_slice = if measures_len == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(measure_exprs, measures_len) }
        };
        let mut measures = Vec::with_capacity(measures_len);
        for (&kind_ptr, &expr_ptr) in kind_slice.iter().zip(expr_slice.iter()) {
            let kind = unsafe { std::ffi::CStr::from_ptr(kind_ptr) }
                .to_str()
                .map_err(|_| vortex_err!("invalid utf-8 grouped measure kind"))?;
            let expr = if expr_ptr.is_null() {
                None
            } else {
                Some(unsafe { Expression::borrow(expr_ptr) })
            };
            measures.push((kind, expr));
        }

        let col_ids = if column_ids_len == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(column_ids, column_ids_len) }
        };

        // An unconverted predicate must leave the original GET untouched.
        let mut candidate = bind.clone();
        let predicates = if predicates_len == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(predicates, predicates_len) }
        };
        let rows = (offset != 0 || limit != u64::MAX).then_some(offset..limit);
        if !pushdown_grouped_aggregates(
            &mut candidate,
            &key_exprs,
            &measures,
            table_filters,
            col_ids,
            predicates
                .iter()
                .map(|&expr| unsafe { Expression::borrow(expr) }),
            rows,
            (!having.is_null()).then(|| unsafe { Expression::borrow(having) }),
        )? {
            return Ok(false);
        }
        *bind = candidate;
        Ok(true)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_function_pushdown_expression(
    expr: cpp::duckdb_vx_expr,
) -> bool {
    can_push_expression(unsafe { Expression::borrow(expr) })
}

/// # Safety
/// The optimizer holds a live table scan bind throughout this call.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_vx_scan_rows(bind: *const c_void) -> bool {
    let Some(bind) = (unsafe { bind.cast::<BindState>().as_ref() }) else {
        return false;
    };
    bind.unnest.is_none() && !bind.has_reduction()
}

/// # Safety
/// DuckDB borrows a live scan binding.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_vx_exact_limit(bind: *const c_void) -> bool {
    let bind = unsafe { &*bind.cast::<BindState>() };
    bind.filters.advisory.is_empty() && bind.top_n.is_none()
}

/// # Safety
/// The optimizer owns the GET and borrows all expressions for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_vx_project(
    bind: *mut c_void,
    expressions: *const cpp::duckdb_vx_expr,
    count: usize,
    first: usize,
) -> bool {
    if !unsafe { duckdb_vx_scan_rows(bind) } {
        return false;
    }
    let bind = unsafe { bind.cast::<BindState>().as_mut() }.vortex_expect("null pointer");
    if first != bind.columns.len() {
        return false;
    }
    let mut outputs = Vec::with_capacity(count);
    for &expr in unsafe { std::slice::from_raw_parts(expressions, count) } {
        let expr = unsafe { Expression::borrow(expr) };
        let Ok(Some(value)) = crate::convert::try_from_bound_expression(expr, &bind.columns) else {
            return false;
        };
        let Ok(dtype) = value.return_dtype(&bind.dtype) else {
            return false;
        };
        // The decimal exporter recognizes ScanDAL's wide accumulator
        // carrier and exports its unscaled values as signed HUGEINT.
        let wide = crate::convert::wide_list_sum(&value)
            && expr.return_type().as_type_id() == cpp::DUCKDB_TYPE::DUCKDB_TYPE_HUGEINT;
        if (!wide && !crate::table_function::duckdb_type_matches(expr.return_type(), &dtype))
            || value.serialize_proto().is_err()
        {
            return false;
        }
        outputs.push(crate::projection::DuckdbField {
            name: format!("expr_{}", first + outputs.len()),
            logical_type: expr.return_type().to_owned(),
            dtype,
            projection_expr: Some(value),
        });
    }
    bind.columns.extend(outputs);
    true
}

/// # Safety
/// The optimizer exclusively owns the rewritten aggregate scan.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_vx_group_topn_key(
    bind: *mut c_void,
    slot: usize,
    descending: bool,
    nulls_first: bool,
    limit: u64,
    offset: u64,
    ordinal: usize,
) -> bool {
    let bind = unsafe { &mut *bind.cast::<BindState>() };
    if bind.aggregate_rows().is_some() || !bind.filters.advisory.is_empty() {
        return false;
    }
    let Some(expr) = bind.grouped_agg().and_then(|g| g.keys.get(slot)) else {
        return false;
    };
    let (Ok(bound), Ok(expr)) = (expr.bind(&bind.dtype), expr.serialize_proto()) else {
        return false;
    };
    if !(OrderKey {
        expr: bound,
        descending,
        nulls_first,
    })
    .supported()
    {
        return false;
    }
    if ordinal == 0 {
        bind.top_n = Some(Ranking {
            limit,
            offset,
            ..Default::default()
        });
    }
    let Some(top) = bind.top_n.as_mut() else {
        return false;
    };
    top.keys.push(SortKey {
        expr,
        descending,
        nulls_first,
    });
    true
}

/// Append a leading key. A short prefix retains the whole boundary bucket.
///
/// # Safety
/// The optimizer has exclusive access to the table scan bind.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_vx_topn_key(
    bind: *mut c_void,
    expression: cpp::duckdb_vx_expr,
    descending: bool,
    nulls_first: bool,
    limit: u64,
    offset: u64,
    ordinal: usize,
    count: usize,
) -> bool {
    let bind = unsafe { bind.cast::<BindState>().as_mut() }.vortex_expect("null pointer");
    if ordinal == 0 {
        bind.top_n = None;
    }
    let expression = unsafe { Expression::borrow(expression) };
    let Ok(Some(expr)) = crate::convert::try_from_bound_expression(expression, &bind.columns)
    else {
        return false;
    };
    let (Ok(bound), Ok(expr)) = (expr.bind(&bind.dtype), expr.serialize_proto()) else {
        return false;
    };
    if !crate::table_function::duckdb_type_matches(expression.return_type(), bound.dtype()) {
        return false;
    }
    if !(OrderKey {
        expr: bound,
        descending,
        nulls_first,
    })
    .supported()
    {
        return false;
    }
    let top = bind.top_n.get_or_insert_with(|| Ranking {
        limit,
        offset,
        ..Default::default()
    });
    top.keys.push(SortKey {
        expr,
        descending,
        nulls_first,
    });
    top.complete = top.keys.len() == count;
    true
}

fn report_cardinality(rows: Cardinality, stats: &mut cpp::duckdb_vx_node_statistics) {
    // A zero hint on a deferred root means unknown. Exact empty inputs stay precise.
    stats.has_estimated_cardinality = rows != Cardinality::Estimate(0);
    stats.estimated_cardinality = rows.rows();
    if let Cardinality::Exact(count) = rows {
        stats.has_max_cardinality = true;
        stats.max_cardinality = count;
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_function_serialize(
    bind: *const c_void,
    state_out: *mut *const u8,
    state_len_out: *mut usize,
    error_out: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_data {
    let bind = unsafe { bind.cast::<BindState>().as_ref() }.vortex_expect("null pointer");
    try_or_null(unsafe { &mut *error_out }, || {
        let state = Box::new(serialize(bind)?);
        unsafe {
            state_out.write(state.as_ptr());
            state_len_out.write(state.len());
        }
        Ok(Data::from(state).as_ptr())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_function_deserialize(
    bind: *mut c_void,
    state: *const u8,
    state_len: usize,
    types: *const cpp::duckdb_logical_type,
    types_len: usize,
    error_out: *mut cpp::duckdb_vx_error,
) -> bool {
    let bind = unsafe { bind.cast::<BindState>().as_mut() }.vortex_expect("null pointer");
    let state = unsafe { std::slice::from_raw_parts(state, state_len) };
    // Table scans infer projected types on replay. Their empty C++ vector
    // may have a null data pointer, which Rust slices cannot accept.
    let types = if types_len == 0 {
        &[][..]
    } else {
        unsafe { std::slice::from_raw_parts(types, types_len) }
    }
    .iter()
    .map(|ffi_type| unsafe { LogicalType::borrow(*ffi_type) })
    .collect::<Vec<_>>();
    try_or(unsafe { &mut *error_out }, || {
        deserialize(bind, state, &types)?;
        Ok(true)
    })
}

/// One read at most of a task on DuckDB's async pool.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_execute(reader: *mut c_void) {
    // SAFETY: ReaderTask transfers its unique pointer here instead of freeing it.
    unsafe { Box::from_raw(reader.cast::<Reader>()) }.execute()
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_reader_free(reader: *mut c_void) {
    drop(unsafe { Box::from_raw(reader.cast::<Reader>()) });
}

/// Reads `count` UTF-8 strings given as parallel pointer and length arrays.
///
/// # Safety
/// `ptrs` and `lens` must each hold `count` entries, each a valid string of that length.
unsafe fn utf8_strings(
    ptrs: *const *const c_char,
    lens: *const usize,
    count: usize,
) -> VortexResult<Vec<String>> {
    (0..count)
        .map(|idx| {
            let ptr = unsafe { *ptrs.add(idx) };
            let len = unsafe { *lens.add(idx) };
            let bytes = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) };
            str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|_| vortex_err!("invalid utf-8 table scan argument"))
        })
        .collect()
}

/// Bind resolved paths and positional and named arguments to this registration.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_bind(
    format: *const c_void,
    client_context: cpp::duckdb_client_context,
    paths: *const *const c_char,
    path_lens: *const usize,
    path_count: usize,
    args: *const *const c_char,
    arg_lens: *const usize,
    arg_count: usize,
    allow_statistics: bool,
    positioned: bool,
    result: cpp::duckdb_bind_result,
    error: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_data {
    // SAFETY: DuckDB retains its registration throughout this call.
    let format = unsafe { &*format.cast::<TableScan>() };
    let result = unsafe { BindResult::borrow_mut(result) };
    try_or_null(unsafe { &mut *error }, || {
        let paths = unsafe { utf8_strings(paths, path_lens, path_count) }?;
        let args = unsafe { utf8_strings(args, arg_lens, arg_count) }?;
        let bind = table_scan_bind(
            format,
            client_context,
            paths,
            args,
            allow_statistics,
            positioned,
            result,
        )?;
        Ok(Data::from(Box::new(bind)).as_ptr())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_bind_state(table: *mut c_void) -> *mut c_void {
    let table = unsafe { table.cast::<TableBindState>().as_mut() }.vortex_expect("null pointer");
    (&raw mut table.bind).cast()
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_bind_clone(
    table: *const c_void,
) -> cpp::duckdb_vx_data {
    let table = unsafe { table.cast::<TableBindState>().as_ref() }.vortex_expect("null pointer");
    Data::from(Box::new(table.clone())).as_ptr()
}

#[repr(C)]
#[derive(Default)]
pub struct DuckDbScanStats {
    pub distinct: u64,
    // Owned by the caller, released with duckdb_destroy_value.
    pub low: cpp::duckdb_value,
    pub high: cpp::duckdb_value,
    pub no_nulls: bool,
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_statistics(
    table: *const c_void,
    path: *const u64,
    depth: usize,
    bounds: bool,
) -> DuckDbScanStats {
    // SAFETY: the bound table is owned by DuckDB throughout this callback.
    let table = unsafe { &*table.cast::<TableBindState>() };
    let path = unsafe { std::slice::from_raw_parts(path, depth) };
    catch_unwind(AssertUnwindSafe(|| table.statistics(path, bounds)))
        .ok()
        .flatten()
        .unwrap_or_default()
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_cardinality(
    table: *const c_void,
    stats: *mut cpp::duckdb_vx_node_statistics,
) {
    // SAFETY: DuckDB borrows the bound table and supplies writable output.
    let table = unsafe { &*table.cast::<TableBindState>() };
    let stats = unsafe { &mut *stats };
    let rows = catch_unwind(AssertUnwindSafe(|| {
        cardinality(&table.bind, |field| table.column_facts(field))
    }));
    if let Ok(rows) = rows {
        report_cardinality(rows, stats);
        if let Some(limit) = table.max_rows() {
            stats.has_max_cardinality = true;
            stats.max_cardinality = limit;
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_init_global(
    table: *const c_void,
    input: *const cpp::duckdb_vx_tfunc_init_input,
    output_limit: u64,
    ordered: bool,
    error: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_data {
    let table = unsafe { table.cast::<TableBindState>().as_ref() }.vortex_expect("null pointer");
    let input = unsafe { TableInitInput::new(&*input) };
    try_or_null(unsafe { &mut *error }, || {
        let limit = (output_limit != u64::MAX).then_some(output_limit);
        let global = table_scan_init_global(table, &input, limit, ordered)?;
        Ok(Data::from(Box::new(global)).as_ptr())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_max_threads(global: *const c_void) -> cpp::idx_t {
    let global =
        unsafe { global.cast::<TableGlobalState>().as_ref() }.vortex_expect("null pointer");
    global.max_threads()
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_progress(global: *const c_void) -> f64 {
    let global =
        unsafe { global.cast::<TableGlobalState>().as_ref() }.vortex_expect("null pointer");
    global.progress()
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_metrics(
    global: *const c_void,
    map: cpp::duckdb_vx_string_map,
) {
    let global =
        unsafe { global.cast::<TableGlobalState>().as_ref() }.vortex_expect("null pointer");
    let map = unsafe { DuckdbStringMap::borrow_mut(map) };
    if let Some(stats) = global.stats() {
        for (key, value) in stats.metrics() {
            map.push(&key, &value.to_string());
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_files(table: *const c_void) -> u64 {
    unsafe { table.cast::<TableBindState>().as_ref() }
        .vortex_expect("null pointer")
        .file_count
}

/// # Safety
/// The local state owns the batch whose current slice DuckDB is consuming.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_sequence(
    local: *const c_void,
    file: *mut usize,
) -> u64 {
    let (sequence, index) = unsafe { &*local.cast::<TableLocalState>() }.partition();
    unsafe { file.write(index) };
    sequence
}

/// # Safety
/// DuckDB holds the binding throughout the partition lookup.
#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_vx_partition_key(
    bind: *const c_void,
    column: usize,
) -> bool {
    let state = unsafe { &*bind.cast::<BindState>() };
    (unsafe { duckdb_vx_scan_rows(bind) })
        && state.top_n.is_none()
        && state
            .columns
            .get(column)
            .is_some_and(|c| c.projection_expr.is_none())
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_init_local(
    global: *const c_void,
    error: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_data {
    let global =
        unsafe { global.cast::<TableGlobalState>().as_ref() }.vortex_expect("null pointer");
    try_or_null(unsafe { &mut *error }, || {
        Ok(Data::from(Box::new(table_scan_init_local(global))).as_ptr())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_scan_scan(
    global: *const c_void,
    local: *mut c_void,
    chunk: cpp::duckdb_data_chunk,
    interrupt: cpp::duckdb_vx_interrupt,
    error: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_scan_status {
    let global =
        unsafe { global.cast::<TableGlobalState>().as_ref() }.vortex_expect("null pointer");
    let local = unsafe { local.cast::<TableLocalState>().as_mut() }.vortex_expect("null pointer");
    let chunk = unsafe { DataChunk::borrow_mut(chunk) };
    // SAFETY: `interrupt` is borrowed from the calling DuckDB task for the duration of this call.
    let task = unsafe { DuckDbTask::from_raw(interrupt) };
    let waiting = match &task {
        Some(task) => Waiting::Park(task),
        None => Waiting::Block,
    };
    let error = unsafe { &mut *error };
    let status = try_or_else(
        error,
        cpp::duckdb_vx_scan_status::DUCKDB_VX_SCAN_FINISHED,
        || {
            let scan = table_scan_scan(global, local, chunk, waiting)?;
            Ok(match scan {
                ReaderScan::Finished => cpp::duckdb_vx_scan_status::DUCKDB_VX_SCAN_FINISHED,
                ReaderScan::HaveMoreOutput => {
                    cpp::duckdb_vx_scan_status::DUCKDB_VX_SCAN_HAVE_MORE_OUTPUT
                }
                ReaderScan::Blocked => cpp::duckdb_vx_scan_status::DUCKDB_VX_SCAN_PARKED,
            })
        },
    );
    if !error.is_null() {
        global.cancel();
    }
    status
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_take_init(
    workers: usize,
    error: *mut cpp::duckdb_vx_error,
) -> cpp::duckdb_vx_data {
    // SAFETY: the caller provides one writable error slot.
    try_or_null(unsafe { &mut *error }, || {
        let state = crate::table_scan::TakeState::new(workers);
        Ok(Data::from(Box::new(state)).as_ptr())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_table_take(
    table: *const c_void,
    context: cpp::duckdb_client_context,
    state: *mut c_void,
    fields: *const usize,
    nfields: usize,
    previous_id: u64,
    id: u64,
    ids: *const u64,
    count: usize,
    chunk: cpp::duckdb_data_chunk,
    keep: *mut u32,
    previous: usize,
    error: *mut cpp::duckdb_vx_error,
) -> usize {
    // SAFETY: DuckDB retains the shared state from take_init. The input
    // has count entries and the output map holds the previous input length.
    let (table, ids, chunk, keep, error) = unsafe {
        (
            &*table.cast::<TableBindState>(),
            if count == 0 {
                &[]
            } else {
                std::slice::from_raw_parts(ids, count)
            },
            (nfields != 0).then(|| DataChunk::borrow_mut(chunk)),
            if previous == 0 {
                &mut []
            } else {
                std::slice::from_raw_parts_mut(keep, previous)
            },
            &mut *error,
        )
    };
    try_or_else(error, 0, || {
        // SAFETY: local storage owns nfields projected column indices.
        let fields = if nfields == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(fields, nfields) }
        };
        table.take(
            context,
            unsafe { &*state.cast() },
            fields,
            (previous_id, id, ids),
            chunk,
            keep,
        )
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_position_expression(
    bind: *mut c_void,
    expr: cpp::duckdb_vx_expr,
) -> bool {
    // SAFETY: the optimizer lends this expression for this callback.
    let expr = unsafe { Expression::borrow(expr) };
    // An exact pushdown must cover the entire expression. A conjunction
    // can be partially useful only when DuckDB retains it.
    if matches!(
        expr.as_class(),
        Some(crate::duckdb::ExpressionClass::BoundConjunction(_))
    ) {
        return false;
    }
    // SAFETY: this is the mutable bind of the same logical GET.
    let bind = unsafe { &mut *bind.cast::<BindState>() };
    let Ok((ids, range)) = crate::convert::position_predicate(expr) else {
        return false;
    };
    let rows = match ids {
        Selection::IncludeByIndex(ids) => {
            let Ok(rows) = scandal::kernel::RowSet::from_indices(
                ids.as_slice()
                    .iter()
                    .copied()
                    .filter(|i| *i != u64::MAX)
                    .collect(),
            ) else {
                return false;
            };
            rows
        }
        _ => match range {
            Some(r) => scandal::kernel::RowSet::from_range(r),
            None => return false,
        },
    };
    bind.positions = Some(match bind.positions.take() {
        None => rows,
        Some(old) => old.intersect(&rows),
    });
    true
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_position_revision(
    context: cpp::duckdb_client_context,
    table: *const c_void,
    result: *mut c_void,
    assign: extern "C-unwind" fn(*mut c_void, *const u8, usize),
    error: *mut cpp::duckdb_vx_error,
) {
    // SAFETY: the bind owns the table and lends a writable error slot.
    let (table, error) = unsafe { (&*table.cast::<TableBindState>(), &mut *error) };
    try_or_else(error, (), || {
        let revision = table.position_revision(context)?;
        assign(result, revision.as_ptr(), revision.len());
        Ok(())
    });
}

#[unsafe(no_mangle)]
pub unsafe extern "C-unwind" fn duckdb_vx_unnest_pushdown(
    bind_data: *mut c_void,
    indices: *const usize,
    elem_types: *const cpp::duckdb_logical_type,
    len: usize,
) -> bool {
    if bind_data.is_null() || indices.is_null() || elem_types.is_null() || len == 0 {
        return false;
    }
    let bind = unsafe { &mut *bind_data.cast::<BindState>() };
    let indices = unsafe { std::slice::from_raw_parts(indices, len) };
    let types = unsafe { std::slice::from_raw_parts(elem_types, len) };
    if types.iter().any(|ty| ty.is_null()) {
        return false;
    }
    let types = types
        .iter()
        .map(|&ty| unsafe { LogicalType::borrow(ty) }.to_owned())
        .collect();
    pushdown_unnest(bind, indices, types)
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
    indices: *const usize,
    count: usize,
) {
    let Some(bind) = (unsafe { bind_data.cast::<BindState>().as_mut() }) else {
        return;
    };
    let indices = if count == 0 {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(indices, count) }
    };
    set_unnest_projected_subfields(bind, indices);
}
