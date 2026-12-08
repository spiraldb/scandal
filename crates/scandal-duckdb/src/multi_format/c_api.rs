//! Minimal, panic-safe Rust bridge to DuckDB's C API table function registration.
//!
//! Reuses `vortex-duckdb`'s linked `libduckdb` and handle types (`ConnectionRef`, `DataChunk`,
//! `DataChunkRef`, `LogicalType`, `LogicalTypeRef`, `Value`) without requiring the external
//! `duckdb` crate.

use std::any::Any;
use std::ffi::{CString, c_char, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};

use vortex_duckdb::duckdb::{
    ConnectionRef, DataChunk, DataChunkRef, ExtractedValue, LogicalType, LogicalTypeRef, Value,
};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

type DuckDbTableFunction = *mut c_void;
type DuckDbBindInfo = *mut c_void;
type DuckDbInitInfo = *mut c_void;
type DuckDbFunctionInfo = *mut c_void;
type DuckDbDataChunk = *mut c_void;
type DuckDbLogicalType = *mut c_void;
type DuckDbValue = *mut c_void;
type DuckDbConnection = *mut c_void;

type DeleteCallback = unsafe extern "C" fn(*mut c_void);
type BindCallback = unsafe extern "C" fn(DuckDbBindInfo);
type InitCallback = unsafe extern "C" fn(DuckDbInitInfo);
type TableFunctionCallback = unsafe extern "C" fn(DuckDbFunctionInfo, DuckDbDataChunk);

#[repr(u32)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum DuckDbState {
    Success = 0,
    #[allow(dead_code)]
    Error = 1,
}

unsafe extern "C" {
    fn duckdb_create_table_function() -> DuckDbTableFunction;
    fn duckdb_destroy_table_function(table_function: *mut DuckDbTableFunction);
    fn duckdb_table_function_set_name(table_function: DuckDbTableFunction, name: *const c_char);
    fn duckdb_table_function_add_parameter(
        table_function: DuckDbTableFunction,
        logical_type: DuckDbLogicalType,
    );
    fn duckdb_table_function_add_named_parameter(
        table_function: DuckDbTableFunction,
        name: *const c_char,
        logical_type: DuckDbLogicalType,
    );
    fn duckdb_table_function_set_bind(table_function: DuckDbTableFunction, bind: BindCallback);
    fn duckdb_table_function_set_init(table_function: DuckDbTableFunction, init: InitCallback);
    fn duckdb_table_function_set_local_init(
        table_function: DuckDbTableFunction,
        local_init: InitCallback,
    );
    fn duckdb_table_function_set_function(
        table_function: DuckDbTableFunction,
        function: TableFunctionCallback,
    );
    fn duckdb_table_function_supports_projection_pushdown(
        table_function: DuckDbTableFunction,
        pushdown: bool,
    );
    fn duckdb_register_table_function(
        con: DuckDbConnection,
        function: DuckDbTableFunction,
    ) -> DuckDbState;

    fn duckdb_bind_add_result_column(
        info: DuckDbBindInfo,
        name: *const c_char,
        logical_type: DuckDbLogicalType,
    );
    fn duckdb_bind_get_parameter(info: DuckDbBindInfo, index: u64) -> DuckDbValue;
    fn duckdb_bind_get_named_parameter(info: DuckDbBindInfo, name: *const c_char) -> DuckDbValue;
    fn duckdb_bind_set_bind_data(
        info: DuckDbBindInfo,
        bind_data: *mut c_void,
        destroy: Option<DeleteCallback>,
    );
    fn duckdb_bind_set_cardinality(info: DuckDbBindInfo, cardinality: u64, is_exact: bool);
    fn duckdb_bind_set_error(info: DuckDbBindInfo, error: *const c_char);

    fn duckdb_init_get_bind_data(info: DuckDbInitInfo) -> *mut c_void;
    fn duckdb_init_set_init_data(
        info: DuckDbInitInfo,
        init_data: *mut c_void,
        destroy: Option<DeleteCallback>,
    );
    fn duckdb_init_get_column_count(info: DuckDbInitInfo) -> u64;
    fn duckdb_init_get_column_index(info: DuckDbInitInfo, column_index: u64) -> u64;
    fn duckdb_init_set_max_threads(info: DuckDbInitInfo, max_threads: u64);
    fn duckdb_init_set_error(info: DuckDbInitInfo, error: *const c_char);

    fn duckdb_function_get_init_data(info: DuckDbFunctionInfo) -> *mut c_void;
    fn duckdb_function_get_local_init_data(info: DuckDbFunctionInfo) -> *mut c_void;
    fn duckdb_function_set_error(info: DuckDbFunctionInfo, error: *const c_char);
}

/// Trait implemented by concrete DuckDB table functions registered via [`register_table_function`].
pub(crate) trait TableFunction: 'static {
    type BindData: Send + Sync + 'static;
    type InitData: Send + Sync + 'static;
    type LocalInitData: 'static;

    fn parameters() -> VortexResult<Vec<LogicalType>>;

    fn named_parameters() -> VortexResult<Vec<(&'static str, LogicalType)>>;

    fn bind(info: &BindInfo) -> VortexResult<Self::BindData>;

    fn init(info: &InitInfo, bind: &Self::BindData) -> VortexResult<Self::InitData>;

    fn local_init(info: &InitInfo, bind: &Self::BindData) -> VortexResult<Self::LocalInitData>;

    fn func(
        init: &Self::InitData,
        local: &mut Self::LocalInitData,
        output: &mut DataChunkRef,
    ) -> VortexResult<()>;
}

/// Safe wrapper around `duckdb_bind_info`.
pub(crate) struct BindInfo {
    raw: DuckDbBindInfo,
}

impl BindInfo {
    /// Registers an output column in DuckDB's bound table schema.
    pub(crate) fn add_result_column(
        &self,
        name: &str,
        logical_type: &LogicalTypeRef,
    ) -> VortexResult<()> {
        let c_name = to_cstring(name)?;
        // SAFETY: `self.raw` is a valid `duckdb_bind_info` during the bind callback, and
        // `logical_type.as_ptr()` is a live `duckdb_logical_type`.
        unsafe {
            duckdb_bind_add_result_column(self.raw, c_name.as_ptr(), logical_type.as_ptr().cast());
        }
        Ok(())
    }

    /// Reads a required positional `VARCHAR` parameter at `index`.
    pub(crate) fn parameter_string(&self, index: u64) -> VortexResult<String> {
        // SAFETY: `self.raw` is valid during bind; DuckDB returns a newly owned `duckdb_value`.
        let raw_val = unsafe { duckdb_bind_get_parameter(self.raw, index) };
        if raw_val.is_null() {
            vortex_bail!("missing positional parameter at index {index}");
        }
        // SAFETY: `raw_val` is non-null and owned by us; `Value::own` frees it via `duckdb_destroy_value`.
        let val = unsafe { Value::own(raw_val.cast()) };
        match val.extract() {
            ExtractedValue::Varchar(s) => Ok(s.as_str().to_owned()),
            other => vortex_bail!("expected VARCHAR parameter at index {index}, got {other:?}"),
        }
    }

    /// Reads an optional named `VARCHAR` parameter (`Ok(None)` when omitted or SQL `NULL`).
    pub(crate) fn named_parameter_string(&self, name: &str) -> VortexResult<Option<String>> {
        let c_name = to_cstring(name)?;
        // SAFETY: `self.raw` is valid during bind; DuckDB returns NULL if omitted or an owned `duckdb_value`.
        let raw_val = unsafe { duckdb_bind_get_named_parameter(self.raw, c_name.as_ptr()) };
        if raw_val.is_null() {
            return Ok(None);
        }
        // SAFETY: `raw_val` is non-null and owned by us.
        let val = unsafe { Value::own(raw_val.cast()) };
        match val.extract() {
            ExtractedValue::Null => Ok(None),
            ExtractedValue::Varchar(s) => Ok(Some(s.as_str().to_owned())),
            other => vortex_bail!("expected VARCHAR named parameter '{name}', got {other:?}"),
        }
    }

    pub(crate) fn named_parameter_u64(&self, name: &str) -> VortexResult<Option<u64>> {
        let c_name = to_cstring(name)?;
        // SAFETY: `self.raw` is valid during bind; DuckDB returns NULL if omitted or an owned `duckdb_value`.
        let raw_val = unsafe { duckdb_bind_get_named_parameter(self.raw, c_name.as_ptr()) };
        if raw_val.is_null() {
            return Ok(None);
        }
        // SAFETY: `raw_val` is non-null and owned by us.
        let val = unsafe { Value::own(raw_val.cast()) };
        match val.extract() {
            ExtractedValue::Null => Ok(None),
            ExtractedValue::UBigInt(v) => Ok(Some(v)),
            ExtractedValue::BigInt(v) if v >= 0 => Ok(Some(v as u64)),
            ExtractedValue::Integer(v) if v >= 0 => Ok(Some(v as u64)),
            other => vortex_bail!("expected UBIGINT named parameter '{name}', got {other:?}"),
        }
    }

    /// Supplies DuckDB's optimizer with the row cardinality estimate.
    pub(crate) fn set_cardinality(&self, cardinality: u64, is_exact: bool) {
        // SAFETY: `self.raw` is valid during bind.
        unsafe { duckdb_bind_set_cardinality(self.raw, cardinality, is_exact) };
    }
}

/// Safe wrapper around `duckdb_init_info` (used for both global `init` and thread-local `local_init`).
pub(crate) struct InitInfo {
    raw: DuckDbInitInfo,
}

impl InitInfo {
    /// Returns the projected column indices requested by DuckDB's planner.
    pub(crate) fn column_indices(&self) -> Vec<u64> {
        // SAFETY: `self.raw` is valid during init and projection pushdown is enabled.
        let count = unsafe { duckdb_init_get_column_count(self.raw) };
        let cap = usize::try_from(count).unwrap_or(0);
        let mut out = Vec::with_capacity(cap);
        for i in 0..count {
            // SAFETY: `i < count` is within bounds for `duckdb_init_get_column_index`.
            out.push(unsafe { duckdb_init_get_column_index(self.raw, i) });
        }
        out
    }

    /// Sets the maximum number of parallel DuckDB worker threads for this scan.
    pub(crate) fn set_max_threads(&self, max_threads: u64) {
        // SAFETY: `self.raw` is valid during global init.
        unsafe { duckdb_init_set_max_threads(self.raw, max_threads) };
    }
}

/// Registers a [`TableFunction`] implementation under `name` on `conn`.
pub(crate) fn register_table_function<F: TableFunction>(
    conn: &ConnectionRef,
    name: &str,
) -> VortexResult<()> {
    let c_name = to_cstring(name)?;
    let params = F::parameters()?;
    let named_params = F::named_parameters()?;

    // SAFETY: `duckdb_create_table_function` returns an owned handle destroyed below.
    let raw_tf = unsafe { duckdb_create_table_function() };
    if raw_tf.is_null() {
        vortex_bail!("duckdb_create_table_function returned NULL");
    }

    // RAII guard ensures `duckdb_destroy_table_function` runs even on early error return.
    struct TfGuard(DuckDbTableFunction);
    impl Drop for TfGuard {
        fn drop(&mut self) {
            // SAFETY: `self.0` was created by `duckdb_create_table_function`.
            unsafe { duckdb_destroy_table_function(&raw mut self.0) };
        }
    }
    let guard = TfGuard(raw_tf);
    let tf = guard.0;

    // SAFETY: `tf` is valid and all callbacks match DuckDB's C ABI signatures.
    unsafe {
        duckdb_table_function_set_name(tf, c_name.as_ptr());
        for lt in &params {
            duckdb_table_function_add_parameter(tf, lt.as_ptr().cast());
        }
        for (param_name, lt) in &named_params {
            let c_param = to_cstring(param_name)?;
            duckdb_table_function_add_named_parameter(tf, c_param.as_ptr(), lt.as_ptr().cast());
        }
        duckdb_table_function_supports_projection_pushdown(tf, true);
        duckdb_table_function_set_bind(tf, bind_trampoline::<F>);
        duckdb_table_function_set_init(tf, init_trampoline::<F>);
        duckdb_table_function_set_local_init(tf, local_init_trampoline::<F>);
        duckdb_table_function_set_function(tf, func_trampoline::<F>);

        let state = duckdb_register_table_function(conn.as_ptr().cast(), tf);
        if state != DuckDbState::Success {
            vortex_bail!("failed to register DuckDB table function '{name}'");
        }
    }
    Ok(())
}

unsafe extern "C" fn drop_boxed<T>(ptr: *mut c_void) {
    if !ptr.is_null() {
        // SAFETY: `ptr` was created with `Box::into_raw(Box::new(value))` for the exact type `T`.
        drop(unsafe { Box::from_raw(ptr.cast::<T>()) });
    }
}

unsafe extern "C" fn bind_trampoline<F: TableFunction>(raw: DuckDbBindInfo) {
    let res = catch_unwind(AssertUnwindSafe(|| {
        let info = BindInfo { raw };
        F::bind(&info)
    }));
    match res {
        Ok(Ok(data)) => {
            let boxed = Box::into_raw(Box::new(data)).cast::<c_void>();
            // SAFETY: DuckDB takes ownership of `boxed` and frees it via `drop_boxed::<F::BindData>`.
            unsafe { duckdb_bind_set_bind_data(raw, boxed, Some(drop_boxed::<F::BindData>)) };
        }
        Ok(Err(err)) => set_bind_error(raw, &err.to_string()),
        Err(payload) => set_bind_error(raw, &panic_message(payload)),
    }
}

unsafe extern "C" fn init_trampoline<F: TableFunction>(raw: DuckDbInitInfo) {
    let res = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: DuckDB guarantees `bind_data` was set by `bind_trampoline::<F>` and lives across init.
        let bind_ptr = unsafe { duckdb_init_get_bind_data(raw) }.cast::<F::BindData>();
        if bind_ptr.is_null() {
            vortex_bail!("missing bind data during table function init");
        }
        // SAFETY: `bind_ptr` is non-null, initialized, and read-only during init.
        let bind = unsafe { &*bind_ptr };
        let info = InitInfo { raw };
        F::init(&info, bind)
    }));
    match res {
        Ok(Ok(data)) => {
            let boxed = Box::into_raw(Box::new(data)).cast::<c_void>();
            // SAFETY: DuckDB takes ownership of `boxed` and frees it via `drop_boxed::<F::InitData>`.
            unsafe { duckdb_init_set_init_data(raw, boxed, Some(drop_boxed::<F::InitData>)) };
        }
        Ok(Err(err)) => set_init_error(raw, &err.to_string()),
        Err(payload) => set_init_error(raw, &panic_message(payload)),
    }
}

unsafe extern "C" fn local_init_trampoline<F: TableFunction>(raw: DuckDbInitInfo) {
    let res = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: DuckDB guarantees `bind_data` was set by `bind_trampoline::<F>`.
        let bind_ptr = unsafe { duckdb_init_get_bind_data(raw) }.cast::<F::BindData>();
        if bind_ptr.is_null() {
            vortex_bail!("missing bind data during table function local_init");
        }
        // SAFETY: `bind_ptr` is non-null, initialized, and read-only during local_init.
        let bind = unsafe { &*bind_ptr };
        let info = InitInfo { raw };
        F::local_init(&info, bind)
    }));
    match res {
        Ok(Ok(data)) => {
            let boxed = Box::into_raw(Box::new(data)).cast::<c_void>();
            // SAFETY: DuckDB takes ownership of `boxed` and frees it via `drop_boxed::<F::LocalInitData>`.
            unsafe {
                duckdb_init_set_init_data(raw, boxed, Some(drop_boxed::<F::LocalInitData>));
            }
        }
        Ok(Err(err)) => set_init_error(raw, &err.to_string()),
        Err(payload) => set_init_error(raw, &panic_message(payload)),
    }
}

unsafe extern "C" fn func_trampoline<F: TableFunction>(
    raw: DuckDbFunctionInfo,
    chunk_ptr: DuckDbDataChunk,
) {
    let res = catch_unwind(AssertUnwindSafe(|| {
        if chunk_ptr.is_null() {
            vortex_bail!("null output DataChunk in table function");
        }
        // SAFETY: DuckDB guarantees `init_data` and `local_init_data` were installed by `init`/`local_init`.
        let init_ptr = unsafe { duckdb_function_get_init_data(raw) }.cast::<F::InitData>();
        let local_ptr =
            unsafe { duckdb_function_get_local_init_data(raw) }.cast::<F::LocalInitData>();
        if init_ptr.is_null() || local_ptr.is_null() {
            vortex_bail!("missing init/local_init state in table function");
        }
        // SAFETY: `init_ptr` is shared immutable across worker threads; `local_ptr` and `chunk_ptr`
        // are exclusively owned by this DuckDB worker thread for the duration of this call.
        let init = unsafe { &*init_ptr };
        let local = unsafe { &mut *local_ptr };
        let chunk = unsafe { DataChunk::borrow_mut(chunk_ptr.cast()) };
        F::func(init, local, chunk)
    }));
    match res {
        Ok(Ok(())) => {}
        Ok(Err(err)) => set_func_error(raw, &err.to_string()),
        Err(payload) => set_func_error(raw, &panic_message(payload)),
    }
}

fn to_cstring(s: &str) -> VortexResult<CString> {
    CString::new(s).map_err(|_| vortex_err!("string contains interior NUL byte: {s:?}"))
}

fn sanitize_error_cstring(msg: &str) -> CString {
    CString::new(msg).unwrap_or_else(|_| {
        let cleaned = msg.replace('\0', " ");
        CString::new(cleaned).unwrap_or_default()
    })
}

fn set_bind_error(raw: DuckDbBindInfo, msg: &str) {
    let c_msg = sanitize_error_cstring(msg);
    // SAFETY: `raw` is a valid `duckdb_bind_info` during the bind callback.
    unsafe { duckdb_bind_set_error(raw, c_msg.as_ptr()) };
}

fn set_init_error(raw: DuckDbInitInfo, msg: &str) {
    let c_msg = sanitize_error_cstring(msg);
    // SAFETY: `raw` is a valid `duckdb_init_info` during init/local_init callbacks.
    unsafe { duckdb_init_set_error(raw, c_msg.as_ptr()) };
}

fn set_func_error(raw: DuckDbFunctionInfo, msg: &str) {
    let c_msg = sanitize_error_cstring(msg);
    // SAFETY: `raw` is a valid `duckdb_function_info` during the scan callback.
    unsafe { duckdb_function_set_error(raw, c_msg.as_ptr()) };
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        format!("panic in scandal-duckdb table function: {s}")
    } else if let Some(s) = payload.downcast_ref::<String>() {
        format!("panic in scandal-duckdb table function: {s}")
    } else {
        "panic in scandal-duckdb table function".to_owned()
    }
}
