//! C layouts and fixed-width tags from scandal.h and scandal_table.h.
//! Read C boolean inputs as bytes so even ignored fields admit every bit pattern.
use crate::ffi::*;
pub type scandal_progress = i32;
pub type scandal_names = i32;
pub type scandal_null_handling = i32;
pub type scandal_emit_kind = i32;
pub type scandal_float_order = i32;
pub type scandal_wanted_kind = i32;
pub type scandal_argument = i32;
pub type scandal_question = i32;
pub const SCANDAL_ERROR: scandal_progress = -1;
pub const SCANDAL_DONE: scandal_progress = 0;
pub const SCANDAL_CONTINUE: scandal_progress = 1;
pub const SCANDAL_IDLE: scandal_progress = 2;
pub const SCANDAL_OUTPUT: scandal_progress = 3;
pub const SCANDAL_NAMES_EXACT: scandal_names = 0;
pub const SCANDAL_NAMES_ASCII_INSENSITIVE: scandal_names = 1;
pub const SCANDAL_DROP: scandal_null_handling = 0;
pub const SCANDAL_PRESERVE_NULLS: scandal_null_handling = 1;
pub const SCANDAL_PRESERVE_NULLS_AND_EMPTY: scandal_null_handling = 2;
pub const SCANDAL_PROJECT: scandal_emit_kind = 0;
pub const SCANDAL_AGGREGATE: scandal_emit_kind = 1;
pub const SCANDAL_UNNEST: scandal_emit_kind = 2;
pub const SCANDAL_ZIPPED_UNNEST: scandal_emit_kind = 3;
pub const SCANDAL_PROJECTED_UNNEST: scandal_emit_kind = 4;
pub const SCANDAL_FLOAT_ZEROS_EQUAL: scandal_float_order = 0;
pub const SCANDAL_FLOAT_TOTAL_ORDER: scandal_float_order = 1;
pub const SCANDAL_FLOAT_CANONICAL: scandal_float_order = 2;
pub const SCANDAL_ALL: scandal_wanted_kind = 0;
pub const SCANDAL_FIRST: scandal_wanted_kind = 1;
pub const SCANDAL_TOP_N: scandal_wanted_kind = 2;
pub const SCANDAL_CANDIDATES: scandal_wanted_kind = 3;
pub const SCANDAL_HAVING: scandal_wanted_kind = 4;
pub const SCANDAL_STRING: scandal_argument = 0;
pub const SCANDAL_INTEGER: scandal_argument = 1;
pub const SCANDAL_UNSIGNED: scandal_argument = 2;
pub const SCANDAL_READY: scandal_question = 0;
pub const SCANDAL_LIST: scandal_question = 1;
pub const SCANDAL_SIZES: scandal_question = 2;
pub const SCANDAL_WHOLE: scandal_question = 3;
pub const SCANDAL_READ: scandal_question = 4;
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_bytes {
    pub data: *const u8,
    pub len: usize,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_memory_usage {
    pub capacity: usize,
    pub drawn: usize,
    pub peak: usize,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_object {
    pub name: scandal_bytes,
    pub revision: scandal_bytes,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_span {
    pub object: u32,
    pub offset: u64,
    pub len: u32,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_link {
    pub latency_ns: u64,
    pub bytes_per_s: u64,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_resources {
    pub host: *const scandal_host,
    pub memory: *const scandal_memory,
    pub store: *const scandal_store,
    pub link: scandal_link,
    pub objects: *const scandal_object,
    pub objects_len: usize,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_file_column {
    pub name: scandal_bytes,
    pub values: *const scandal_bytes,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_numbered_object {
    pub number: u32,
    pub object: scandal_object,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_count {
    pub physical: u64,
    pub lower: u64,
    pub upper: u64,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_cardinality {
    pub known: bool,
    pub exact: bool,
    pub rows: u64,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_column_facts {
    pub nulls_known: bool,
    pub nulls: u64,
    pub min: *mut scandal_message,
    pub max: *mut scandal_message,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_agg_request {
    pub input: scandal_bytes,
    pub function: scandal_bytes,
    pub accept_reordered: u8,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_list_path {
    pub names: *const scandal_bytes,
    pub len: usize,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_unnest {
    pub list_path: *const scandal_bytes,
    pub list_path_len: usize,
    pub null_handling: scandal_null_handling,
    pub element_filter: scandal_bytes,
    pub post_filter: scandal_bytes,
    pub projection: scandal_bytes,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_zipped_unnest {
    pub first: scandal_unnest,
    pub zip_paths: *const scandal_list_path,
    pub zip_paths_len: usize,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_field_path {
    pub parts: *const *const scandal_bytes,
    pub len: usize,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_projected_unnest {
    pub lists: scandal_zipped_unnest,
    pub output_fields: *const scandal_field_path,
    pub output_fields_len: usize,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_emit {
    pub kind: scandal_emit_kind,
    pub projection: scandal_bytes,
    pub keys: *const scandal_bytes,
    pub keys_len: usize,
    pub measures: *const scandal_agg_request,
    pub measures_len: usize,
    pub unnest: *const scandal_unnest,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_sort_key {
    pub descending: bool,
    pub nulls_known: bool,
    pub nulls_first: bool,
    pub float_order: scandal_float_order,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_order_key {
    pub expr: scandal_bytes,
    pub descending: u8,
    pub nulls_first: u8,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_top_n {
    pub keys: *const scandal_order_key,
    pub keys_len: usize,
    pub float_order: scandal_float_order,
    pub limit: u64,
    pub offset: u64,
    pub complete: u8,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_wanted {
    pub kind: scandal_wanted_kind,
    pub first: u64,
    pub top_n: *const scandal_top_n,
    pub advice: *const scandal_bytes,
    pub advice_len: usize,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_range {
    pub start: u64,
    pub end: u64,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_rows {
    pub ranges: *const scandal_range,
    pub len: usize,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_query {
    pub rows: *const scandal_rows,
    pub filter: scandal_bytes,
    pub emit: scandal_emit,
    pub ordered: u8,
    pub wanted: scandal_wanted,
    pub dynamics: *const *const scandal_dynamic,
    pub dynamics_len: usize,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_measure_info {
    pub partial_dtype: *mut scandal_message,
    pub final_dtype: *mut scandal_message,
    pub permits_reordered: bool,
    pub floating_sum: bool,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_config {
    pub resources: scandal_resources,
    pub workers: usize,
    pub batch_rows: usize,
    pub reads: usize,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_metric {
    pub name: scandal_bytes,
    pub value: u64,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_batch_info {
    pub rows: u64,
    pub start: u64,
    pub sequence: u64,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_option_spec {
    pub name: scandal_bytes,
    pub kind: scandal_argument,
    pub required: bool,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_option {
    pub name: scandal_bytes,
    pub value: scandal_bytes,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_entry {
    pub path: scandal_bytes,
    pub size_known: u8,
    pub modified_known: u8,
    pub size: u64,
    pub modified_ms: i64,
    pub revision: scandal_bytes,
}
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct scandal_size {
    pub present: u8,
    pub size: u64,
}
