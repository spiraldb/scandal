//! Polars I/O v1. Only the capsule handshake and the two C contracts cross
//! this boundary. Arrow owns its schema and stream release callbacks.
use std::ffi::{CStr, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use super::{Builder, Execution, Reader, Resolver, Schema, Stream};

pub const RESOLVER: &CStr = c"polars.io_plugin.lazyframe_resolver.v1";
pub const HANDLE: &CStr = c"polars.io_plugin.lazyframe_resolver.v1.handle";
pub const READER: &CStr = c"polars.io_plugin.file_reader.v1";

#[repr(C)]
pub struct Slice<T>(*const T, usize);
pub type Text = Slice<u8>;

impl<T> Slice<T> {
    // All Slice values are borrowed within one callback, including nested strings.
    pub fn get(&self) -> &[T] {
        if self.1 == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(self.0, self.1) }
        }
    }
}

impl Text {
    pub fn text(&self) -> Result<&str> {
        Ok(std::str::from_utf8(self.get())?)
    }
}

impl Slice<Text> {
    pub fn strings(&self) -> Result<Vec<String>> {
        self.get()
            .iter()
            .map(|s| Ok(s.text()?.to_owned()))
            .collect()
    }
}

#[repr(C)]
pub struct Owned<T>(
    *const T,
    usize,
    *mut c_void,
    Option<unsafe extern "C" fn(*mut c_void)>,
);
pub type Bytes = Owned<u8>;

unsafe extern "C" fn free<T>(p: *mut c_void) {
    drop(unsafe { Box::from_raw(p.cast::<Vec<T>>()) });
}

impl<T> From<Vec<T>> for Owned<T> {
    fn from(values: Vec<T>) -> Self {
        let owner = Box::new(values);
        Self(
            owner.as_ptr(),
            owner.len(),
            Box::into_raw(owner).cast(),
            Some(free::<T>),
        )
    }
}

impl From<&str> for Bytes {
    fn from(value: &str) -> Self {
        value.as_bytes().to_vec().into()
    }
}

impl<T> Drop for Owned<T> {
    fn drop(&mut self) {
        if let Some(release) = self.3.take() {
            unsafe { release(self.2) }
        }
    }
}

#[repr(C, u8)]
pub enum Maybe<T> {
    Absent,
    Present(T),
}

impl<T> Maybe<T> {
    pub fn value(&self) -> Option<&T> {
        match self {
            Self::Absent => None,
            Self::Present(value) => Some(value),
        }
    }
}

impl<T> From<Option<T>> for Maybe<T> {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Absent, Self::Present)
    }
}

#[repr(C)]
pub struct Failure(u32, Bytes);

#[repr(C, u8)]
pub enum Reply<T> {
    Success(T),
    Error(Failure),
}
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub fn call<T>(f: impl FnOnce() -> Result<T>) -> Reply<T> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(value)) => Reply::Success(value),
        Ok(Err(err)) => Reply::Error(Failure(17, err.to_string().into_bytes().into())),
        Err(_) => Reply::Error(Failure(4, "ScanDAL callback panicked".into())),
    }
}

// A handle owns one Arc reference. Receiving a pointer only borrows it,
// except for release, which consumes exactly that reference.
pub unsafe extern "C" fn retain<T>(p: *const T) -> *const T {
    unsafe { Arc::increment_strong_count(p) };
    p
}

pub unsafe extern "C" fn release<T>(p: *const T) {
    let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
        Arc::decrement_strong_count(p)
    }));
}

pub unsafe fn share<T>(p: *const T) -> Arc<T> {
    unsafe { Arc::from_raw(retain(p)) }
}

pub unsafe extern "C" fn deserialize<T>(_: Slice<u8>) -> Reply<*const T> {
    Reply::Error(Failure(3, "Requires the bound ScanDAL session".into()))
}

pub unsafe extern "C" fn serialize<T>(_: *const T) -> Reply<Bytes> {
    Reply::Error(Failure(3, "Requires the bound ScanDAL session".into()))
}

pub unsafe extern "C" fn name<T>(_: *const T) -> Bytes {
    "ScanDAL".into()
}

#[repr(C)]
pub struct Resolve {
    pub projection: Maybe<Slice<Text>>,
    pub limit: Maybe<u64>,
    pub filters: Slice<Text>,
    pub filter_columns: Slice<Text>,
    pub filter_drop_columns_idx: Maybe<u64>,
    pub existing_version_key: Maybe<Text>,
    pub target_n_sources: Maybe<u64>,
    pub verbose: bool,
}

#[repr(C)]
pub struct Scan {
    pub schema: Schema,
    pub sources: Owned<Bytes>,
    pub reader_package: Bytes,
    pub reader: *const Builder,
    pub applied_filters: Owned<u64>,
    pub row_estimate: Maybe<u64>,
}

#[repr(C)]
pub struct Resolved {
    pub scan: Maybe<Scan>,
    pub version_key: Maybe<Bytes>,
}

type Read<T, V> = unsafe extern "C" fn(*const T) -> V;
type Load<T> = unsafe extern "C" fn(Slice<u8>) -> Reply<*const T>;

#[repr(C)]
pub struct ResolverApi {
    pub resolver_deserialize: Load<Resolver>,
    pub resolver_serialize: Read<Resolver, Reply<Bytes>>,
    pub resolver_clone: Read<Resolver, *const Resolver>,
    pub resolver_release: Read<Resolver, ()>,
    pub resolver_name: Read<Resolver, Bytes>,
    pub resolver_fingerprint: Read<Resolver, u64>,
    pub resolver_schema: Read<Resolver, Reply<Schema>>,
    pub resolver_resolve: unsafe extern "C" fn(*const Resolver, *const Resolve) -> Reply<Resolved>,
}

#[repr(C)]
pub struct Capabilities {
    pub flags: u32,
    pub max_concurrent_scans: Maybe<u64>,
    pub preferred_remote_pre_init: Maybe<u64>,
}

#[repr(C)]
pub struct Begin {
    pub columns: Slice<Text>,
    pub verbose: bool,
}

#[repr(C)]
pub struct ReaderApi {
    pub builder_deserialize: Load<Builder>,
    pub builder_serialize: Read<Builder, Reply<Bytes>>,
    pub builder_clone: Read<Builder, *const Builder>,
    pub builder_release: Read<Builder, ()>,
    pub builder_name: Read<Builder, Bytes>,
    pub builder_fingerprint: Read<Builder, u64>,
    pub builder_explain: Read<Builder, Reply<Owned<Bytes>>>,
    pub builder_capabilities: Read<Builder, Reply<Capabilities>>,
    pub scan_new: Read<Builder, Reply<*const Execution>>,
    pub scan_release: Read<Execution, ()>,
    pub reader_new: unsafe extern "C" fn(*const Execution, Text) -> Reply<*const Reader>,
    pub reader_release: Read<Reader, ()>,
    pub reader_schema: Read<Reader, Reply<Schema>>,
    pub reader_n_rows: Read<Reader, Reply<u64>>,
    pub reader_begin_read: unsafe extern "C" fn(*const Reader, *const Begin) -> Reply<Stream>,
    pub reader_cancel: Read<Reader, ()>,
    pub reader_take_error: Read<Reader, Reply<()>>,
}
