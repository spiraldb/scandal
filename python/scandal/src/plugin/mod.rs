//! Native LazyFrame resolution and Arrow stream readers.
mod abi;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow::array::{RecordBatch, RecordBatchReader, StructArray};
use arrow::datatypes::{Schema as Fields, SchemaRef};
use arrow::error::ArrowError;
use arrow::ffi::FFI_ArrowSchema as Schema;
use arrow::ffi_stream::FFI_ArrowArrayStream as Stream;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use scandal_polars::{Batches, Table};

use abi::{
    Begin, Bytes, Capabilities, Maybe, Owned, ReaderApi, Reply, Resolve, Resolved, ResolverApi,
    Result, Scan, Text, call, deserialize, name, release, retain, serialize, share,
};

const PACKAGE: &str = "scandal._native";

fn identity() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

struct Resolver {
    table: Arc<Table>,
    id: u64,
    estimate: bool,
}

#[repr(transparent)]
struct Handle(*const Resolver);

// The capsule owns one thread-safe Arc reference.
unsafe impl Send for Handle {}
impl Drop for Handle {
    fn drop(&mut self) {
        unsafe { release(self.0) };
    }
}

pub fn handle(py: Python<'_>, table: Arc<Table>, estimate: bool) -> PyResult<Bound<'_, PyCapsule>> {
    let resolver = Resolver {
        table,
        id: identity(),
        estimate,
    };
    PyCapsule::new_with_value(py, Handle(Arc::into_raw(Arc::new(resolver))), abi::HANDLE)
}

struct Builder {
    id: u64,
    table: Arc<Table>,
    schema: Fields,
    terms: Vec<Option<String>>,
    limit: Option<u64>,
}
struct Execution(Arc<Builder>);
struct Reader {
    execution: Arc<Execution>,
    cancelled: AtomicBool,
}

fn project(table: &Table, columns: &[String]) -> Result<Fields> {
    let indices = columns
        .iter()
        .map(|name| table.schema.index_of(name))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(table.schema.project(&indices)?)
}

unsafe extern "C" fn resolver_id(p: *const Resolver) -> u64 {
    unsafe { (*p).id }
}
unsafe extern "C" fn builder_id(p: *const Builder) -> u64 {
    unsafe { (*p).id }
}
unsafe extern "C" fn schema(p: *const Resolver) -> Reply<Schema> {
    call(|| Ok(Schema::try_from(&unsafe { &*p }.table.schema)?))
}

unsafe extern "C" fn resolve(p: *const Resolver, args: *const Resolve) -> Reply<Resolved> {
    call(|| {
        let resolver = unsafe { &*p };
        let args = unsafe { &*args };
        let table = Arc::clone(&resolver.table);
        let limit = args.limit.value().copied();
        let docs = args.filters.strings()?;
        let plan = table.resolve(&docs, limit);
        let mut columns = args.projection.value().map(|s| s.strings()).transpose()?;
        if plan.applied.len() == docs.len()
            && let (Some(names), Some(&keep)) = (&mut columns, args.filter_drop_columns_idx.value())
            && keep > 0
        {
            names.truncate(keep.try_into()?);
        }
        let schema = match &columns {
            Some(names) => project(&table, names)?,
            None => table.schema.clone(),
        };
        let row_estimate = plan.estimate.filter(|_| resolver.estimate);
        if args.verbose {
            eprintln!(
                "ScanDAL projection={columns:?} docs={docs:?} applied={:?} estimate={row_estimate:?} target={:?}",
                plan.applied,
                args.target_n_sources.value()
            );
        }
        let id = identity();
        let builder = Builder {
            id,
            table,
            schema,
            terms: plan.terms,
            limit,
        };
        let scan = Scan {
            schema: Schema::try_from(&builder.schema)?,
            sources: vec![Bytes::from("0")].into(),
            reader_package: PACKAGE.into(),
            reader: Arc::into_raw(Arc::new(builder)),
            applied_filters: plan.applied.into(),
            row_estimate: row_estimate.into(),
        };
        Ok(Resolved {
            scan: Maybe::Present(scan),
            version_key: Maybe::Present(id.to_string().into_bytes().into()),
        })
    })
}

unsafe extern "C" fn explain(_: *const Builder) -> Reply<Owned<Bytes>> {
    Reply::Success(vec![].into())
}
unsafe extern "C" fn capabilities(_: *const Builder) -> Reply<Capabilities> {
    Reply::Success(Capabilities {
        flags: 1,
        max_concurrent_scans: Maybe::Absent,
        preferred_remote_pre_init: Maybe::Absent,
    })
}
unsafe extern "C" fn scan_new(p: *const Builder) -> Reply<*const Execution> {
    call(|| Ok(Arc::into_raw(Arc::new(Execution(unsafe { share(p) })))))
}
unsafe extern "C" fn reader_new(p: *const Execution, source: Text) -> Reply<*const Reader> {
    call(|| {
        if source.text()? != "0" {
            return Err("invalid scan source".into());
        }
        Ok(Arc::into_raw(Arc::new(Reader {
            execution: unsafe { share(p) },
            cancelled: AtomicBool::new(false),
        })))
    })
}
unsafe extern "C" fn reader_schema(p: *const Reader) -> Reply<Schema> {
    call(|| Ok(Schema::try_from(&unsafe { &*p }.execution.0.schema)?))
}
unsafe extern "C" fn count(p: *const Reader) -> Reply<u64> {
    call(|| {
        let reader = unsafe { &*p };
        let plan = &reader.execution.0;
        let mut rows = 0;
        let mut batches = plan
            .table
            .scan(Some(vec![]), &plan.terms, plan.limit, None)?;
        while !reader.cancelled.load(Ordering::Acquire)
            && let Some(array) = batches.take_next()?
        {
            rows += array.len() as u64;
        }
        Ok(rows)
    })
}
unsafe extern "C" fn begin(p: *const Reader, args: *const Begin) -> Reply<Stream> {
    call(|| {
        let reader = unsafe { share(p) };
        if reader.cancelled.load(Ordering::Acquire) {
            return Err("scan cancelled".into());
        }
        let columns = unsafe { &*args }.columns.strings()?;
        let plan = &reader.execution.0;
        let schema = Arc::new(project(&plan.table, &columns)?);
        let batches = plan
            .table
            .scan(Some(columns), &plan.terms, plan.limit, None)?;
        Ok(Stream::new(Box::new(Output {
            reader,
            schema,
            batches,
        })))
    })
}
unsafe extern "C" fn cancel(p: *const Reader) {
    unsafe { &*p }.cancelled.store(true, Ordering::Release);
}
unsafe extern "C" fn take_error(_: *const Reader) -> Reply<()> {
    Reply::Success(())
}

struct Output {
    reader: Arc<Reader>,
    schema: SchemaRef,
    batches: Batches,
}
impl RecordBatchReader for Output {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
impl Iterator for Output {
    type Item = std::result::Result<RecordBatch, ArrowError>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.reader.cancelled.load(Ordering::Acquire) {
            return None;
        }
        catch_unwind(AssertUnwindSafe(|| {
            self.batches
                .take_next()
                .map_err(|e| ArrowError::ComputeError(e.to_string()))
                .transpose()
                .map(|result| {
                    result.map(|array| RecordBatch::from(StructArray::from(array.to_data())))
                })
        }))
        .unwrap_or_else(|_| {
            Some(Err(ArrowError::ComputeError(
                "ScanDAL export panicked".into(),
            )))
        })
    }
}

#[pyfunction]
fn _capsule<'py>(py: Python<'py>, id: &str) -> PyResult<Bound<'py, PyCapsule>> {
    if id.as_bytes() == abi::RESOLVER.to_bytes() {
        PyCapsule::new_with_value(
            py,
            ResolverApi {
                resolver_deserialize: deserialize,
                resolver_serialize: serialize,
                resolver_clone: retain,
                resolver_release: release,
                resolver_name: name,
                resolver_fingerprint: resolver_id,
                resolver_schema: schema,
                resolver_resolve: resolve,
            },
            abi::RESOLVER,
        )
    } else if id.as_bytes() == abi::READER.to_bytes() {
        PyCapsule::new_with_value(
            py,
            ReaderApi {
                builder_deserialize: deserialize,
                builder_serialize: serialize,
                builder_clone: retain,
                builder_release: release,
                builder_name: name,
                builder_fingerprint: builder_id,
                builder_explain: explain,
                builder_capabilities: capabilities,
                scan_new,
                scan_release: release,
                reader_new,
                reader_release: release,
                reader_schema,
                reader_n_rows: count,
                reader_begin_read: begin,
                reader_cancel: cancel,
                reader_take_error: take_error,
            },
            abi::READER,
        )
    } else {
        Err(PyValueError::new_err("unknown ScanDAL contract"))
    }
}

pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add(
        "_polars_io_plugin_ids",
        (
            abi::RESOLVER.to_string_lossy(),
            abi::READER.to_string_lossy(),
        ),
    )?;
    module.add_function(wrap_pyfunction!(_capsule, module)?)
}
