//! Polars owns the Python Expr and consumes the Arrow C Data Interface.
use std::sync::{Arc, OnceLock};

use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::Schema;
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow::ffi_stream::FFI_ArrowArrayStream;
use arrow::ipc::reader::StreamReader;
use arrow::record_batch::{RecordBatch, RecordBatchIterator};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use scandal::condition::join::JoinFilter;
use scandal::format::Options;
use scandal::session::ScanSessionExt;
use scandal_polars::{
    Batches, Credentials, Host, Joins, Prepared, SchemaIssue, Settings, Storage, Table,
};
use vortex::VortexSessionDefault;
use vortex::array::memory::MemorySessionExt;
use vortex::buffer::BufferAllocatorRef;
use vortex_session::VortexSession;

mod allocator;

pyo3::import_exception!(polars.exceptions, ColumnNotFoundError);
pyo3::import_exception!(polars.exceptions, SchemaError);

fn scan_error(e: impl std::error::Error) -> PyErr {
    match e.source().and_then(|err| err.downcast_ref::<SchemaIssue>()) {
        Some(SchemaIssue::Missing(_)) => ColumnNotFoundError::new_err(e.to_string()),
        Some(_) => SchemaError::new_err(e.to_string()),
        None => error(e),
    }
}

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn error(e: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(e.to_string())
}

// Polars encodes a list literal as a one-column IPC stream.
fn decode_list(bytes: &[u8]) -> Option<Vec<ArrayRef>> {
    StreamReader::try_new(bytes, None)
        .ok()?
        .map(|result| {
            let batch = result.ok()?;
            let [array] = batch.columns() else {
                return None;
            };
            Some(Arc::clone(array))
        })
        .collect()
}

fn host(workers: usize, buffers: BufferAllocatorRef) -> PyResult<&'static Arc<Host>> {
    static POOL: OnceLock<Result<Arc<Host>, String>> = OnceLock::new();
    POOL.get_or_init(|| {
        let session = VortexSession::default()
            .with_scan_plugins()
            .with_allocator(buffers);
        vortex_file::register_default_encodings(&session);
        Host::new(session, workers, scandal_formats::defaults(), decode_list)
            .map_err(|e| e.to_string())
    })
    .as_ref()
    .map_err(error)
}

#[pyclass(frozen)]
struct Batch(ArrayRef);

#[pymethods]
impl Batch {
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_array__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<(Bound<'py, PyCapsule>, Bound<'py, PyCapsule>)> {
        if requested_schema.is_some() {
            return Err(PyValueError::new_err("schema conversion unsupported"));
        }
        let array = &self.0;
        let schema = FFI_ArrowSchema::try_from(array.data_type()).map_err(error)?;
        let data = FFI_ArrowArray::new(&array.to_data());
        Ok((
            PyCapsule::new_with_value(py, schema, c"arrow_schema")?,
            PyCapsule::new_with_value(py, data, c"arrow_array")?,
        ))
    }
}

/// A Polars batch can span several independently decoded Arrow chunks.
#[pyclass(frozen)]
struct Chunks(Vec<ArrayRef>);

#[pymethods]
impl Chunks {
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        if requested_schema.is_some() {
            return Err(PyValueError::new_err("schema conversion unsupported"));
        }
        // Let the Arrow reader construct each record as Polars pulls it.
        let schema = Schema::new(self.0[0].as_struct().fields().clone());
        let batches = self
            .0
            .clone()
            .into_iter()
            .map(|a| Ok(RecordBatch::from(a.as_struct())));
        let reader = RecordBatchIterator::new(batches, Arc::new(schema));
        let stream = FFI_ArrowArrayStream::new(Box::new(reader));
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }
}

#[pyclass]
struct Stream(Batches);

#[pymethods]
impl Stream {
    fn validate(&mut self, py: Python<'_>) -> PyResult<()> {
        py.detach(move || self.0.validate()).map_err(error)
    }

    #[getter]
    fn residual(&self) -> Vec<usize> {
        self.0.residual.clone()
    }

    #[getter]
    fn mask(&self) -> Option<&str> {
        self.0.mask.as_deref()
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<Batch>> {
        py.detach(|| self.0.take_next())
            .map(|batch| batch.map(Batch))
            .map_err(scan_error)
    }

    /// Drain several fragments without reacquiring the GIL or asking the
    /// host to consume each one first.
    fn next_batch(&mut self, py: Python<'_>, rows: usize) -> PyResult<Option<Chunks>> {
        let arrays = py.detach(|| self.0.take_group(rows)).map_err(scan_error)?;
        Ok((!arrays.is_empty()).then_some(Chunks(arrays)))
    }

    fn stats(&self) -> (u64, u64, u64, u64, u64) {
        let stats = self.0.stats();
        (
            stats.reads,
            stats.bytes_read,
            stats.rows_delivered,
            stats.values_tested,
            stats.decode_ns,
        )
    }
}

#[pyclass(frozen, from_py_object, weakref)]
#[derive(Clone, Default)]
struct Keys(JoinFilter);

#[pymethods]
impl Keys {
    #[new]
    fn new() -> Self {
        Self::default()
    }
}

type Links = Vec<(String, Keys)>;

#[pyclass(frozen)]
struct Binding(Arc<Table>);

#[pyclass]
struct Pushdown(Option<Prepared>);

#[pymethods]
impl Pushdown {
    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        let plan = self
            .0
            .as_ref()
            .ok_or_else(|| error("scan already started"))?;
        let schema = FFI_ArrowSchema::try_from(&plan.schema).map_err(error)?;
        PyCapsule::new_with_value(py, schema, c"arrow_schema")
    }

    #[pyo3(signature = (advice=None))]
    fn start(&mut self, py: Python<'_>, advice: Option<Vec<Option<String>>>) -> PyResult<Stream> {
        let mut plan = self.0.take().ok_or_else(|| error("scan already started"))?;
        py.detach(move || {
            if let Some(terms) = advice {
                plan.advise(&terms);
            }
            plan.start()
        })
        .map(Stream)
        .map_err(error)
    }
}

#[pymethods]
impl Binding {
    fn validate(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(move || self.0.validate()).map_err(error)
    }

    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        let schema = FFI_ArrowSchema::try_from(&self.0.schema).map_err(error)?;
        PyCapsule::new_with_value(py, schema, c"arrow_schema")
    }

    #[getter]
    fn sorted(&self) -> Option<(String, bool, bool)> {
        self.0.sorted()
    }

    fn prepare(&self, request: &str) -> Option<Pushdown> {
        self.0.prepare(request).map(|plan| Pushdown(Some(plan)))
    }

    #[pyo3(signature = (columns, predicates, prefix, batch_size, joins=None, unused=None))]
    fn scan(
        slf: PyRef<'_, Self>,
        columns: Option<Vec<String>>,
        predicates: Vec<Option<String>>,
        prefix: Option<u64>,
        batch_size: Option<usize>,
        joins: Option<(Links, Links)>,
        unused: Option<Vec<String>>,
    ) -> PyResult<Stream> {
        let links = |v: Links| v.into_iter().map(|(field, keys)| (field, keys.0)).collect();
        let (probes, builds) = joins.unwrap_or_default();
        let joins = Joins {
            probes: links(probes),
            builds: links(builds),
        };
        let table = &slf.0;
        slf.py()
            .detach(move || {
                table.scan_with_joins(
                    columns,
                    &predicates,
                    prefix,
                    batch_size,
                    joins,
                    unused.as_deref().unwrap_or_default(),
                )
            })
            .map(Stream)
            .map_err(error)
    }
}

#[pyclass(frozen)]
struct Namespace(Arc<Storage>);

#[pyfunction]
fn expand(
    py: Python<'_>,
    paths: Vec<String>,
    settings: Settings,
    glob: bool,
    workers: usize,
    provider: Option<Py<PyAny>>,
) -> PyResult<(Namespace, Vec<String>)> {
    let buffers = allocator::polars(py)?;
    let get = provider.map(|callback| {
        Arc::new(move || Python::attach(|py| callback.call0(py).ok()?.extract(py).ok()))
            as Credentials
    });
    py.detach(move || {
        let (storage, paths) = host(workers, buffers)?
            .expand(paths, settings, get, glob)
            .map_err(error)?;
        Ok((Namespace(Arc::new(storage)), paths))
    })
}

#[pyfunction]
#[pyo3(signature=(name,paths,options,workers,storage=None,constants=None))]
fn bind(
    py: Python<'_>,
    name: String,
    paths: Vec<String>,
    options: Options,
    workers: usize,
    storage: Option<&Namespace>,
    constants: Option<&[u8]>,
) -> PyResult<Option<Binding>> {
    let buffers = allocator::polars(py)?;
    let storage = storage.map(|s| Arc::clone(&s.0)).unwrap_or_default();
    py.detach(move || {
        let host = host(workers, buffers)?;
        let constants = constants
            .map(|bytes| {
                let reader = StreamReader::try_new(bytes, None)?;
                let schema = reader.schema();
                let batches = reader.collect::<Result<Vec<_>, _>>()?;
                arrow::compute::concat_batches(&schema, &batches)
            })
            .transpose()
            .map_err(error)?;
        host.open(&name, paths, options, storage, constants)
            .map(|table| table.map(|t| Binding(Arc::new(t))))
            .map_err(error)
    })
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Keys>()?;
    module.add_function(wrap_pyfunction!(expand, module)?)?;
    module.add_function(wrap_pyfunction!(bind, module)?)?;
    Ok(())
}
