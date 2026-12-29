//! Polars owns the Python Expr and consumes the Arrow C Data Interface.
use std::sync::{Arc, OnceLock};

use arrow::array::ArrayRef;
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow::ipc::reader::StreamReader;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use scandal::format::Options;
use scandal::session::ScanSessionExt;
use scandal_polars::{Batches, Host, Prepared, Table};
use vortex::VortexSessionDefault;
use vortex::array::memory::MemorySessionExt;
use vortex::buffer::BufferAllocatorRef;
use vortex_session::VortexSession;

mod allocator;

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

#[pyclass]
struct Stream(Batches);

#[pymethods]
impl Stream {
    #[getter]
    fn residual(&self) -> Vec<usize> {
        self.0.residual.clone()
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<Batch>> {
        py.detach(|| self.0.take_next())
            .map(|batch| batch.map(Batch))
            .map_err(error)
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

    fn scan(
        &self,
        py: Python<'_>,
        columns: Option<Vec<String>>,
        predicates: Vec<Option<String>>,
        prefix: Option<u64>,
        batch_size: Option<usize>,
    ) -> PyResult<Stream> {
        py.detach(move || self.0.scan(columns, &predicates, prefix, batch_size))
            .map(Stream)
            .map_err(error)
    }
}

#[pyfunction]
fn bind(
    py: Python<'_>,
    name: String,
    paths: Vec<String>,
    options: Options,
    workers: usize,
) -> PyResult<Binding> {
    let buffers = allocator::polars(py)?;
    py.detach(move || {
        let host = host(workers, buffers)?;
        host.open(&name, paths, options)
            .map(Arc::new)
            .map(Binding)
            .map_err(error)
    })
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(bind, module)?)?;
    Ok(())
}
