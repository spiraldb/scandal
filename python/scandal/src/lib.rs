//! Polars owns the Python Expr and consumes the Arrow C Data Interface.
use std::sync::{Arc, OnceLock};

use arrow::array::ArrayRef;
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use scandal::session::ScanSessionExt;
use scandal_next::format::Options;
use scandal_next_polars::{Batches, Host, Table};
use vortex::VortexSessionDefault;
use vortex_session::VortexSession;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn error(e: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(e.to_string())
}

fn host(workers: usize) -> PyResult<&'static Arc<Host>> {
    static POOL: OnceLock<Result<Arc<Host>, String>> = OnceLock::new();
    POOL.get_or_init(|| {
        let session = VortexSession::default().with_scan_plugins();
        vortex_file::register_default_encodings(&session);
        Host::new(session, workers).map_err(|e| e.to_string())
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
    fn pushed(&self) -> bool {
        self.0.pushed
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
struct Binding(Table);

#[pymethods]
impl Binding {
    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        let schema = FFI_ArrowSchema::try_from(&self.0.schema).map_err(error)?;
        PyCapsule::new_with_value(py, schema, c"arrow_schema")
    }

    fn scan(
        &self,
        py: Python<'_>,
        columns: Option<Vec<String>>,
        predicate: Option<String>,
        prefix: Option<u64>,
        batch_size: Option<usize>,
    ) -> PyResult<Stream> {
        py.detach(move || {
            self.0
                .scan(columns, predicate.as_deref(), prefix, batch_size)
        })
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
    py.detach(move || {
        let host = host(workers)?;
        let formats = scandal_next_formats::defaults();
        let source = formats
            .functions()
            .map_err(error)?
            .into_iter()
            .find(|(key, _)| key == &format!("next_{name}"))
            .ok_or_else(|| PyValueError::new_err(format!("unregistered format {name}")))?;
        host.open(&formats, source.1, paths, options)
            .map(Binding)
            .map_err(error)
    })
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(bind, module)?)?;
    Ok(())
}
