// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! [`TableFiles`]: a table-scan function's files, read through one [`FileFormat`].
//!
//! Binding opens only the first file, whose type becomes the table's. Each query then plans every
//! file as a lazy node of one `Plan::Concat`: a file whose metadata a scan already opened plans
//! from it; any other opens when a worker reaches it, and must have the table's type.

use std::fmt;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use scandal::format::FileFormat;
use scandal::format::FileOpenOptions;
use scandal::format::FileScanRequest;
use scandal::io::ObjectId;
use scandal::io::ObjectSpec;
use scandal::plan::AggRequest;
use scandal::plan::IoCx;
use scandal::plan::LazyNode;
use scandal::plan::Plan;
use scandal::plan::ScanQuery;
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;

use super::cache::MetadataCache;
use crate::file_plan::OpenedFile;
use crate::native_io::DuckDbIo;
use crate::scan_v3::is_remote_path;

/// A table's files, read through `format` and bound to the type of the first.
pub(crate) struct TableFiles {
    format: Arc<dyn FileFormat>,
    dtype: DType,
    first_file_rows: u64,
    opened: MetadataCache,
}

impl fmt::Debug for TableFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableFiles")
            .field("format", &self.format.name())
            .field("dtype", &self.dtype)
            .finish_non_exhaustive()
    }
}

impl TableFiles {
    /// Binds a table of files read through `format` to the type of the file at `first_path`,
    /// opening it through `io` unless an earlier scan did. `reader` names the format and its
    /// arguments, so files are cached per table format.
    pub(crate) fn bind(
        format: Arc<dyn FileFormat>,
        reader: Arc<str>,
        first_path: &str,
        io: &DuckDbIo,
    ) -> VortexResult<Self> {
        let opened = MetadataCache::new(reader);
        let first_path: Arc<str> = Arc::from(first_path);
        let metadata = match opened.get(&first_path) {
            Some(metadata) => metadata,
            None => {
                let version = MetadataCache::version(&first_path);
                // Registered for as long as the open reads: the handle maps the object to the file.
                let _object = io.register_object(file_spec(&first_path));
                let scheduler = Arc::clone(io.scheduler());
                let scope = scheduler.scope();
                let mut session = scheduler.session(&scope);
                let mut cx = IoCx::new(&scheduler, &mut session, Some(&scope));
                let metadata = io.block_on(format.open_with(
                    &file_spec(&first_path),
                    open_options(),
                    &mut cx,
                ))?;
                opened.insert(&first_path, version, &metadata);
                metadata
            }
        };
        let first_file_rows = metadata
            .summarize(&AggRequest::row_count())
            .and_then(|rows| rows.as_primitive_opt()?.as_::<u64>())
            .unwrap_or_else(|| metadata.row_count());
        Ok(Self {
            format,
            dtype: metadata.dtype().clone(),
            first_file_rows,
            opened,
        })
    }

    /// The table's type, a struct.
    pub(crate) const fn dtype(&self) -> &DType {
        &self.dtype
    }

    /// Live rows in the first file, to estimate the table's cardinality.
    pub(crate) const fn first_file_rows(&self) -> u64 {
        self.first_file_rows
    }

    /// The file at `path`, whose reads go to `object` on the query's scheduler, as the scan's
    /// lazy plan of it for `request`. Opens nothing.
    pub(crate) fn lazy_file(
        self: &Arc<Self>,
        path: &Arc<str>,
        object: ObjectId,
        request: &Arc<FileScanRequest>,
    ) -> Arc<Plan> {
        let node: Arc<dyn LazyNode> = match self
            .opened
            .get(path)
            .filter(|metadata| metadata.dtype() == &self.dtype)
        {
            Some(metadata) => Arc::new(OpenedFile::new(metadata, Arc::clone(request))),
            None => Arc::new(UnopenedFile {
                table: Arc::clone(self),
                path: Arc::clone(path),
                object,
                request: Arc::clone(request),
            }),
        };
        Arc::new(Plan::Lazy(node))
    }
}

/// A table file no scan has opened yet: opened, checked against the table's type and kept when
/// a worker reaches it.
#[derive(Debug)]
struct UnopenedFile {
    table: Arc<TableFiles>,
    path: Arc<str>,
    object: ObjectId,
    request: Arc<FileScanRequest>,
}

impl UnopenedFile {
    async fn open(&self, query: &ScanQuery, io: &mut IoCx<'_>) -> VortexResult<Arc<Plan>> {
        let table = &self.table;
        let version = MetadataCache::version(&self.path);
        let metadata = table
            .format
            .open_with(&file_spec(&self.path), open_options(), io)
            .await?;
        if metadata.dtype() != &table.dtype {
            vortex_bail!(
                "{} has type {}, which does not match the table's type {} (from its first file)",
                self.path,
                metadata.dtype(),
                table.dtype
            );
        }
        table.opened.insert(&self.path, version, &metadata);
        OpenedFile::new(metadata, Arc::clone(&self.request))
            .into_plan(Some(Arc::new(query.clone())), io)
            .await
    }
}

impl LazyNode for UnopenedFile {
    /// The first file's rows, as an estimate.
    fn row_count(&self) -> u64 {
        self.table.first_file_rows
    }

    fn dtype(&self) -> &DType {
        &self.table.dtype
    }

    fn expand<'a>(
        &'a self,
        query: &'a ScanQuery,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.open(query, io).boxed()
    }
}

/// What opening a table file reads up front: every column's finest zone metadata, because the
/// opened metadata is kept for later scans, which then plan without reading metadata.
fn open_options() -> FileOpenOptions {
    FileOpenOptions::all_finest_zones()
}

/// The scheduler spec for a table file: object-store or local-disk read sizing.
pub(crate) fn file_spec(path: &str) -> ObjectSpec {
    if is_remote_path(path) {
        ObjectSpec::object_storage(path, None)
    } else {
        ObjectSpec::nvme(path, None)
    }
}
