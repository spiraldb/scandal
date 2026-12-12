// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! [`TableFiles`]: a table-scan function's files, read through one [`FileFormat`].
//!
//! Binding opens only the first file, whose type becomes the table's. Each query then scans the
//! table as one core [`Directory`] plan: a file a scan already opened is its format's node; any
//! other opens when a worker reaches it, and must have the table's type.

use std::fmt;
use std::sync::Arc;

use scandal::format::Directory;
use scandal::format::FileFormat;
use scandal::format::FileOpenOptions;
use scandal::format::KeepOpened;
use scandal::io::ObjectSpec;
use scandal::plan::AggRequest;
use scandal::plan::IoCx;
use scandal::plan::LazyNode;
use scandal::plan::Plan;
use vortex::dtype::DType;
use vortex::error::VortexResult;

use super::cache::MetadataCache;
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

    /// The table as one plan: its files at `paths`, in table order, each the node a scan
    /// already opened (when it has the table's type) or one that opens when a worker reaches it.
    /// Opens nothing; files opened while scanning are kept for later scans.
    pub(crate) fn plan(self: &Arc<Self>, paths: &[Arc<str>]) -> Arc<Plan> {
        let mut directory = Directory::new(self.dtype.clone())
            .with_unopened_rows(self.first_file_rows)
            .keeping_opened(Arc::clone(self) as Arc<dyn KeepOpened>);
        for path in paths {
            directory = match self
                .opened
                .get(path)
                .filter(|file| file.dtype() == &self.dtype)
            {
                Some(file) => directory.opened(file),
                None => directory.unopened(file_spec(path), Arc::clone(&self.format)),
            };
        }
        directory.into_plan()
    }
}

impl KeepOpened for TableFiles {
    fn keep(&self, object: &ObjectSpec, file: &Arc<dyn LazyNode>) {
        let path: Arc<str> = Arc::clone(&object.identity.location);
        self.opened
            .insert(&path, MetadataCache::version(&path), file);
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
