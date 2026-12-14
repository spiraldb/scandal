// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! File names and the bound schema survive PREPARE. DuckDB paths have no
//! immutable version here, so every execution starts with unopened files.

use std::sync::Arc;

use scandal::format::{Directory, FileFormat};
use scandal::io::ObjectSpec;
use scandal::plan::IoCx;
use vortex::dtype::DType;
use vortex::error::{VortexResult, vortex_err};

use crate::PlanBinding;
use crate::native_io::DuckDbIo;
use crate::scan_v3::is_remote_path;
use crate::table_function::Cardinality;

pub(super) fn bind_files(
    format: Arc<dyn FileFormat>,
    paths: &[String],
    io: &DuckDbIo,
) -> VortexResult<(PlanBinding, DType, Cardinality)> {
    let objects: Vec<_> = paths.iter().map(|path| file_spec(path)).collect();
    let first = objects
        .first()
        .ok_or_else(|| vortex_err!("a file scan needs at least one file"))?;
    let _object = io.register_object(first.clone());
    let scope = io.scheduler().scope();
    let mut session = scope.session();
    let mut cx = IoCx::new(&scope, &mut session);
    let metadata = io.block_on(format.open(first, &mut cx))?;
    let dtype = metadata.dtype().clone();
    let estimate = metadata.row_domain().estimated_rows().max(1);
    let mut directory = Directory::new(dtype.clone()).with_unopened_rows(estimate);
    for spec in &objects {
        directory = directory.unopened(spec.clone(), Arc::clone(&format));
    }
    let snapshot = directory.into_snapshot()?;
    let plan = PlanBinding::from(Arc::clone(snapshot.root())).with_objects(objects);
    Ok((plan, dtype, Cardinality::Estimate(estimate)))
}

/// The scheduler spec for a table file: object-store or local-disk read sizing.
pub fn file_spec(path: &str) -> ObjectSpec {
    if is_remote_path(path) {
        ObjectSpec::object_storage(path, None)
    } else {
        ObjectSpec::nvme(path, None)
    }
}
