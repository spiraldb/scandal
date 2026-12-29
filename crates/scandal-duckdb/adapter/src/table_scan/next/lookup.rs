// SPDX-License-Identifier: Apache-2.0
//! Table metadata uses the same DuckDB handles and Load as file footers.

use std::sync::Arc;

use scandal_next::files::{Files as Directory, Reader};
use scandal_next::lookup::{Entry, Host, Parser, Value};
use scandal_next::plan::{Cell, Plan};
use scandal_next::scan::LinkEstimate;
use vortex::error::{VortexResult, vortex_bail};

use super::{File, Files};
use crate::native_io::is_remote_path;
use crate::native_io::{ClientContextPtr, Snapshot};

impl Files {
    fn related(&self, list: Directory<String, Snapshot>) -> Arc<Self> {
        Arc::new(Self {
            remote: list.locations.iter().any(|path| is_remote_path(path)),
            list,
            footers: vec![],
            format: self.format.clone(),
            formats: self.formats.clone(),
            session: self.session.clone(),
            store: Arc::clone(&self.store),
        })
    }

    pub(super) fn for_plan(&self, plan: &Plan) -> VortexResult<Arc<Self>> {
        Ok(self.related(Directory::from_plan(plan, Ok)?))
    }

    pub(super) fn link(&self) -> LinkEstimate {
        if self.remote {
            LinkEstimate::OBJECT_STORE
        } else {
            LinkEstimate::LOCAL_DISK
        }
    }
}

impl File {
    fn metadata(&self, paths: Vec<String>) -> Self {
        let list = Directory::new(paths, |p| p.as_bytes().to_vec());
        Self::new(self.files.related(list), self.context.0)
    }
}

impl Host for File {
    type Metadata = Arc<Files>;

    fn list(&self, path: &str) -> VortexResult<Vec<Entry>> {
        self.context.list(path)
    }

    fn sizes(&self, paths: &[String]) -> VortexResult<Vec<Option<u64>>> {
        let context = Arc::new(ClientContextPtr(self.context.0));
        self.parallel(paths.to_vec(), move |path| {
            // SAFETY: parallel joins all tasks before releasing this context.
            if unsafe { crate::cpp::duckdb_vx_interrupted(context.0) } {
                vortex_bail!("DuckDB query interrupted")
            }
            context.path_size(&path)
        })
    }

    fn whole(&self, path: String, parse: Parser) -> VortexResult<(Arc<Value>, Self::Metadata)> {
        let file = self.metadata(vec![path]);
        let mut reader = Reader::default();
        let cell = parse(file.size(&mut reader)?, file.files.link())?;
        let value = file.load(&cell, reader)?;
        Ok((value, file.files))
    }

    fn read(
        &self,
        paths: Vec<String>,
        cell: Cell<Value>,
        immutable: bool,
    ) -> VortexResult<(Arc<Value>, Self::Metadata)> {
        let file = self.metadata(paths);
        if immutable {
            file.files.list.publish_immutable();
        }
        let value = file.load(&cell, Reader::default())?;
        Ok((value, file.files))
    }
}
