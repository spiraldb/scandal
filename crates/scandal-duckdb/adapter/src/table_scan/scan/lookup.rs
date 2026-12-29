// SPDX-License-Identifier: Apache-2.0
//! Table metadata uses the same DuckDB handles and Load as file footers.

use std::io::Write;
use std::sync::Arc;

use scandal::files::{Files as Directory, Reader};
use scandal::lookup::{Entry, Host, Parser, Value};
use scandal::plan::{Cell, Plan};
use scandal::scan::LinkEstimate;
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
    // Only the digest leaves the resolver. Metadata paths can be signed URLs.
    #[expect(clippy::use_debug, reason = "Escaped fields in a query-local digest")]
    fn observe<T: std::fmt::Debug>(&self, value: impl FnOnce() -> Option<T>) -> VortexResult<()> {
        let mut opening = self.opening.lock();
        if let Some(key) = opening.as_mut() {
            match value() {
                Some(value) => writeln!(key, "{value:?}")?,
                None => *opening = None,
            }
        }
        Ok(())
    }

    fn token(&self) -> Option<String> {
        let list = &self.files.list;
        list.position_revision(Snapshot::position_revision).ok()
    }

    fn metadata(&self, paths: Vec<String>) -> Self {
        let list = Directory::new(paths, |p| p.as_bytes().to_vec());
        Self::new(self.files.related(list), self.context.0)
    }
}

impl Host for File {
    type Metadata = Arc<Files>;

    fn list(&self, path: &str) -> VortexResult<Vec<Entry>> {
        let entries = self.context.list(path)?;
        self.observe(|| Some((path, &entries)))?;
        Ok(entries)
    }

    fn sizes(&self, paths: &[String]) -> VortexResult<Vec<Option<u64>>> {
        let context = Arc::new(ClientContextPtr(self.context.0));
        let sizes = self.parallel(paths.to_vec(), move |path| {
            // SAFETY: parallel joins all tasks before releasing this context.
            if unsafe { crate::cpp::duckdb_vx_interrupted(context.0) } {
                vortex_bail!("DuckDB query interrupted")
            }
            context.path_size(&path)
        })?;
        self.observe(|| Some((paths, &sizes)))?;
        Ok(sizes)
    }

    fn whole(&self, path: String, parse: Parser) -> VortexResult<(Arc<Value>, Self::Metadata)> {
        let file = self.metadata(vec![path]);
        let mut reader = Reader::default();
        let cell = parse(file.size(&mut reader)?, file.files.link())?;
        let value = file.load(&cell, reader)?;
        self.observe(|| file.token())?;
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
        self.observe(|| file.token())?;
        Ok((value, file.files))
    }
}
