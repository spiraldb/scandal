// SPDX-License-Identifier: Apache-2.0
//! Table metadata uses the same DuckDB handles and Load as file footers.

use std::cell::RefCell;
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

pub(super) struct Resolver<'a> {
    file: &'a File,
    pub(super) key: RefCell<Option<Box<blake3::Hasher>>>,
}

impl File {
    pub(super) fn resolver(&self) -> Resolver<'_> {
        Resolver {
            file: self,
            key: RefCell::default(),
        }
    }

    fn metadata(&self, paths: Vec<String>) -> Self {
        let list = Directory::new(paths, |p| p.as_bytes().to_vec());
        Self::new(self.files.related(list), self.context.0)
    }
}

impl Resolver<'_> {
    // Keep only a digest of resolver observations. Paths can include signed URLs.
    fn observe(&self, files: &Files) {
        let mut key = self.key.borrow_mut();
        for pin in files.list.pinned.iter() {
            let Some(hash) = key.as_mut() else { return };
            let Some(object) = pin.get().filter(|o| !o.revision.is_empty()) else {
                *key = None;
                return;
            };
            hash.update(b"R");
            for part in [&object.name, &object.revision] {
                hash.update(&part.len().to_le_bytes()).update(part);
            }
        }
    }
}

impl Host for Resolver<'_> {
    type Metadata = Arc<Files>;

    fn list(&self, path: &str) -> VortexResult<Vec<Entry>> {
        let entries = self.file.context.list(path)?;
        if let Some(key) = self.key.borrow_mut().as_mut() {
            for e in &entries {
                write!(
                    key,
                    "L{:?}{:?}{:?}{:?}",
                    e.path, e.size, e.modified_ms, e.revision
                )?;
            }
        }
        Ok(entries)
    }

    fn sizes(&self, paths: &[String]) -> VortexResult<Vec<Option<u64>>> {
        let context = Arc::new(ClientContextPtr(self.file.context.0));
        let sizes = self.file.parallel(paths.to_vec(), move |path| {
            // SAFETY: parallel joins all tasks before releasing this context.
            if unsafe { crate::cpp::duckdb_vx_interrupted(context.0) } {
                vortex_bail!("DuckDB query interrupted")
            }
            context.path_size(&path)
        })?;
        if let Some(key) = self.key.borrow_mut().as_mut() {
            for (path, size) in paths.iter().zip(&sizes) {
                write!(key, "S{path:?}{size:?}")?;
            }
        }
        Ok(sizes)
    }

    fn whole(&self, path: String, parse: Parser) -> VortexResult<(Arc<Value>, Self::Metadata)> {
        let file = self.file.metadata(vec![path]);
        let mut reader = Reader::default();
        let cell = parse(file.size(&mut reader)?, file.files.link())?;
        let value = file.load(&cell, reader)?;
        self.observe(&file.files);
        Ok((value, file.files))
    }

    fn read(
        &self,
        paths: Vec<String>,
        cell: Cell<Value>,
        immutable: bool,
    ) -> VortexResult<(Arc<Value>, Self::Metadata)> {
        let file = self.file.metadata(paths);
        if immutable {
            file.files.list.publish_immutable();
        }
        let value = file.load(&cell, Reader::default())?;
        self.observe(&file.files);
        Ok((value, file.files))
    }
}
