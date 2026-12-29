//! Resolve table lookups using the host's storage namespace.
use crate::{Directory, Files, Location, ObjectUrl, Version};
use futures::{TryStreamExt, future::try_join_all};
use object_store::{ObjectMeta, ObjectStoreExt};
use parking_lot::Mutex;
use scandal::format::Formats;
use scandal::lookup::Lookup;
use scandal::lookup::{AsyncHost, Entry, Parser, Value};
use scandal::plan::{Cell, Plan};
use scandal::scan::Memory;
use scandal::values::Store;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use vortex_array::memory::MemorySessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

#[derive(Clone)]
pub enum LocalCheck {
    Files(Arc<Files>),
    Size(PathBuf, Option<Arc<Version>>),
}

impl LocalCheck {
    fn version(path: &PathBuf) -> VortexResult<Option<Arc<Version>>> {
        match std::fs::metadata(path) {
            Ok(meta) => Ok(Some(Arc::new(Version::local(meta)?))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub fn validate(&self) -> VortexResult<()> {
        match self {
            Self::Files(files) => files.check_local(),
            Self::Size(path, version) if &Self::version(path)? != version => {
                Err(vortex_err!("file changed since bind: {}", path.display()))
            }
            Self::Size(..) => Ok(()),
        }
    }
}

type Locate<'a> = dyn Fn(&str) -> VortexResult<Location> + Send + Sync + 'a;

pub struct Resolver<'a> {
    locate: Box<Locate<'a>>,
    formats: &'a Formats,
    session: &'a VortexSession,
    store: Arc<Store>,
    bank: Arc<Memory>,
    local: Mutex<Vec<LocalCheck>>,
    listed: Mutex<HashMap<String, ObjectMeta>>,
}

impl<'a> Resolver<'a> {
    pub fn new(
        locate: impl Fn(&str) -> VortexResult<Location> + Send + Sync + 'a,
        formats: &'a Formats,
        session: &'a VortexSession,
        store: &Arc<Store>,
        bank: Arc<Memory>,
    ) -> Self {
        Self {
            locate: Box::new(locate),
            formats,
            session,
            store: Arc::clone(store),
            bank,
            local: Default::default(),
            listed: Default::default(),
        }
    }
    /// Include all local manifests in validation, even across deferred lookups.
    pub fn take_local(&self) -> Vec<LocalCheck> {
        std::mem::take(&mut *self.local.lock())
    }

    pub fn pending<T>(&self, plan: &Lookup<T>) -> Option<(String, ObjectMeta)> {
        match plan {
            Lookup::Whole(path, ..) => self.listed.lock().remove_entry(path),
            _ => None,
        }
    }

    pub fn resume(&self, first: &Option<(String, ObjectMeta)>) {
        if let Some((path, meta)) = first {
            self.listed.lock().insert(path.clone(), meta.clone());
        }
    }

    pub fn snapshot(&self, plan: &Plan, metadata: Option<&Arc<Files>>) -> VortexResult<Arc<Files>> {
        let list = Directory::from_plan(plan, |p| (self.locate)(&p))?
            .with_metadata(metadata.map(|f| &f.0));
        Ok(Files::snapshot(
            list,
            Arc::clone(&self.store),
            self.formats.clone(),
            self.session.allocator(),
        ))
    }
    async fn listing(&self, path: &str) -> VortexResult<Vec<Entry>> {
        let dir = (self.locate)(path)?;
        let Location::Object(store, dir) = dir else {
            let Location::Path(p) = dir else {
                unreachable!()
            };
            return tokio::task::spawn_blocking(move || {
                std::fs::read_dir(p)?
                    .filter(|e| e.as_ref().is_ok_and(|e| e.path().is_file()) || e.is_err())
                    .map(|e| {
                        let entry = e?;
                        let m = entry.metadata()?;
                        let size = Some(m.len());
                        let modified_ms = m
                            .modified()?
                            .duration_since(std::time::UNIX_EPOCH)
                            .ok()
                            .and_then(|d| d.as_millis().try_into().ok());
                        let revision = Version::local(m)?.revision();
                        Ok(Entry {
                            path: entry
                                .path()
                                .into_os_string()
                                .into_string()
                                .map_err(|_| vortex_err!("non-UTF-8 file name"))?,
                            size,
                            modified_ms,
                            revision: (!revision.is_empty()).then_some(revision),
                        })
                    })
                    .collect()
            })
            .await
            .map_err(|e| vortex_err!("{e}"))?;
        };
        let mut stream = store.list(Some(dir.prefix()));
        let mut paths = Vec::new();
        while let Some(entry) = stream.try_next().await.map_err(|e| dir.error(e))? {
            if entry.location.parent().as_ref() == Some(dir.prefix()) {
                let url = ObjectUrl::listed_url(dir.get_url(), &entry)?;
                let size = entry.size;
                let modified_ms = entry.last_modified.timestamp_millis();
                let revision = Version::Store(entry.clone()).revision();
                self.listed.lock().insert(url.to_string(), entry);
                paths.push(Entry {
                    path: url.to_string(),
                    size: Some(size),
                    modified_ms: Some(modified_ms),
                    revision: (!revision.is_empty()).then_some(revision),
                });
            }
        }
        Ok(paths)
    }

    async fn size(&self, path: &str) -> VortexResult<Option<u64>> {
        match (self.locate)(path)? {
            Location::Path(p) => {
                let (path, version) = tokio::task::spawn_blocking(move || {
                    LocalCheck::version(&p).map(|version| (p, version))
                })
                .await
                .map_err(|e| vortex_err!("{e}"))??;
                let size = version.as_ref().map(|v| v.len());
                self.local.lock().push(LocalCheck::Size(path, version));
                Ok(size)
            }
            Location::Object(store, url) => match store.head(url.prefix()).await {
                Ok(meta) => Ok(Some(meta.size)),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(url.error(e)),
            },
        }
    }

    pub fn files(&self, paths: Vec<String>) -> VortexResult<Arc<Files>> {
        let locations = paths
            .iter()
            .map(|p| (self.locate)(p))
            .collect::<VortexResult<_>>()?;
        let list = Files::directory(locations, &[]);
        let files = Files::snapshot(
            list,
            Arc::clone(&self.store),
            self.formats.clone(),
            self.session.allocator(),
        );
        let listed = self.listed.lock();
        files.pin_listing(paths.iter().map(|p| listed.get(p).cloned()))?;
        if files.4 {
            self.local
                .lock()
                .push(LocalCheck::Files(Arc::clone(&files)));
        }
        Ok(files)
    }
}

impl AsyncHost for Resolver<'_> {
    type Metadata = Arc<Files>;
    async fn list(&self, path: &str) -> VortexResult<Vec<Entry>> {
        self.listing(path).await.map_err(|e| vortex_err!("{e}"))
    }
    async fn sizes(&self, paths: &[String]) -> VortexResult<Vec<Option<u64>>> {
        try_join_all(paths.iter().map(|p| self.size(p)))
            .await
            .map_err(|e| vortex_err!("{e}"))
    }
    async fn whole(
        &self,
        path: String,
        parse: Parser,
    ) -> VortexResult<(Arc<Value>, Self::Metadata)> {
        let files = self.files(vec![path])?;
        let value = files
            .whole(self.session, Arc::clone(&self.bank), parse)
            .await?;
        Ok((value, files))
    }
    async fn read(
        &self,
        paths: Vec<String>,
        cell: Cell<Value>,
        immutable: bool,
    ) -> VortexResult<(Arc<Value>, Self::Metadata)> {
        let files = self.files(paths)?;
        if immutable {
            files.0.publish_immutable();
        }
        let (load, progress) = files.loader(&cell, self.session, Arc::clone(&self.bank));
        let value = files.bind_load(load, progress).await?;
        Ok((value, files))
    }
}
