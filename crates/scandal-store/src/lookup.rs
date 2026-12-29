//! Resolve table lookups using the host's storage namespace.
use crate::{Directory, Files, Location, Version};
use futures::{TryStreamExt, future::try_join_all};
use object_store::{ObjectMeta, ObjectStoreExt};
use parking_lot::Mutex;
use scandal::format::Formats;
use scandal::lookup::{AsyncHost, Entry, Parser, Value};
use scandal::plan::{Cell, Plan};
use scandal::scan::Memory;
use scandal::values::Store;
use std::collections::HashMap;
use std::sync::Arc;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

type Locate<'a> = dyn Fn(&str) -> VortexResult<Location> + Send + Sync + 'a;

pub struct Resolver<'a> {
    locate: Box<Locate<'a>>,
    formats: &'a Formats,
    session: &'a VortexSession,
    store: Arc<Store>,
    bank: Arc<Memory>,
    local: Mutex<Vec<Arc<Files>>>,
    pub listed: Mutex<HashMap<String, ObjectMeta>>,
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
    pub fn take_local(&self) -> Vec<Arc<Files>> {
        std::mem::take(&mut *self.local.lock())
    }

    pub fn snapshot(&self, plan: &Plan, metadata: Option<&Arc<Files>>) -> VortexResult<Arc<Files>> {
        let list = Directory::from_plan(plan, |p| (self.locate)(&p))?
            .with_metadata(metadata.map(|f| &f.0));
        Ok(Files::snapshot(
            list,
            Arc::clone(&self.store),
            self.formats.clone(),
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
        while let Some(entry) = stream
            .try_next()
            .await
            .map_err(|_| vortex_err!("object listing failed"))?
        {
            if let Some(name) = entry.location.filename()
                && entry.location.parent().as_ref() == Some(dir.prefix())
            {
                let mut url = dir.get_url().clone();
                url.path_segments_mut()
                    .map_err(|_| vortex_err!("invalid directory {path}"))?
                    .pop_if_empty()
                    .push(name);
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
            Location::Path(p) => match tokio::task::spawn_blocking(move || std::fs::metadata(p))
                .await
                .map_err(|e| vortex_err!("{e}"))?
            {
                Ok(meta) => Ok(Some(meta.len())),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e.into()),
            },
            Location::Object(store, url) => match store.head(url.prefix()).await {
                Ok(meta) => Ok(Some(meta.size)),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(_) => Err(vortex_err!("object size lookup failed")),
            },
        }
    }

    pub fn files(&self, paths: Vec<String>) -> VortexResult<Arc<Files>> {
        let locations = paths
            .iter()
            .map(|p| (self.locate)(p))
            .collect::<VortexResult<_>>()?;
        let list = Files::directory(locations, &[]);
        let listed = self.listed.lock();
        for (i, path) in paths.iter().enumerate() {
            if matches!(list.locations[i], Location::Object(..))
                && let Some(meta) = listed.get(path)
            {
                let v = list.pin(i, Version::Store(meta.clone()))?;
                list.publish(i, v.revision());
            }
        }
        let files = Files::snapshot(list, Arc::clone(&self.store), self.formats.clone());
        if files.4 {
            self.local.lock().push(Arc::clone(&files));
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
