//! Drive path requests on the session's stores. Keep byte ranges in Load.
use std::sync::Arc;

use crate::files::Version;
use datafusion::catalog::Session;
use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::datasource::listing::ListingTableUrl;
use futures::{TryStreamExt, future::try_join_all};
use object_store::ObjectStoreExt;
use scandal_datafusion::{PushedPredicate, default_scandal_session};
use scandal_next::format::{Formats, Lookup, Options, Table, TableFormat};
use scandal_next::lookup::Entry;
use scandal_next::plan::{Cell, Plan};
use scandal_next::scan::LinkEstimate;
use scandal_next::seam::Load;
use scandal_next::values::Store;
use tokio::sync::Notify;
use vortex_session::VortexSession;

use crate::files::{Files, Location};
use crate::sources::expand;
use crate::{NextTable, to_df};

pub(crate) struct Selection {
    pub args: Vec<String>,
    pub cells: Vec<Cell<Arc<Plan>>>,
}

struct Resolver<'a> {
    state: &'a dyn Session,
    formats: &'a Formats,
    session: &'a VortexSession,
    store: Arc<Store>,
}

impl Resolver<'_> {
    async fn list(&self, path: &str) -> Result<Vec<Entry>> {
        let dir = ListingTableUrl::parse(format!("{}/", path.trim_end_matches('/')))?;
        let store = self.state.runtime_env().object_store(dir.object_store())?;
        let mut stream = store.list(Some(dir.prefix()));
        let mut paths = Vec::new();
        while let Some(entry) = stream.try_next().await? {
            if let Some(name) = entry.location.filename()
                && entry.location.parent().as_ref() == Some(dir.prefix())
            {
                let mut url = dir.get_url().clone();
                url.path_segments_mut()
                    .map_err(|_| plan_datafusion_err!("invalid directory {path}"))?
                    .pop_if_empty()
                    .push(name);
                let size = entry.size;
                let modified_ms = entry.last_modified.timestamp_millis();
                let revision = Version::Store(entry).revision();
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

    async fn size(&self, path: &str) -> Result<Option<u64>> {
        match Location::parse(self.state, path)? {
            Location::Path(p) => match tokio::task::spawn_blocking(move || std::fs::metadata(p))
                .await
                .map_err(|e| plan_datafusion_err!("{e}"))?
            {
                Ok(meta) => Ok(Some(meta.len())),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e.into()),
            },
            Location::Object(store, url) => match store.head(url.prefix()).await {
                Ok(meta) => Ok(Some(meta.size)),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e.into()),
            },
        }
    }

    fn files(&self, paths: &[String]) -> Result<Arc<Files>> {
        let locations = paths
            .iter()
            .map(|path| Location::parse(self.state, path))
            .collect::<Result<_>>()?;
        Ok(Files::snapshot(
            locations,
            Arc::clone(&self.store),
            self.formats.clone(),
        ))
    }

    async fn resolve<T>(&self, mut lookup: Lookup<T>) -> Result<(T, Option<Arc<Files>>)> {
        let mut last = None;
        loop {
            lookup = match lookup {
                Lookup::Ready(value) => return Ok((value, last)),
                Lookup::List(path, next) => next(self.list(&path).await?),
                Lookup::Sizes(paths, next) => {
                    next(try_join_all(paths.iter().map(|p| self.size(p))).await?)
                }
                Lookup::Whole(path, parse, next) => {
                    let files = self.files(&[path])?;
                    let value = files.whole(self.session, parse).await.map_err(to_df)?;
                    last = Some(files);
                    next(value)
                }
                Lookup::Read(paths, cell, next) => {
                    let files = self.files(&paths)?;
                    let load = Load::new(&cell, self.session, &[]).with_link(
                        Some(Arc::clone(&self.store)),
                        Arc::clone(&files.2),
                        crate::host::now,
                        Arc::clone(&files.0.pinned),
                    );
                    let value = files
                        .bind_load(load, Arc::new(Notify::new()))
                        .await
                        .map_err(to_df)?;
                    last = Some(files);
                    next(value)
                }
            }
            .map_err(to_df)?;
        }
    }

    fn snapshot(&self, plan: Arc<Plan>) -> Result<NextTable> {
        let paths = plan
            .objects()
            .iter()
            .enumerate()
            .map(|(i, (number, object))| {
                if *number as usize != i {
                    return plan_err!("missing table object {i}");
                }
                String::from_utf8(object.name.clone())
                    .map_err(|_| plan_datafusion_err!("invalid object path"))
            })
            .collect::<Result<Vec<_>>>()?;
        let files = self.files(&paths)?;
        for (slot, (_, object)) in files.0.pinned.iter().zip(plan.objects().iter()) {
            slot.get_or_init(|| Arc::new(object.clone()));
        }
        NextTable::from_plan(files, plan, self.session.clone(), None)
    }
}

impl NextTable {
    pub async fn open_table(
        state: &dyn Session,
        at: &str,
        name: &str,
        options: &Options,
        formats: Formats,
    ) -> Result<Self> {
        formats.validate().map_err(to_df)?;
        let format = formats
            .tables()
            .find(|t| t.name().eq_ignore_ascii_case(name))
            .ok_or_else(|| plan_datafusion_err!("unregistered table format {name}"))?;
        Self::bind_table(state, at, &*format, options, formats).await
    }

    pub(crate) async fn bind_table(
        state: &dyn Session,
        at: &str,
        format: &dyn TableFormat,
        options: &Options,
        formats: Formats,
    ) -> Result<Self> {
        let session = default_scandal_session();
        let limit = crate::host::memory_limit(state.runtime_env().memory_pool.memory_limit());
        let store = Store::with_workers(limit, state.config().target_partitions());
        let resolver = Resolver {
            state,
            formats: &formats,
            session: &session,
            store: Arc::clone(&store),
        };
        if let Some(extension) = format.file_extension() {
            let inputs = expand(state, [at], &formats, None, Some(extension)).await?;
            let mut cells = Vec::with_capacity(inputs.len());
            for (i, (place, _)) in inputs.iter().enumerate() {
                let path = match place {
                    Location::Path(path) => path.to_string_lossy().into_owned(),
                    Location::Object(_, url) => url.to_string(),
                };
                let object =
                    u32::try_from(i).map_err(|_| plan_datafusion_err!("too many files"))?;
                let request = format
                    .open_file(&path, object, options, &session)
                    .map_err(to_df)?;
                cells.push(resolver.resolve(request).await?.0);
            }
            let selection = Selection {
                args: options.values().cloned().collect(),
                cells,
            };
            return Self::bind(state, inputs, Some(store), Some(selection), formats).await;
        }
        let link = if at.contains("://") && !at.starts_with("file:") {
            LinkEstimate::OBJECT_STORE
        } else {
            LinkEstimate::LOCAL_DISK
        };
        let request = format
            .open(at, options, &formats, &session, link)
            .map_err(to_df)?;
        let (table, files) = resolver.resolve(request).await?;
        if let Lookup::Ready(plan) = table.plan(None).map_err(to_df)? {
            return resolver.snapshot(plan);
        }
        let empty = Plan::concat(table.dtype().clone(), vec![]).map_err(to_df)?;
        let files = files.unwrap_or_else(|| Files::snapshot(vec![], store, formats));
        Self::from_plan(
            files,
            Arc::new(empty),
            session,
            Some((table, Arc::clone(state.runtime_env()))),
        )
    }

    pub(crate) async fn directory(
        &self,
        state: &dyn Session,
        table: &Arc<dyn Table>,
        filters: &[PushedPredicate],
    ) -> Result<Self> {
        let resolver = Resolver {
            state,
            formats: &self.0.files.5,
            session: &self.0.session,
            store: Arc::clone(&self.0.files.1),
        };
        let filter = PushedPredicate::bind_conjunction(filters, table.dtype()).map_err(to_df)?;
        let (plan, _) = resolver
            .resolve(table.plan(filter.as_ref()).map_err(to_df)?)
            .await?;
        Ok(resolver
            .snapshot(plan)?
            .with_projection_pushdown(self.projection_pushdown()))
    }
}
