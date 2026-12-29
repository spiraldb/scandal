//! Drive path requests on the session's stores. Keep byte ranges in Load.
use std::sync::Arc;

use crate::{PushedPredicate, default_scandal_session};
use datafusion::catalog::Session;
use datafusion::common::{Result, plan_datafusion_err};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::{TryStreamExt, future::try_join_all};
use hashbrown::HashMap;
use object_store::{ObjectMeta, ObjectStoreExt};
use parking_lot::Mutex;
use scandal::format::{Formats, Lookup, Options, Source, Table};
use scandal::lookup::{AsyncHost, Entry, Parser, Value};
use scandal::plan::{Cell, Plan};
use scandal::scan::LinkEstimate;
use scandal::seam::Load;
use scandal::values::Store;
use tokio::sync::Notify;
use vortex_array::memory::MemorySessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::files::{Directory, Files, Location, Selection, Version};
use crate::sources::expand;
use crate::{ScandalTable, to_df};

#[derive(Clone)]
pub(crate) struct Deferred {
    pub(crate) table: Arc<dyn Table>,
    pub env: Arc<RuntimeEnv>,
    first: Option<(String, ObjectMeta)>,
}

pub(crate) struct Resolver<'a> {
    state: &'a dyn Session,
    formats: &'a Formats,
    session: &'a VortexSession,
    store: Arc<Store>,
    listed: Mutex<HashMap<String, ObjectMeta>>,
}

impl<'a> Resolver<'a> {
    pub(crate) fn new(
        state: &'a dyn Session,
        formats: &'a Formats,
        session: &'a VortexSession,
        store: &Arc<Store>,
    ) -> Self {
        Self {
            state,
            formats,
            session,
            store: Arc::clone(store),
            listed: Default::default(),
        }
    }
    fn location(&self, path: &str) -> VortexResult<Location> {
        Location::parse(self.state, path).map_err(|e| vortex_err!("{e}"))
    }

    async fn listing(&self, path: &str) -> Result<Vec<Entry>> {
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

    fn files(&self, paths: Vec<String>) -> VortexResult<Arc<Files>> {
        let locations = paths
            .iter()
            .map(|p| self.location(p))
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
        Ok(Files::snapshot(
            list,
            Arc::clone(&self.store),
            self.formats.clone(),
            self.session.allocator(),
        ))
    }

    fn snapshot(&self, plan: Arc<Plan>, metadata: Option<&Arc<Files>>) -> Result<ScandalTable> {
        let list = Directory::from_plan(&plan, |p| self.location(&p))
            .map_err(to_df)?
            .with_metadata(metadata.map(|f| &f.0));
        let files = Files::snapshot(
            list,
            Arc::clone(&self.store),
            self.formats.clone(),
            self.session.allocator(),
        );
        ScandalTable::from_plan(files, plan, self.session.clone(), None)
    }

    pub(crate) async fn check(
        state: Option<&dyn Session>,
        places: &[Location],
        formats: &Formats,
        selection: Option<&Selection>,
        session: &VortexSession,
        store: &Arc<Store>,
    ) -> Result<()> {
        let mut checks = vec![];
        for place in places {
            let reader = match selection {
                Some((r, _)) => Arc::clone(r),
                None => place.format(formats).map_err(to_df)?,
            };
            let path = match place {
                Location::Path(p) => p.to_string_lossy(),
                Location::Object(_, url) => url.get_url().as_str().into(),
            };
            let check = reader.check(&path).map_err(to_df)?;
            if !matches!(check, Lookup::Ready(())) {
                checks.push(check);
            }
        }
        if !checks.is_empty() {
            let local = std::cell::OnceCell::new();
            let state = state.unwrap_or_else(|| {
                local.get_or_init(|| datafusion::prelude::SessionContext::new().state())
            });
            let resolver = Resolver::new(state, formats, session, store);
            try_join_all(checks.into_iter().map(|c| c.run_async(&resolver)))
                .await
                .map_err(to_df)?;
        }
        Ok(())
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
        let value = files.whole(self.session, parse).await?;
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
        let load = Load::new(&cell, self.session, &[]).with_link(
            Some(Arc::clone(&self.store)),
            Arc::clone(&files.2),
            crate::host::now,
            Arc::clone(&files.0.pinned),
        );
        let value = files.bind_load(load, Arc::new(Notify::new())).await?;
        Ok((value, files))
    }
}

impl ScandalTable {
    /// Bind through the same reader list used by the SQL functions.
    ///
    /// ```no_run
    /// # use scandal_datafusion::{ScandalTable, Options};
    /// # use datafusion::prelude::SessionContext;
    /// # async fn example() -> datafusion::common::Result<()> {
    /// let ctx = SessionContext::new();
    /// let options = Options::from([("table".into(), "orders".into())]);
    /// let orders = ScandalTable::open_table(
    ///     &ctx.state(), "sales.duckdb", "duckdb", &options, scandal_formats::defaults(),
    /// ).await?;
    /// ctx.register_table("orders", std::sync::Arc::new(orders))?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn open_table(
        state: &dyn Session,
        at: &str,
        name: &str,
        options: &Options,
        formats: Formats,
    ) -> Result<Self> {
        let store = Self::store(state);
        Self::open_table_with_store(state, at, name, options, formats, store).await
    }
    /// Scope a shared store to one object namespace and access policy.
    pub async fn open_table_with_store(
        state: &dyn Session,
        at: &str,
        name: &str,
        options: &Options,
        formats: Formats,
        store: Arc<Store>,
    ) -> Result<Self> {
        let source = formats.source(name).map_err(to_df)?;
        Self::bind_source(
            state,
            at,
            &source,
            options,
            formats,
            store,
            default_scandal_session(),
        )
        .await
    }

    /// Use the caller's registries for binding and execution. Start with
    /// [`crate::new_scandal_session`] to include the standard scan plugins.
    pub async fn open_table_with_session(
        state: &dyn Session,
        at: &str,
        name: &str,
        options: &Options,
        formats: Formats,
        session: VortexSession,
    ) -> Result<Self> {
        let source = formats.source(name).map_err(to_df)?;
        Self::bind_source(
            state,
            at,
            &source,
            options,
            formats,
            Self::store(state),
            session,
        )
        .await
    }
    pub(crate) async fn bind_source(
        state: &dyn Session,
        at: &str,
        source: &Source,
        options: &Options,
        formats: Formats,
        store: Arc<Store>,
        session: VortexSession,
    ) -> Result<Self> {
        source.validate_options(options).map_err(to_df)?;
        let format = match source {
            Source::File(f) => {
                let inputs = expand(state, [at], &formats, Some(&**f)).await?;
                let reader = f
                    .bind(options)
                    .map_err(to_df)?
                    .unwrap_or_else(|| Arc::clone(f));
                let selection = Some((reader, options.clone()));
                return Self::open_all(
                    inputs,
                    store,
                    selection,
                    vec![],
                    Some(state),
                    formats,
                    session,
                )
                .await;
            }
            Source::Table(t) => t,
        };
        let resolver = Resolver::new(state, &formats, &session, &store);
        let link = match Location::parse(state, at)? {
            Location::Object(..) => LinkEstimate::OBJECT_STORE,
            Location::Path(_) => LinkEstimate::LOCAL_DISK,
        };
        let (table, files) = format
            .open(at, options, &formats, &session, link)
            .map_err(to_df)?
            .run_async(&resolver)
            .await
            .map_err(to_df)?;
        // Keep the validator of the pending lookup, not the whole listing.
        let first = match table.plan(None).map_err(to_df)? {
            Lookup::Ready(plan) => return resolver.snapshot(plan, files.as_ref()),
            Lookup::Whole(path, ..) => resolver.listed.lock().remove_entry(&path),
            _ => None,
        };
        let empty = Plan::concat(table.dtype().clone(), vec![]).map_err(to_df)?;
        let files = match files {
            Some(f) => f,
            None => resolver.files(vec![]).map_err(to_df)?,
        };
        Self::from_plan(
            files,
            Arc::new(empty),
            session,
            Some(Deferred {
                table,
                env: Arc::clone(state.runtime_env()),
                first,
            }),
        )
    }
    pub(crate) async fn directory(
        &self,
        state: &dyn Session,
        deferred: &Deferred,
        filters: &[PushedPredicate],
    ) -> Result<Self> {
        let resolver = Resolver::new(state, &self.0.files.5, &self.0.session, &self.0.files.1);
        if let Some((path, meta)) = &deferred.first {
            resolver.listed.lock().insert(path.clone(), meta.clone());
        }
        let table = &deferred.table;
        let filter = PushedPredicate::bind_conjunction(filters, table.dtype()).map_err(to_df)?;
        let (plan, _) = table
            .plan(filter.as_ref())
            .map_err(to_df)?
            .run_async(&resolver)
            .await
            .map_err(to_df)?;
        let mut resolved = resolver
            .snapshot(plan, Some(&self.0.files))?
            .with_projection_pushdown(self.projection_pushdown());
        if resolved.0.schema != self.0.schema {
            resolved = resolved.with_arrow_schema(Arc::clone(&self.0.schema))?;
        }
        Ok(resolved)
    }
}
