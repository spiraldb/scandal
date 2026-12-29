//! Bind DataFusion's session stores to table lookups.
use crate::files::{Files, Location, Selection};
use crate::sources::expand;
use crate::{PushedPredicate, default_scandal_session};
use crate::{ScandalTable, to_df};
use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::future::try_join_all;
use object_store::ObjectMeta;
use scandal::format::{Formats, Lookup, Options, Source, Table};
use scandal::plan::Plan;
use scandal::scan::LinkEstimate;
use scandal::values::Store;
use scandal_store::lookup::Resolver;
use std::sync::Arc;
use vortex_error::vortex_err;
use vortex_session::VortexSession;

#[derive(Clone)]
pub(crate) struct Deferred {
    pub(crate) table: Arc<dyn Table>,
    pub env: Arc<RuntimeEnv>,
    first: Option<(String, ObjectMeta)>,
}

pub(crate) fn resolver<'a>(
    state: &'a dyn Session,
    formats: &'a Formats,
    session: &'a VortexSession,
    store: &Arc<Store>,
) -> Resolver<'a> {
    Resolver::new(
        move |path| crate::files::location(state, path).map_err(|e| vortex_err!("{e}")),
        formats,
        session,
        store,
        crate::host::bank(&state.runtime_env().memory_pool),
    )
}
fn snapshot(
    resolver: &Resolver<'_>,
    plan: Arc<Plan>,
    metadata: Option<&Arc<Files>>,
    session: &VortexSession,
) -> Result<ScandalTable> {
    let files = resolver.snapshot(&plan, metadata).map_err(to_df)?;
    ScandalTable::from_plan(files, plan, session.clone(), None)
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
        let resolver = resolver(state, formats, session, store);
        try_join_all(checks.into_iter().map(|c| c.run_async(&resolver)))
            .await
            .map_err(to_df)?;
    }
    Ok(())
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
        let resolver = resolver(state, &formats, &session, &store);
        let link = match crate::files::location(state, at)? {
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
            Lookup::Ready(plan) => return snapshot(&resolver, plan, files.as_ref(), &session),
            Lookup::Whole(path, ..) => resolver.listed.lock().remove_entry(&path),
            _ => None,
        };
        let empty = Plan::concat(table.dtype().clone(), vec![]).map_err(to_df)?;
        let files = match files {
            Some(f) => f,
            None => resolver.files(vec![]).map_err(to_df)?,
        };
        drop(resolver);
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
        let resolver = resolver(state, &self.0.files.5, &self.0.session, &self.0.files.1);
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
        let mut resolved = snapshot(&resolver, plan, Some(&self.0.files), &self.0.session)?
            .with_projection_pushdown(self.projection_pushdown());
        if resolved.0.schema != self.0.schema {
            resolved = resolved.with_arrow_schema(Arc::clone(&self.0.schema))?;
        }
        Ok(resolved)
    }
}
