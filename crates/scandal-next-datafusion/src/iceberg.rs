//! Bind just the selected schema. Physical planning has the scan predicates.
use std::sync::Arc;

use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{Result, ScalarValue, plan_datafusion_err, plan_err};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::logical_expr::Expr;
use futures::TryStreamExt;
use scandal_datafusion::{
    PushedPredicate, default_scandal_session, table_function::string_literal,
};
use scandal_next::plan::Plan;
use scandal_next::seam::Load;
use scandal_next::values::Store;
use scandal_next_iceberg::open::{self, Selector, Table};
use tokio::runtime::{Handle, RuntimeFlavor};

use crate::files::{Files, Location};
use crate::{Formats, NextTable, defaults, to_df};

#[derive(Debug)]
pub(crate) struct Iceberg(pub Formats);

impl TableFunctionImpl for Iceberg {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let string = |e| string_literal("next_iceberg", e);
        let (path, selector) = match args.exprs() {
            [path] => (string(path)?, Selector::Current),
            [path, Expr::Literal(ScalarValue::Int64(Some(id)), _)] => {
                (string(path)?, Selector::Id(*id))
            }
            [path, name] => (string(path)?, Selector::Ref(string(name)?)),
            [path, kind, value] => {
                let value = match value {
                    Expr::Literal(ScalarValue::Int64(Some(n)), _) => n.to_string(),
                    _ => string(value)?,
                };
                (
                    string(path)?,
                    Selector::parse(&string(kind)?, &value).map_err(to_df)?,
                )
            }
            _ => {
                return plan_err!(
                    "next_iceberg(path [, snapshot_id | ref | 'timestamp', epoch_ms])"
                );
            }
        };
        let Ok(handle) = Handle::try_current() else {
            return plan_err!("next_iceberg needs Tokio");
        };
        if handle.runtime_flavor() == RuntimeFlavor::CurrentThread {
            return plan_err!("next_iceberg needs a multi-thread Tokio runtime");
        }
        let bind = NextTable::iceberg_with_formats(args.session(), path, selector, self.0.clone());
        Ok(Arc::new(tokio::task::block_in_place(|| {
            handle.block_on(bind)
        })?))
    }
}

impl NextTable {
    pub async fn iceberg(state: &dyn Session, path: String, selector: Selector) -> Result<Self> {
        Self::iceberg_with_formats(state, path, selector, defaults()).await
    }

    pub async fn iceberg_with_formats(
        state: &dyn Session,
        mut path: String,
        selector: Selector,
        formats: Formats,
    ) -> Result<Self> {
        let session = default_scandal_session();
        let limit = crate::host::memory_limit(state.runtime_env().memory_pool.memory_limit());
        let cache = Store::with_workers(limit, state.config().target_partitions());
        if !path.ends_with(".json") && !path.ends_with(".json.gz") {
            let dir = ListingTableUrl::parse(format!("{}/metadata/", path.trim_end_matches('/')))?;
            let store = state.runtime_env().object_store(dir.object_store())?;
            let mut listing = store.list(Some(dir.prefix()));
            let mut files = vec![];
            while let Some(entry) = listing.try_next().await? {
                if let Some(name) = entry.location.filename()
                    && (name.contains(".metadata.json") || name == "version-hint.text")
                {
                    let mut url = dir.get_url().clone();
                    url.path_segments_mut()
                        .map_err(|_| plan_datafusion_err!("invalid Iceberg directory"))?
                        .pop_if_empty()
                        .push(name);
                    files.push(url.to_string());
                }
            }
            let hint = if let Some(hint) = files.iter().find(|p| p.ends_with("/version-hint.text"))
            {
                let addr = Files::new(
                    vec![Location::parse(state, hint)?],
                    Arc::clone(&cache),
                    None,
                    formats.clone(),
                )
                .map_err(to_df)?;
                Some(*addr.whole(&session, open::hint).await.map_err(to_df)?)
            } else {
                None
            };
            path = open::latest(files, hint).map_err(to_df)?;
        }
        let files = Files::new(vec![Location::parse(state, &path)?], cache, None, formats)
            .map_err(to_df)?;
        let table = files
            .whole(&session, |size| {
                open::metadata(&path, size, selector, &session)
            })
            .await
            .map_err(to_df)?;
        let empty = Plan::concat(table.dtype.clone(), vec![]).map_err(to_df)?;
        Self::from_plan(
            files,
            Arc::new(empty),
            session,
            Some((table, Arc::clone(state.runtime_env()))),
            None,
        )
    }

    pub(crate) async fn directory(
        &self,
        state: &dyn Session,
        table: &Table,
        filters: &[PushedPredicate],
    ) -> Result<Self> {
        let session = &self.0.session;
        let store = || Arc::clone(&self.0.files.1);
        let formats = &self.0.files.5;
        let Some(path) = table.list.as_deref() else {
            return Ok(self.clone());
        };
        let list = Files::new(
            vec![Location::parse(state, path)?],
            store(),
            None,
            formats.clone(),
        )
        .map_err(to_df)?;
        let filter = PushedPredicate::bind_conjunction(filters, &table.dtype).map_err(to_df)?;
        let listing = list
            .whole(session, |size| {
                let link = if list.are_local() {
                    Default::default()
                } else {
                    list.2.estimate()
                };
                table.manifests_with_link(size, filter.as_ref(), session, link, formats.clone())
            })
            .await
            .map_err(to_df)?;
        if listing.paths.is_empty() {
            return Ok(self.clone());
        }
        let locations = |paths: &[String]| {
            paths
                .iter()
                .map(|p| Location::parse(state, p))
                .collect::<Result<Vec<_>>>()
        };
        let manifests = Files::new(locations(&listing.paths)?, store(), None, formats.clone())
            .map_err(to_df)?;
        let plan = manifests
            .bind_load(
                Load::new(&listing.directory, session, &[]),
                Arc::new(tokio::sync::Notify::new()),
            )
            .await
            .map_err(to_df)?;
        if plan.objects().is_empty() {
            return Ok(self.clone());
        }
        let paths = plan
            .objects()
            .iter()
            .map(|(_, o)| String::from_utf8_lossy(&o.name).into_owned())
            .collect::<Vec<_>>();
        let files = Files::snapshot(locations(&paths)?, store(), formats.clone());
        for (i, o) in plan.objects().iter() {
            files.0.pinned[*i as usize].get_or_init(|| Arc::new(o.clone()));
        }
        Ok(
            Self::from_plan(files, Arc::clone(&plan), session.clone(), None, None)?
                .with_projection_pushdown(self.projection_pushdown()),
        )
    }
}
