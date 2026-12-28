//! Bind just the selected schema. Physical planning has the scan predicates.
use std::sync::Arc;

use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::logical_expr::Expr;
use futures::TryStreamExt;
use scandal_datafusion::{PushedPredicate, default_scandal_session, table_function::string_literal};
use scandal_next::plan::{Cell, Plan, Span};
use scandal_next::seam::Load;
use scandal_next::values::Store;
use scandal_next_iceberg::open::{self, Selector, Table};
use tokio::runtime::{Handle, RuntimeFlavor};
use vortex_session::VortexSession;

use crate::files::{Files, Location};
use crate::{NextTable, to_df};

#[derive(Debug)]
pub(crate) struct Iceberg;

impl TableFunctionImpl for Iceberg {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let string = |e| string_literal("next_iceberg", e);
        let (path, selector) = match args.exprs() {
            [path] => (string(path)?, Selector::Current),
            [path,Expr::Literal(ScalarValue::Int64(Some(id)),_)] => (string(path)?, Selector::Id(*id)),
            [path,name] => (string(path)?, Selector::Ref(string(name)?)),
            [path,kind,value] => {
                let value = match value {
                    Expr::Literal(ScalarValue::Int64(Some(n)),_) => n.to_string(),
                    _ => string(value)?,
                };
                (string(path)?, Selector::parse(&string(kind)?, &value).map_err(to_df)?)
            }
            _ => return plan_err!("next_iceberg(path [, snapshot_id | ref | 'timestamp', epoch_ms])"),
        };
        let Ok(handle) = Handle::try_current() else { return plan_err!("next_iceberg needs Tokio") };
        if handle.runtime_flavor() == RuntimeFlavor::CurrentThread { return plan_err!("next_iceberg needs a multi-thread Tokio runtime") }
        let bind = NextTable::iceberg(args.session(),path,selector);
        Ok(Arc::new(tokio::task::block_in_place(|| handle.block_on(bind))?))
    }
}

async fn single(state: &dyn Session, path: &str, store: Arc<Store>) -> Result<(Arc<Files>,u64)> {
    let files = Files::new(vec![Location::parse(state,path)?],store,None).map_err(to_df)?;
    files.read(Span {object:0, offset:0, len:0}).await.map_err(to_df)?;
    let size = files.0.version(0).unwrap().len();
    Ok((files,size))
}

async fn load<T: Send+Sync+'static>(cell:&Cell<T>, session:&VortexSession, files:&Arc<Files>) -> Result<Arc<T>> {
    let files = Arc::clone(files);
    Load::new(cell,session,&[]).run_async(move |span| {let f=Arc::clone(&files); async move { f.read(span).await }}, || async {}).await.map_err(to_df)
}

impl NextTable {
    pub async fn iceberg(state: &dyn Session, mut path:String, selector:Selector) -> Result<Self> {
        if !path.ends_with(".json") && !path.ends_with(".json.gz") {
            let dir = ListingTableUrl::parse(format!("{}/metadata/",path.trim_end_matches('/')))?;
            let store = state.runtime_env().object_store(dir.object_store())?;
            let mut listing = store.list(Some(dir.prefix()));
            let mut files = vec![];
            while let Some(entry) = listing.try_next().await? {
                if let Some(name) = entry.location.filename() {
                    let mut url = dir.get_url().clone();
                    url.path_segments_mut().unwrap().pop_if_empty().push(name);
                    files.push(url.to_string());
                }
            }
            path = open::latest(files).map_err(to_df)?;
        }
        let session = default_scandal_session();
        let limit = crate::host::memory_limit(state.runtime_env().memory_pool.memory_limit());
        let store = Store::with_workers(limit,state.config().target_partitions());
        let (files,size) = single(state,&path,store).await?;
        let table = load(&open::metadata(&path,size,selector,&session).map_err(to_df)?,&session,&files).await?;
        let empty = Plan::concat(table.dtype.clone(),vec![]).map_err(to_df)?;
        Self::from_plan(files,Arc::new(empty),session,Some(table))
    }

    pub(crate) async fn directory(&self,state:&dyn Session,table:&Table,filters:&[PushedPredicate]) -> Result<Self> {
        let session = &self.0.session;
        let store = || Arc::clone(&self.0.files.1);
        let (list,size) = single(state,table.list.as_deref().unwrap(),store()).await?;
        let filter = PushedPredicate::bind_conjunction(filters,&table.dtype).map_err(to_df)?;
        let listing = load(&table.manifests(size,filter.as_ref(),session).map_err(to_df)?,session,&list).await?;
        if listing.paths.is_empty() {return Ok(self.clone())}
        let locations = |paths:&[String]| paths.iter().map(|p| Location::parse(state,p)).collect::<Result<Vec<_>>>();
        let manifests = Files::new(locations(&listing.paths)?,store(),None).map_err(to_df)?;
        let plan = load(&listing.directory,session,&manifests).await?;
        if plan.objects().is_empty() {return Ok(self.clone())}
        let paths = plan.objects().iter().map(|(_,o)| String::from_utf8_lossy(&o.name).into_owned()).collect::<Vec<_>>();
        let files = Files::new(locations(&paths)?,store(),None).map_err(to_df)?;
        for (i,o) in plan.objects().iter() { files.0.pinned[*i as usize].get_or_init(|| Arc::new(o.clone())); }
        Ok(Self::from_plan(files,Arc::clone(&plan),session.clone(),None)?.with_projection_pushdown(self.projection_pushdown()))
    }
}
