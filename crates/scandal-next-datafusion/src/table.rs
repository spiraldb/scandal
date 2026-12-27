//! The table: what it can take over from DataFusion.

use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{ColumnStatistics, DataFusionError, Result};
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use scandal_datafusion::expr::is_infallible;
use scandal_datafusion::{
    PushedPredicate, TranslatedFilter, default_scandal_session, translate_logical_expr,
};
use scandal_next::plan::{Directory, Plan};
use scandal_next::scan::Memory;
use scandal_next::values::Store;
use vortex_arrow::ArrowSessionExt;
use vortex_session::VortexSession;

use crate::exec::NextExec;
use crate::files::{Files, Location};
use crate::to_df;

/// A table over Parquet or Vortex files of one type.
#[derive(Clone)]
pub struct NextTable(pub(crate) Arc<Inner>, bool);

pub(crate) struct Inner {
    pub files: Arc<Files>,
    pub plan: Arc<Plan>,
    pub schema: SchemaRef,
    pub session: VortexSession,
    pub columns: Option<Vec<OnceLock<ColumnStatistics>>>,
}

impl fmt::Debug for NextTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NextTable({:?})", self.0.plan)
    }
}

impl NextTable {
    /// A table over local files. Reads the first footer for the schema. Other files are checked when scanned.
    pub async fn open(paths: impl IntoIterator<Item = impl Into<PathBuf>>) -> Result<Self> {
        // The runtime already knows its width. Rediscovering the machine
        // on each bind walks the cgroup hierarchy on Linux.
        let workers = tokio::runtime::Handle::try_current()
            .map_or(1, |runtime| runtime.metrics().num_workers());
        let store = Store::with_workers(scandal_next::scan::Config::DEFAULT_MEMORY, workers);
        Self::open_with_store(paths, store).await
    }

    /// Reuse completed metadata across binds of local tables.
    pub async fn open_with_store(
        paths: impl IntoIterator<Item = impl Into<PathBuf>>,
        store: Arc<Store>,
    ) -> Result<Self> {
        Self::open_all(
            paths
                .into_iter()
                .map(|path| Location::Path(path.into()))
                .collect(),
            Memory::new(usize::MAX),
            store,
        )
        .await
    }

    /// The same for anything that the session has an object store for.
    pub async fn open_in(
        state: &dyn Session,
        locations: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Self> {
        let limit = crate::host::memory_limit(state.runtime_env().memory_pool.memory_limit());
        Self::open_in_with_store(
            state,
            locations,
            Store::with_workers(limit, state.config().target_partitions()),
        )
        .await
    }

    /// Scope the store to one object namespace and access policy.
    pub async fn open_in_with_store(
        state: &dyn Session,
        locations: impl IntoIterator<Item = impl AsRef<str>>,
        store: Arc<Store>,
    ) -> Result<Self> {
        let pool = &state.runtime_env().memory_pool;
        let limit = crate::host::memory_limit(pool.memory_limit());
        Self::open_all(
            locations
                .into_iter()
                .map(|location| Location::parse(state, location.as_ref()))
                .collect::<Result<_>>()?,
            Memory::shared(Arc::as_ptr(pool).cast::<()>() as usize, limit),
            store,
        )
        .await
    }

    async fn open_all(places: Vec<Location>, bank: Arc<Memory>, store: Arc<Store>) -> Result<Self> {
        let session = default_scandal_session();
        let files = Files::open_with(places, store).await.map_err(to_df)?;
        let root = files
            .footer(0, &session)
            .ok_or_else(|| DataFusionError::Execution("missing schema footer".into()))?;
        let first = files.load(&root, &session, bank).await.map_err(to_df)?;
        let directory = Arc::clone(&files);
        let recipes = session.clone();
        let plan = Directory::discover(Arc::clone(&first), files.len(), move |i| {
            directory.footer(i, &recipes)
        })
        .map_err(to_df)?;
        let schema = Arc::new(
            session
                .arrow()
                .to_arrow_schema(plan.dtype())
                .map_err(to_df)?,
        );
        let columns = plan
            .is_dense()
            .then(|| vec![OnceLock::new(); schema.fields().len()]);
        Ok(Self(
            Arc::new(Inner {
                files,
                plan,
                schema,
                session,
                columns,
            }),
            true,
        ))
    }

    /// Allow DataFusion to hand scalar output expressions to the scan.
    pub fn with_projection_pushdown(mut self, enabled: bool) -> Self {
        self.1 = enabled;
        self
    }

    pub(crate) fn projection_pushdown(&self) -> bool {
        self.1
    }

    pub fn files(&self) -> &Files {
        &self.0.files
    }

    fn translate(&self, filter: &Expr) -> TranslatedFilter {
        // The optimizer asks with the name of the table on every column.
        let filter = &unnormalize_col(filter.clone());
        let translated = translate_logical_expr(filter, &self.0.schema, &self.0.session);
        // The type that is scanned may differ from what the schema converts back to.
        match &translated {
            TranslatedFilter::Exact(p) | TranslatedFilter::Inexact(p)
                if p.bind(self.0.plan.dtype()).is_err() =>
            {
                TranslatedFilter::Unsupported
            }
            _ => translated,
        }
    }
}

#[async_trait]
impl TableProvider for NextTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.0.schema)
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// Exact filters are evaluated here on every row. DataFusion evaluates the others again.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // A filter that can fail may rely on those before it, so all of them have to be here in full.
        let mut guarded = true;
        Ok(filters.iter().map(|filter| {
            let translated = self.translate(filter);
            let safe = guarded || matches!(&translated, TranslatedFilter::Exact(p) | TranslatedFilter::Inexact(p) if is_infallible(p.expr()));
            let support = match translated {
                TranslatedFilter::Exact(_) if safe => TableProviderFilterPushDown::Exact,
                TranslatedFilter::Inexact(_) if safe => TableProviderFilterPushDown::Inexact,
                _ => TableProviderFilterPushDown::Unsupported,
            };
            guarded &= support == TableProviderFilterPushDown::Exact;
            support
        }).collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.0.files.validate(None).await.map_err(to_df)?;
        let translated: Vec<_> = filters
            .iter()
            .map(|filter| self.translate(filter))
            .collect();
        // Rows that DataFusion still has to reject must not count.
        let limit = limit.filter(|_| translated.iter().all(TranslatedFilter::is_exact));
        let filters: Vec<PushedPredicate> = translated
            .into_iter()
            .filter_map(TranslatedFilter::into_predicate)
            .collect();
        let projection = projection.map_or_else(
            || (0..self.0.schema.fields().len()).collect(),
            <[usize]>::to_vec,
        );
        let partitions = state.config().target_partitions();
        Ok(Arc::new(NextExec::try_new(
            self.clone(),
            projection,
            filters,
            limit,
            partitions,
        )?))
    }
}

#[cfg(test)]
mod tests {
    use super::NextTable;

    #[tokio::test]
    async fn bind_names_the_bad_footer() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("bad-footer.parquet");
        std::fs::write(&file, b"invalid footer").unwrap();
        let error = NextTable::open([file]).await.unwrap_err().to_string();
        assert!(error.contains("bad-footer.parquet"), "{error}");
    }
}
