//! The table: what it can take over from DataFusion.

use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use arrow_schema::{DataType, Field, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{ColumnStatistics, Result};
use datafusion::common::{ScalarValue, plan_datafusion_err};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use futures::{StreamExt, TryStreamExt, stream};
use scandal::operator::scan::ColumnFacts;
use scandal_datafusion::expr::is_infallible;
use scandal_datafusion::{TranslatedFilter, default_scandal_session, translate_logical_expr};
use scandal_next::plan::{Directory, Plan};
use scandal_next::scan::Memory;
use scandal_next::values::Store;
use vortex_array::ExecutionCtx;
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowSessionExt;
use vortex_session::VortexSession;

use crate::exec::NextExec;
use crate::files::{Files, Location, Version};
use crate::lookup::Selection;
use crate::sources::{Input, expand};
use crate::{Formats, to_df};
use scandal_next::format::Table;

/// A pinned file collection or table snapshot.
#[derive(Clone)]
pub struct NextTable(pub(crate) Arc<Inner>, bool, pub(super) Option<SchemaRef>);

pub(crate) struct Inner {
    pub positions: tokio::sync::OnceCell<NextTable>,
    pub snapshot: Option<(Arc<dyn Table>, Arc<RuntimeEnv>)>,
    pub files: Arc<Files>,
    pub plan: Arc<Plan>,
    pub schema: SchemaRef,
    pub session: VortexSession,
    pub columns: Vec<OnceLock<ColumnStatistics>>,
    pub facts: Vec<OnceLock<ColumnFacts>>,
}

impl fmt::Debug for NextTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NextTable({:?})", self.0.plan)
    }
}

impl NextTable {
    /// A listing takes the union of file schemas. Explicit file lists keep
    /// the first schema and check subsequent files when scanned.
    pub async fn open(
        paths: impl IntoIterator<Item = impl Into<PathBuf>>,
        formats: Formats,
    ) -> Result<Self> {
        // The runtime already knows its width. Rediscovering the machine
        // on each bind walks the cgroup hierarchy on Linux.
        let workers = tokio::runtime::Handle::try_current()
            .map_or(1, |runtime| runtime.metrics().num_workers());
        let store = Store::with_workers(scandal_next::scan::Config::DEFAULT_MEMORY, workers);
        Self::open_with_store(paths, store, formats).await
    }

    /// Reuse completed metadata across binds of local tables.
    pub async fn open_with_store(
        paths: impl IntoIterator<Item = impl Into<PathBuf>>,
        store: Arc<Store>,
        formats: Formats,
    ) -> Result<Self> {
        formats.validate().map_err(to_df)?;
        let mut inputs = Vec::new();
        for path in paths {
            let path = path.into();
            if path.is_dir() || path.to_string_lossy().contains(['*', '?', '[']) {
                let state = datafusion::prelude::SessionContext::new().state();
                inputs
                    .extend(expand(&state, [path.to_string_lossy()], &formats, None, None).await?);
            } else {
                inputs.push((Location::Path(path), None));
            }
        }
        Self::open_all(
            inputs,
            Memory::new(usize::MAX),
            store,
            None,
            vec![],
            1,
            formats,
        )
        .await
    }

    /// The same for anything that the session has an object store for.
    pub async fn open_in(
        state: &dyn Session,
        locations: impl IntoIterator<Item = impl AsRef<str>>,
        formats: Formats,
    ) -> Result<Self> {
        Self::open_in_with_formats(state, locations, formats).await
    }

    pub async fn open_in_with_formats(
        state: &dyn Session,
        locations: impl IntoIterator<Item = impl AsRef<str>>,
        formats: Formats,
    ) -> Result<Self> {
        formats.validate().map_err(to_df)?;
        Self::bind(
            state,
            expand(state, locations, &formats, None, None).await?,
            None,
            None,
            formats,
        )
        .await
    }

    /// Scope the store to one object namespace and access policy.
    pub async fn open_in_with_store(
        state: &dyn Session,
        locations: impl IntoIterator<Item = impl AsRef<str>>,
        store: Arc<Store>,
        formats: Formats,
    ) -> Result<Self> {
        formats.validate().map_err(to_df)?;
        Self::bind(
            state,
            expand(state, locations, &formats, None, None).await?,
            Some(store),
            None,
            formats,
        )
        .await
    }

    pub(crate) async fn bind(
        state: &dyn Session,
        inputs: Vec<Input>,
        store: Option<Arc<Store>>,
        table: Option<Selection>,
        formats: Formats,
    ) -> Result<Self> {
        let pool = &state.runtime_env().memory_pool;
        let limit = crate::host::memory_limit(pool.memory_limit());
        let store =
            store.unwrap_or_else(|| Store::with_workers(limit, state.config().target_partitions()));
        Self::open_all(
            inputs,
            Memory::shared(Arc::as_ptr(pool).cast::<()>() as usize, limit),
            store,
            table,
            vec![],
            state.config().target_partitions(),
            formats,
        )
        .await
    }

    /// As for a DataFusion listing, partition names and Arrow types come from the caller.
    pub async fn open_partitioned(
        state: &dyn Session,
        locations: impl IntoIterator<Item = impl AsRef<str>>,
        keys: &[(String, DataType)],
        filename: Option<&str>,
        formats: Formats,
    ) -> Result<Self> {
        formats.validate().map_err(to_df)?;
        let inputs = expand(state, locations, &formats, None, None).await?;
        let paths = inputs
            .iter()
            .map(|(place, _)| match place {
                Location::Path(path) => path.to_string_lossy().into_owned(),
                Location::Object(_, url) => url.to_string(),
            })
            .collect::<Vec<_>>();
        let session = default_scandal_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let mut columns = Vec::new();
        for (key, ty) in keys {
            let field = Field::new(key, ty.clone(), true);
            let values = paths
                .iter()
                .map(|path| {
                    let value = path
                        .split('/')
                        .rev()
                        .skip(1)
                        .filter_map(|p| p.split_once('='))
                        .find(|(name, _)| name == key)
                        .ok_or_else(|| plan_datafusion_err!("no partition {key} in {path}"))?
                        .1;
                    let scalar = if value == "__HIVE_DEFAULT_PARTITION__" {
                        ScalarValue::try_from(ty)?
                    } else {
                        ScalarValue::try_from_string(value.into(), ty)?
                    };
                    session
                        .arrow()
                        .from_arrow_array(scalar.to_array()?, &field)
                        .map_err(to_df)?
                        .execute_scalar(0, &mut ctx)
                        .map_err(to_df)
                })
                .collect::<Result<_>>()?;
            columns.push((key.clone(), values));
        }
        if let Some(name) = filename {
            columns.push((
                name.into(),
                paths.iter().map(|s| Scalar::from(s.as_str())).collect(),
            ));
        }
        let pool = &state.runtime_env().memory_pool;
        let limit = crate::host::memory_limit(pool.memory_limit());
        let store = Store::with_workers(limit, state.config().target_partitions());
        Self::open_all(
            inputs,
            Memory::shared(Arc::as_ptr(pool).cast::<()>() as usize, limit),
            store,
            None,
            columns,
            1,
            formats,
        )
        .await
    }

    async fn open_all(
        inputs: Vec<Input>,
        bank: Arc<Memory>,
        store: Arc<Store>,
        table: Option<Selection>,
        columns: Vec<(String, Vec<Scalar>)>,
        concurrency: usize,
        formats: Formats,
    ) -> Result<Self> {
        let session = default_scandal_session();
        let union =
            columns.is_empty() && inputs.len() > 1 && inputs.iter().any(|(_, meta)| meta.is_some());
        let (places, metadata): (Vec<_>, Vec<_>) = inputs.into_iter().unzip();
        if table.is_none() {
            for place in &places {
                place.format(&formats).map_err(to_df)?;
            }
        }
        let files = Files::new(places, store, table, formats).map_err(to_df)?;
        for (i, meta) in metadata.into_iter().enumerate() {
            if let Some(meta) = meta
                && matches!(files.0.locations[i], Location::Object(..))
            {
                files.0.pin(i, Version::Store(meta)).map_err(to_df)?;
            }
        }
        let mut ctx = ExecutionCtx::new(session.clone());
        let load = |i| files.load(i, &session, Arc::clone(&bank));
        let plan = if union {
            let plans = stream::iter(0..files.len())
                .map(load)
                .buffered(concurrency.max(1))
                .try_collect()
                .await
                .map_err(to_df)?;
            Directory::union(plans, columns, &mut ctx, scandal_next::plan::Names::Exact)
        } else {
            let sample = futures::future::try_join_all(Directory::sample(files.len()).map(load))
                .await
                .map_err(to_df)?;
            let directory = Arc::clone(&files);
            let recipes = session.clone();
            Directory::with_columns(
                sample,
                files.len(),
                move |i| directory.footer(i, &recipes),
                columns,
                &mut ctx,
                scandal_next::plan::Names::Exact,
            )
        }
        .map_err(to_df)?;
        Self::from_plan(files, plan, session, None)
    }

    pub(crate) fn from_plan(
        files: Arc<Files>,
        plan: Arc<Plan>,
        session: VortexSession,
        snapshot: Option<(Arc<dyn Table>, Arc<RuntimeEnv>)>,
    ) -> Result<Self> {
        let schema = Arc::new(
            session
                .arrow()
                .to_arrow_schema(plan.dtype())
                .map_err(to_df)?,
        );
        let columns = vec![OnceLock::new(); schema.fields().len()];
        Ok(Self(
            Arc::new(Inner {
                snapshot,
                positions: Default::default(),
                files,
                plan,
                facts: vec![OnceLock::new(); schema.fields().len()],
                schema,
                session,
                columns,
            }),
            true,
            None,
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

    /// Register this pinned directory with a named physical address column.
    pub async fn with_position(mut self, name: &str) -> Result<Self> {
        self = self.position_source().await?;
        let schema = &self.0.schema;
        if name.is_empty() || schema.index_of(name).is_ok() || self.2.is_some() {
            return datafusion::common::plan_err!("invalid position column {name}");
        }
        let mut fields = schema.fields().to_vec();
        fields.push(Arc::new(Field::new(name, DataType::UInt64, false)));
        self.2 = Some(Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            schema.metadata().clone(),
        )));
        Ok(self)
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
        self.2.clone().unwrap_or_else(|| Arc::clone(&self.0.schema))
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
            if let Some(schema) = &self.2 {
                if crate::exec::position::restriction(schema, filter).is_some() {
                    return TableProviderFilterPushDown::Exact;
                }
                if filter.column_refs().iter().any(|c| c.name == *schema.field(self.0.schema.fields().len()).name()) {
                    guarded = false;
                    return TableProviderFilterPushDown::Unsupported;
                }
            }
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
        let mut rows: Option<scandal::kernel::RowSet> = None;
        let mut predicates = Vec::new();
        let mut limit = limit;
        for filter in filters {
            if let Some(ids) = self
                .2
                .as_ref()
                .and_then(|s| crate::exec::position::restriction(s, filter))
            {
                rows = Some(match rows {
                    None => ids,
                    Some(old) => old.intersect(&ids),
                });
                continue;
            }
            let translated = self.translate(filter);
            // Rows that DataFusion still has to reject must not count.
            if !translated.is_exact() {
                limit = None;
            }
            predicates.extend(translated.into_predicate());
        }
        let projection = projection.map_or_else(
            || (0..self.schema().fields().len()).collect(),
            <[usize]>::to_vec,
        );
        let table = match &self.0.snapshot {
            Some((t, _)) => self.directory(state, t, &predicates).await?,
            _ => self.clone(),
        };
        let mut scan = NextExec::try_new(
            table,
            projection,
            predicates,
            limit,
            state.config().target_partitions(),
        )?;
        scan.addresses = rows;
        Ok(Arc::new(scan))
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
        let error = NextTable::open([file], scandal_next_formats::defaults())
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("bad-footer.parquet"), "{error}");
    }
}
