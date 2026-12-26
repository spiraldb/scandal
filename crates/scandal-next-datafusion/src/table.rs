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
use scandal_datafusion::{PushedPredicate, TranslatedFilter, default_scandal_session, translate_logical_expr};
use scandal_next::condition::ZoneTable;
use scandal_next::plan::{Cell, Directory, Evidence, Plan};
use scandal_next::scan::Engine;
use scandal_next::seam::load_many;
use vortex_arrow::ArrowSessionExt;
use vortex_session::VortexSession;

use crate::exec::NextExec;
use crate::files::Files;
use crate::to_df;

/// A table over local Parquet or Vortex files of one type.
#[derive(Clone)]
pub struct NextTable(pub(crate) Arc<Inner>, bool, Option<Engine>);

pub(crate) struct Inner {
    pub files: Arc<Files>,
    pub plan: Arc<Plan>,
    pub schema: SchemaRef,
    pub session: VortexSession,
    pub columns: Option<Vec<OnceLock<ColumnStatistics>>>,
    pub zones: Arc<[OnceLock<Cell<ZoneTable>>]>,
}

impl fmt::Debug for NextTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "NextTable({:?})", self.0.plan) }
}

impl NextTable {
    /// Reads the first footer for the schema. Other files are checked when scanned.
    pub async fn open(paths: impl IntoIterator<Item = impl Into<PathBuf>>) -> Result<Self> {
        let paths: Vec<PathBuf> = paths.into_iter().map(Into::into).collect();
        let session = default_scandal_session();
        let opening = tokio::task::spawn_blocking(move || {
            let (files, roots) = Files::open(paths, &session)?;
            let first = load_many(&roots[0], &session, &files.objects, 8, |span| files.read(span))?;
            Ok((Arc::new(files), Directory::from_first(Arc::clone(&first), roots)?, session))
        });
        let (files, plan, session) = opening.await.map_err(|error| DataFusionError::External(Box::new(error)))?.map_err(to_df)?;
        let schema = Arc::new(session.arrow().to_arrow_schema(plan.dtype()).map_err(to_df)?);
        let columns = plan.is_dense().then(|| vec![OnceLock::new(); schema.fields().len()]);
        // Only a single file shares coordinates with the table. Publish
        // conversions already done for DataFusion, never force a new one.
        let zones: Arc<[_]> = if files.len() == 1 {
            (0..schema.fields().len()).map(|_| OnceLock::<Cell<ZoneTable>>::new()).collect()
        } else { Arc::from([]) };
        let plan = if zones.is_empty() { plan } else {
            let catalog = zones.clone();
            let evidence = Evidence::Zones(Arc::new(move |path| {
                let [field] = path else { return None };
                catalog.get(field.0)?.get().cloned()
            }));
            let table = Plan::concat(plan.dtype().clone(), vec![plan]).map_err(to_df)?;
            Arc::new(table.with_evidence(evidence))
        };
        Ok(Self(Arc::new(Inner { files, plan, schema, session, columns, zones }), true, None))
    }

    /// Allow DataFusion to hand scalar output expressions to the scan.
    pub fn with_projection_pushdown(mut self, enabled: bool) -> Self { self.1 = enabled; self }

    pub(crate) fn projection_pushdown(&self) -> bool { self.1 }

    /// The engine that runs the scans of this table, for comparing the two in one process. It goes
    /// with the switch.
    pub fn with_engine(mut self, engine: Engine) -> Self { self.2 = Some(engine); self }

    pub(crate) fn engine(&self) -> Option<Engine> { self.2 }

    pub fn files(&self) -> &Files { &self.0.files }

    fn translate(&self, filter: &Expr) -> TranslatedFilter {
        // The optimizer asks with the name of the table on every column.
        let filter = &unnormalize_col(filter.clone());
        let translated = translate_logical_expr(filter, &self.0.schema, &self.0.session);
        // The type that is scanned may differ from what the schema converts back to.
        match &translated {
            TranslatedFilter::Exact(p) | TranslatedFilter::Inexact(p) if p.bind(self.0.plan.dtype()).is_err() => TranslatedFilter::Unsupported,
            _ => translated,
        }
    }
}

#[async_trait]
impl TableProvider for NextTable {
    fn schema(&self) -> SchemaRef { Arc::clone(&self.0.schema) }
    fn table_type(&self) -> TableType { TableType::Base }

    /// Exact filters are evaluated here on every row. DataFusion evaluates the others again.
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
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

    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        self.0.files.validate().map_err(to_df)?;
        let translated: Vec<_> = filters.iter().map(|filter| self.translate(filter)).collect();
        // Rows that DataFusion still has to reject must not count.
        let limit = limit.filter(|_| translated.iter().all(TranslatedFilter::is_exact));
        let filters: Vec<PushedPredicate> = translated.into_iter().filter_map(TranslatedFilter::into_predicate).collect();
        let projection = projection.map_or_else(|| (0..self.0.schema.fields().len()).collect(), <[usize]>::to_vec);
        let partitions = NextExec::useful_partitions(self.0.plan.rows(), state.config().target_partitions());
        Ok(Arc::new(NextExec::try_new(self.clone(), projection, filters, limit, partitions)?))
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
