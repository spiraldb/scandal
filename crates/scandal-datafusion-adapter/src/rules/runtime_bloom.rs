//! Match existing DataFusion predicates with available membership indexes.
//! The join owns key collection, partition completion and publication.
//! Scandal consumes its dynamic expression just like a pushed predicate.

use arrow_schema::DataType;
use datafusion::common::Result as DFResult;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use scandal::compile::MembershipClause;
use scandal::format::IndexProbeCounters;
use scandal::plan::FieldOrdinal;
use std::any::Any;
use std::sync::Arc;

use crate::exec::{ScandalExec, ScandalProjectExec};
use crate::expr::extract_dynamic_field_ordinals;

/// Host-built membership evidence bound to a single physical snapshot.
/// Implementations must reject incompatible roots and field mappings.
pub trait MembershipIndex: std::fmt::Debug + Send + Sync {
    fn compatible_with(
        &self,
        root: &Arc<scandal::plan::Plan>,
        schema: &arrow_schema::Schema,
    ) -> bool;
    fn has_column(&self, column: FieldOrdinal) -> bool;
    fn bind(
        self: Arc<Self>,
        table: vortex_array::dtype::DType,
        counters: Arc<IndexProbeCounters>,
    ) -> Arc<dyn scandal::plan::RootIndex>;
}

/// Snapshot of runtime Bloom secondary-index (`SecondaryIndex::eval_index`) probes and pruned zones.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct RuntimeBloomTelemetry {
    /// Total admitted membership probes.
    pub index_probes: u64,
    /// Logical zones eliminated by Bloom probes. A Parquet row group may contain multiple page zones.
    pub zones_pruned_by_index: u64,
}

/// Runtime Bloom secondary-index attachment carried by [`ScandalExec`].
#[derive(Debug)]
pub struct RuntimeBloomAttachment {
    monitored_cols: Vec<FieldOrdinal>,
    counters: Arc<IndexProbeCounters>,
}

impl RuntimeBloomAttachment {
    /// Creates a [`RuntimeBloomAttachment`] monitoring `monitored_cols` for `DynamicFilterPhysicalExpr`
    /// or static `IN`-list predicates.
    #[must_use]
    pub fn new(mut monitored_cols: Vec<FieldOrdinal>) -> Self {
        monitored_cols.sort_unstable();
        monitored_cols.dedup();
        Self {
            monitored_cols,
            counters: Arc::new(IndexProbeCounters::default()),
        }
    }

    /// Returns a live [`RuntimeBloomTelemetry`] snapshot of secondary-index probes and pruned zones.
    #[must_use]
    pub fn telemetry(&self) -> RuntimeBloomTelemetry {
        let counts = self.counters.snapshot();
        RuntimeBloomTelemetry {
            index_probes: counts.probes,
            zones_pruned_by_index: counts.zones_pruned,
        }
    }

    /// The counters format-owned indexes record their probes in.
    pub(crate) fn index_probes(&self) -> Arc<IndexProbeCounters> {
        Arc::clone(&self.counters)
    }

    pub(crate) fn monitored_cols(&self) -> &[FieldOrdinal] {
        &self.monitored_cols
    }

    /// A reset plan starts a new set of counters. Clones within a running
    /// execution share one attachment so stream telemetry reaches the plan.
    pub(crate) fn reset(&self) -> Self {
        Self {
            monitored_cols: self.monitored_cols.clone(),
            counters: Arc::default(),
        }
    }
}

/// Annotate scans after DataFusion has delivered static and dynamic filters.
/// The host controls enumerable join keys through
/// `hash_join_inlist_pushdown_max_distinct_values` and
/// `hash_join_inlist_pushdown_max_size`. A hash lookup without enumerable
/// keys still filters rows, but cannot establish absence in a Bloom filter.
#[derive(Debug, Default, Clone)]
pub struct RuntimeBloomFilterPushdown;

impl RuntimeBloomFilterPushdown {
    /// Create the rule for use after DataFusion's post-optimization filter pushdown.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for RuntimeBloomFilterPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let after_scans = plan.transform_up(|node| {
            if let Some(scandal) = (node.as_ref() as &dyn Any).downcast_ref::<ScandalExec>()
                && let Some(rewritten) = attach_indexes(scandal)
            {
                return Ok(Transformed::yes(Arc::new(rewritten)));
            }
            if let Some(proj) = (node.as_ref() as &dyn Any).downcast_ref::<ScandalProjectExec>()
                && let Some(rewritten_scan) = attach_indexes(proj.source())
            {
                return Ok(Transformed::yes(Arc::new(
                    proj.with_source(Arc::new(rewritten_scan))?,
                )));
            }
            Ok(Transformed::no(node))
        })?;

        Ok(after_scans.data)
    }

    fn name(&self) -> &'static str {
        "scandal_runtime_bloom_filter_pushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Whether some file keeps a membership index on `col`: one its format owns, as the table plan
/// says, or the host-built Vortex sidecar.
fn has_bloom_index_for_col(scandal: &ScandalExec, col: FieldOrdinal) -> bool {
    let format_owned = scandal.table().plan().has_membership_index(col);
    let sidecar = scandal
        .config()
        .membership_index
        .as_ref()
        .is_some_and(|idx| idx.has_column(col));
    format_owned || sidecar
}

fn is_bloom_eligible_arrow_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

fn attach_indexes(scandal: &ScandalExec) -> Option<ScandalExec> {
    if scandal.dynamic_filters().is_empty() && scandal.pushed_predicates().is_empty() {
        return None;
    }
    let mut cols = extract_dynamic_field_ordinals(
        scandal.dynamic_filters(),
        scandal.projection(),
        scandal.table_schema().as_ref(),
    );
    let root_dt = scandal.table().plan().dtype();
    for pred in scandal.pushed_predicates() {
        if let Ok(bound) = pred.bind(root_dt) {
            for c in MembershipClause::extract_all(&bound) {
                if !cols.contains(&c.column) {
                    cols.push(c.column);
                }
            }
        }
    }
    cols.retain(|c| {
        scandal
            .table_schema()
            .fields()
            .get(c.0)
            .is_some_and(|f| is_bloom_eligible_arrow_type(f.data_type()))
            && has_bloom_index_for_col(scandal, *c)
    });
    if cols.is_empty() {
        return None;
    }
    if let Some(existing) = scandal.runtime_bloom() {
        let cur = existing.monitored_cols();
        if cols.iter().all(|c| cur.contains(c)) {
            return None;
        }
        cols.extend_from_slice(cur);
    }
    let attachment = Arc::new(RuntimeBloomAttachment::new(cols));
    Some(scandal.clone_with_runtime_bloom(attachment))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Date32Array, RecordBatch};
    use datafusion::catalog::TableProvider;
    use datafusion::common::ScalarValue;
    use datafusion::common::config::ConfigOptions;
    use datafusion::physical_expr::expressions::{col, in_list, lit};
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::prelude::SessionContext;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use scandal::plan::FieldOrdinal;

    use super::RuntimeBloomFilterPushdown;
    use crate::{ScandalExec, ScandalTableConfig, ScandalTableProvider};

    #[tokio::test]
    async fn bloom_rule_attaches_on_date32_column_with_parquet_bloom()
    -> Result<(), Box<dyn std::error::Error>> {
        let batch = RecordBatch::try_from_iter([(
            "d",
            Arc::new(Date32Array::from(vec![19_000, 19_001, 19_002, 19_003])) as ArrayRef,
        )])?;
        let props = WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))?;
        writer.write(&batch)?;
        let path = Path::from("bloom_date32.parquet");
        let store = Arc::new(InMemory::new());
        store.put(&path, writer.into_inner()?.into()).await?;

        let provider = ScandalTableProvider::try_from_object_store(
            Arc::new(scandal_parquet::ParquetFormat::new(
                scandal_parquet::ParquetSession::new(),
            )),
            store,
            vec![path],
            ScandalTableConfig::default(),
        )
        .await?;
        let ctx = SessionContext::new();
        let scan = provider.scan(&ctx.state(), None, &[], None).await?;
        let scandal = scan.downcast_ref::<ScandalExec>().ok_or("expected scan")?;
        let d_col = col("d", &scan.schema())?;
        let in_list = in_list(
            d_col,
            vec![
                lit(ScalarValue::Date32(Some(19_000))),
                lit(ScalarValue::Date32(Some(19_999))),
            ],
            &false,
            scan.schema().as_ref(),
        )?;
        let translated = crate::translate_physical_expr(
            &in_list,
            scandal.projection(),
            scandal.table_schema().as_ref(),
            scandal.vortex_session(),
        );
        let pred = translated
            .into_predicate()
            .ok_or("expected Date32 IN list predicate to translate")?;
        let filtered = Arc::new(scandal.clone_with_table_filters(vec![pred], vec![]));
        let optimized =
            RuntimeBloomFilterPushdown::new().optimize(filtered, &ConfigOptions::default())?;
        let optimized_scan = optimized
            .downcast_ref::<ScandalExec>()
            .ok_or("expected ScandalExec")?;
        let attachment = optimized_scan
            .runtime_bloom()
            .ok_or("expected RuntimeBloomAttachment on Date32 column")?;
        assert_eq!(attachment.monitored_cols(), &[FieldOrdinal(0)]);
        Ok(())
    }
}
