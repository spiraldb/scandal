//! The narrow sort sees root positions. Reopening the same concatenation of
//! file snapshots gives every (file, position) the same address in both scans.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, SortOptions};
use async_trait::async_trait;
use datafusion::arrow::array::{RecordBatch, UInt64Array};
use datafusion::arrow::compute::{concat_batches, take_record_batch};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, PlanProperties};
use scandal::kernel::RowSet;
use scandal_datafusion::exec::ScanEmit;
use scandal_datafusion::expr::{extract_dynamic_field_ordinals, rebind_columns};
use scandal_datafusion::rules::topk_probe::{HydrateMetrics, ROW_ADDR_ROW_IDX_COL, TopKSource};
use scandal_tokio::arrow_export::ArrowBatchExport;
use vortex_array::VortexSessionExecute;
use vortex_arrow::{ArrowExportOptions, CompactBuffers};

use super::{FieldOrdinal, NextExec, TopK};
use crate::to_df;

impl NextExec {
    pub(crate) fn ranked(plan: &dyn ExecutionPlan, slot: usize, options: SortOptions, fetch: usize)
        -> Option<Arc<dyn ExecutionPlan>> {
        let scan = plan.downcast_ref::<Self>()?;
        if !matches!(scan.emit, ScanEmit::Columns) || scan.limit.is_some() { return None }
        let field = FieldOrdinal(*scan.projection.get(slot)?);
        let mut next = scan.fresh();
        next.top_k = Some(TopK { field, descending: options.descending, fetch: fetch as u64 });
        Some(Arc::new(next))
    }


    /// The physical projection excludes the virtual row address.
    pub(super) fn positioned(&self) -> bool {
        self.schema().fields().len() > self.schema.fields().len()
    }
}

pub(super) fn with_positions(batch: RecordBatch, schema: &SchemaRef, ids: Vec<u64>) -> Result<RecordBatch> {
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(UInt64Array::from(ids)));
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

#[async_trait]
impl TopKSource for NextExec {
    fn topk_input(&self) -> Option<(&Self, Option<&ProjectionExec>)> {
        (matches!(self.emit, ScanEmit::Columns) && self.limit.is_none() && !self.positioned()
            && self.schema.field_with_name(ROW_ADDR_ROW_IDX_COL).is_err()).then_some((self, None))
    }

    fn table_projection(&self) -> &[usize] { &self.projection }

    fn dynamic_columns(&self) -> Vec<usize> {
        extract_dynamic_field_ordinals(&self.dynamic, &self.projection, &self.table.0.schema)
            .into_iter().map(|field| field.0).collect()
    }

    fn narrow(&self, columns: Vec<usize>, _: Option<(usize, SortOptions)>) -> Result<Self> {
        let mut scan = Self::try_new(self.table.clone(), columns, self.filters.clone(), None, self.partitions())?;
        let mut fields = scan.schema.fields().to_vec();
        fields.push(Arc::new(Field::new(ROW_ADDR_ROW_IDX_COL, DataType::UInt64, false)));
        let schema = Arc::new(Schema::new(fields));
        let remap = |slot| scan.projection.iter().position(|field| Some(field) == self.projection.get(slot));
        scan.dynamic = self.dynamic.iter().map(|expr| rebind_columns(expr, &schema, remap)).collect::<Result<_>>()?;
        scan.properties = Arc::new(PlanProperties::clone(&scan.properties)
            .with_eq_properties(EquivalenceProperties::new(schema)));
        Ok(scan)
    }

    fn fetch_source(&self) -> Arc<Self> { Arc::new(self.fresh()) }
    fn reset_source(&self) -> Arc<Self> { self.fetch_source() }
    fn file_count(&self) -> usize { self.table.files().len() }

    async fn fetch_rows(&self, task: &TaskContext, columns: &[usize], rows: Vec<u64>,
        counters: &HydrateMetrics) -> Result<RecordBatch> {
        let scan = Self::try_new(self.table.clone(), columns.to_vec(), vec![], None, 1)?;
        let selected = RowSet::from_indices(rows.clone()).map_err(to_df)?;
        let host = scan.start(Some(selected),task)?;
        let mut part = host.partition();
        let session = &self.table.0.session;
        let export = ArrowBatchExport::identity(scan.schema(), session);
        let mut ctx = session.create_execution_ctx();
        let options = ArrowExportOptions::default().with(CompactBuffers(false));
        let mut batches = Vec::new();
        let mut slots = HashMap::with_capacity(rows.len());
        while let Some(batch) = part.next().await.map_err(to_df)? {
            batch.rows.visit_runs(|run| for id in run {
                slots.insert(id, slots.len() as u64);
            });
            batches.push(export.export(batch.array, &options, &mut ctx).map_err(to_df)?);
        }
        let stats = host.scan.stats();
        counters.record(rows.len(), stats.reads, stats.reads, stats.bytes_read);
        let indices = rows.iter().map(|id| slots.get(id).copied().ok_or_else(||
            DataFusionError::Internal(format!("missing Top-K row {id}")))).collect::<Result<Vec<_>>>()?;
        let payload = concat_batches(&scan.schema(), &batches)?;
        Ok(take_record_batch(&payload, &UInt64Array::from(indices))?)
    }
}
