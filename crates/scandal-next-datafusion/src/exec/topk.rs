//! The narrow sort sees root positions. Reopening the same concatenation of
//! file snapshots gives every (file, position) the same address in both scans.

use hashbrown::HashMap;
use std::sync::Arc;
use vortex_error::VortexExpect;

use super::{FieldOrdinal, NextExec, Running, TopK};
use crate::to_df;
use arrow_schema::{DataType, Field, Schema, SchemaRef, SortOptions};
use async_trait::async_trait;
use datafusion::arrow::array::{RecordBatch, UInt64Array};
use datafusion::arrow::compute::{concat_batches, take_record_batch};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, PlanProperties, collect_partitioned};
use scandal::kernel::RowSet;
use scandal_datafusion::exec::ScanEmit;
use scandal_datafusion::expr::{extract_dynamic_field_ordinals, rebind_columns};
use scandal_datafusion::rules::topk_probe::{HydrateMetrics, ROW_ADDR_ROW_IDX_COL, TopKSource};
use scandal_next::link::Estimate;
use scandal_next::plan::{Plan, Shape};
use scandal_next::scan::LinkEstimate;

impl NextExec {
    pub(crate) fn ranked(
        plan: &dyn ExecutionPlan,
        slot: usize,
        options: SortOptions,
        fetch: usize,
    ) -> Option<Arc<dyn ExecutionPlan>> {
        let scan = plan.downcast_ref::<Self>()?;
        if !matches!(scan.emit, ScanEmit::Columns) || scan.limit.is_some() {
            return None;
        }
        let field = FieldOrdinal(*scan.projection.get(slot)?);
        let mut next = scan.fresh();
        next.top_k = Some(TopK {
            field,
            descending: options.descending,
            fetch: fetch as u64,
        });
        Some(Arc::new(next))
    }

    fn add_positions(&mut self) {
        let mut fields = self.schema.fields().to_vec();
        fields.push(Arc::new(Field::new(
            ROW_ADDR_ROW_IDX_COL,
            DataType::UInt64,
            false,
        )));
        let schema = Arc::new(Schema::new(fields));
        self.properties = Arc::new(
            PlanProperties::clone(&self.properties)
                .with_eq_properties(EquivalenceProperties::new(schema)),
        );
    }

    /// The physical projection excludes the virtual row address.
    pub(super) fn positioned(&self) -> bool {
        self.schema().fields().len() > self.schema.fields().len()
    }
}

pub(super) fn with_positions(
    batch: RecordBatch,
    schema: &SchemaRef,
    ids: Vec<u64>,
) -> Result<RecordBatch> {
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(UInt64Array::from(ids)));
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

// A first group above the struct or a first block below it.
fn sample<const R: bool>(plan: &Arc<Plan<R>>) -> Option<(u128, Arc<Plan<R>>)> {
    // A catalog can wrap a whole file in another concat.
    let mut node = Arc::clone(plan);
    let mut blocks = 1u128;
    while let Shape::Concat { row_ends, .. } = node.shape() {
        blocks = blocks.checked_mul(row_ends.len() as u128)?;
        node = node.get(0).ok()?;
    }
    Some((blocks, node))
}

#[async_trait]
impl TopKSource for NextExec {
    fn topk_input(&self) -> Option<(&Self, Option<&ProjectionExec>)> {
        (matches!(self.emit, ScanEmit::Columns)
            && self.limit.is_none()
            && !self.positioned()
            && self.schema.field_with_name(ROW_ADDR_ROW_IDX_COL).is_err())
        .then_some((self, None))
    }

    fn table_projection(&self) -> &[usize] {
        &self.projection
    }

    fn dynamic_columns(&self) -> Vec<usize> {
        extract_dynamic_field_ordinals(&self.dynamic, &self.projection, &self.table.0.schema)
            .into_iter()
            .map(|field| field.0)
            .collect()
    }

    fn required_columns(&self) -> Vec<usize> {
        let mut columns = self.dynamic_columns();
        for filter in &self.filters {
            for &FieldOrdinal(i) in filter.referenced_cols() {
                if self.projection.contains(&i) {
                    columns.push(i);
                }
            }
        }
        columns
    }

    fn worth_fetching(&self, k: usize, deferred: &[usize]) -> Option<bool> {
        // The sort must choose its schema before it consumes the first row.
        // Sample only the already open file and first group. No optional
        // indexes. Charge each winner a different block in every column.
        let files = self.file_count();
        let mut file = Arc::clone(&self.table.0.plan);
        if files > 1 {
            let Ok(first) = file.get(0) else {
                return Some(false);
            };
            let Shape::Unopened(cell) = first.shape() else {
                return Some(false);
            };
            let Some(root) = cell.resident() else {
                return Some(false);
            };
            file = Arc::clone(root);
        }
        let Some((groups, group)) = sample(&file) else {
            return Some(false);
        };
        let mut saved = 0u128;
        for &field in deferred {
            let Ok(column) = group.field(field) else {
                continue;
            };
            let Some((blocks, block)) = sample(&column) else {
                continue;
            };
            let total = files as u128 * groups * blocks;
            let bytes = block.coarse_bytes().unwrap_or(0) as u128;
            saved += total.saturating_sub(k as u128) * bytes;
        }
        // The address travels with every candidate. Hydration exposes
        // a data wave and, for a directory, potentially a footer wave.
        let link = if self.table.files().are_local() {
            LinkEstimate::LOCAL_DISK
        } else {
            LinkEstimate::OBJECT_STORE
        };
        let trip = Estimate {
            latency_ns: link.latency_ns,
            bytes_per_s: link.bytes_per_s,
        }
        .round_trip_bytes();
        let positions = files as u128 * u128::from(file.rows()) * size_of::<u64>() as u128;
        Some(saved > positions + u128::from(trip) * (1 + u128::from(files > 1)))
    }

    fn narrow(&self, columns: Vec<usize>, _: Option<(usize, SortOptions)>) -> Result<Self> {
        let mut scan = Self::try_new(
            self.table.clone(),
            columns,
            self.filters.clone(),
            None,
            self.partitions(),
        )?;
        scan.add_positions();
        let schema = scan.schema();
        let remap = |slot| {
            scan.projection
                .iter()
                .position(|field| Some(field) == self.projection.get(slot))
        };
        scan.dynamic = self
            .dynamic
            .iter()
            .map(|expr| rebind_columns(expr, &schema, remap))
            .collect::<Result<_>>()?;
        Ok(scan)
    }

    fn fetch_source(&self) -> Arc<Self> {
        Arc::new(self.fresh())
    }
    fn reset_source(&self) -> Arc<Self> {
        self.fetch_source()
    }
    fn file_count(&self) -> usize {
        self.table.files().len()
    }

    async fn fetch_rows(
        &self,
        task: Arc<TaskContext>,
        columns: &[usize],
        rows: Vec<u64>,
        counters: &HydrateMetrics,
    ) -> Result<RecordBatch> {
        // The sort is finished. Let DataFusion use the source partitions
        // again for the independent payload pages, even for a single winner.
        let mut scan = Self::try_new(
            self.table.clone(),
            columns.to_vec(),
            vec![],
            None,
            self.partitions(),
        )?;
        scan.add_positions();
        let selected = RowSet::from_indices(rows.clone()).map_err(to_df)?;
        let host = scan.start(Some(selected), &task)?;
        *scan.running.lock() = Running {
            host: Some(Arc::clone(&host)),
            started: vec![false; scan.partitions()],
        };
        let schema = Arc::clone(&scan.schema);
        let parts = collect_partitioned(Arc::new(scan), task).await?;
        let mut batches = Vec::new();
        let mut slots = HashMap::with_capacity(rows.len());
        for mut batch in parts.into_iter().flatten() {
            let positions = batch.remove_column(columns.len());
            let ids = positions
                .as_any()
                .downcast_ref::<UInt64Array>()
                .vortex_expect("root positions");
            for id in ids.values() {
                slots.insert(*id, slots.len() as u64);
            }
            batches.push(batch);
        }
        let stats = host.scan.stats();
        counters.record(rows.len(), stats.reads, stats.reads, stats.bytes_read);
        let indices = rows
            .iter()
            .map(|id| {
                slots
                    .get(id)
                    .copied()
                    .ok_or_else(|| DataFusionError::Internal(format!("missing Top-K row {id}")))
            })
            .collect::<Result<Vec<_>>>()?;
        let payload = concat_batches(&schema, &batches)?;
        Ok(take_record_batch(&payload, &UInt64Array::from(indices))?)
    }
}
