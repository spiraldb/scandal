//! Native float membership when NaN payloads matter to equality.

use std::sync::Arc;

use arrow_array::{Float64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use datafusion::common::Result as DFResult;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::JoinType;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::joins::{HashJoinExecBuilder, PartitionMode};
use datafusion::physical_plan::metrics::BaselineMetrics;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, execute_input_stream};
use datafusion_datasource::memory::MemorySourceConfig;
use futures::TryStreamExt;
use scandal::operator::probe::{MatchMode, SortedProbeStats};

use super::{PreparedProbe, ProbeBuild, ScandalSortedProbeExec};

impl ScandalSortedProbeExec {
    pub(super) fn sync_native_reads(&self) {
        if let Some(probe) = self.build.native_probe.get() {
            self.build.counters.record_partition(
                SortedProbeStats::default(),
                probe.telemetry().pump.physical_gets,
            );
        }
    }
}

impl ProbeBuild {
    pub(super) fn nan_probe(&self, keys: Vec<f64>) -> DFResult<PreparedProbe> {
        // DataFusion merges both inputs' schema metadata even for semi/anti joins.
        let schema = Arc::new(Schema::new_with_metadata(
            vec![Field::new("key", DataType::Float64, false)],
            self.key_input.schema().metadata().clone(),
        ));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Float64Array::from(keys))],
        )?;
        let build = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)?;

        // The key may be absent from the join output. Keep it available to the join
        // even for COUNT(*), then project the original output slots in their order.
        let mut columns = self.final_table_projection.clone();
        let key = columns
            .iter()
            .position(|&i| i == self.probe_key_col.0)
            .unwrap_or_else(|| {
                columns.push(self.probe_key_col.0);
                columns.len() - 1
            });
        let probe = self
            .probe_source
            .clone_with_projection_and_row_address(columns, false)?;
        let probe = Arc::new(probe);
        let probe_key = Column::new(probe.schema().field(key).name(), key);
        // The optimizer requires a non-nullable probe key for null-aware anti joins.
        // A NULL on the build side was already handled before creating this join.
        let kind = match self.match_mode {
            MatchMode::Include => JoinType::RightSemi,
            MatchMode::Exclude => JoinType::RightAnti,
        };
        let join = HashJoinExecBuilder::new(
            build,
            Arc::clone(&probe) as Arc<dyn ExecutionPlan>,
            vec![(Arc::new(Column::new("key", 0)), Arc::new(probe_key))],
            kind,
        )
        .with_partition_mode(PartitionMode::CollectLeft)
        .with_projection(Some((0..self.final_table_projection.len()).collect()))
        .build()?;
        // Keep the scan telemetry accessible without retaining the join hash table.
        self.native_probe.get_or_init(|| probe);
        Ok(PreparedProbe::Native {
            join: Arc::new(join),
        })
    }

    pub(super) fn native_partition(
        &self,
        join: &Arc<dyn ExecutionPlan>,
        partition: usize,
        context: Arc<TaskContext>,
        baseline: BaselineMetrics,
    ) -> DFResult<SendableRecordBatchStream> {
        // The optimizer can repartition the sorted probe independently of its source.
        let count = join.properties().output_partitioning().partition_count();
        let streams = (partition..count)
            .step_by(self.output_partitions)
            .map(|p| {
                execute_input_stream(
                    Arc::clone(join),
                    Arc::clone(&self.output_schema),
                    p,
                    Arc::clone(&context),
                )
            })
            .collect::<DFResult<Vec<_>>>()?;
        let stream = futures::stream::select_all(streams)
            .inspect_ok(move |batch| baseline.record_output(batch.num_rows()));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.output_schema),
            stream,
        )))
    }
}
