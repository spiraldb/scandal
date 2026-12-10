//! Constant-bucket `GROUP BY date_trunc(granularity, timestamp_col)` + `COUNT(*)` pushdown
//! ([`ScandalDateTruncAggExec`]) over [`ScandalExec`].
//!
//! When every surviving file/zone has `trunc(min(ts)) == trunc(max(ts))` (e.g. minute-windowed
//! log/event tables), this operator counts matching rows per bucket in parallel without reading
//! or materializing the timestamp column at all, emitting one `(bucket_ts, count)` row per
//! non-empty bucket directly into DataFusion's `Final` / `FinalPartitioned` aggregate.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::types::{
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef as ArrowArrayRef, Int64Array, PrimitiveArray, RecordBatch};
use arrow_schema::{SchemaRef, TimeUnit};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::Result as DFResult;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::stream::{self, StreamExt, TryStreamExt};
use scandal::compile::Blueprint;
use scandal::IoCx;
use scandal::plan::{AggRequest, Emit, FieldId, Plan, ZoneMask};
use scandal::scan::{OrderMode, Scan, ScanOptions};
use vortex_array::aggregate_fn::NumericalAggregateOpts;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowSessionExt;

use crate::exec::{ScandalExec, build_plan_properties};
use crate::expr::{OpenTimeDynamicPruning, PushedPredicate};
use crate::provider::{drive_with_pump, vortex_to_df_err};

/// Supported `date_trunc` bucket granularities in nanoseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DateTruncGranularity {
    Second,
    Minute,
    Hour,
    Day,
}

impl DateTruncGranularity {
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "second" | "seconds" => Some(Self::Second),
            "minute" | "minutes" => Some(Self::Minute),
            "hour" | "hours" => Some(Self::Hour),
            "day" | "days" => Some(Self::Day),
            _ => None,
        }
    }

    #[must_use]
    pub const fn unit_divisor(self, unit: TimeUnit) -> i64 {
        let secs = match self {
            Self::Second => 1,
            Self::Minute => 60,
            Self::Hour => 3_600,
            Self::Day => 86_400,
        };
        match unit {
            TimeUnit::Second => secs,
            TimeUnit::Millisecond => secs * 1_000,
            TimeUnit::Microsecond => secs * 1_000_000,
            TimeUnit::Nanosecond => secs * 1_000_000_000,
        }
    }

    #[inline]
    #[must_use]
    pub const fn trunc_value(self, raw: i64, unit: TimeUnit) -> i64 {
        let div = self.unit_divisor(unit);
        raw.div_euclid(div) * div
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Second => "second",
            Self::Minute => "minute",
            Self::Hour => "hour",
            Self::Day => "day",
        }
    }
}

fn scalar_to_i64(s: &Scalar) -> Option<i64> {
    if s.is_null() {
        return None;
    }
    let storage = s
        .as_extension_opt()
        .map(|e| e.to_storage_scalar())
        .unwrap_or_else(|| s.clone());
    storage.as_primitive_opt()?.as_::<i64>()
}

fn flatten_concat_units(plan: &Arc<Plan>, out: &mut Vec<Arc<Plan>>) {
    match plan.as_ref() {
        Plan::Concat { children, .. } => {
            for c in children {
                flatten_concat_units(c, out);
            }
        }
        _ => out.push(Arc::clone(plan)),
    }
}

/// Pushed `GROUP BY date_trunc(granularity, ts_col)` + `COUNT(*)` operator over [`ScandalExec`].
#[derive(Debug)]
pub struct ScandalDateTruncAggExec {
    source: Arc<ScandalExec>,
    ts_col: FieldId,
    granularity: DateTruncGranularity,
    ts_unit: TimeUnit,
    ts_tz: Option<Arc<str>>,
    output_schema: SchemaRef,
    output_partitions: usize,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ScandalDateTruncAggExec {
    #[must_use]
    pub fn new(
        source: Arc<ScandalExec>,
        ts_col: FieldId,
        granularity: DateTruncGranularity,
        ts_unit: TimeUnit,
        ts_tz: Option<Arc<str>>,
        output_schema: SchemaRef,
        output_partitions: usize,
    ) -> Self {
        let partitions = output_partitions.max(1);
        let cache = Arc::new(build_plan_properties(&output_schema, partitions));
        Self {
            source,
            ts_col,
            granularity,
            ts_unit,
            ts_tz,
            output_schema,
            output_partitions: partitions,
            cache,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    async fn evaluate_buckets(&self) -> DFResult<RecordBatch> {
        // 0-footer fast path: when every file's manifest `[min(ts), max(ts)]` lies inside a single
        // `date_trunc` bucket and there are no residual predicates, answer directly via
        // `ExactRowIndexProvider::eval_counts` (or manifest row counts) with 0 Vortex footer I/O.
        if self.source.pushed_predicates().is_empty()
            && self.source.dynamic_filters().is_empty()
            && !self.source.has_deletes()
            && !self.source.has_file_row_ranges()
            && let Some(bounds) = self.source.file_manifest_bounds()
        {
            let n_files = bounds.per_file_i64.len();
            let mut file_buckets = Vec::with_capacity(n_files);
            let mut all_single = n_files > 0;
            for i in 0..n_files {
                if let Some(&(mn, mx)) = bounds.per_file_i64[i].get(&self.ts_col) {
                    let b_mn = self.granularity.trunc_value(mn, self.ts_unit);
                    let b_mx = self.granularity.trunc_value(mx, self.ts_unit);
                    if b_mn == b_mx {
                        file_buckets.push(b_mn);
                        continue;
                    }
                }
                all_single = false;
                break;
            }
            if all_single {
                let counts: Option<Vec<u64>> = if let Some(exact_idx) = self.source.exact_row_index() {
                    if exact_idx.num_files() == n_files {
                        let all_files: Vec<usize> = (0..n_files).collect();
                        Some(exact_idx.eval_counts(&all_files).await?)
                    } else {
                        None
                    }
                } else if bounds.per_file_rows.len() == n_files {
                    Some(bounds.per_file_rows.to_vec())
                } else {
                    None
                };
                if let Some(counts) = counts {
                    let mut final_counts: BTreeMap<i64, i64> = BTreeMap::new();
                    for (b, c) in file_buckets.into_iter().zip(counts) {
                        if c > 0 {
                            *final_counts.entry(b).or_insert(0) +=
                                i64::try_from(c).unwrap_or(i64::MAX);
                        }
                    }
                    let keys: Vec<i64> = final_counts.keys().copied().collect();
                    let vals: Vec<i64> = final_counts.values().copied().collect();
                    let key_col: ArrowArrayRef = match self.ts_unit {
                        TimeUnit::Second => Arc::new(
                            PrimitiveArray::<TimestampSecondType>::from(keys)
                                .with_timezone_opt(self.ts_tz.clone()),
                        ),
                        TimeUnit::Millisecond => Arc::new(
                            PrimitiveArray::<TimestampMillisecondType>::from(keys)
                                .with_timezone_opt(self.ts_tz.clone()),
                        ),
                        TimeUnit::Microsecond => Arc::new(
                            PrimitiveArray::<TimestampMicrosecondType>::from(keys)
                                .with_timezone_opt(self.ts_tz.clone()),
                        ),
                        TimeUnit::Nanosecond => Arc::new(
                            PrimitiveArray::<TimestampNanosecondType>::from(keys)
                                .with_timezone_opt(self.ts_tz.clone()),
                        ),
                    };
                    let cnt_col: ArrowArrayRef = Arc::new(Int64Array::from(vals));
                    return Ok(RecordBatch::try_new(
                        Arc::clone(&self.output_schema),
                        vec![key_col, cnt_col],
                    )?);
                }
            }
        }

        let pushed_preds = self.source.pushed_predicates();
        let mut zone_cols: Vec<FieldId> = vec![self.ts_col];
        for pred in pushed_preds {
            zone_cols.extend_from_slice(pred.referenced_cols());
        }
        zone_cols.sort_unstable();
        zone_cols.dedup();

        let (root_plan, _bp, _open_cols, scheduler, pump, _cloud, _) = self
            .source
            .open_plan_for_custom_blueprint(
                &zone_cols,
                &[],
                true,
                &OpenTimeDynamicPruning::default(),
                |dt, preds| {
                    let bound_filter =
                        PushedPredicate::bind_conjunction(preds, dt).map_err(vortex_to_df_err)?;
                    Ok(Arc::new(Blueprint::compile_emit_with_session(
                        bound_filter,
                        Emit::Aggregate(vec![AggRequest::row_count()]),
                        self.source.vortex_session(),
                    )))
                },
            )
            .await?;

        let fallback_dtype = self
            .source
            .vortex_session()
            .arrow()
            .from_arrow_schema(self.source.table_schema().as_ref())
            .unwrap_or(DType::Null);

        let mut units = Vec::new();
        flatten_concat_units(&root_plan, &mut units);

        // Classify every unit into its exact `date_trunc` bucket using 0-I/O `FileStats`/`ZonedV2`
        // min/max statistics on `ts_col`; any unit spanning >1 bucket falls back to scanning `ts_col`.
        let mut by_bucket: BTreeMap<i64, Vec<Arc<Plan>>> = BTreeMap::new();
        let mut mixed_units: Vec<Arc<Plan>> = Vec::new();
        let mut group_dtype: Option<DType> = None;

        {
            let io_scope = scheduler.scope();
            let mut io_sess = scheduler.session(&io_scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&io_scope));

            for unit in units {
                if unit.row_count() == 0 {
                    continue;
                }
                let unit_dtype = crate::exec::infer_plan_dtype(&unit)
                    .unwrap_or_else(|_| fallback_dtype.clone());
                if group_dtype.is_none() {
                    group_dtype = Some(unit_dtype.clone());
                }

                let mut unit_bucket: Option<i64> = None;
                if let Plan::Indexed { ref evidence, .. } = *unit {
                    let nzones = evidence.zone_bounds().len();
                    if nzones > 0 {
                        let mask = ZoneMask {
                            live: vec![true; nzones],
                        };
                        if let (Ok(min_req), Ok(max_req)) = (
                            AggRequest::top_field(
                                &unit_dtype,
                                self.ts_col,
                                Min.bind(NumericalAggregateOpts::default()),
                            ),
                            AggRequest::top_field(
                                &unit_dtype,
                                self.ts_col,
                                Max.bind(NumericalAggregateOpts::default()),
                            ),
                        ) && let (Ok(mins), Ok(maxs)) = (
                            drive_with_pump(evidence.eval_aggregate(&min_req, &mask, &mut io_cx), &pump).await,
                            drive_with_pump(evidence.eval_aggregate(&max_req, &mask, &mut io_cx), &pump).await,
                        ) && mins.len() == nzones
                            && maxs.len() == nzones
                        {
                            let mut same_bucket: Option<i64> = None;
                            let mut ok = true;
                            for z in 0..nzones {
                                let (Some(mn), Some(mx)) = (
                                    mins[z].as_ref().and_then(scalar_to_i64),
                                    maxs[z].as_ref().and_then(scalar_to_i64),
                                ) else {
                                    ok = false;
                                    break;
                                };
                                let b_mn = self.granularity.trunc_value(mn, self.ts_unit);
                                let b_mx = self.granularity.trunc_value(mx, self.ts_unit);
                                if b_mn != b_mx {
                                    ok = false;
                                    break;
                                }
                                match same_bucket {
                                    None => same_bucket = Some(b_mn),
                                    Some(prev) if prev == b_mn => {}
                                    Some(_) => {
                                        ok = false;
                                        break;
                                    }
                                }
                            }
                            if ok {
                                unit_bucket = same_bucket;
                            }
                        }
                    }
                }

                if let Some(b) = unit_bucket {
                    by_bucket.entry(b).or_default().push(unit);
                } else {
                    mixed_units.push(unit);
                }
            }
        }

        let dtype = group_dtype.unwrap_or(fallback_dtype);
        let bound_filter =
            PushedPredicate::bind_conjunction(pushed_preds, &dtype).map_err(vortex_to_df_err)?;
        let bp = Arc::new(Blueprint::compile_emit_with_session(
            bound_filter.clone(),
            Emit::Aggregate(vec![AggRequest::row_count()]),
            self.source.vortex_session(),
        ));

        let total_workers = self.source.output_partitions().max(1);
        let num_buckets = by_bucket.len().max(1);
        let bucket_concurrency = num_buckets.clamp(1, 32);
        let per_bucket_workers = (total_workers / bucket_concurrency.min(total_workers)).clamp(4, total_workers);

        let session = self.source.vortex_session().clone();
        let kv_cache = self.source.kv_cache().cloned();

        // Count every constant-bucket group concurrently across all workers with 0 Timestamp I/O!
        let counted: Vec<(i64, i64)> = stream::iter(by_bucket.into_iter())
            .map(|(bucket_ts, plans)| {
                let dtype_c = dtype.clone();
                let bp_c = Arc::clone(&bp);
                let sched_c = Arc::clone(&scheduler);
                let pump_c = Arc::clone(&pump);
                let sess_c = session.clone();
                let kv_c = kv_cache.clone();
                async move {
                    let total_rows: u64 = plans.iter().map(|p| p.row_count()).sum();
                    if total_rows == 0 {
                        return Ok::<_, datafusion::common::DataFusionError>((bucket_ts, 0i64));
                    }
                    let root = if plans.len() == 1 {
                        Arc::clone(&plans[0])
                    } else {
                        Arc::new(Plan::Concat {
                            row_count: total_rows,
                            dtype: dtype_c,
                            children: plans,
                        })
                    };
                    let mut opts = ScanOptions::new();
                    if let Some(kv) = kv_c {
                        opts = opts.with_kv_cache(kv);
                    }
                    let scan = Arc::new(
                        Scan::open_with_scheduler(root, bp_c, sched_c, OrderMode::Unordered)
                            .with_options(opts)
                            .with_session(sess_c),
                    );
                    let mut state = pump_c
                        .drive_aggregate_parallel(scan, per_bucket_workers)
                        .await
                        .map_err(vortex_to_df_err)?;
                    let scalars = state.finish().map_err(vortex_to_df_err)?;
                    let cnt = scalars
                        .first()
                        .and_then(|s| s.as_primitive_opt())
                        .and_then(|p| p.as_::<u64>())
                        .unwrap_or(0) as i64;
                    Ok((bucket_ts, cnt))
                }
            })
            .buffer_unordered(bucket_concurrency)
            .try_collect()
            .await?;

        let mut final_counts: BTreeMap<i64, i64> = BTreeMap::new();
        for (b, c) in counted {
            if c > 0 {
                *final_counts.entry(b).or_insert(0) += c;
            }
        }

        // Exact fallback for any multi-bucket unit (reads only ts_col + filter cols).
        if !mixed_units.is_empty() {
            let total_rows: u64 = mixed_units.iter().map(|p| p.row_count()).sum();
            let root = if mixed_units.len() == 1 {
                Arc::clone(&mixed_units[0])
            } else {
                Arc::new(Plan::Concat {
                    row_count: total_rows,
                    dtype: dtype.clone(),
                    children: mixed_units,
                })
            };
            let proj_mask = scandal::plan::ColMask::from_indices(vec![self.ts_col]);
            let proj_bp = Arc::new(
                Blueprint::compile(&dtype, bound_filter, proj_mask).map_err(vortex_to_df_err)?,
            );
            let mut opts = ScanOptions::new();
            if let Some(kv) = kv_cache {
                opts = opts.with_kv_cache(kv);
            }
            let scan = Arc::new(
                Scan::open_with_scheduler(root, proj_bp, Arc::clone(&scheduler), OrderMode::Unordered)
                    .with_options(opts)
                    .with_session(session.clone()),
            );
            let mut stream = scandal::host::PartitionStream::new(scan, Arc::clone(&pump));
            while let Some(batch_res) = stream.next().await {
                let batch = batch_res.map_err(vortex_to_df_err)?;
                let col = batch.column(0);
                let vals: &[i64] = match self.ts_unit {
                    TimeUnit::Second => col.as_primitive::<TimestampSecondType>().values(),
                    TimeUnit::Millisecond => col.as_primitive::<TimestampMillisecondType>().values(),
                    TimeUnit::Microsecond => col.as_primitive::<TimestampMicrosecondType>().values(),
                    TimeUnit::Nanosecond => col.as_primitive::<TimestampNanosecondType>().values(),
                };
                for &raw in vals {
                    let b = self.granularity.trunc_value(raw, self.ts_unit);
                    *final_counts.entry(b).or_insert(0) += 1;
                }
            }
        }

        let keys: Vec<i64> = final_counts.keys().copied().collect();
        let vals: Vec<i64> = final_counts.values().copied().collect();
        let key_col: ArrowArrayRef = match self.ts_unit {
            TimeUnit::Second => Arc::new(
                PrimitiveArray::<TimestampSecondType>::from(keys)
                    .with_timezone_opt(self.ts_tz.clone()),
            ),
            TimeUnit::Millisecond => Arc::new(
                PrimitiveArray::<TimestampMillisecondType>::from(keys)
                    .with_timezone_opt(self.ts_tz.clone()),
            ),
            TimeUnit::Microsecond => Arc::new(
                PrimitiveArray::<TimestampMicrosecondType>::from(keys)
                    .with_timezone_opt(self.ts_tz.clone()),
            ),
            TimeUnit::Nanosecond => Arc::new(
                PrimitiveArray::<TimestampNanosecondType>::from(keys)
                    .with_timezone_opt(self.ts_tz.clone()),
            ),
        };
        let cnt_col: ArrowArrayRef = Arc::new(Int64Array::from(vals));
        Ok(RecordBatch::try_new(
            Arc::clone(&self.output_schema),
            vec![key_col, cnt_col],
        )?)
    }
}

impl DisplayAs for ScandalDateTruncAggExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalDateTruncAggExec: granularity={}, col={:?}, filters={}",
            self.granularity.as_str(),
            self.ts_col,
            self.source.pushed_predicates().len()
        )
    }
}

impl ExecutionPlan for ScandalDateTruncAggExec {
    fn name(&self) -> &'static str {
        "ScandalDateTruncAggExec"
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let out_schema = Arc::clone(&self.output_schema);
        if partition > 0 {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                out_schema,
                futures::stream::empty(),
            )));
        }
        let exec_clone = Self {
            source: Arc::clone(&self.source),
            ts_col: self.ts_col,
            granularity: self.granularity,
            ts_unit: self.ts_unit,
            ts_tz: self.ts_tz.clone(),
            output_schema: Arc::clone(&self.output_schema),
            output_partitions: self.output_partitions,
            cache: Arc::clone(&self.cache),
            metrics: self.metrics.clone(),
        };
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let fut = async move {
            let batch = exec_clone.evaluate_buckets().await?;
            baseline.record_output(batch.num_rows());
            baseline.done();
            Ok(batch)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            out_schema,
            futures::stream::once(fut),
        )))
    }
}
