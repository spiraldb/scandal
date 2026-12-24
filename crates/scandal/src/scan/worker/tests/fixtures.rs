use super::*;

#[derive(Debug)]
pub(super) struct EvolvingDynamicSource {
    pub(super) generation: AtomicU64,
    pub(super) mode: Mutex<u8>,
}

impl fmt::Display for EvolvingDynamicSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "evolving_dyn")
    }
}

impl DynamicExpressionSource for EvolvingDynamicSource {
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let mode = *self.mode.lock();
        let expr = match mode {
            0 => lit(true),
            3 => crate::plan::list_contains(get_item("0", root()), lit(3_i64)),
            1 => and(
                gt_eq(get_item("0", root()), lit(200_i64)),
                lt_eq(get_item("0", root()), lit(299_i64)),
            ),
            _ => lit(false),
        };
        expr.bind(scope)
    }
}

#[derive(Debug)]
pub(super) struct FixedI64ZoneSource {
    pub(super) zones: Vec<Option<ZoneStats>>,
}

impl ZoneSource for FixedI64ZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 4,
            row_count: (self.zones.len() as u64) * 4,
        }
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [crate::plan::ZoneStatRequest<'a>],
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        let bounds = self.zone_bounds();
        let col_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let res = requests
            .iter()
            .map(|req| {
                ZoneStats::bind_stat_array(&self.zones, &bounds, &col_dt, req.agg, req.stat_dtype)
            })
            .collect();
        ready(res).boxed()
    }

    fn eval_aggregates<'a>(
        &'a self,
        reqs: &'a [AggRequest],
        selected: &'a ZoneSelection,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        ready(Ok(vec![vec![None; selected.selected_count()]; reqs.len()])).boxed()
    }
}

#[derive(Debug)]
pub(super) struct QueryRecordingLazyFile {
    pub(super) dtype: DType,
    pub(super) inner: Arc<Plan>,
    pub(super) recorded_filters: Arc<Mutex<Vec<Vec<BoundExpression>>>>,
}

impl LazyNode for QueryRecordingLazyFile {
    fn row_domain(&self) -> crate::RowDomain {
        self.inner.row_domain()
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a crate::format::ExpansionRequest,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let demand = &*request.demand_for(self.dtype());
        self.recorded_filters.lock().push(
            demand
                .row_predicates()
                .iter()
                .map(|p| p.expression.clone())
                .collect(),
        );
        ready(Ok(Arc::clone(&self.inner))).boxed()
    }
}

#[derive(Debug)]
pub(super) struct TrackingLeaf {
    pub(super) arr: ArrayRef,
    pub(super) reads: Arc<AtomicUsize>,
    pub(super) decodes: Arc<AtomicUsize>,
    pub(super) rows_decoded: Arc<AtomicUsize>,
}

impl TrackingLeaf {
    pub(super) fn new(
        arr: ArrayRef,
    ) -> (
        Arc<Plan>,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
    ) {
        let reads = Arc::new(AtomicUsize::new(0));
        let decodes = Arc::new(AtomicUsize::new(0));
        let rows_decoded = Arc::new(AtomicUsize::new(0));
        let plan = Arc::new(Plan::Leaf(Arc::new(Self {
            arr,
            reads: Arc::clone(&reads),
            decodes: Arc::clone(&decodes),
            rows_decoded: Arc::clone(&rows_decoded),
        })));
        (plan, reads, decodes, rows_decoded)
    }
}

impl LeafNode for TrackingLeaf {
    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.arr.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.arr.dtype()
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        _out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        if !rows.is_empty() {
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decodes.fetch_add(1, Ordering::Relaxed);
        let idx: Vec<u64> = rows.to_runs_vec().into_iter().flatten().collect();
        self.rows_decoded.fetch_add(idx.len(), Ordering::Relaxed);
        let mut exec_ctx = EvidenceEvaluator::pruning_execution_ctx();
        Ok(self
            .arr
            .take(PrimitiveArray::from_iter(idx).into_array())?
            .execute::<Canonical>(&mut exec_ctx)?
            .into_array())
    }
}

#[derive(Debug)]
pub(super) struct NullableVecFieldSource {
    pub(super) dtype: DType,
    pub(super) cols: Vec<Arc<Plan>>,
    pub(super) validity: Option<Arc<Plan>>,
}

impl FieldSource for NullableVecFieldSource {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let indices = masks.resolve_struct_indices(&self.dtype);
        Ok(indices
            .into_iter()
            .filter_map(|i| self.cols.get(i).cloned().map(|p| (i, p)))
            .collect())
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        Ok(self.validity.clone())
    }
}

#[derive(Debug)]
pub(super) struct FixedElemZoneSource {
    pub(super) rows_per_zone: u64,
    pub(super) total_rows: u64,
    pub(super) col_dtype: DType,
    pub(super) zones: Vec<Option<ZoneStats>>,
}

impl ZoneSource for FixedElemZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: self.rows_per_zone,
            row_count: self.total_rows,
        }
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [crate::plan::ZoneStatRequest<'a>],
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        let bounds = self.zone_bounds();
        let res = requests
            .iter()
            .map(|req| {
                ZoneStats::bind_stat_array(
                    &self.zones,
                    &bounds,
                    &self.col_dtype,
                    req.agg,
                    req.stat_dtype,
                )
            })
            .collect();
        ready(res).boxed()
    }

    fn eval_aggregates<'a>(
        &'a self,
        reqs: &'a [AggRequest],
        live_zones: &'a ZoneSelection,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        let bounds = self.zone_bounds();
        let out = reqs
            .iter()
            .map(|req| {
                live_zones
                    .ordinals()
                    .map(|z| {
                        let opt = &self.zones[z];
                        let z_rows = bounds
                            .zone_row_range(z)
                            .map_or(0, |r| r.end.saturating_sub(r.start));
                        req.try_satisfy_from_zone_stats(opt.as_ref(), z_rows, Some(&self.col_dtype))
                    })
                    .collect()
            })
            .collect();
        ready(Ok(out)).boxed()
    }
}

pub(super) fn collect_all_batches(
    scan: &Scan,
) -> VortexResult<(Vec<ArrayRef>, crate::scan::WorkerStats)> {
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => batches.push(arr),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    Ok((batches, worker.stats()))
}

#[derive(Debug)]
pub(super) struct RawArrayLeaf {
    pub(super) arr: ArrayRef,
}

impl LeafNode for RawArrayLeaf {
    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.arr.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.arr.dtype()
    }

    fn reads(
        &self,
        _rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        _out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        if rows.len() == self.arr.len() as u64 {
            return Ok(self.arr.clone());
        }
        let idx: Vec<u64> = rows.to_runs_vec().into_iter().flatten().collect();
        self.arr.take(PrimitiveArray::from_iter(idx).into_array())
    }
}

#[derive(Debug)]
pub(super) struct StaticDeleteSource(pub(super) RowSet);

impl DeleteSource for StaticDeleteSource {
    fn preloaded(&self) -> crate::PreloadedDeletes<'_> {
        crate::PreloadedDeletes::Excluded(&self.0)
    }

    fn fetch_deleted(
        &self,
        _surviving: &RowSet,
        _io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        ready(Ok(self.0.clone())).boxed()
    }
}

#[derive(Debug)]
pub(super) struct FreshAsyncLeaf(pub(super) ArrayRef);

impl crate::plan::AsyncLeafNode for FreshAsyncLeaf {
    fn row_count(&self) -> u64 {
        self.0.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn execute(
        &self,
        rows: &RowSet,
        _masks: &[FieldMask],
        _io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>> {
        let mut idxs = Vec::with_capacity(rows.len() as usize);
        for r in rows.to_runs_vec() {
            for i in r {
                idxs.push(i);
            }
        }
        let res = self.0.take(PrimitiveArray::from_iter(idxs).into_array());
        Box::pin(ready(res))
    }
}
