//! Inline and threaded hosts driving four operators over resident, partitioned data.
//! No external work can wake this host, so an outstanding wait means a stall.

#![allow(clippy::tests_outside_test_module)]

use std::sync::Arc;

#[cfg(feature = "merge")]
use scandal::ZoneKeySpan;
#[cfg(feature = "merge")]
use scandal::operator::merge::{DuplicateKeyPolicy, Merge, MergeProgress};
#[cfg(feature = "probe")]
use scandal::operator::probe::{
    MatchMode, RandomProbe, RandomProbeProgress, RandomProbeState, RandomProbeWave, SortedProbe,
    SortedProbeOrderMode, SortedProbeProgress,
};
use scandal::operator::scan::ScanOrder;
use scandal::operator::scan::{Scan, ScanRequest, ScanWorkerProgress};
use scandal::operator::{ComputeResult, ComputeWork};
use scandal::plan::ConstantLeaf;
#[cfg(any(feature = "probe", feature = "merge"))]
use scandal::{ColumnSelection, FieldOrdinal, IoLimits, IoScheduler, SortOrder};
use scandal::{Emit, Plan};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

fn run(keys: &[i64]) -> Arc<Plan> {
    let partitions = keys
        .iter()
        .map(|&key| ConstantLeaf::new(Scalar::from(key), 1).into_plan())
        .collect();
    Plan::from_partitions(
        DType::Primitive(PType::I64, Nullability::NonNullable),
        partitions,
    )
}

#[cfg(any(feature = "probe", feature = "merge"))]
fn scheduler() -> Arc<IoScheduler> {
    Arc::new(IoScheduler::new(IoLimits::default(), None))
}

struct Sink {
    threaded: bool,
    tasks: usize,
    ctx: ExecutionCtx,
    keys: Vec<i64>,
}

impl Sink {
    fn new(threaded: bool) -> Self {
        Self {
            threaded,
            tasks: 0,
            ctx: ExecutionCtx::new(VortexSession::empty()),
            keys: Vec::new(),
        }
    }

    fn execute(&mut self, work: ComputeWork) -> VortexResult<ComputeResult> {
        self.tasks += 1;
        if self.threaded {
            std::thread::spawn(move || work.execute())
                .join()
                .map_err(|_| vortex_error::vortex_err!("CPU worker panicked"))
        } else {
            Ok(work.execute_with(&mut self.ctx))
        }
    }

    fn consume(&mut self, batch: ArrayRef) -> VortexResult<()> {
        let array = batch.execute::<PrimitiveArray>(&mut self.ctx)?;
        self.keys.extend_from_slice(array.as_slice::<i64>());
        Ok(())
    }
}

#[test]
fn scan_preserves_physical_order_across_partitions() -> VortexResult<()> {
    for threaded in [false, true] {
        let plan = run(&[8, 2, 8, 1]);
        let request = ScanRequest::new(None, Emit::project_all(plan.dtype()));
        let scan = Scan::open(plan, request, ScanOrder::RowOrdered)?;
        let mut worker = scan.worker();
        let mut sink = Sink::new(threaded);
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => worker.complete(sink.execute(work)?)?,
                ScanWorkerProgress::Batch(batch) => sink.consume(batch)?,
                ScanWorkerProgress::Yield => continue,
                ScanWorkerProgress::Blocked(waiter) => assert!(waiter.has_advanced()),
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(worker.stats().rows_emitted, sink.keys.len() as u64);
        assert_eq!(sink.keys, [8, 2, 8, 1]);
        assert!(sink.tasks > 0);
    }
    Ok(())
}

#[cfg(feature = "probe")]
#[test]
fn random_probe_maps_hits_back_to_each_input_wave() -> VortexResult<()> {
    let mut probe = RandomProbe::open(run(&[8, 2, 1]), ColumnSelection::all(), scheduler())?;
    let mut upstream = [
        RandomProbeWave::from_global_row_ids([2, 9, 2]),
        RandomProbeWave::from_global_row_ids([0]),
    ]
    .into_iter();
    let mut sink = Sink::new(false);
    let mut mappings = Vec::new();
    loop {
        match probe.step(&mut sink.ctx)? {
            RandomProbeProgress::Batch(batch) => {
                assert_eq!(probe.state(), RandomProbeState::NeedInput);
                mappings.push((batch.wave_len, batch.request_indices));
                sink.consume(batch.batch)?;
            }
            RandomProbeProgress::NeedInput => match upstream.next() {
                Some(input) => probe.push_input(input)?,
                None => probe.finish_input(),
            },
            RandomProbeProgress::Yield => continue,
            RandomProbeProgress::Blocked(waiter) => assert!(waiter.has_advanced()),
            RandomProbeProgress::Done => break,
        }
    }
    assert_eq!(mappings, [(3, vec![0, 2]), (1, vec![0])]);
    let stats = probe.stats();
    assert_eq!(stats.waves_completed, mappings.len() as u64);
    assert_eq!(stats.requests_missing, 1);
    assert_eq!(stats.rows_emitted, sink.keys.len() as u64);
    assert_eq!(sink.keys, [1, 1, 8]);
    Ok(())
}

#[cfg(feature = "probe")]
#[test]
fn sorted_probe_drains_the_anti_join_tail() -> VortexResult<()> {
    let mut probe = SortedProbe::builder(
        run(&[1, 2, 3, 4, 5]),
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        scheduler(),
    )
    .with_match_mode(MatchMode::Exclude)
    .start()?;
    let keys = [2_i64, 3, 3, 4];
    let mut upstream = keys.chunks(2);
    let mut sink = Sink::new(false);
    let mut hints = Vec::new();
    loop {
        match probe.step(&mut sink.ctx)? {
            SortedProbeProgress::Batch(batch) => sink.consume(batch)?,
            SortedProbeProgress::NeedInput => {
                hints.push(probe.earliest_run_cursor().seek_row_hint);
                match upstream.next() {
                    Some(input) => probe.push_input(input)?,
                    None => probe.finish_input(),
                }
            }
            SortedProbeProgress::Yield => continue,
            SortedProbeProgress::Blocked(waiter) => assert!(waiter.has_advanced()),
            SortedProbeProgress::Done => break,
        }
    }
    assert_eq!(hints.len(), 3);
    assert!(hints.is_sorted());
    let stats = probe.stats();
    assert_eq!(stats.duplicate_keys_collapsed, 1);
    assert_eq!(stats.rows_emitted, sink.keys.len() as u64);
    assert_eq!(sink.keys, [1, 5]);
    Ok(())
}

#[cfg(feature = "merge")]
#[test]
fn merge_interleaves_copied_prefixes_and_decoded_rows() -> VortexResult<()> {
    let sources = [[0_i64, 1, 3, 5], [-1, 2, 3, 4]];
    let span = |min, max| ZoneKeySpan::Bounded {
        min,
        max,
        has_nulls: false,
    };
    let runs = sources
        .iter()
        .map(|keys| {
            let zones = vec![
                (0..1, span(keys[0], keys[0])),
                (1..4, span(keys[1], keys[3])),
            ];
            (run(keys), Some(zones))
        })
        .collect();
    let mut merge = Merge::open_runs(
        runs,
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        DuplicateKeyPolicy::KeepAll,
        scheduler(),
    )?;
    let mut sink = Sink::new(false);
    let mut copied = 0;
    loop {
        match merge.step(&mut sink.ctx)? {
            MergeProgress::Batch(batch) => sink.consume(batch)?,
            MergeProgress::PassthroughZone {
                source_idx,
                source_row_range,
                ..
            } => {
                let rows = usize::try_from(source_row_range.start)?
                    ..usize::try_from(source_row_range.end)?;
                copied += rows.len();
                sink.keys.extend_from_slice(&sources[source_idx][rows]);
            }
            MergeProgress::Yield => continue,
            MergeProgress::Blocked(waiter) => assert!(waiter.has_advanced()),
            MergeProgress::Done => break,
        }
    }
    let stats = merge.stats();
    assert_eq!(stats.passthrough_rows, copied as u64);
    assert_eq!(
        stats.rows_emitted + stats.passthrough_rows,
        sink.keys.len() as u64
    );
    assert_eq!(copied, 2);
    assert_eq!(sink.keys, [-1, 0, 1, 2, 3, 3, 4, 5]);
    Ok(())
}

#[derive(Debug)]
struct FailingReadsLeaf {
    dtype: DType,
    rows: u64,
}

impl scandal::plan::LeafNode for FailingReadsLeaf {
    fn row_count(&self) -> u64 {
        self.rows
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(
        &self,
        _rows: &scandal::plan::RowSet,
        _buffers: &scandal::plan::ReadBuffers,
        _out: &mut Vec<scandal::io::IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        vortex_error::vortex_bail!("injected leaf reads failure")
    }

    fn decode(
        &self,
        _rows: &scandal::plan::RowSet,
        _bufs: &scandal::plan::ReadBuffers,
        _cx: &mut scandal::plan::DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        vortex_error::vortex_bail!("decode should never run when reads fails")
    }
}

fn failing_leaf_plan() -> Arc<Plan> {
    Arc::new(Plan::Leaf(Arc::new(FailingReadsLeaf {
        dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
        rows: 4,
    })))
}

#[test]
fn leaf_reads_error_propagates_across_scan_probe_and_merge() -> VortexResult<()> {
    // 1. Scan projection path
    let plan = failing_leaf_plan();
    let request = ScanRequest::new(None, Emit::project_all(plan.dtype()));
    let scan = Scan::open(plan, request, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut err = None;
    for _ in 0..32 {
        match worker.step() {
            Ok(ScanWorkerProgress::Compute(work)) => {
                if let Err(e) = worker.complete(work.execute()) {
                    err = Some(e);
                    break;
                }
            }
            Ok(ScanWorkerProgress::Yield) => continue,
            Ok(other) => return Err(vortex_err!("expected error before {other:?}")),
            Err(e) => {
                err = Some(e);
                break;
            }
        }
    }
    assert!(
        err.ok_or_else(|| vortex_err!("scan projection must surface reads error"))?
            .to_string()
            .contains("injected leaf reads failure")
    );

    // 2. Scan filter path
    #[derive(Debug)]
    struct SingleField(DType, Arc<Plan>);

    impl scandal::plan::FieldSource for SingleField {
        fn dtype(&self) -> &DType {
            &self.0
        }

        fn field_plans(
            &self,
            _masks: &[scandal::plan::FieldMask],
        ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            Ok(vec![(0, Arc::clone(&self.1))])
        }
    }

    let struct_dtype = DType::Struct(
        vortex_array::dtype::StructFields::new(
            vortex_array::dtype::FieldNames::from(["k"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let struct_plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(SingleField(struct_dtype.clone(), failing_leaf_plan())),
    });
    let pred = scandal::plan::gt_eq(scandal::plan::col("k"), scandal::plan::lit(0_i64))
        .bind(&struct_dtype)?;
    let request = ScanRequest::new(Some(pred), Emit::project_all(&struct_dtype));
    let scan = Scan::open(struct_plan, request, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut err = None;
    for _ in 0..32 {
        match worker.step() {
            Ok(ScanWorkerProgress::Compute(work)) => {
                if let Err(e) = worker.complete(work.execute()) {
                    err = Some(e);
                    break;
                }
            }
            Ok(ScanWorkerProgress::Yield) => continue,
            Ok(other) => return Err(vortex_err!("expected error before {other:?}")),
            Err(e) => {
                err = Some(e);
                break;
            }
        }
    }
    assert!(
        err.ok_or_else(|| vortex_err!("scan filter must surface reads error"))?
            .to_string()
            .contains("injected leaf reads failure")
    );

    // 3. RandomProbe path
    #[cfg(feature = "probe")]
    {
        let mut probe =
            RandomProbe::open(failing_leaf_plan(), ColumnSelection::all(), scheduler())?;
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        probe.push_input(RandomProbeWave::from_global_row_ids([0, 2]))?;
        probe.finish_input();
        let mut err = None;
        for _ in 0..32 {
            match probe.step(&mut ctx) {
                Ok(RandomProbeProgress::Yield) => continue,
                Ok(other) => return Err(vortex_err!("expected error before {other:?}")),
                Err(e) => {
                    err = Some(e);
                    break;
                }
            }
        }
        assert!(
            err.ok_or_else(|| vortex_err!("random probe must surface reads error"))?
                .to_string()
                .contains("injected leaf reads failure")
        );
    }

    // 4. Merge path
    #[cfg(feature = "merge")]
    {
        let mut merge = Merge::<i64>::open_runs(
            vec![(failing_leaf_plan(), None), (run(&[1, 2]), None)],
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            DuplicateKeyPolicy::KeepAll,
            scheduler(),
        )?;
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let mut err = None;
        for _ in 0..32 {
            match merge.step(&mut ctx) {
                Ok(MergeProgress::Yield) => continue,
                Ok(other) => return Err(vortex_err!("expected error before {other:?}")),
                Err(e) => {
                    err = Some(e);
                    break;
                }
            }
        }
        assert!(
            err.ok_or_else(|| vortex_err!("merge must surface reads error"))?
                .to_string()
                .contains("injected leaf reads failure")
        );
    }

    Ok(())
}
