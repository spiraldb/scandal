//! Evidence is optional. Its row addresses must be exact, even when
//! scheduling order, discovery and physical partitioning disagree.
use futures::future::BoxFuture;
use parking_lot::Mutex;
use std::ops::Range;
use std::sync::Arc;

use scandal::compile::Blueprint;
use scandal::format::{ScanRequest, ScanSpec};
use scandal::plan::{
    BoundExpression, EvidenceCost, EvidenceSource, IndexEvidence, IoCx, LazyLayout, LazyNode,
    PartitionSource, Plan, RegionIndex, RowIdLeaf, RowSet, ScanQuery, ZoneBounds, eq, lit, root,
};
use scandal::scan::{OrderMode, Scan};
use scandal::split::ResolvedDeleteSource;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::{CHILD_ROWS, Host, ID, LIMIT, MillionChildren, Rendezvous, Unopened};

#[derive(Debug, Default)]
struct MissingIndex(Mutex<Vec<Range<u64>>>);

impl RegionIndex for MissingIndex {
    fn bind(self: Arc<Self>, rows: Range<u64>) -> Option<Arc<dyn EvidenceSource>> {
        self.0.lock().push(rows);
        None
    }
}

#[test]
fn only_demanded_regions_receive_physical_coordinates() -> VortexResult<()> {
    let spec = ScanSpec::new(Arc::new(Blueprint::project_all(&ID, None)));
    for host in [Host::Fixed, Host::Tokio] {
        let index = Arc::new(MissingIndex::default());
        let source = Arc::new(MillionChildren::default());
        let scan = Scan::builder(
            Plan::from_partition_source(source),
            spec.clone(),
            OrderMode::RowOrdered,
        )?
        .with_region_index(Arc::<MissingIndex>::clone(&index))
        .with_row_limit(LIMIT)
        .start();
        assert!(index.0.lock().is_empty());
        let batches = host.run(&scan, vec![Rendezvous::Solo]);
        assert_eq!(
            batches.iter().map(|batch| batch.len() as u64).sum::<u64>(),
            LIMIT
        );
        let mut visits = std::mem::take(&mut *index.0.lock());
        visits.sort_by_key(|span| span.start);
        assert_eq!(
            visits,
            [
                0..CHILD_ROWS,
                CHILD_ROWS..2 * CHILD_ROWS,
                2 * CHILD_ROWS..3 * CHILD_ROWS
            ]
        );

        let plan = Plan::from_partitions(
            ID.clone(),
            vec![
                RowIdLeaf::new(0, 2).into_plan(),
                RowIdLeaf::new(2, 5).into_plan(),
                RowIdLeaf::new(7, 1).into_plan(),
            ],
        );
        let scan = Scan::builder(plan, spec.clone(), OrderMode::Reverse)?
            .with_region_index(Arc::<MissingIndex>::clone(&index))
            .start();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut actual = Vec::new();
        for batch in host.run(&scan, vec![Rendezvous::Solo]) {
            actual.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
        }
        assert!(actual.into_iter().eq((0..8).rev()));
        let mut visits = std::mem::take(&mut *index.0.lock());
        visits.sort_by_key(|span| span.start);
        assert_eq!(visits, [0..2, 2..7, 7..8]);

        // A discovered child's exact length cannot prove its table offset.
        let plan = Arc::new(Plan::Lazy(Arc::new(Unopened)));
        let scan = Scan::builder(plan, spec.clone(), OrderMode::Unordered)?
            .with_region_index(Arc::<MissingIndex>::clone(&index))
            .start();
        assert_eq!(host.run(&scan, vec![Rendezvous::Solo])[0].len(), 2);
        assert!(index.0.lock().is_empty());
    }
    Ok(())
}

#[derive(Debug)]
struct Directory(Arc<Plan>);

impl LazyNode for Directory {
    fn layout(&self) -> LazyLayout<'_> {
        LazyLayout::ResidentDirectory(&self.0)
    }

    fn row_count(&self) -> u64 {
        4
    }
    fn has_exact_row_count(&self) -> bool {
        true
    }
    fn dtype(&self) -> &DType {
        &ID
    }
    fn expand<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        panic!("resident directory must be traversed directly")
    }
}

#[derive(Debug)]
struct Unplaced;
impl PartitionSource for Unplaced {
    fn region_count(&self) -> usize {
        2
    }
    fn dtype(&self) -> &DType {
        &ID
    }
    fn materialize(&self, i: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        Ok(RowIdLeaf::new(i as u64 * 2, 2).into_plan())
    }
}

#[derive(Debug, Default)]
struct ExcludePrefix(Mutex<Vec<Range<u64>>>);
impl RegionIndex for ExcludePrefix {
    fn bind(self: Arc<Self>, rows: Range<u64>) -> Option<Arc<dyn EvidenceSource>> {
        self.0.lock().push(rows.clone());
        (rows.start == 0).then(|| Arc::new(Absent(rows.end)) as _)
    }
}
#[derive(Debug)]
struct Absent(u64);
impl EvidenceSource for Absent {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: 2,
            row_count: self.0,
        }
    }
    fn zone_stat_cost(&self) -> Option<EvidenceCost> {
        None
    }
    fn index_cost(&self, _: &BoundExpression) -> Option<EvidenceCost> {
        Some(EvidenceCost::InMemory)
    }
    fn eval_index<'a>(
        &'a self,
        _: &'a BoundExpression,
        _: Range<u64>,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        Box::pin(async { Ok(IndexEvidence::Candidates(RowSet::empty())) })
    }
}

#[test]
fn an_exact_directory_cannot_place_unpositioned_children() -> VortexResult<()> {
    let filter = eq(root(), lit(3_u64)).bind(&ID)?;
    let spec = ScanSpec::new(Arc::new(Blueprint::project_all(&ID, Some(filter))));
    for host in [Host::Fixed, Host::Tokio] {
        for placed in [false, true] {
            let layout = if placed {
                Plan::from_partitions(
                    ID.clone(),
                    vec![
                        RowIdLeaf::new(0, 2).into_plan(),
                        RowIdLeaf::new(2, 2).into_plan(),
                    ],
                )
            } else {
                Plan::from_partition_source(Arc::new(Unplaced))
            };
            let plan = Arc::new(Plan::Lazy(Arc::new(Directory(layout))));
            let index = Arc::new(ExcludePrefix::default());
            let scan = Scan::builder(plan, spec.clone(), OrderMode::Unordered)?
                .with_region_index(Arc::<ExcludePrefix>::clone(&index))
                .start();
            let mut ctx = ExecutionCtx::new(scan.session().clone());
            let batches = host.run(&scan, vec![Rendezvous::Solo]);
            assert_eq!(batches.len(), 1);
            assert_eq!(
                batches[0]
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?
                    .as_slice::<u64>(),
                &[3]
            );
            let mut visits = index.0.lock();
            visits.sort_by_key(|rows| rows.start);
            if placed {
                assert_eq!(*visits, [0..2, 2..4]);
            } else {
                assert!(visits.is_empty());
            }
        }
    }
    Ok(())
}

#[test]
fn sparse_directory_selection_precedes_external_evidence() -> VortexResult<()> {
    let filter = eq(root(), lit(CHILD_ROWS)).bind(&ID)?;
    let spec = ScanSpec::new(Arc::new(Blueprint::project_all(&ID, Some(filter))));
    for host in [Host::Fixed, Host::Tokio] {
        let source = Plan::from_partition_source(Arc::new(MillionChildren::default()));
        let deletes = RowSet::from_ranges(vec![1..CHILD_ROWS, CHILD_ROWS + 1..source.row_count()]);
        let plan = Arc::new(Plan::Deleted {
            data: Arc::new(Plan::Indexed {
                data: source,
                evidence: Arc::new(Unopened),
            }),
            deletes: Arc::new(ResolvedDeleteSource::new(deletes)),
        });
        let index = Arc::new(ExcludePrefix::default());
        let scan = Scan::builder(plan, spec.clone(), OrderMode::Reverse)?
            .with_region_index(Arc::<ExcludePrefix>::clone(&index))
            .start();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let batches = host.run(&scan, vec![Rendezvous::Solo]);
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<u64>(),
            &[CHILD_ROWS]
        );
        assert_eq!(*index.0.lock(), [CHILD_ROWS..2 * CHILD_ROWS, 0..CHILD_ROWS]);
    }
    Ok(())
}
