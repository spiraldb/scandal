//! Evidence is optional. Its row addresses must be exact, even when
//! scheduling order, discovery and physical partitioning disagree.
use parking_lot::Mutex;
use std::ops::Range;
use std::sync::Arc;

use scandal::compile::Blueprint;
use scandal::format::ScanSpec;
use scandal::plan::{EvidenceSource, Plan, RegionIndex, RowIdLeaf};
use scandal::scan::{OrderMode, Scan};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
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
