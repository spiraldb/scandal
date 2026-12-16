//! The physical partitions, filter selection and order proof have independent boundaries.

use std::sync::Arc;

use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{Plan, RowIdLeaf, RowSet, gt, lit, lt, or, root};
use scandal::split::ResolvedDeleteSource;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_error::VortexResult;

use super::{Host, ID, Rendezvous};

#[test]
fn ordered_groups_survive_independent_partitioning_and_filtering() -> VortexResult<()> {
    let widths = [3, 6, 1, 5, 5, 2, 9];
    for cuts in [&[0, 31][..], &[0, 4, 8, 10, 11, 14, 23, 27, 31]] {
        let plans = cuts
            .windows(2)
            .map(|w| RowIdLeaf::new(w[0], w[1] - w[0]).into_plan())
            .collect();
        let data = Plan::from_partitions(ID.clone(), plans);
        let plan = Arc::new(Plan::Deleted {
            data,
            deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_ranges([
                2..5,
                16..19,
                24..26,
            ]))),
        });
        let plan = Arc::new(Plan::Selected {
            data: plan,
            restriction: scandal::RowRestriction::Include(RowSet::from_ranges([0..21, 23..31])),
        });
        let keep = or(lt(root(), lit(7_u64)), gt(root(), lit(14_u64))).bind(&ID)?;
        let request = ScanRequest::new(Some(keep), scandal::plan::Emit::project_all(&ID));
        for mode in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
            let mut expected = vec![
                vec![0, 1],
                vec![5, 6],
                vec![15, 19],
                vec![20],
                vec![23, 26, 27, 28, 29, 30],
            ];
            if mode == ScanOrder::ReverseRowOrdered {
                expected.reverse();
                for rows in &mut expected {
                    rows.reverse();
                }
            }
            for host in [Host::Tokio, Host::Fixed] {
                for peers in [1, 3] {
                    let scan = Scan::builder(Arc::clone(&plan), request.clone(), mode)?
                        .with_expected_workers(peers)
                        .start_segmented_output(widths.into_iter())?;
                    let mut ctx = ExecutionCtx::new(scan.session().clone());
                    let mut actual = Vec::new();
                    for batch in host.run(&scan, (0..peers).map(|_| Rendezvous::Solo).collect()) {
                        actual.push(
                            batch
                                .execute::<PrimitiveArray>(&mut ctx)?
                                .as_slice::<u64>()
                                .to_vec(),
                        );
                    }
                    // Joining multiple producers loses inter-batch publication order.
                    // Each batch must still contain the complete ordered group.
                    let mut oracle = expected.clone();
                    if peers > 1 {
                        actual.sort();
                        oracle.sort();
                    }
                    assert_eq!(actual, oracle, "{cuts:?} {mode:?} peers={peers}");
                }
            }
        }
    }
    Ok(())
}

#[test]
fn one_morsel_keeps_its_remaining_segments_available_to_a_replacement_worker() -> VortexResult<()> {
    let width = 65_536;
    let scan = Scan::builder(
        RowIdLeaf::new(0, width).into_plan(),
        ScanRequest::new(None, scandal::plan::Emit::project_all(&ID)),
        ScanOrder::ReverseRowOrdered,
    )?
    .start_segmented_output((0..width).map(|_| 1))?;
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    for position in 0..3 {
        let mut worker = scan.worker();
        let batch = loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(array) => break array,
                ScanWorkerProgress::Yield => {}
                _ => panic!("expected another resident group"),
            }
        };
        assert_eq!(
            batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>(),
            &[width - 1 - position]
        );
        drop(worker);
        assert!(!scan.shared_work_exhausted());
        assert!(scan.has_unclaimed_work());
        assert_eq!(
            scan.unclaimed_work(),
            1,
            "a single suspended batch must not queue every slice"
        );
        assert!(scan.resource_snapshot().buffered_output_bytes > 0);
    }
    scan.cancel();
    assert!(scan.shared_work_exhausted());
    assert_eq!(scan.resource_snapshot().buffered_output_bytes, 0);
    Ok(())
}
