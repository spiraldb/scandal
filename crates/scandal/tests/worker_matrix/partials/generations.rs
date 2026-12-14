//! A suspended input is already selected, even if only its first partial was emitted.

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, BoundExpression, DynamicExpressionSource,
    NumericalAggregateOpts, case_when, dynamic_expression, eq, get_item, gt_eq, lit, root,
};
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use super::{Host, ID, Rendezvous, merge, requests, two_files};

#[derive(Debug)]
struct Cutoff(AtomicU64);

impl fmt::Display for Cutoff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("cutoff")
    }
}

impl DynamicExpressionSource for Cutoff {
    fn generation(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        gt_eq(get_item("0", root()), lit(self.generation())).bind(scope)
    }
}

fn query(cutoff: Arc<Cutoff>) -> VortexResult<ScanRequest> {
    let filter = dynamic_expression(cutoff, [root()]).bind(&ID)?;
    let mut requests = requests(&ID);
    // One base-seven digit per source ordinal. With COUNT <= 6 no digit can carry.
    let weight = (0_u32..6).fold(lit(0_u64), |rest, i| {
        case_when(eq(root(), lit(u64::from(i + 1))), lit(7_u64.pow(i)), rest)
    });
    requests.push(AggRequest::expr(
        weight.bind(&ID)?,
        SumV2.bind(NumericalAggregateOpts::default()),
    ));
    Ok(ScanRequest::new(
        Some(filter),
        scandal::plan::Emit::scalar_aggregate(requests),
    ))
}

#[test]
fn committed_tail_keeps_its_generation_across_handoff() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for (before, after, replace) in [
            (1, 1, true),
            (1, 5, true),
            (1, 5, false),
            (5, 5, false),
            (1, 7, true),
            (1, 7, false),
        ] {
            let cutoff = Arc::new(Cutoff(AtomicU64::new(before)));
            let opens = [0, 0].map(|n| Arc::new(AtomicUsize::new(n)));
            let counts = || opens.each_ref().map(|n| n.load(Ordering::Relaxed));
            let mut first_file = None;
            let scan = Scan::builder(
                two_files(opens.each_ref()),
                query(Arc::clone(&cutoff))?,
                ScanOrder::Unordered,
            )?
            .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
            .start_partials(NonZeroUsize::new(2).expect("positive cap"))?;
            let mut batches = Vec::new();
            let mut producer = scan.worker();
            if before == 1 {
                for _ in 0..128 {
                    match producer.step()? {
                        ScanWorkerProgress::Compute(work) => {
                            producer.complete(work.execute()?)?;
                            continue;
                        }
                        ScanWorkerProgress::Batch(batch) => {
                            batches.push(batch);
                            break;
                        }
                        ScanWorkerProgress::Yield => continue,
                        _ => vortex_bail!("expected first resident partial"),
                    }
                }
                assert_eq!(batches.len(), 1, "resident partial did not make progress");
                let file = match counts() {
                    [1, 0] => 0,
                    [0, 1] => 1,
                    other => vortex_bail!("expected one open file, observed {other:?}"),
                };
                first_file = Some(file);
                let first = merge(&scan, &batches, 2)?;
                assert_eq!(first[0], Scalar::from(2_u64));
                assert_eq!(first[1].as_primitive().as_::<u64>(), Some(3 + 6 * file));
                assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
                cutoff.0.store(after, Ordering::Release);
                if replace {
                    drop(producer);
                    assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
                    producer = scan.worker();
                }
            }
            batches.extend(host.drive(std::iter::once((producer, Rendezvous::Solo))));
            assert_eq!(counts(), [1, 1]);
            assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
            assert!(!scan.has_unclaimed_work());

            let output = merge(&scan, &batches, 2)?;
            let mut expected = Vec::new();
            let mut digits = output[2].as_primitive().as_::<u64>().expect("fingerprint");
            for id in 1..=6 {
                let selected = id
                    >= if first_file == Some((id - 1) / 3) {
                        before
                    } else {
                        after
                    };
                if selected {
                    expected.push(id);
                }
                assert_eq!(
                    digits % 7,
                    u64::from(selected),
                    "{before}->{after}, id={id}"
                );
                digits /= 7;
            }
            assert_eq!(digits, 0);
            assert_eq!(output[0], Scalar::from(expected.len() as u64));
            assert_eq!(
                output[1].as_primitive().as_::<u64>(),
                Some(expected.iter().sum())
            );
        }
    }
    Ok(())
}
