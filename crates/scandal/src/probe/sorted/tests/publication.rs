use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use vortex_array::ExecutionCtx;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::io::{IoLimits, IoScheduler};
use crate::kernel::{KeyEncode, ProbeKey, SortOrder, ZoneKeySpan};
use crate::plan::{ColumnSelection, FieldOrdinal};
use crate::probe::sorted::{SortedProbe, SortedProbeOrderMode, SortedProbeProgress};
use crate::scan::worker::WORKER_SESSION;

use super::partitions::leaf;

#[derive(Clone, Debug)]
struct Key(i64, Arc<AtomicUsize>);

impl KeyEncode for Key {
    fn encode_le(&self, out: &mut Vec<u8>) {
        self.0.encode_le(out);
    }
}

impl ProbeKey for Key {
    fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
        self.1.fetch_add(1, Relaxed);
        self.0.cmp_order(&other.0, order)
    }

    fn from_scalar(_: &Scalar) -> Option<Self> {
        None
    }
}

#[test]
fn exhausting_one_run_suppresses_global_hint_and_counts_skipped_zones() -> VortexResult<()> {
    let comparisons = Arc::new(AtomicUsize::new(0));
    let key = |n| Key(n, Arc::clone(&comparisons));
    let runs = [9, 1].map(|n| {
        let span = ZoneKeySpan::Bounded {
            min: key(n),
            max: key(n),
            has_nulls: false,
        };
        (leaf(&[n]), Some(vec![(0..1, span)]))
    });
    let mut probe = SortedProbe::open_runs(
        runs.into(),
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::Unordered,
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
    )?;
    assert_eq!(probe.seek_key_hint().map(|k| k.0), Some(1));
    assert_eq!(probe.stats().zones_skipped, 0);
    probe.push_input(&[key(3)])?;
    probe.finish_input();
    comparisons.store(0, Relaxed);
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    assert!(matches!(probe.step(&mut ctx)?, SortedProbeProgress::Done));
    assert!(comparisons.load(Relaxed) > 0);
    assert!(probe.seek_key_hint().is_none());
    assert_eq!(probe.stats().zones_skipped, 2);
    Ok(())
}
