use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::io::{IoLimits, IoScheduler};
use crate::kernel::{KeyEncode, ProbeKey, SortOrder, ZoneKeySpan};
use crate::plan::{ColumnSelection, FieldOrdinal};
use crate::probe::sorted::{SortedProbe, SortedProbeOrderMode, SortedProbeProgress};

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
fn issuing_a_wave_never_compares_keys_and_only_acceptance_advances_hints() -> VortexResult<()> {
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
    for cancel in [false, true] {
        let mut probe = SortedProbe::open_runs(
            runs.clone().into(),
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::Unordered,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        )?;
        probe.push_input(&[key(3)])?;
        probe.finish_input();
        comparisons.store(0, Relaxed);
        let SortedProbeProgress::Compute(job) = probe.step()? else {
            panic!("expected candidate job");
        };
        assert_eq!(comparisons.load(Relaxed), 0);
        let result = job.execute();
        assert!(comparisons.load(Relaxed) > 0);
        assert_eq!(probe.seek_key_hint().map(|k| k.0), Some(1));
        assert_eq!(probe.stats().zones_skipped, 0);
        if cancel {
            drop(result);
            assert!(probe.step().is_err());
            assert_eq!(probe.seek_key_hint().map(|k| k.0), Some(1));
            assert_eq!(probe.stats().zones_skipped, 0);
        } else {
            probe.complete(result)?;
            // Exhausting even one run suppresses the global hint.
            assert!(probe.seek_key_hint().is_none());
            assert_eq!(probe.stats().zones_skipped, 1);
            assert!(matches!(probe.step()?, SortedProbeProgress::Done));
            assert_eq!(probe.stats().zones_skipped, 2);
        }
    }
    Ok(())
}
