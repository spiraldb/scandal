//! Cost controls. All fixtures fit the configured distance and size windows.
//! The sparse case repeats unsuccessful attempts across seeds. The mixed case
//! accepts every pending member when the final long range restores density.

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;

use super::{
    Alignment, ByteRead, CoalesceConfig, DeviceId, MemoryPlacement, SessionId, StripeDemand,
};
use crate::io::{
    FetchPriority, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalReadResult,
    ReadBatchBuilder, ReadBatchStep, ReadTarget,
};

pub(super) const CONFIG: CoalesceConfig =
    CoalesceConfig::new(1 << 20, 1 << 20).with_unconditional_gap_bytes(0);
pub(super) const HOST: MemoryPlacement = MemoryPlacement::Host;

#[derive(Clone, Copy, Debug)]
pub(super) enum Layout {
    Sparse,
    Descending,
    Dense,
    Mixed,
    ObjectStore,
    Nvme,
}

impl Layout {
    pub(super) fn config(self) -> CoalesceConfig {
        match self {
            Self::ObjectStore => CoalesceConfig::object_store(),
            Self::Nvme => CoalesceConfig::nvme(),
            _ => CONFIG,
        }
    }

    pub(super) fn ranges(self, n: u32) -> impl Iterator<Item = (u64, u32)> {
        (0..=n).map(move |i| {
            let offset = u64::from(i);
            match self {
                // Cluster just outside unconditional reach of a one-byte
                // seed but wholly inside the search distance. The second
                // attempt can admit the whole cluster with one read.
                Self::ObjectStore | Self::Nvme if i == 0 => (0, 1),
                Self::ObjectStore | Self::Nvme => {
                    (self.config().unconditional_gap_bytes + 2 * offset, 1)
                }
                Self::Sparse => (offset * 16, 1),
                Self::Descending => (u64::from(n - i) * 16, 1),
                Self::Dense => (offset, 1),
                Self::Mixed => (offset * 16, if i == n { n * 16 } else { 1 }),
            }
        })
    }

    pub(super) fn demand(self, n: u32) -> StripeDemand {
        let mut d = StripeDemand::new();
        for (offset, len) in self.ranges(n) {
            d.insert_range(HOST, offset, len, Alignment::new(1), SessionId(1));
        }
        d
    }

    pub(super) fn drain(self, n: u32) -> (Vec<ByteRead>, u128) {
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = io.scope();
        let mut session = scope.session();
        let object = io.register(ObjectSpec::new(
            ObjectIdentity::named("range-cost"),
            1,
            Some(self.config()),
            None,
        ));
        let mut builder = ReadBatchBuilder::default();
        for (offset, len) in self.ranges(n) {
            builder.add_fetch(ReadTarget::new(object, ByteRead::range(offset, len)));
        }
        let mut reads = Vec::new();
        let mut issued = Vec::with_capacity(n as usize + 1);
        let start = Instant::now();
        let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
        while io.take_reads(1, &mut reads) == 1 {
            for read in reads.drain(..) {
                issued.push(read.read);
                let data = BufferHandle::new_host(ByteBuffer::full(42, read.read.len()));
                io.complete(read.id, Ok(PhysicalReadResult::new(data, None)));
            }
        }
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(b)) if b.len() == n as usize + 1));

        let elapsed = start.elapsed().as_nanos();
        match self {
            Self::Sparse | Self::Descending => {
                assert!(
                    issued
                        .iter()
                        .copied()
                        .eq(self.ranges(n).map(|(o, l)| ByteRead::range(o, l)))
                );
            }
            Self::ObjectStore | Self::Nvme => assert_eq!(
                issued,
                [
                    ByteRead::range(0, 1),
                    ByteRead::range(self.config().unconditional_gap_bytes + 2, 2 * n - 1),
                ]
            ),
            Self::Dense => assert_eq!(issued, [ByteRead::range(0, n + 1)]),
            Self::Mixed => assert_eq!(issued, [ByteRead::range(0, 32 * n)]),
        }
        (issued, elapsed)
    }
}

// Both revisions time their production planner, without counters or an oracle.
#[test]
#[ignore = "run optimized with --nocapture --test-threads=1"]
fn coalescing_cost() {
    let full = std::env::var_os("SCANDAL_FULL_DRAIN").is_some();
    println!("\nrange,layout,n,phase,ns,gets,bytes");
    for n in [8_u32, 64, 512, 4096] {
        for layout in [
            Layout::Sparse,
            Layout::Descending,
            Layout::Dense,
            Layout::Mixed,
            Layout::ObjectStore,
            Layout::Nvme,
        ] {
            let d = layout.demand(n);
            let (seed, len) = layout.ranges(n).next().unwrap();
            let plan = || {
                black_box(d.plan_coalesced_range(
                    HOST,
                    seed,
                    len,
                    Alignment::new(1),
                    Some(layout.config()),
                    None,
                    false,
                ))
            };
            let _ = plan();
            let repetitions = (65536 / n).max(4);
            let start = Instant::now();
            for _ in 0..repetitions {
                let _ = plan();
            }
            let attempt_ns = start.elapsed().as_nanos() / u128::from(repetitions);
            println!("range,{layout:?},{n},attempt,{attempt_ns},,");
            // A legacy sparse drain grows cubically. Opt into timing the
            // longest cases separately from repeated paired trials.
            if n == 4096 && !full && matches!(layout, Layout::Sparse | Layout::Descending) {
                continue;
            }
            // Exclude allocator and scheduler initialization on the first small case.
            if n <= 64 {
                let _ = layout.drain(n);
            }
            let (issued, drain_ns) = layout.drain(n);
            let gets = issued.len();
            let bytes = issued.iter().map(ByteRead::len).sum::<usize>();
            println!("range,{layout:?},{n},drain,{drain_ns},{gets},{bytes}");
        }
    }
}

#[test]
fn required_device_neighbors_need_aligned_interior_slices() {
    let device = MemoryPlacement::Device(DeviceId(3));
    for offset in [4, 8] {
        let io = Arc::new(IoScheduler::default());
        let scope = io.scope();
        let object = io.register(ObjectSpec::nvme("aligned-device", Some(32)));
        let mut builder = ReadBatchBuilder::default();
        let align = Alignment::new(8);
        let seed = ByteRead::range_aligned(0, 8, align);
        let neighbor = ByteRead::range_aligned(offset, 8, align);
        for read in [seed, neighbor] {
            builder.add_fetch_placed(ReadTarget::new(object, read), device);
        }
        let _batch = scope.submit_batch(&mut scope.session(), builder, FetchPriority::Normal);
        let (first, _ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(first.placement, device);
        assert_eq!(first.read.alignment(), align);
        assert_eq!(
            first.read,
            if offset == 4 {
                seed
            } else {
                ByteRead::range(0, 16)
            }
        );
        assert!(first.read.preserves_alignment(seed));
        assert_eq!(first.read.preserves_alignment(neighbor), offset == 8);
    }
}

#[test]
fn unresolved_suffix_stays_separate_from_adjacent_positions() {
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = io.scope();
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("unknown-length"),
        2,
        Some(CONFIG),
        None,
    ));
    let mut builder = ReadBatchBuilder::default();
    for read in [
        ByteRead::range(0, 4),
        ByteRead::suffix(8),
        ByteRead::range(4, 4),
    ] {
        builder.add_fetch(ReadTarget::new(object, read));
    }
    let batch = scope.submit_batch(&mut scope.session(), builder, FetchPriority::Normal);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(3, &mut reads), 2);
    assert!(reads.iter().any(|r| r.read == ByteRead::range(0, 8)));
    assert!(reads.iter().any(|r| r.read == ByteRead::suffix(8)));
    for read in reads {
        let data = ByteBuffer::full(42, 8).aligned(read.read.alignment());
        io.complete(
            read.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(data),
                Some(16),
            )),
        );
    }
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(b)) if b.len() == 3));
}
