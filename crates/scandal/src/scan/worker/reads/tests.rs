use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::VortexResult;

use super::ReadDependencies;
use crate::io::{
    ByteRead, DeviceId, FetchPriority, IoIntent, IoRequest, MemoryPlacement, ObjectId, ReadHint,
    ReadTarget,
};
use crate::io::{IoLimits, IoScheduler, ObjectSpec};
use crate::kernel::{LateMatCostGate, ObjectLatencyProfile};
#[cfg(feature = "merge")]
use crate::merge::plan_io::MergePlanIo;
use crate::operator::scan::{Scan, ScanOrder, ScanRequest};
#[cfg(feature = "merge")]
use crate::plan::ColumnSelection;
use crate::plan::{ConstantLeaf, Emit};
use crate::plan::{DecodeContext, FieldMask, LeafNode, Plan, ReadBuffers, RowSet};
use crate::scan::compute::{MorselExecution, ReadCandidate};

fn request(i: u64, width: u64) -> IoRequest {
    let slot = i % width;
    let placement = match (i / width) % 3 {
        0 => MemoryPlacement::Host,
        1 => MemoryPlacement::Device(DeviceId(0)),
        _ => MemoryPlacement::Device(DeviceId(1)),
    };
    let read = if slot == 0 {
        ByteRead::suffix(16)
    } else {
        ByteRead::range(slot * 64, 64)
    };
    IoRequest::new(
        ReadTarget::new(ObjectId(1), read),
        IoIntent::Fetch(FetchPriority::Normal),
    )
    .with_placement(placement)
    .with_alignment(Alignment::new(1 << (i % 7)))
    .with_scope_retain(i % 5 == 1)
}

fn linear_merge(expected: &mut Vec<IoRequest>, wave: &[IoRequest], required: bool) {
    for &req in wave {
        if let Some(prev) = expected
            .iter_mut()
            .find(|r| r.target == req.target && r.placement() == req.placement())
        {
            if (required || req.placement().is_host()) && prev.alignment() < req.alignment() {
                *prev = prev.with_alignment(req.alignment());
            }
            if req.scope_retain() {
                *prev = prev.with_scope_retain(true);
            }
        } else {
            expected.push(req);
        }
    }
}

#[test]
fn ordered_dependencies_match_linear_merge_across_declined_waves() {
    let bufs = ReadBuffers::empty();
    for width in [1, 2, 3, 8, 9, 127] {
        let actual: Vec<_> = (0..17).map(|i| request(i, width)).collect();
        let mut expected = Vec::new();
        linear_merge(&mut expected, &actual, true);
        let required_len = expected.len();
        let mut batch = ReadDependencies::new(actual);
        for wave in 0..40 {
            let start = expected.len();
            let candidates: Vec<_> = (0..37).map(|i| request(wave * 19 + i, width)).collect();
            linear_merge(&mut expected, &candidates, false);
            batch.extend_missing(candidates, &bufs);
            assert_eq!(batch.required(), &expected[..required_len]);
            assert_eq!(batch.optional(), &expected[required_len..]);
            // ReadTarget equality deliberately ignores alignment.
            for (actual, reference) in batch.requests().iter().zip(&expected) {
                assert_eq!(actual.alignment(), reference.alignment());
            }
            let bytes: u64 = expected[start..]
                .iter()
                .map(|r| r.target.read.len() as u64)
                .sum();
            assert_eq!(ReadDependencies::bytes(&batch.requests()[start..]), bytes);
            if wave % 3 == 0 {
                batch.truncate(start);
                expected.truncate(start);
            }
        }
    }
}

#[test]
fn conditional_prefixes_share_one_byte_cap_and_one_round_trip() -> VortexResult<()> {
    // Each 64-byte prefix fits individually. Together they exceed either
    // the configured cap or the 100 bytes transferable during one RTT.
    for (cap, profile) in [
        (100, ObjectLatencyProfile::object_store()),
        (1024, ObjectLatencyProfile::new(1_000_000, 100_000)),
    ] {
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let object = io.register(
            ObjectSpec::object_storage("prefixes", Some(512)).with_latency_profile(profile),
        );
        let plan = ConstantLeaf::new(1_i64.into(), 1).into_plan();
        let request = ScanRequest::new(None, Emit::project_all(plan.dtype()));
        let gate = LateMatCostGate::new()
            .with_max_wave_amortization_ways(1)
            .with_max_fused_payload_bytes(cap);
        let scan = Scan::builder_with_scheduler(plan, request, io, ScanOrder::Unordered)?
            .with_late_mat_gate(gate)
            .start();
        let target = |start, len| ReadTarget::new(object, ByteRead::range(start, len));
        let fetch = |range| IoRequest::new(range, IoIntent::Fetch(FetchPriority::Normal));
        let demand = fetch(target(256, 128));
        let mut reads = ReadDependencies::new(vec![demand]);
        let candidates = [
            target(0, 64),
            target(0, 64),
            target(64, 64),
            target(128, 32),
        ];
        scan.worker().append_candidates(
            candidates
                .into_iter()
                .map(ReadCandidate::Conditional)
                .collect(),
            &ReadBuffers::empty(),
            &mut reads,
            1_000_000,
        );
        assert_eq!(reads.required(), [demand]);
        // Neither duplicates nor declined candidates consume the remaining 36 bytes.
        assert_eq!(
            reads.optional(),
            [fetch(target(0, 64)), fetch(target(128, 32))]
        );
    }
    Ok(())
}

#[test]
fn demand_keeps_exact_slices_across_partial_misses() {
    let target = |offset, size| ReadTarget::new(ObjectId(1), ByteRead::range(offset, size));
    let data =
        |start: u8, end| BufferHandle::new_host(ByteBuffer::from((start..end).collect::<Vec<_>>()));
    let cached = ReadBuffers::from_entries(vec![(target(0, 16), data(0, 16))]);
    let request =
        |offset| IoRequest::new(target(offset, 4), IoIntent::Fetch(FetchPriority::Normal));
    for requests in [
        vec![request(1), request(32)],
        vec![request(32), request(1), request(1), request(32)],
    ] {
        let mut carried = cached.clone();
        let missing = carried.prepare_reads_in_place(requests);
        assert_eq!(missing.required(), [request(32)]);
        let resumed = carried.merged(ReadBuffers::from_entries(vec![(
            target(32, 4),
            data(32, 36),
        )]));
        for offset in [1, 32] {
            let buf = resumed
                .get_request(&request(offset))
                .expect("exact decoder key");
            assert_eq!(
                buf.as_host().as_slice(),
                data(offset as u8, offset as u8 + 4).as_host().as_slice()
            );
        }
    }
}

#[test]
fn failed_optional_collection_cannot_upgrade_demand_or_erase_prior_candidates() {
    let demand = request(0, 4);
    let mut batch = ReadDependencies::new(vec![demand]);
    let mut candidates = vec![request(1, 4)];
    ReadDependencies::collect_optional(&mut candidates, |out| {
        out.push(demand.with_alignment(Alignment::new(64)));
        out.push(request(2, 4));
        Err(vortex_error::vortex_err!("unresolved projected field"))
    });
    batch.extend_missing(candidates, &ReadBuffers::empty());
    assert_eq!(batch.required()[0].alignment(), demand.alignment());
    assert_eq!(batch.optional(), [request(1, 4)]);
}

#[derive(Debug)]
struct HintedLeaf([IoRequest; 3]);

impl LeafNode for HintedLeaf {
    fn row_count(&self) -> u64 {
        2
    }

    fn dtype(&self) -> &DType {
        &DType::Null
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        if rows.contains(0) {
            out.extend(self.0);
        }
        if rows.contains(1) {
            out.push(request(2, 4));
        }
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        _: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        unreachable!("only collecting dependencies")
    }
}

#[test]
fn scan_and_merge_ignore_leaf_hints_before_deduplication() -> VortexResult<()> {
    let rows = RowSet::from_range(0..1);
    let fetch = request(2, 4);
    let same = IoRequest::new(fetch.target, IoIntent::Hint(ReadHint::Announce))
        .with_alignment(Alignment::new(64))
        .with_scope_retain(true);
    let other = IoRequest::new(request(3, 4).target, IoIntent::Hint(ReadHint::Prefetch));
    let mut hint = other;
    hint.target.object = ObjectId(2);
    let sample = Plan::Leaf(Arc::new(HintedLeaf([hint; 3])));
    assert_eq!(sample.discover_single_object(), Some(fetch.target.object));
    for inputs in [
        [same, fetch, other],
        [fetch, other, same],
        [same, other, same],
    ] {
        let leaf = Arc::new(HintedLeaf(inputs));
        let mut scan = vec![request(1, 4)];
        #[cfg(feature = "merge")]
        let mut merge = scan.clone();
        MorselExecution::collect_leaf_reads_masked(
            leaf.as_ref(),
            &rows,
            &[FieldMask::All],
            &mut scan,
        )
        .expect("leaf reads");
        #[cfg(feature = "merge")]
        MergePlanIo::collect_plan_reads(
            &Plan::Leaf(leaf),
            &rows,
            &ColumnSelection::all(),
            true,
            &mut merge,
        )?;
        let mut expected = vec![request(1, 4)];
        if inputs.contains(&fetch) {
            expected.push(fetch);
        }
        #[cfg(feature = "merge")]
        assert_eq!(merge, expected);
        let (_, missing) = ReadBuffers::empty().prepare_reads(scan);
        assert_eq!(missing.required(), expected);
        for (actual, wanted) in missing.required().iter().zip(&expected) {
            assert_eq!(actual.alignment(), wanted.alignment());
        }
    }
    Ok(())
}
