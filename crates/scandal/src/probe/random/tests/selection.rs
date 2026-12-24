use std::sync::Arc;

use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use crate::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectIdentity,
    ObjectSpec, PhysicalReadResult, ReadTarget,
};
use crate::kernel::SortOrder;
use crate::plan::{
    ColumnSelection, DecodeContext, FieldOrdinal, KeySlice, LeafNode, Plan, ReadBuffers, RowSet,
};
use crate::probe::ProbeCache;
use crate::probe::random::{
    KeySchema, RandomProbe, RandomProbeProgress, RandomProbeWave, RowAddress,
};
use crate::scan::worker::WORKER_SESSION;
use crate::split::ResolvedDeleteSource;

use super::{MemLeaf, SingleColTable};

#[test]
fn global_rows_cross_empty_files_without_shifting_file_indices() -> VortexResult<()> {
    let files = [vec![], vec![10, 11], vec![], vec![20, 21], vec![]]
        .into_iter()
        .map(|values| {
            Arc::new(Plan::Leaf(Arc::new(MemLeaf {
                dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
                values,
            })))
        })
        .collect();
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let mut probe = RandomProbe::open_files_with_cache(
        files,
        ColumnSelection::all(),
        None,
        Arc::clone(&io),
        ProbeCache::for_scheduler(&io),
    )?;
    probe.push_input(RandomProbeWave::from_row_ids(vec![
        RowAddress::Global { row_in_table: 2 },
        RowAddress::global(1),
        RowAddress::file(2, 0),        // Empty file.
        RowAddress::file(3, 0),        // Same row as request 0.
        RowAddress::global(4),         // Exclusive table end.
        RowAddress::file(u32::MAX, 0), // No sentinel file index.
        RowAddress::file(1, 2),        // File-relative rows cannot spill into the next file.
        RowAddress::global(2),
    ]))?;
    let RandomProbeProgress::Batch(batch) = probe.step_inline()? else {
        panic!("expected a point batch");
    };
    assert_eq!(batch.request_indices, [0, 1, 3, 7]);
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let values = batch.batch.execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(values.as_slice::<i64>(), &[20, 11, 20, 20]);
    Ok(())
}

#[derive(Debug)]
struct PagedKey {
    values: MemLeaf,
    whole: ReadTarget,
    middle: ReadTarget,
}

impl PagedKey {
    // Only the middle row has a separate point index. Both edges use the full page.
    fn target(&self, rows: &RowSet) -> ReadTarget {
        if rows.len() == 1 && rows.contains(1) {
            self.middle
        } else {
            self.whole
        }
    }
}

impl LeafNode for PagedKey {
    fn row_count(&self) -> u64 {
        self.values.row_count()
    }
    fn dtype(&self) -> &DType {
        self.values.dtype()
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        out.push(
            IoRequest::new(self.target(rows), IoIntent::Fetch(FetchPriority::Normal))
                .with_scope_retain(true),
        );
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        assert!(bufs.get(&self.target(rows)).is_some());
        self.values.decode(rows, bufs, cx)
    }

    fn probe_sorted(
        &self,
        _: &KeySlice<'_>,
        _: &SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        assert!(
            bufs.get(&self.whole).is_some(),
            "binary search requires the full page"
        );
        None
    }
}

fn paged_struct(io: &IoScheduler) -> Arc<Plan> {
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("keys"),
        1,
        None,
        Some(2),
    ));
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let leaf = PagedKey {
        values: MemLeaf {
            dtype: dtype.clone(),
            values: vec![10, 20, 30],
        },
        whole: ReadTarget::new(object, ByteRead::range(0, 1)),
        middle: ReadTarget::new(object, ByteRead::range(1, 1)),
    };
    Arc::new(Plan::Struct {
        fields: Arc::new(SingleColTable {
            dtype: DType::Struct(
                StructFields::new(FieldNames::from(["k"]), vec![dtype]),
                Nullability::NonNullable,
            ),
            leaf: Arc::new(Plan::Leaf(Arc::new(leaf))),
        }),
        row_count: 3,
    })
}

fn assert_middle_read(mut probe: RandomProbe, io: &IoScheduler, index: u32) -> VortexResult<()> {
    probe.finish_input();
    assert!(matches!(
        probe.step_inline()?,
        RandomProbeProgress::Blocked(_)
    ));
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(2, &mut reads), 1);
    assert_eq!(reads[0].read, ByteRead::range(1, 1));
    let buffer = BufferHandle::new_host(ByteBuffer::full(1, 1));
    io.complete(reads[0].id, Ok(PhysicalReadResult::new(buffer, None)));
    let RandomProbeProgress::Batch(batch) = probe.step_inline()? else {
        panic!("expected the middle row after one read");
    };
    assert_eq!(batch.request_indices, [index]);
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let projected = batch.batch.execute::<StructArray>(&mut ctx)?;
    let values = projected
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(values.as_slice::<i64>(), &[20]);
    Ok(())
}

#[test]
fn deleted_keys_leave_too_few_pages_for_whole_leaf_search() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let plan = Arc::new(Plan::deleted(
        paged_struct(&io),
        Arc::new(ResolvedDeleteSource::new(
            RowSet::from_indices(vec![0, 2]).unwrap(),
        )),
    ));
    let mut probe = RandomProbe::builder(plan, ColumnSelection::all(), Arc::clone(&io))
        .with_key_schema(KeySchema::sorted_primary(
            FieldOrdinal(0),
            SortOrder::ascending_sql(),
        ))
        .start()?;
    probe.push_input(RandomProbeWave::from_scalar_keys([10_i64, 20, 30]))?;
    assert_middle_read(probe, &io, 1)
}

#[test]
fn matching_edge_reads_do_not_predict_middle_row_reads() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let mut probe = RandomProbe::open(paged_struct(&io), ColumnSelection::all(), Arc::clone(&io))?;
    probe.push_input(RandomProbeWave::from_row_ids(vec![RowAddress::global(1)]))?;
    assert_middle_read(probe, &io, 0)
}

#[test]
fn a_complete_window_can_still_lack_pages_for_the_inner_search() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let plan = paged_struct(&io).slice(1..2)?;
    let mut probe = RandomProbe::builder(plan, ColumnSelection::all(), io.clone())
        .with_key_schema(KeySchema::sorted_primary(
            FieldOrdinal(0),
            SortOrder::ascending_sql(),
        ))
        .start()?;
    probe.push_input(RandomProbeWave::from_scalar_keys([10_i64, 20, 30]))?;
    assert_middle_read(probe, &io, 1)
}

#[test]
fn only_the_probe_cache_can_keep_bytes_across_waves() -> VortexResult<()> {
    for capacity in [0, 4096] {
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let mut probe = RandomProbe::open_files_with_cache(
            vec![paged_struct(&io)],
            ColumnSelection::all(),
            None,
            Arc::clone(&io),
            ProbeCache::new(&io, capacity, 0),
        )?;
        for wave in 0..2 {
            probe.push_input(RandomProbeWave::from_row_ids(vec![RowAddress::global(1)]))?;
            if wave == 0 || capacity == 0 {
                assert!(
                    matches!(probe.step_inline()?, RandomProbeProgress::Blocked(_)),
                    "unexpected reuse in wave {wave} with capacity {capacity}"
                );
                let mut reads = Vec::new();
                assert_eq!(io.take_reads(2, &mut reads), 1);
                let buffer = BufferHandle::new_host(ByteBuffer::full(1, 1));
                io.complete(reads[0].id, Ok(PhysicalReadResult::new(buffer, None)));
            }
            assert!(matches!(
                probe.step_inline()?,
                RandomProbeProgress::Batch(_)
            ));
        }
    }
    Ok(())
}
