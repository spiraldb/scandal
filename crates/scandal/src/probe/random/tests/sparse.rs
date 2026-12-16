use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::ExecutionCtx;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_error::{VortexResult, vortex_bail};

use crate::format::SubtreeDemand;
use crate::plan::{PartitionRowIndex, PartitionSource, Plan, RowSet};
use crate::probe::random::{RandomProbe, RandomProbeProgress, RandomProbeWave, RowAddress};
use crate::scan::worker::WORKER_SESSION;
use crate::split::ResolvedDeleteSource;

use super::{MemLeaf, SingleColTable};

static DTYPE: DType = DType::Primitive(PType::I64, Nullability::NonNullable);
const LAST: usize = 1 << 30;

#[derive(Debug, Default)]
struct SparseSource {
    opens: AtomicUsize,
    lookups: AtomicUsize,
    delete_local: Option<u64>,
}

impl PartitionSource for SparseSource {
    fn partition_count(&self) -> usize {
        LAST + 1
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        self.opens.fetch_add(1, Ordering::Relaxed);
        match idx {
            0 | LAST => {
                let base = idx as i64 * 4;
                let children = [base, base + 2].map(|start| {
                    Arc::new(Plan::Leaf(Arc::new(MemLeaf {
                        dtype: DTYPE.clone(),
                        values: vec![start, start + 1],
                    })))
                });
                let data = Plan::from_partitions(DTYPE.clone(), children.to_vec());
                if let Some(row) = self.delete_local {
                    Ok(Arc::new(Plan::Deleted {
                        data,
                        deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_range(
                            row..row + 1,
                        ))),
                    }))
                } else {
                    Ok(data)
                }
            }
            1 => Ok(Arc::new(Plan::Empty {
                dtype: DTYPE.clone(),
            })),
            _ => vortex_bail!("poison partition {idx}"),
        }
    }
}

impl PartitionRowIndex for SparseSource {
    fn row_count(&self) -> u64 {
        self.partition_count() as u64 * 4
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        assert!(self.lookups.fetch_add(1, Ordering::Relaxed) < 200);
        let start = idx as u64 * 4;
        start..start + 4
    }
}

#[test]
fn sibling_waves_reuse_the_group_and_preserve_nested_delete_origins() -> VortexResult<()> {
    let source = Arc::new(SparseSource {
        delete_local: Some(3),
        ..SparseSource::default()
    });
    let far = LAST as u64 * 4;
    let mut probe = RandomProbe::new(Arc::new(Plan::Selected {
        data: Arc::new(Plan::Deleted {
            data: Plan::from_partition_source(source.clone()),
            deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_range(far..far + 1))),
        }),
        restriction: crate::RowRestriction::Include(RowSet::from_range(far..far + 4)),
    }))?;
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for (start, survivor) in [(far, 1u32), (far + 2, 0)] {
        probe.push_input(RandomProbeWave::from_row_ids(vec![
            RowAddress::global(start),
            RowAddress::global(start + 1),
            RowAddress::global(8), // outside the restriction, its child would fail to open
        ]))?;
        let RandomProbeProgress::Batch(batch) = probe.step_inline()? else {
            panic!("expected a surviving row from each page");
        };
        assert_eq!(batch.request_indices, [survivor]);
        let values = batch.batch.execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(
            values.as_slice::<i64>(),
            &[start as i64 + i64::from(survivor)]
        );
        assert_eq!(source.opens.load(Ordering::Relaxed), 1);
    }
    Ok(())
}

#[test]
fn sparse_points_cache_physical_hits_and_pruned_spans_across_waves() -> VortexResult<()> {
    let source = Arc::new(SparseSource::default());
    let far = LAST as u64 * 4;
    let mut probe = RandomProbe::new(Arc::new(Plan::Deleted {
        data: Plan::from_partition_source(source.clone()),
        deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_range(
            far + 2..far + 3,
        ))),
    }))?;
    assert_eq!(source.opens.load(Ordering::Relaxed), 0);
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for _ in 0..2 {
        probe.push_input(RandomProbeWave::from_row_ids(vec![
            RowAddress::global(far + 3),
            RowAddress::file(0, 4),
            RowAddress::global(1),
            RowAddress::file(0, far + 3),
            RowAddress::global(far + 2),
            RowAddress::global(far + 4),
            RowAddress::global(far),
        ]))?;
        let RandomProbeProgress::Batch(batch) = probe.step_inline()? else {
            panic!("expected a point batch");
        };
        assert_eq!(batch.request_indices, [0, 2, 3, 6]);
        let values = batch.batch.execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(
            values.as_slice::<i64>(),
            &[far as i64 + 3, 1, far as i64 + 3, far as i64]
        );
        assert_eq!(source.opens.load(Ordering::Relaxed), 3);
    }

    probe.push_input(RandomProbeWave::from_row_ids(vec![
        RowAddress::global(0),
        RowAddress::global(8),
    ]))?;
    probe.finish_input();
    for _ in 0..2 {
        let Err(error) = probe.step_inline() else {
            panic!("must not serve a partial wave");
        };
        assert!(error.to_string().contains("poison partition 2"));
    }
    assert_eq!(source.opens.load(Ordering::Relaxed), 4);
    Ok(())
}

#[test]
fn projection_read_planning_and_decode_skip_unrequested_field_partitions() -> VortexResult<()> {
    let source = Arc::new(SparseSource::default());
    let row_count = source.row_count();
    let fields = SingleColTable {
        dtype: DType::Struct(
            StructFields::new(FieldNames::from(["v"]), vec![DTYPE.clone()]),
            Nullability::NonNullable,
        ),
        leaf: Plan::from_partition_source(source),
    };
    let mut probe = RandomProbe::new(Arc::new(Plan::Struct {
        fields: Arc::new(fields),
        row_count,
    }))?;
    probe.push_input(RandomProbeWave::from_row_ids(vec![
        RowAddress::global(row_count - 1),
        RowAddress::global(0),
    ]))?;
    let RandomProbeProgress::Batch(batch) = probe.step_inline()? else {
        panic!("expected a projected point batch");
    };
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let projected = batch.batch.execute::<StructArray>(&mut ctx)?;
    let values = projected
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(values.as_slice::<i64>(), &[row_count as i64 - 1, 0]);
    Ok(())
}
