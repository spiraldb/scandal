use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::VortexSessionExecute;
use vortex_array::arrays::listview::ListViewArrayExt;
use vortex_array::arrays::{ListViewArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::{VortexResult, vortex_bail};

use scandal::SegmentBudget;
use scandal::format::SubtreeDemand;
use scandal::io::{IoLimits, IoScheduler};
use scandal::kernel::LateMaterializationMode;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{ListMapping, PartitionRowIndex, PartitionSource, Plan, RowIdLeaf};

static ELEMENT_DTYPE: DType = DType::Primitive(PType::U64, Nullability::NonNullable);

#[derive(Debug, Default)]
struct SparseElements {
    lookups: AtomicUsize,
    prune_first: bool,
}

impl PartitionSource for SparseElements {
    fn partition_count(&self) -> usize {
        4096
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &ELEMENT_DTYPE
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        match idx {
            1023 if self.prune_first => Ok(Arc::new(Plan::Empty {
                dtype: self.dtype().clone(),
            })),
            1023 | 1024 => Ok(RowIdLeaf::new(idx as u64 * 4, 4).into_plan()),
            _ => vortex_bail!("resolved unrelated element partition {idx}"),
        }
    }
}

impl PartitionRowIndex for SparseElements {
    fn row_count(&self) -> u64 {
        self.partition_count() as u64 * 4
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        let start = idx as u64 * 4;
        start..start + 4
    }
}

fn read_boundary(
    source: Arc<SparseElements>,
    mode: LateMaterializationMode,
    budget: Option<SegmentBudget>,
) -> VortexResult<Vec<u64>> {
    let session = crate::tests::make_vortex_session();
    let mut ctx = session.create_execution_ctx();
    let plan = Arc::new(Plan::List {
        row_count: 1,
        dtype: DType::List(Arc::new(source.dtype().clone()), Nullability::NonNullable),
        elements: Plan::from_partition_source(source),
        mapping: ListMapping::Views {
            offsets: RowIdLeaf::new(4095, 1).into_plan(),
            sizes: RowIdLeaf::new(2, 1).into_plan(),
        },
        validity: None,
    });
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(plan.dtype()));
    let scan = Scan::builder_with_scheduler(
        plan,
        request,
        Arc::new(IoScheduler::new(IoLimits::unlimited(), budget)),
        ScanOrder::RowOrdered,
    )?
    .with_session(session.clone())
    .with_late_materialization_mode(mode)
    .start();
    let mut worker = scan.worker();
    let result = loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute()?)?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => break batch,
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => vortex_bail!("row ID elements unexpectedly blocked"),
            ScanWorkerProgress::Done => vortex_bail!("missing selected row"),
        }
    };
    let list = result.execute::<ListViewArray>(&mut ctx)?;
    let values = list
        .list_elements_at(0, &mut ctx)?
        .execute::<PrimitiveArray>(&mut ctx)?;
    Ok(values.as_slice::<u64>().to_vec())
}

#[test]
fn deferred_elements_seek_directly_to_the_view() -> VortexResult<()> {
    for (mode, budget) in [
        (LateMaterializationMode::AlwaysLate, None),
        (
            LateMaterializationMode::Adaptive,
            Some(SegmentBudget::new(0)),
        ),
    ] {
        let source = Arc::new(SparseElements::default());
        assert_eq!(read_boundary(source.clone(), mode, budget)?, [4095, 4096]);
        assert!(source.lookups.load(Ordering::Relaxed) < 100);
    }
    Ok(())
}

#[test]
fn missing_elements_cannot_shift_the_next_partition_into_their_place() {
    let source = Arc::new(SparseElements {
        prune_first: true,
        ..Default::default()
    });
    let Err(error) = read_boundary(source, LateMaterializationMode::AlwaysLate, None) else {
        panic!("read through a missing element partition");
    };
    assert!(error.to_string().contains("pruned partition"), "{error}");
}
