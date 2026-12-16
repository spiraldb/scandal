use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use super::OrderedWindow;
use crate::format::SubtreeDemand;
use crate::plan::{ConstantLeaf, PartitionRowIndex, PartitionSource, Plan, RowSet};
use crate::split::ResolvedDeleteSource;
use crate::split::window::ResolvedKeepDeleteSource;

static DTYPE: DType = DType::Primitive(PType::I64, Nullability::NonNullable);

#[derive(Debug)]
struct Pages {
    opens: Arc<AtomicUsize>,
    allowed: Vec<(usize, Arc<Plan>)>,
}

impl PartitionSource for Pages {
    fn partition_count(&self) -> usize {
        1_000_000_000
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn partition_plan(&self, index: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        let call = self.opens.fetch_add(1, Ordering::Relaxed);
        if let Some((expected, plan)) = self.allowed.get(call)
            && *expected == index
        {
            return Ok(Arc::clone(plan));
        }
        vortex_bail!("unexpected open of page {index}")
    }
}

impl PartitionRowIndex for Pages {
    fn row_count(&self) -> u64 {
        4_000_000_000
    }

    fn partition_row_range(&self, index: usize) -> Range<u64> {
        let start = index as u64 * 4;
        start..start + 4
    }
}

fn leaf(value: i64, len: u64) -> Arc<Plan> {
    ConstantLeaf::new(Scalar::from(value), len).into_plan()
}

#[test]
fn pruned_prefix_stops_before_poison_and_resumes_in_physical_coordinates() -> VortexResult<()> {
    let pruned = Arc::new(Plan::Empty {
        dtype: DTYPE.clone(),
    });
    let kept = leaf(2, 4);
    let opens = Arc::new(AtomicUsize::new(0));
    let plan = Plan::from_partition_source(Arc::new(Pages {
        opens: Arc::clone(&opens),
        allowed: vec![
            (100, Arc::clone(&pruned)),
            (101, pruned),
            (102, Arc::clone(&kept)),
        ],
    }));
    let first = OrderedWindow::bind(&plan, 401..4_000_000_000, 2)?;
    assert_eq!(opens.load(Ordering::Relaxed), 2);
    assert!(first.rows.is_empty());
    assert_eq!(first.through, 408);

    let next = OrderedWindow::bind(&plan, first.through..4_000_000_000, 1)?;
    assert!(Arc::ptr_eq(&next.plan, &kept));
    assert_eq!(next.rows, RowSet::from_range(0..4));
    assert_eq!(next.through, 412);
    assert_eq!(opens.load(Ordering::Relaxed), 3);
    assert!(OrderedWindow::bind(&plan, next.through..416, 1).is_err());
    Ok(())
}

#[test]
fn nested_masks_skip_deleted_pages_and_pin_original_leaf_ordinals() -> VortexResult<()> {
    let opens = Arc::new(AtomicUsize::new(0));
    let left = leaf(1, 2);
    let right = leaf(2, 4);
    let page = Arc::new(Plan::Deleted {
        data: Plan::from_partitions(DTYPE.clone(), vec![leaf(0, 2), Arc::clone(&left)]),
        deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_range(0..3))),
    });
    let plan = Arc::new(Plan::Deleted {
        data: Plan::from_partition_source(Arc::new(Pages {
            opens: Arc::clone(&opens),
            allowed: vec![(3, page), (900_000_000, Arc::clone(&right))],
        })),
        deletes: Arc::new(ResolvedKeepDeleteSource::new(
            RowSet::from_indices(vec![1, 14, 15, 3_600_000_000, 3_600_000_002, 3_600_000_003])
                .unwrap(),
        )),
    });

    let window = OrderedWindow::bind(&plan, 5..3_600_000_003, 2)?;
    assert_eq!(window.through, 3_600_000_003);
    assert_eq!(window.rows, RowSet::from_indices(vec![1, 2, 4]).unwrap());
    for _ in 0..3 {
        let Plan::Concat(seq) = window.plan.as_ref() else {
            vortex_bail!("expected two pinned partitions");
        };
        let parts = seq
            .selected(&window.rows)
            .collect::<VortexResult<Vec<_>>>()?;
        assert_eq!(parts.len(), 2);
        assert!(Arc::ptr_eq(&parts[0].partition_plan(None)?, &left));
        assert!(Arc::ptr_eq(&parts[1].partition_plan(None)?, &right));
        assert_eq!(parts[0].local_rows, RowSet::from_range(1..2));
        assert_eq!(
            parts[1].local_rows,
            RowSet::from_indices(vec![0, 2]).unwrap()
        );
    }
    assert_eq!(opens.load(Ordering::Relaxed), 2);
    Ok(())
}

#[test]
fn nested_resume_rebases_at_each_boundary_even_with_one_slot() -> VortexResult<()> {
    let left = leaf(1, 2);
    let right = leaf(2, 2);
    let page = Plan::from_partitions(DTYPE.clone(), vec![Arc::clone(&left), Arc::clone(&right)]);
    let opens = Arc::new(AtomicUsize::new(0));
    let pages = Plan::from_partition_source(Arc::new(Pages {
        opens: Arc::clone(&opens),
        allowed: vec![(7, Arc::clone(&page)), (7, page)],
    }));
    let plan = Plan::from_partitions(DTYPE.clone(), vec![leaf(0, 10), pages]);
    // Page 7 spans 38..42 in the outer plan. The window begins and ends
    // partway through different leaves of that same page.
    let first = OrderedWindow::bind(&plan, 39..41, 1)?;
    assert_eq!(first.through, 40);
    assert!(Arc::ptr_eq(&first.plan, &left));
    assert_eq!(first.rows, RowSet::from_range(1..2));
    let next = OrderedWindow::bind(&plan, first.through..41, 1)?;
    assert_eq!(next.through, 41);
    assert!(Arc::ptr_eq(&next.plan, &right));
    assert_eq!(next.rows, RowSet::from_range(0..1));
    assert_eq!(opens.load(Ordering::Relaxed), 2);
    Ok(())
}
