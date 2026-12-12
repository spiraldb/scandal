use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::{VortexResult, vortex_bail};

use super::balanced_groups;
use crate::io::IoRequest;
use crate::plan::{EvalCx, LeafNode, Plan, PlanSequence, ReadBuffers, RowSet, ScanQuery};
use crate::scan::driver::ReversedPlanSequence;
use crate::split::{Splitter, WindowedPlan};

#[derive(Debug, Default)]
struct UnevenSequence {
    probes: AtomicUsize,
}

impl PlanSequence for UnevenSequence {
    fn len(&self) -> usize {
        1_000_000
    }

    fn row_count(&self) -> u64 {
        2_000_000
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        self.probes.fetch_add(1, Ordering::Relaxed);
        let base = (idx / 4) as u64 * 8;
        let offsets = [0, 1, 3, 3, 8];
        base + offsets[idx % 4]..base + offsets[idx % 4 + 1]
    }

    fn materialize(&self, _: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        vortex_bail!("range lookup must never materialize a child")
    }
}

#[test]
fn reverse_lookup_probes_only_requested_ranges() {
    let source = Arc::new(UnevenSequence::default());
    let reversed = ReversedPlanSequence::new(Arc::<UnevenSequence>::clone(&source));
    assert_eq!(source.probes.load(Ordering::Relaxed), 0);
    assert_eq!(reversed.child_row_range(0), 0..5);
    assert_eq!(reversed.child_row_range(1), 5..5);
    assert_eq!(reversed.child_row_range(2), 5..7);
    assert_eq!(reversed.child_row_range(999_999), 1_999_999..2_000_000);
    assert_eq!(source.probes.load(Ordering::Relaxed), 4);
    assert_eq!(reversed.child_index_at_row(1_000_005), Some(500_002));
    assert!(source.probes.load(Ordering::Relaxed) <= 25);
}

/// A leaf that only reports its shape: splitting never reads rows.
#[derive(Debug)]
struct ShapeLeaf(u64);

impl LeafNode for ShapeLeaf {
    fn row_count(&self) -> u64 {
        self.0
    }
    fn dtype(&self) -> &DType {
        &DTYPE
    }
    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}
    fn decode(&self, _: &RowSet, _: &ReadBuffers, _: &mut EvalCx<'_>) -> VortexResult<ArrayRef> {
        vortex_bail!("ShapeLeaf is never decoded")
    }
}

static DTYPE: DType = DType::Primitive(PType::I64, Nullability::NonNullable);

/// A lazy sequence of shape leaves that counts how many children were materialized.
#[derive(Debug)]
struct CountingSequence {
    rows: Vec<u64>,
    materialized: AtomicUsize,
}

impl CountingSequence {
    fn starts(&self) -> Vec<u64> {
        self.rows
            .iter()
            .scan(0, |s, r| {
                let start = *s;
                *s += r;
                Some(start)
            })
            .collect()
    }
}

impl PlanSequence for CountingSequence {
    fn len(&self) -> usize {
        self.rows.len()
    }
    fn row_count(&self) -> u64 {
        self.rows.iter().sum()
    }
    fn dtype(&self) -> &DType {
        &DTYPE
    }
    fn child_row_range(&self, idx: usize) -> Range<u64> {
        let start = self.starts()[idx];
        start..start + self.rows[idx]
    }
    fn materialize(&self, idx: usize, _query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        self.materialized.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(Plan::Leaf(Arc::new(ShapeLeaf(self.rows[idx])))))
    }
}

const CHILD_ROWS: [u64; 6] = [100, 50, 200, 30, 120, 500];

fn rows(range: Range<u64>) -> u64 {
    range.end - range.start
}

/// Runs cover the plan's rows contiguously, cut only at child boundaries.
fn assert_partition(runs: &[super::PlanRun], total: u64, parts: usize) {
    assert!(!runs.is_empty() && runs.len() <= parts);
    let mut next = 0;
    for (plan, range) in runs {
        assert_eq!(range.start, next);
        assert_eq!(plan.row_count(), rows(range.clone()));
        next = range.end;
    }
    assert_eq!(next, total);
}

#[test]
fn concat_splits_into_balanced_child_groups() {
    let plan = Arc::new(Plan::Concat {
        row_count: CHILD_ROWS.iter().sum(),
        dtype: DTYPE.clone(),
        children: CHILD_ROWS
            .iter()
            .map(|&r| Arc::new(Plan::Leaf(Arc::new(ShapeLeaf(r)))))
            .collect(),
    });
    for parts in 0..=8 {
        let runs = plan.split_runs(parts, rows);
        assert_partition(&runs, 1000, parts.max(1));
        assert_eq!(runs.len(), parts.clamp(1, CHILD_ROWS.len()));
    }
    assert!(Arc::ptr_eq(&plan.split_runs(1, rows)[0].0, &plan));
}

#[test]
fn sequence_slices_without_materializing_children() {
    let seq = Arc::new(CountingSequence {
        rows: CHILD_ROWS.to_vec(),
        materialized: AtomicUsize::new(0),
    });
    let plan = Arc::new(Plan::Sequence(Arc::clone(&seq) as Arc<dyn PlanSequence>));
    let runs = plan.split_runs(3, rows);
    assert_partition(&runs, 1000, 3);
    assert_eq!(seq.materialized.load(Ordering::Relaxed), 0);
    // Each slice is rebased to row 0 and materializes the right child of the original.
    for (run, range) in &runs {
        let Plan::Sequence(slice) = run.as_ref() else {
            panic!("a sequence splits into sequences");
        };
        let mut next = 0;
        for idx in 0..slice.len() {
            let child = slice.child_row_range(idx);
            assert_eq!(child.start, next);
            let original =
                seq.child_row_range(seq.child_index_at_row(range.start + child.start).unwrap());
            assert_eq!(rows(child.clone()), rows(original));
            assert_eq!(
                slice.materialize(idx, None).unwrap().row_count(),
                rows(child.clone())
            );
            next = child.end;
        }
        assert_eq!(next, rows(range.clone()));
    }
}

/// With weight concentrated in a few children, those children land in separate runs instead of
/// whichever run the row count would have put them in.
#[test]
fn weights_spread_costly_children_across_runs() {
    // Children 4 and 5 hold all the cost.
    let weights = vec![0, 0, 0, 0, 1, 1];
    let groups = balanced_groups(weights, 2);
    assert_eq!(groups, vec![0..5, 5..6]);
    // Uniform weights cut evenly; never more groups than children, none empty.
    assert_eq!(balanced_groups(vec![1; 4], 2), vec![0..2, 2..4]);
    assert_eq!(balanced_groups(vec![1; 3], 8), vec![0..1, 1..2, 2..3]);
    assert_eq!(balanced_groups(vec![0; 3], 2).len(), 2);
}

#[derive(Debug)]
struct BrokenSequence;

impl PlanSequence for BrokenSequence {
    fn len(&self) -> usize {
        2
    }

    fn row_count(&self) -> u64 {
        10
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        let start = idx as u64 * 5;
        start..start + 5
    }

    fn materialize(&self, idx: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        if idx == 1 {
            vortex_bail!("failed second child");
        }
        Ok(Arc::new(Plan::Leaf(Arc::new(ShapeLeaf(5)))))
    }
}

#[test]
fn sequence_errors_survive_splitting_and_windowing() -> VortexResult<()> {
    let plan = Arc::new(Plan::Sequence(Arc::new(BrokenSequence)));
    assert!(
        matches!(Splitter::new(Arc::clone(&plan), 2).step(), Err(error) if error.to_string().contains("failed second child"))
    );

    let window = WindowedPlan::slice(&plan, 2..8);
    let Plan::Sequence(seq) = window.as_ref() else {
        vortex_bail!("expected a sequence window");
    };
    assert_eq!(seq.materialize(0, None)?.row_count(), 3);
    assert_eq!(seq.child_row_range(1), 3..6);
    assert!(
        matches!(seq.materialize(1, None), Err(error) if error.to_string().contains("failed second child"))
    );
    Ok(())
}
