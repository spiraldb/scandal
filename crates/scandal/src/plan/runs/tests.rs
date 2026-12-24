use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::{VortexResult, vortex_bail};
use vortex_mask::Mask;

use crate::format::SubtreeDemand;
use crate::io::IoRequest;
use crate::plan::{
    DecodeContext, LeafNode, PartitionRowIndex, PartitionSource, Plan, ReadBuffers, RowSet,
};
use crate::plan::{PartitionSequence, RowDomain, SeekGranularity};
use crate::scan::frontier::PartitionRun;
use crate::split::{ExpansionDepth, Splitter, SplitterProgress};

#[derive(Debug, Default)]
struct UnevenSequence {
    probes: AtomicUsize,
}

impl PartitionSource for UnevenSequence {
    fn partition_count(&self) -> usize {
        1_000_000
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }

    fn partition_plan(&self, _: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        vortex_bail!("range lookup must never materialize a child")
    }
}

impl PartitionRowIndex for UnevenSequence {
    fn row_count(&self) -> u64 {
        2_000_000
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        self.probes.fetch_add(1, Ordering::Relaxed);
        let base = (idx / 4) as u64 * 8;
        let offsets = [0, 1, 3, 3, 8];
        base + offsets[idx % 4]..base + offsets[idx % 4 + 1]
    }
}

#[test]
fn reverse_lookup_probes_only_requested_ranges() {
    let source = Arc::new(UnevenSequence::default());
    let reversed = PartitionRun::from_sequence(
        0,
        &PartitionSequence::OnDemand(Arc::<UnevenSequence>::clone(&source)),
        true,
        SeekGranularity::Row,
    );
    assert_eq!(source.probes.load(Ordering::Relaxed), 0);
    assert_eq!(reversed.delivery_range_hint(0), Some(0..5));
    assert_eq!(reversed.delivery_range_hint(1), Some(5..5));
    assert_eq!(reversed.delivery_range_hint(2), Some(5..7));
    assert_eq!(
        reversed.delivery_range_hint(999_999),
        Some(1_999_999..2_000_000)
    );
    assert_eq!(source.probes.load(Ordering::Relaxed), 4);
    assert_eq!(source.partition_index_at_row(999_994), Some(499_997));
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
    fn reads(
        &self,
        _rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        _out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        Ok(crate::plan::ReadDiscovery::Complete)
    }
    fn decode(
        &self,
        _: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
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

impl PartitionSource for CountingSequence {
    fn partition_count(&self) -> usize {
        self.rows.len()
    }
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }
    fn partition_plan(
        &self,
        idx: usize,
        _demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        self.materialized.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(Plan::Leaf(Arc::new(ShapeLeaf(self.rows[idx])))))
    }
}

impl PartitionRowIndex for CountingSequence {
    fn row_count(&self) -> u64 {
        self.rows.iter().sum()
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        let start = self.starts()[idx];
        start..start + self.rows[idx]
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
        assert_eq!(plan.row_domain().estimated_rows(), rows(range.clone()));
        next = range.end;
    }
    assert_eq!(next, total);
}

#[test]
fn concat_splits_into_balanced_child_groups() {
    let plan = Plan::from_partitions(
        DTYPE.clone(),
        CHILD_ROWS
            .iter()
            .map(|&r| Arc::new(Plan::Leaf(Arc::new(ShapeLeaf(r)))))
            .collect(),
    );
    for parts in 0..=8 {
        let runs = plan.split_runs(parts, None).unwrap();
        assert_partition(&runs, 1000, parts.max(1));
        assert_eq!(runs.len(), parts.clamp(1, CHILD_ROWS.len()));
    }
    assert!(Arc::ptr_eq(&plan.split_runs(1, None).unwrap()[0].0, &plan));
}

#[test]
fn sequence_slices_without_materializing_children() {
    let seq = Arc::new(CountingSequence {
        rows: CHILD_ROWS.to_vec(),
        materialized: AtomicUsize::new(0),
    });
    let plan = Plan::from_partition_source(Arc::clone(&seq) as Arc<dyn PartitionSource>);
    let runs = plan.split_runs(3, None).unwrap();
    assert_partition(&runs, 1000, 3);
    assert_eq!(seq.materialized.load(Ordering::Relaxed), 0);
    // Each slice is rebased to row 0 and materializes the right child of the original.
    for (run, range) in &runs {
        let Plan::Concat(PartitionSequence::OnDemand(slice)) = run.as_ref() else {
            panic!("a sequence splits into sequences");
        };
        let mut next = 0;
        for idx in 0..slice.partition_count() {
            let child = slice.row_index().unwrap().partition_row_range(idx);
            assert_eq!(child.start, next);
            let original = seq.partition_row_range(
                seq.partition_index_at_row(range.start + child.start)
                    .unwrap(),
            );
            assert_eq!(rows(child.clone()), rows(original));
            assert_eq!(
                slice
                    .partition_plan(idx, None)
                    .unwrap()
                    .row_domain()
                    .estimated_rows(),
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
    let seq = Arc::new(UnevenSequence::default());
    let plan = Plan::from_partition_source(Arc::<UnevenSequence>::clone(&seq));
    let runs = plan.split_runs(2, Some(&[80..83, 160..163])).unwrap();
    assert_partition(&runs, 2_000_000, 2);
    assert_eq!(runs[0].1, 0..83);
    assert!(seq.probes.load(Ordering::Relaxed) < 32);
}

#[derive(Debug)]
struct BrokenSequence;

impl PartitionSource for BrokenSequence {
    fn partition_count(&self) -> usize {
        2
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        if idx == 1 {
            vortex_bail!("failed second child");
        }
        Ok(Arc::new(Plan::Leaf(Arc::new(ShapeLeaf(5)))))
    }
}

impl PartitionRowIndex for BrokenSequence {
    fn row_count(&self) -> u64 {
        10
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        let start = idx as u64 * 5;
        start..start + 5
    }
}

#[test]
fn sequence_errors_survive_splitting_and_windowing() -> VortexResult<()> {
    let plan = Plan::from_partition_source(Arc::new(BrokenSequence));
    for target in [1, 2] {
        assert!(
            matches!(Splitter::builder(Arc::clone(&plan), target).start()?.step(), Err(error) if error.to_string().contains("failed second child"))
        );
    }
    let deferred = Splitter::builder(Arc::clone(&plan), 1)
        .with_expansion_depth(ExpansionDepth::MinimalHierarchy)
        .start()?
        .step()?;
    assert!(matches!(deferred, SplitterProgress::Done(parts) if parts.len() == 1));

    let window = plan.slice(2..8)?;
    let Plan::Concat(PartitionSequence::OnDemand(seq)) = window.as_ref() else {
        vortex_bail!("expected a sequence window");
    };
    assert_eq!(
        seq.partition_plan(0, None)?.row_domain().estimated_rows(),
        3
    );
    assert_eq!(seq.row_index().unwrap().partition_row_range(1), 3..6);
    assert!(
        matches!(seq.partition_plan(1, None), Err(error) if error.to_string().contains("failed second child"))
    );
    Ok(())
}

#[test]
fn every_selection_encoding_preserves_ragged_partition_coordinates() -> VortexResult<()> {
    let sizes = vec![0, 3, 0, 0, 2, 4, 0];
    let stored = Plan::try_from_partitions(
        DTYPE.clone(),
        sizes
            .iter()
            .map(|&size| Arc::new(Plan::Leaf(Arc::new(ShapeLeaf(size)))))
            .collect(),
    )?;
    let Plan::Concat(stored) = stored.as_ref() else {
        vortex_bail!("expected row partitions");
    };
    let source = Arc::new(CountingSequence {
        rows: sizes.clone(),
        materialized: AtomicUsize::new(0),
    });
    let virtual_seq = PartitionSequence::OnDemand(Arc::<CountingSequence>::clone(&source));
    // All subsets, including points on either side of repeated ends.
    for bits in 0..512_u32 {
        let points: Vec<u64> = (0..9).filter(|&row| bits & (1 << row) != 0).collect();
        let encodings = [
            RowSet::from_indices(points.clone()).unwrap(),
            RowSet::from_ranges(points.iter().map(|&r| r..r + 1)),
            RowSet::indexed(Arc::from(points.clone())).unwrap(),
            RowSet::from_mask(0, Mask::from_iter((0..9).map(|i| bits & (1 << i) != 0))).unwrap(),
            RowSet::from_roaring(points.iter().copied().collect()).unwrap(),
        ];
        let mut expected = Vec::new();
        let mut start = 0;
        for (index, &size) in sizes.iter().enumerate() {
            let span = start..start + size;
            for &point in &points {
                if span.contains(&point) {
                    expected.push((index, span.clone(), point - start));
                }
            }
            start += size;
        }
        for seq in [stored, &virtual_seq] {
            for rows in &encodings {
                let mut actual = Vec::new();
                for part in seq.selected(rows) {
                    let part = part?;
                    for local in part.local_rows.to_runs_vec().into_iter().flatten() {
                        actual.push((part.index, part.parent_row_span.parent_row_range(), local));
                    }
                }
                assert_eq!(actual, expected, "selection {rows:?}");
            }
        }
    }
    assert_eq!(source.materialized.load(Ordering::Relaxed), 0);
    Ok(())
}

#[test]
fn sparse_partitions_seek_across_empty_gaps_without_building_children() -> VortexResult<()> {
    let source = Arc::new(UnevenSequence::default());
    let sequence = PartitionSequence::OnDemand(Arc::<UnevenSequence>::clone(&source));
    let rows = RowSet::from_ranges([0..1, 1_999_996..2_000_000]);
    let indices = sequence
        .selected(&rows)
        .map(|p| p.map(|p| p.index))
        .collect::<VortexResult<Vec<_>>>()?;
    assert_eq!(indices, [0, 999_999]);
    assert!(source.probes.load(Ordering::Relaxed) <= 30);
    Ok(())
}

#[derive(Debug)]
struct BadBoundary(u64);

impl PartitionSource for BadBoundary {
    fn partition_count(&self) -> usize {
        2
    }
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }
    fn partition_plan(&self, _: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        Ok(Arc::new(Plan::Empty {
            dtype: DTYPE.clone(),
        }))
    }
}

impl PartitionRowIndex for BadBoundary {
    fn row_count(&self) -> u64 {
        5
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        if idx == 0 { 0..self.0 } else { 3..5 }
    }
}

#[test]
fn gaps_and_overlaps_fail_even_when_the_child_is_pruned() {
    for end in [2, 4] {
        let seq = PartitionSequence::OnDemand(Arc::new(BadBoundary(end)));
        for idx in [0, 1] {
            assert!(seq.partition_plan(idx, None).is_err());
        }
        let sparse = RowSet::from_range(4..5);
        assert!(seq.selected(&sparse).next().unwrap().is_err());
    }
}

#[derive(Debug)]
struct Unindexed;

impl PartitionSource for Unindexed {
    fn partition_count(&self) -> usize {
        2
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        match idx {
            0 => Ok(Arc::new(Plan::Leaf(Arc::new(ShapeLeaf(7))))),
            1 => Ok(Arc::new(Plan::Empty { dtype: DType::Null })),
            _ => panic!("invalid ordinal reached the format"),
        }
    }
}

#[test]
fn discovery_does_not_assign_addresses_to_unindexed_children() -> VortexResult<()> {
    let plan = Plan::from_partition_source(Arc::new(Unindexed));
    let Plan::Concat(seq) = plan.as_ref() else {
        panic!()
    };
    assert_eq!(seq.row_domain(), RowDomain::Estimated(0));
    assert!(!plan.is_proven_empty());
    assert_eq!(
        seq.discover_with_span(0, None)?.0.row_domain(),
        RowDomain::Exact(7)
    );
    assert!(seq.discover_with_span(1, None).is_err());
    assert!(seq.discover_with_span(2, None).is_err());
    assert!(seq.locate(0).is_err());
    assert!(seq.partition_span(0).is_err());
    assert!(seq.partition_plan(0, None).is_err());
    assert!(plan.split_runs(1, None).is_err());
    assert!(plan.split_runs(2, None).is_err());
    Ok(())
}

#[test]
fn stored_boundaries_reject_overflow_after_empty_partitions() {
    let plans = [u64::MAX, 0, 1].map(|rows| Arc::new(Plan::Leaf(Arc::new(ShapeLeaf(rows)))));
    assert!(Plan::try_from_partitions(DTYPE.clone(), plans.into()).is_err());
}
