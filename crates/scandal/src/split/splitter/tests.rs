use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_error::{VortexResult, vortex_bail};

use super::frontier::FrontierSlot;
use super::segment::PlanSegment;
use super::{Splitter, SplitterStats};
use crate::kernel::RowSet;
use crate::operator::scan::ScanRequest;
use crate::plan::{
    ColumnSelection, FieldMask, FieldMaskExt, FieldOrdinal, FieldSource, SplitAdvice, SplitCost,
};
use crate::plan::{DeleteSource, IoContext, Plan, RowIdLeaf};
use crate::split::SplitterProgress;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};

#[derive(Debug)]
struct Positions(RowSet);

impl DeleteSource for Positions {
    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move { Ok(surviving.intersect(&self.0)) })
    }
}

#[test]
fn zoned_runs_rebase_pending_deletes_before_combining_nested_masks() -> VortexResult<()> {
    let plan = Arc::new(Plan::Leaf(Arc::new(RowIdLeaf::new(0, 10))));
    let seg = PlanSegment {
        root_row_range: 20..30,
        plan: Arc::clone(&plan),
        pending_deletes: Some(Arc::new(Positions(RowSet::from_ranges([4..5, 9..10])))),
        deleted: None,
        restriction: None,
        estimated_live_rows: 10,
    };
    let mut candidates = Vec::new();
    PlanSegment::finish_zoned_segment(
        seg,
        plan,
        Some(vec![3..6, 7..10]),
        &mut candidates,
        &mut SplitterStats::default(),
    )?;
    assert_eq!(candidates.len(), 2);
    for (candidate, expected) in candidates.into_iter().zip([23..26, 27..30]) {
        let FrontierSlot::Unresolved(seg) = candidate else {
            vortex_bail!("expected a surviving zone")
        };
        assert_eq!(seg.root_row_range, expected);
        let data = Arc::new(Plan::deleted(
            seg.plan,
            Arc::new(Positions(RowSet::from_range(0..1))),
        ));
        let root = Arc::new(Plan::deleted(
            data,
            seg.pending_deletes
                .ok_or_else(|| vortex_error::vortex_err!("lost outer delete"))?,
        ));
        let SplitterProgress::Done(splits) = Splitter::builder(root, 1).start()?.step()? else {
            vortex_bail!("unexpected I/O")
        };
        assert_eq!(
            splits
                .iter()
                .map(|split| split.estimated_live_rows)
                .sum::<u64>(),
            1
        );
    }
    Ok(())
}

#[test]
fn request_candidates_and_stored_deletes_rebase_independently_at_live_cuts() -> VortexResult<()> {
    let data = RowIdLeaf::new(0, 10).into_plan();
    let request = RowSet::from_indices(vec![0, 1, 3, 5, 7, 9]).unwrap();
    for restriction in [
        crate::RowRestriction::Include(request.clone()),
        crate::RowRestriction::Exclude(RowSet::from_range(0..10).difference(&request)),
    ] {
        let root = Arc::new(Plan::selected(
            Arc::new(Plan::deleted(
                Arc::clone(&data),
                Arc::new(Positions(RowSet::from_indices(vec![3, 7]).unwrap())),
            )),
            restriction.clone(),
        ));
        let mut splitter = Splitter::builder(root, 2)
            .with_respect_seek_granularity(false)
            .start()?;
        let SplitterProgress::Done(parts) = splitter.step()? else {
            vortex_bail!("unexpected pending delete")
        };
        assert_eq!(splitter.stats().deleted_rows, 2);
        assert_eq!(splitter.stats().delete_sources_resolved, 1);
        assert_eq!(splitter.stats().pruned_rows, 4);
        assert_eq!(parts.len(), 2);
        for (part, range) in parts.iter().zip([0..2, 2..10]) {
            assert_eq!(part.root_row_range, range);
            assert_eq!(part.estimated_live_rows, 2);
            let Plan::Visibility {
                data,
                visibility: crate::plan::RowVisibility::Preloaded(local),
            } = part.plan.as_ref()
            else {
                vortex_bail!("lost request provenance")
            };
            assert_eq!(
                local,
                &restriction.local(crate::RowSpan::new(range.clone()))
            );
            assert_eq!(data.row_domain().estimated_rows(), range.end - range.start);
            if range.start != 0 {
                let Plan::Visibility {
                    visibility: crate::plan::RowVisibility::Deferred(deletes),
                    ..
                } = data.as_ref()
                else {
                    vortex_bail!("lost stored deletes")
                };
                let crate::PreloadedDeletes::Excluded(mask) = deletes.preloaded() else {
                    vortex_bail!("expected resolved deletes")
                };
                assert_eq!(mask, &RowSet::from_indices(vec![1, 5]).unwrap());
            }
        }
    }
    Ok(())
}

#[derive(Debug)]
struct AdvisedTestLeaf {
    rows: u64,
    preferred_cuts: Arc<[u64]>,
}

impl crate::plan::LeafNode for AdvisedTestLeaf {
    fn row_count(&self) -> u64 {
        self.rows
    }

    fn dtype(&self) -> &vortex_array::dtype::DType {
        static DT: vortex_array::dtype::DType = vortex_array::dtype::DType::Primitive(
            vortex_array::dtype::PType::U64,
            vortex_array::dtype::Nullability::NonNullable,
        );
        &DT
    }

    fn split_advice(&self) -> crate::plan::SplitAdvice {
        crate::plan::SplitAdvice {
            interior_cost: crate::plan::SplitCost::Expensive,
            alignment_rows: 0,
            preferred_cuts: Arc::clone(&self.preferred_cuts),
            estimated_bytes: self.rows * 8,
        }
    }

    fn reads(
        &self,
        _rows: &RowSet,
        _buffers: &crate::plan::ReadBuffers,
        _out: &mut Vec<crate::io::IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &crate::plan::ReadBuffers,
        _cx: &mut crate::plan::DecodeContext<'_>,
    ) -> VortexResult<vortex_array::ArrayRef> {
        vortex_bail!("decode not used in splitter test")
    }
}

#[test]
fn splitter_snaps_cuts_to_split_advice_when_both_sides_have_live_rows() -> VortexResult<()> {
    let leaf = Arc::new(Plan::Leaf(Arc::new(AdvisedTestLeaf {
        rows: 100,
        preferred_cuts: Arc::from([40_u64, 80]),
    })));
    // Unfiltered: raw_cut is 50, max_drift is 25, snaps to preferred_cut 40.
    let SplitterProgress::Done(splits) = Splitter::builder(Arc::clone(&leaf), 2).start()?.step()?
    else {
        vortex_bail!("unexpected I/O")
    };
    assert_eq!(splits.len(), 2);
    assert_eq!(splits[0].root_row_range, 0..40);
    assert_eq!(splits[1].root_row_range, 40..100);

    // If rows 0..45 are deleted, snapping to 40 would leave 0 live rows on the left.
    // Splitter must reject the snap and fall back to the raw live cut so both sides make progress.
    let deleted = Arc::new(Plan::deleted(
        leaf,
        Arc::new(Positions(RowSet::from_range(0..45))),
    ));
    let SplitterProgress::Done(splits) = Splitter::builder(deleted, 2).start()?.step()? else {
        vortex_bail!("unexpected I/O")
    };
    assert_eq!(splits.len(), 2);
    assert!(splits[0].estimated_live_rows > 0);
    assert!(splits[1].estimated_live_rows > 0);
    assert_ne!(splits[0].root_row_range.end, 40);
    Ok(())
}

#[derive(Debug)]
struct ColumnCuts(DType);

impl FieldSource for ColumnCuts {
    fn dtype(&self) -> &DType {
        &self.0
    }
    fn field_plans(&self, _: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        vortex_bail!("planning a cut should not open a column")
    }
    fn split_advice(&self, masks: &[FieldMask]) -> Option<SplitAdvice> {
        let columns = masks.resolve_struct_indices(&self.0);
        let cut = if columns.contains(&1) { 60 } else { 40 };
        Some(SplitAdvice {
            interior_cost: SplitCost::Expensive,
            alignment_rows: 0,
            preferred_cuts: Arc::from([cut]),
            estimated_bytes: 800,
        })
    }
}

#[test]
fn physical_cuts_use_only_requested_columns() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b"]),
            vec![DType::Primitive(PType::U64, Nullability::NonNullable); 2],
        ),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: 100,
        fields: Arc::new(ColumnCuts(dtype.clone())),
    });
    let invalid = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(99)]);
    assert_eq!(
        invalid
            .to_field_masks(&dtype)
            .resolve_struct_indices(&dtype),
        [0]
    );
    assert!(ScanRequest::project_columns(&dtype, None, invalid).is_err());
    for (fields, cut) in [(vec![FieldOrdinal(0)], 40), (vec![FieldOrdinal(1)], 60)] {
        let request =
            ScanRequest::project_columns(&dtype, None, ColumnSelection::from_indices(fields))?;
        let SplitterProgress::Done(parts) = Splitter::builder(plan.clone(), 2)
            .with_request(request)
            .start()?
            .step()?
        else {
            vortex_bail!("unexpected I/O")
        };
        assert_eq!(parts[0].root_row_range, 0..cut);
        assert_eq!(parts[1].root_row_range, cut..100);
    }
    let table = DType::Struct(
        StructFields::new(
            FieldNames::from(["b", "a"]),
            vec![DType::Primitive(PType::U64, Nullability::NonNullable); 2],
        ),
        Nullability::NonNullable,
    );
    let projection = crate::plan::SchemaProjection::try_new(&table, &dtype)?.unwrap();
    let swapped = projection.apply(&plan)?;
    let request = ScanRequest::project_columns(
        &table,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let SplitterProgress::Done(parts) = Splitter::builder(swapped, 2)
        .with_request(request)
        .start()?
        .step()?
    else {
        vortex_bail!("unexpected I/O")
    };
    assert_eq!(parts[0].root_row_range, 0..60);
    Ok(())
}
