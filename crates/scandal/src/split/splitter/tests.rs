use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_error::{VortexResult, vortex_bail};

use super::{FrontierSlot, PlanSegment, Splitter, SplitterStats};
use crate::kernel::RowSet;
use crate::plan::{DeleteSource, IoCx, Plan, RowIdLeaf};
use crate::split::SplitterProgress;

#[derive(Debug)]
struct Positions(RowSet);

impl DeleteSource for Positions {
    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move { Ok(surviving.intersect(&self.0)) })
    }
}

#[test]
fn zoned_runs_rebase_pending_deletes_before_combining_nested_masks() -> VortexResult<()> {
    let plan = Arc::new(Plan::Leaf(Arc::new(RowIdLeaf::new(0, 10))));
    let seg = PlanSegment {
        root_row_range: 20..30,
        source_row_range: 0..10,
        source_id: None,
        plan: Arc::clone(&plan),
        pending_deletes: Some(Arc::new(Positions(RowSet::from_ranges([4..5, 9..10])))),
        deleted: None,
        restriction: None,
        estimated_live_rows: 10,
    };
    let mut candidates = Vec::new();
    Splitter::finish_zoned_segment(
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
        let data = Arc::new(Plan::Deleted {
            data: seg.plan,
            deletes: Arc::new(Positions(RowSet::from_range(0..1))),
        });
        let root = Arc::new(Plan::Deleted {
            data,
            deletes: seg
                .pending_deletes
                .ok_or_else(|| vortex_error::vortex_err!("lost outer delete"))?,
        });
        let SplitterProgress::Done(splits) = Splitter::new(root, 1).step()? else {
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
    let request = RowSet::from_indices(vec![0, 1, 3, 5, 7, 9]);
    for restriction in [
        crate::RowRestriction::Include(request.clone()),
        crate::RowRestriction::Exclude(RowSet::from_range(0..10).difference(&request)),
    ] {
        let root = Arc::new(Plan::Selected {
            data: Arc::new(Plan::Deleted {
                data: Arc::clone(&data),
                deletes: Arc::new(Positions(RowSet::from_indices(vec![3, 7]))),
            }),
            restriction: restriction.clone(),
        });
        let mut splitter = Splitter::new(root, 2).with_respect_seek_granularity(false);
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
            let Plan::Selected {
                data,
                restriction: local,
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
                let Plan::Deleted { deletes, .. } = data.as_ref() else {
                    vortex_bail!("lost stored deletes")
                };
                let crate::PreloadedDeletes::Excluded(mask) = deletes.preloaded() else {
                    vortex_bail!("expected resolved deletes")
                };
                assert_eq!(mask, &RowSet::from_indices(vec![1, 5]));
            }
        }
    }
    Ok(())
}
