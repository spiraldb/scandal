use std::ops::Range;
use std::sync::Arc;

use super::WindowedPlan;
use crate::io::{IoLimits, IoScheduler};
use crate::plan::{EvidenceSource, FieldMask, NestedNode, ZoneBounds};
use futures::future::BoxFuture;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

use super::{ResolvedDeleteSource, SplitProgress, Splitter};
use vortex_expr::bound::lit;

use crate::compile::Blueprint;
use crate::format::ScanRequest;
use crate::kernel::RowSet;
use crate::plan::{
    DeleteSource, IoCx, LazyNode, Plan, PlanSequence, PreloadedDeletes, PruneDecision, RowIdLeaf,
    ScanQuery,
};

static DTYPE: DType = DType::Primitive(PType::U64, Nullability::NonNullable);

/// The first three physical rows were pruned at materialization time.
#[derive(Debug)]
struct Groups;

impl PlanSequence for Groups {
    fn region_count(&self) -> usize {
        2
    }
    fn row_count(&self) -> u64 {
        5
    }
    fn dtype(&self) -> &DType {
        &DTYPE
    }
    fn child_row_range(&self, idx: usize) -> Range<u64> {
        if idx == 0 { 0..3 } else { 3..5 }
    }
    fn materialize(&self, idx: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        Ok(Arc::new(if idx == 0 {
            Plan::Empty {
                dtype: DTYPE.clone(),
            }
        } else {
            Plan::Leaf(Arc::new(RowIdLeaf::new(3, 2)))
        }))
    }
}

#[derive(Debug)]
enum File {
    Predicate,
    QueryAware,
    Compacted,
    Pruned,
}

impl LazyNode for File {
    fn row_count(&self) -> u64 {
        5
    }
    fn has_exact_row_count(&self) -> bool {
        true
    }
    fn dtype(&self) -> &DType {
        &DTYPE
    }
    fn prune(&self, query: &ScanQuery) -> PruneDecision {
        if matches!(self, Self::Predicate) && query.filters == [lit(false)] {
            PruneDecision::Prune
        } else {
            PruneDecision::Keep
        }
    }
    fn expand<'a>(
        &'a self,
        request: &'a ScanRequest,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            match self {
                Self::Predicate => {
                    let query = request.query_for(&DTYPE);
                    assert!(query.filters.is_empty());
                    assert!(request.open_conjuncts().is_empty());
                    assert!(query.has_opaque_filters && !query.compaction_allowed());
                    Ok(Arc::new(Plan::Leaf(Arc::new(RowIdLeaf::new(0, 5)))))
                }
                Self::QueryAware
                    if request.needs.row_address
                        && !request.query_for(&DTYPE).compaction_allowed() =>
                {
                    Ok(Arc::new(Plan::Sequence(Arc::new(Groups))))
                }
                Self::QueryAware | Self::Compacted => Groups.materialize(1, None),
                Self::Pruned => Groups.materialize(0, None),
            }
        })
    }
}

#[test]
fn last_splitter_binding_controls_lazy_pruning_and_expansion() -> VortexResult<()> {
    let file = Arc::new(Plan::Lazy(Arc::new(File::Predicate)));
    let reject = Arc::new(Blueprint::project_all(&DTYPE, Some(lit(false))));
    let restricted = ScanQuery::from_blueprint(&reject, &DTYPE).with_row_restriction();
    let request = Arc::new(ScanRequest::new(reject).with_region(Arc::new(restricted)));
    let keep = Arc::new(Blueprint::project_all(&DTYPE, None));

    let mut splitter = Splitter::new(Arc::clone(&file), 1)
        .with_request(Arc::clone(&request))
        .with_blueprint(Arc::clone(&keep));
    let SplitProgress::Done(splits) = splitter.step()? else {
        vortex_bail!("unexpected I/O");
    };
    assert_eq!(splits.len(), 1);
    assert_eq!(splits[0].row_range, 0..5);
    assert_eq!(splitter.stats().lazy_expansions, 1);

    let mut splitter = Splitter::new(file, 1)
        .with_blueprint(keep)
        .with_request(request);
    assert!(matches!(splitter.step()?, SplitProgress::Done(splits) if splits.is_empty()));
    assert_eq!(splitter.stats().lazy_expansions, 0);
    Ok(())
}

#[derive(Debug)]
struct Deferred;

impl DeleteSource for Deferred {
    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move { Ok(surviving.intersect(&RowSet::from_range(4..5))) })
    }
}

fn preloaded() -> Arc<dyn DeleteSource> {
    Arc::new(ResolvedDeleteSource::new(RowSet::from_range(4..5)))
}

fn split(data: Plan, deletes: Arc<dyn DeleteSource>) -> VortexResult<SplitProgress> {
    let plan = Plan::Deleted {
        data: Arc::new(data),
        deletes,
    };
    Splitter::new(Arc::new(plan), 2).step()
}

#[test]
fn pruned_group_preserves_physical_offsets_for_positional_deletes() -> VortexResult<()> {
    for (data, deletes) in [
        (Plan::Sequence(Arc::new(Groups)), preloaded()),
        (Plan::Lazy(Arc::new(File::QueryAware)), preloaded()),
        (
            Plan::Lazy(Arc::new(File::QueryAware)),
            Arc::new(Deferred) as Arc<dyn DeleteSource>,
        ),
    ] {
        let SplitProgress::Done(splits) = split(data, deletes)? else {
            vortex_bail!("unexpected I/O");
        };
        let [live] = splits.as_slice() else {
            vortex_bail!("expected only row 3 to survive, got {splits:?}");
        };
        assert_eq!(live.row_range, 3..5);
        assert_eq!(live.estimated_rows, 1);
        let Plan::Deleted { deletes, .. } = live.plan.as_ref() else {
            vortex_bail!("lost positional delete");
        };
        let PreloadedDeletes::Excluded(mask) = deletes.preloaded() else {
            vortex_bail!("expected resolved delete");
        };
        assert_eq!(mask, &RowSet::from_range(1..2));
    }
    Ok(())
}

#[test]
fn lazy_expansion_under_deletes_allows_only_whole_file_pruning() -> VortexResult<()> {
    for deletes in [preloaded(), Arc::new(Deferred) as Arc<dyn DeleteSource>] {
        let Err(err) = split(Plan::Lazy(Arc::new(File::Compacted)), Arc::clone(&deletes)) else {
            vortex_bail!("accepted partially compacted file under positional deletes");
        };
        assert!(err.to_string().contains("changed physical row count"));
        let result = split(Plan::Lazy(Arc::new(File::Pruned)), deletes)?;
        assert!(matches!(result, SplitProgress::Done(splits) if splits.is_empty()));
    }
    Ok(())
}

impl NestedNode for Groups {
    fn row_count(&self) -> u64 {
        5
    }
    fn dtype(&self) -> &DType {
        &DTYPE
    }
    fn execute<'a>(
        &'a self,
        rows: &'a RowSet,
        _: &'a [FieldMask],
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        Box::pin(async move {
            assert_eq!(rows, &RowSet::from_ranges([1..2, 3..4]));
            Ok(PrimitiveArray::from_iter([1u64, 3]).into_array())
        })
    }
}

#[tokio::test]
async fn deferred_windows_keep_parent_positions_and_local_deletes() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scheduler.session(&scope);
    let mut io = IoCx::new(&scheduler, &mut session, Some(&scope));
    let nested = Arc::new(Plan::Nested(Arc::new(Groups)));
    let window = WindowedPlan::slice(&nested, 1..4);
    let Plan::Nested(node) = window.as_ref() else {
        vortex_bail!("expected nested window")
    };
    let rows = RowSet::from_ranges([0..1, 2..3]);
    assert_eq!(node.execute(&rows, &[], &mut io).await?.len(), 2);

    let lazy = Arc::new(Plan::Lazy(Arc::new(File::QueryAware)));
    let window = WindowedPlan::slice(&lazy, 3..5);
    let Plan::Lazy(node) = window.as_ref() else {
        vortex_bail!("expected lazy window")
    };
    let request = ScanRequest::from_query(&DTYPE, ScanQuery::new(vec![], None, vec![]))?
        .with_deletes(Arc::new(ResolvedDeleteSource::new(RowSet::from_range(
            1..2,
        ))));
    let expanded = node.expand(&request, &mut io).await?;
    let Plan::Deleted { data, deletes } = expanded.as_ref() else {
        vortex_bail!("lost mask")
    };
    assert_eq!(data.row_count(), 2);
    let PreloadedDeletes::Excluded(mask) = deletes.preloaded() else {
        vortex_bail!("expected delete")
    };
    assert_eq!(mask, &RowSet::from_range(1..2));
    Ok(())
}

#[derive(Debug)]
struct Incomplete(ZoneBounds);

impl EvidenceSource for Incomplete {
    fn zone_bounds(&self) -> ZoneBounds {
        self.0.clone()
    }
}

#[test]
fn incomplete_evidence_cannot_drop_rows_at_split_time() -> VortexResult<()> {
    let bp = Arc::new(Blueprint::project_all(
        &DTYPE,
        Some(crate::plan::eq(crate::plan::root(), crate::plan::lit(1_u64)).bind(&DTYPE)?),
    ));
    for ranges in [vec![], vec![0..1, 2..4], vec![0..3, 2..4]] {
        let plan = Plan::Indexed {
            data: RowIdLeaf::new(0, 4).into_plan(),
            evidence: Arc::new(Incomplete(ZoneBounds::Ragged(ranges.into()))),
        };
        let mut splitter = Splitter::new(Arc::new(plan), 1).with_blueprint(Arc::clone(&bp));
        let SplitProgress::Done(parts) = splitter.step()? else {
            vortex_bail!("unexpected I/O")
        };
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].row_range, 0..4);
        assert_eq!(splitter.stats().zones_evaluated, 0);
    }
    Ok(())
}
