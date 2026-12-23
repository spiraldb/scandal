use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::WindowedPlan;
use crate::io::{IoLimits, IoScheduler};
use crate::plan::{AsyncLeafNode, FieldMask, ZoneBounds, ZoneSource};
use futures::future::BoxFuture;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

use super::{ResolvedDeleteSource, Splitter, SplitterProgress};
use crate::plan::{CompareOperator, dynamic};
use vortex_expr::bound::lit;
use vortex_expr::root;

use crate::compile::ScanProgram;
use crate::format::ExpansionRequest;
use crate::format::SubtreeDemand;
use crate::kernel::RowSet;
use crate::operator::scan::ScanRequest;
use crate::plan::{
    DeleteSource, IoContext, LazyNode, PartitionRowIndex, PartitionSource, Plan, PreloadedDeletes,
    RowIdLeaf,
};

static DTYPE: DType = DType::Primitive(PType::U64, Nullability::NonNullable);

/// The first three physical rows were pruned at materialization time.
#[derive(Debug)]
struct Groups;

impl PartitionSource for Groups {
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
        Ok(Arc::new(if idx == 0 {
            Plan::Empty {
                dtype: DTYPE.clone(),
            }
        } else {
            Plan::Leaf(Arc::new(RowIdLeaf::new(3, 2)))
        }))
    }
}

impl PartitionRowIndex for Groups {
    fn row_count(&self) -> u64 {
        5
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        if idx == 0 { 0..3 } else { 3..5 }
    }
}

#[derive(Debug)]
enum File {
    Estimated,
    Predicate,
    QueryAware,
    Compacted,
    Retyped,
    Pruned,
}

impl LazyNode for File {
    fn accepts_root_deletes(&self) -> bool {
        matches!(self, Self::Predicate)
    }

    fn row_domain(&self) -> crate::RowDomain {
        if !matches!(self, Self::Estimated) {
            crate::RowDomain::Exact(5)
        } else {
            crate::RowDomain::Estimated(5)
        }
    }
    fn dtype(&self) -> &DType {
        &DTYPE
    }
    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            match self {
                Self::Predicate => {
                    assert!(request.deletes().is_none());
                    let demand = request.demand_for(&DTYPE);
                    if demand
                        .row_predicates()
                        .iter()
                        .any(|p| p.expression == lit(false))
                    {
                        return Ok(Arc::new(Plan::Empty {
                            dtype: DTYPE.clone(),
                        }));
                    }
                    assert!(demand.row_predicates().is_empty());
                    assert!(request.open_conjuncts().is_empty());
                    assert!(!demand.compaction_allowed());
                    Ok(Arc::new(Plan::Leaf(Arc::new(RowIdLeaf::new(0, 5)))))
                }
                Self::QueryAware
                    if request.requirements().row_address
                        && !request.demand_for(&DTYPE).compaction_allowed() =>
                {
                    Ok(Plan::from_partition_source(Arc::new(Groups)))
                }
                Self::Estimated | Self::QueryAware | Self::Compacted => {
                    Groups.partition_plan(1, None)
                }
                Self::Retyped => Ok(RowIdLeaf::with_dtype(
                    0,
                    5,
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                )?
                .into_plan()),
                Self::Pruned => Groups.partition_plan(0, None),
            }
        })
    }
}

#[test]
fn split_pruning_and_expansion_use_one_binding() -> VortexResult<()> {
    let file = Arc::new(Plan::Lazy(Arc::new(File::Predicate)));
    let reject = Arc::new(ScanProgram::project_all(&DTYPE, Some(lit(false))));
    let request = ScanRequest::from_program(reject);
    let keep = Arc::new(ScanProgram::project_all(&DTYPE, None));

    let mut splitter = Splitter::builder(Arc::clone(&file), 1)
        .with_request(ScanRequest::from_program(keep))
        .start()?;
    let SplitterProgress::Done(splits) = splitter.step()? else {
        vortex_bail!("unexpected I/O");
    };
    assert_eq!(splits.len(), 1);
    assert_eq!(splits[0].root_row_range, 0..5);
    assert_eq!(splitter.stats().lazy_expansions, 1);

    let mut splitter = Splitter::builder(file, 1).with_request(request).start()?;
    assert!(matches!(splitter.step()?, SplitterProgress::Done(splits) if splits.is_empty()));
    assert_eq!(splitter.stats().lazy_expansions, 1);
    Ok(())
}

#[test]
fn binding_validates_delete_coordinates_before_snapshotting_live_inputs() -> VortexResult<()> {
    let reads = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&reads);
    let predicate = dynamic(
        CompareOperator::Lt,
        move || {
            observed.fetch_add(1, Ordering::Relaxed);
            Some(4_u64.into())
        },
        DTYPE.clone(),
        true,
        root(),
    )
    .bind(&DTYPE)?;
    let request = ScanRequest::new(Some(predicate), crate::plan::Emit::project_all(&DTYPE));
    let plan = RowIdLeaf::new(0, 5).into_plan();
    let before = reads.load(Ordering::Relaxed);
    assert!(
        Splitter::builder(Arc::clone(&plan), 1)
            .with_request(request.clone().with_deletes(preloaded()))
            .start()
            .is_err()
    );
    let mut splitter = Splitter::builder(plan, 1).with_request(request).start()?;
    assert_eq!(reads.load(Ordering::Relaxed), before);
    assert!(matches!(splitter.step()?, SplitterProgress::Done(_)));
    assert!(reads.load(Ordering::Relaxed) > before);

    let file = Arc::new(Plan::Lazy(Arc::new(File::Predicate)));
    let request =
        ScanRequest::new(None, crate::plan::Emit::project_all(&DTYPE)).with_deletes(preloaded());
    let mut splitter = Splitter::builder(file, 1).with_request(request).start()?;
    let SplitterProgress::Done(parts) = splitter.step()? else {
        vortex_bail!("unexpected I/O")
    };
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].estimated_live_rows, 4);
    assert_eq!(splitter.stats().deleted_rows, 1);
    Ok(())
}

#[derive(Debug)]
struct Deferred;

impl DeleteSource for Deferred {
    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move { Ok(surviving.intersect(&RowSet::from_range(4..5))) })
    }
}

fn preloaded() -> Arc<dyn DeleteSource> {
    Arc::new(ResolvedDeleteSource::new(RowSet::from_range(4..5)))
}

fn split(data: Arc<Plan>, deletes: Arc<dyn DeleteSource>) -> VortexResult<SplitterProgress> {
    let plan = Plan::deleted(data, deletes);
    Splitter::builder(Arc::new(plan), 2).start()?.step()
}

#[derive(Debug, Default)]
struct SparseGroups(AtomicUsize);

impl PartitionSource for SparseGroups {
    fn may_need_expansion_permit(&self) -> bool {
        false
    }

    fn is_chunk_sequence(&self) -> bool {
        true
    }

    fn partition_count(&self) -> usize {
        1024
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &DTYPE
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        if idx != 1023 {
            vortex_bail!("unavailable partition {idx}");
        }
        Ok(RowIdLeaf::new(2046, 2).into_plan())
    }
}

impl PartitionRowIndex for SparseGroups {
    fn row_count(&self) -> u64 {
        2048
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        let start = idx as u64 * 2;
        start..start + 2
    }
}

#[test]
fn balancing_virtual_runs_does_not_open_children() -> VortexResult<()> {
    let groups = Arc::new(SparseGroups::default());
    let plan = Plan::from_partition_source(groups.clone());
    for target in [1, 4] {
        let SplitterProgress::Done(parts) = Splitter::builder(Arc::clone(&plan), target)
            .start()?
            .step()?
        else {
            vortex_bail!("unexpected I/O");
        };
        assert_eq!(parts.len(), target);
        let width = 2048 / target as u64;
        for (i, part) in parts.iter().enumerate() {
            let start = i as u64 * width;
            assert_eq!(part.root_row_range, start..start + width);
            assert_eq!(part.plan.row_domain().estimated_rows(), width);
        }
        assert_eq!(groups.0.load(Ordering::Relaxed), 0);
    }
    Ok(())
}

#[test]
fn split_opens_only_live_partitions_and_propagates_required_errors() -> VortexResult<()> {
    let groups = Arc::new(SparseGroups::default());
    let data = Plan::from_partition_source(groups.clone());
    let deletes = Arc::new(ResolvedDeleteSource::new(RowSet::from_range(0..2046)));
    let SplitterProgress::Done(parts) = split(data, deletes)? else {
        vortex_bail!("unexpected I/O");
    };
    assert_eq!(groups.0.load(Ordering::Relaxed), 1);
    assert_eq!(parts.first().map(|p| p.root_row_range.start), Some(2046));
    assert_eq!(parts.last().map(|p| p.root_row_range.end), Some(2048));

    let data = Plan::from_partition_source(groups);
    let Err(err) = split(data, preloaded()) else {
        vortex_bail!("missing error for a required partition");
    };
    assert!(err.to_string().contains("unavailable partition 0"));
    Ok(())
}

#[test]
fn pruned_group_preserves_physical_offsets_for_positional_deletes() -> VortexResult<()> {
    for (data, deletes) in [
        (Plan::from_partition_source(Arc::new(Groups)), preloaded()),
        (
            Arc::new(Plan::Lazy(Arc::new(File::QueryAware))),
            preloaded(),
        ),
        (
            Arc::new(Plan::Lazy(Arc::new(File::QueryAware))),
            Arc::new(Deferred) as Arc<dyn DeleteSource>,
        ),
    ] {
        let SplitterProgress::Done(splits) = split(data, deletes)? else {
            vortex_bail!("unexpected I/O");
        };
        let [live] = splits.as_slice() else {
            vortex_bail!("expected only row 3 to survive, got {splits:?}");
        };
        assert_eq!(live.root_row_range, 3..5);
        assert_eq!(live.estimated_live_rows, 1);
        let Plan::Visibility {
            visibility: crate::plan::RowVisibility::Deferred(deletes),
            ..
        } = live.plan.as_ref()
        else {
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
fn distributed_ranges_require_stable_file_positions_even_without_deletes() -> VortexResult<()> {
    for bound in [false, true] {
        let split = |file| {
            let mut splitter = Splitter::builder(Arc::new(Plan::Lazy(Arc::new(file))), 2);
            if bound {
                splitter = splitter.with_request(ScanRequest::new(
                    None,
                    crate::plan::Emit::project_all(&DTYPE),
                ));
            }
            splitter.start()?.step()
        };
        let SplitterProgress::Done(parts) = split(File::QueryAware)? else {
            vortex_bail!("unexpected I/O");
        };
        assert_eq!(parts.first().map(|p| p.root_row_range.start), Some(3));
        assert_eq!(parts.last().map(|p| p.root_row_range.end), Some(5));
        assert!(split(File::Compacted).is_err());
        assert!(matches!(split(File::Retyped),Err(e) if e.to_string().contains("declared type")));
        assert!(matches!(split(File::Pruned)?, SplitterProgress::Done(parts) if parts.is_empty()));
    }
    Ok(())
}

#[test]
fn estimated_prefix_cannot_address_an_exact_child() -> VortexResult<()> {
    let plan = Plan::try_from_partitions(
        DTYPE.clone(),
        vec![
            Arc::new(Plan::Lazy(Arc::new(File::Estimated))),
            RowIdLeaf::new(5, 2).into_plan(),
        ],
    )?;
    assert!(WindowedPlan::slice(&plan, 5..7).is_err());
    assert!(Splitter::builder(plan, 2).start().is_err());
    Ok(())
}

#[test]
fn lazy_expansion_under_deletes_allows_only_whole_file_pruning() -> VortexResult<()> {
    for deletes in [preloaded(), Arc::new(Deferred) as Arc<dyn DeleteSource>] {
        let Err(err) = split(
            Arc::new(Plan::Lazy(Arc::new(File::Compacted))),
            Arc::clone(&deletes),
        ) else {
            vortex_bail!("accepted partially compacted file under positional deletes");
        };
        assert!(err.to_string().contains("changed physical row count"));
        let result = split(Arc::new(Plan::Lazy(Arc::new(File::Pruned))), deletes)?;
        assert!(matches!(result, SplitterProgress::Done(splits) if splits.is_empty()));
    }
    Ok(())
}

impl AsyncLeafNode for Groups {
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
        _: &'a mut IoContext<'_>,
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
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let async_leaf = Arc::new(Plan::AsyncLeaf(Arc::new(Groups)));
    let window = WindowedPlan::slice(&async_leaf, 1..4)?;
    let Plan::AsyncLeaf(node) = window.as_ref() else {
        vortex_bail!("expected async leaf window")
    };
    let rows = RowSet::from_ranges([0..1, 2..3]);
    assert_eq!(node.execute(&rows, &[], &mut io).await?.len(), 2);

    let lazy = Arc::new(Plan::Lazy(Arc::new(File::QueryAware)));
    let window = WindowedPlan::slice(&lazy, 3..5)?;

    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&DTYPE)).with_deletes(
        Arc::new(ResolvedDeleteSource::new(RowSet::from_range(1..2))),
    );
    let request = request.for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let expanded = window.expand_files(&request, &mut io, 1).await?;
    let Plan::Visibility {
        data,
        visibility: crate::plan::RowVisibility::Deferred(deletes),
    } = expanded.as_ref()
    else {
        vortex_bail!("lost mask")
    };
    assert_eq!(data.row_domain().estimated_rows(), 2);
    let PreloadedDeletes::Excluded(mask) = deletes.preloaded() else {
        vortex_bail!("expected delete")
    };
    assert_eq!(mask, &RowSet::from_range(1..2));
    Ok(())
}

#[derive(Debug)]
struct Incomplete(ZoneBounds);

impl ZoneSource for Incomplete {
    fn zone_bounds(&self) -> ZoneBounds {
        self.0.clone()
    }
}

#[test]
fn incomplete_evidence_cannot_drop_rows_at_split_time() -> VortexResult<()> {
    let program = Arc::new(ScanProgram::project_all(
        &DTYPE,
        Some(crate::plan::eq(crate::plan::root(), crate::plan::lit(1_u64)).bind(&DTYPE)?),
    ));
    for ranges in [vec![], vec![0..1, 2..4], vec![0..3, 2..4]] {
        let plan = Plan::zoned(
            RowIdLeaf::new(0, 4).into_plan(),
            Arc::new(Incomplete(ZoneBounds::Ragged(ranges.into()))),
        );
        let mut splitter = Splitter::builder(Arc::new(plan), 1)
            .with_request(ScanRequest::from_program(Arc::clone(&program)))
            .start()?;
        let SplitterProgress::Done(parts) = splitter.step()? else {
            vortex_bail!("unexpected I/O")
        };
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].root_row_range, 0..4);
        assert_eq!(splitter.stats().zones_evaluated, 0);
    }
    Ok(())
}
