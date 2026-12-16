use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt as _;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;

use super::PlanPart;
use crate::format::{ExpandedFile, ExpansionRequest, SubtreeDemand, ZonePruningCounters};
use crate::io::{IoLimits, IoScheduler, ObjectBinding, ObjectId, ObjectSpec};
use crate::operator::scan::ScanRequest;
use crate::plan::{ExpansionScope, IoContext, LazyNode, PartitionRowIndex, PartitionSource, Plan};

mod validation;

fn int() -> DType {
    DType::Primitive(PType::I64, Nullability::NonNullable)
}

/// A piece of `rows` rows, which expands to `planned` rows (`0`: pruned).
#[derive(Debug)]
struct Piece {
    rows: u64,
    planned: u64,
}

impl LazyNode for Piece {
    fn row_domain(&self) -> crate::RowDomain {
        if self.rows != 0 {
            crate::RowDomain::Exact(self.rows)
        } else {
            crate::RowDomain::Estimated(self.rows)
        }
    }

    fn dtype(&self) -> &DType {
        const { &DType::Primitive(PType::I64, Nullability::NonNullable) }
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let plan = Arc::new(match self.planned {
            0 => Plan::Empty { dtype: int() },
            rows => Plan::Leaf(Arc::new(crate::plan::ConstantLeaf::new(
                vortex_array::scalar::Scalar::from(0_i64),
                rows,
            ))),
        });
        async move {
            if self.planned == 0 {
                request.record_pruned(1, 0);
            }
            io.bind_object(&ObjectSpec::nvme("piece", None))?;
            Ok(plan)
        }
        .boxed()
    }
}

/// A node of independently planned pieces, as an Iceberg table of data files is.
#[derive(Debug)]
struct Pieces(Arc<Plan>);

impl Pieces {
    async fn plan(
        &self,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
        self.0.expand_files(request, io, 2).await
    }

    async fn parts(
        &self,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Vec<PlanPart>> {
        self.0.expand_parts(request, io, 2).await
    }
}

impl LazyNode for Pieces {
    fn expansion_scope(&self) -> ExpansionScope {
        ExpansionScope::Container
    }

    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Estimated(self.0.row_domain().estimated_rows())
    }

    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.plan(request, io).boxed()
    }

    fn expand_parts<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> Option<BoxFuture<'a, VortexResult<Vec<PlanPart>>>> {
        Some(self.parts(request, io).boxed())
    }
}

fn lazy(node: impl LazyNode) -> Arc<Plan> {
    Arc::new(Plan::Lazy(Arc::new(node)))
}

fn concat(children: Vec<Arc<Plan>>) -> Arc<Plan> {
    Plan::from_partitions(int(), children)
}

/// Parts keep each piece's place in the table's rows however much the request pruned: a
/// pruned piece is an empty part over its rows, and a node's own pieces nest at its offset.
#[test]
fn parts_place_pruned_and_nested_pieces_in_the_row_domain() -> VortexResult<()> {
    let table = concat(vec![
        lazy(Piece {
            rows: 3,
            planned: 2,
        }),
        lazy(Pieces(concat(vec![
            lazy(Piece {
                rows: 2,
                planned: 0,
            }),
            lazy(Piece {
                rows: 5,
                planned: 5,
            }),
        ]))),
        lazy(Piece {
            rows: 4,
            planned: 0,
        }),
    ]);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&int()))
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let parts = table
        .expand_parts(&request, &mut io, 2)
        .now_or_never()
        .unwrap_or_else(|| unreachable!("pieces expand without waiting"))?;
    let placed: Vec<_> = parts
        .iter()
        .map(|part| {
            (
                part.parent_row_range.clone(),
                part.plan.row_domain().estimated_rows(),
            )
        })
        .collect();
    assert_eq!(placed, [(0..3, 2), (3..5, 0), (5..10, 5), (10..14, 0)]);
    assert_eq!(
        PlanPart::into_plan(parts, &int())?
            .row_domain()
            .estimated_rows(),
        7
    );
    Ok(())
}

#[test]
fn estimated_children_cannot_assign_addresses_even_when_the_estimate_is_zero() -> VortexResult<()> {
    let table = concat(vec![
        lazy(Piece {
            rows: 0,
            planned: 3,
        }),
        lazy(Piece {
            rows: 0,
            planned: 5,
        }),
    ]);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&int()))
        .with_requirements(crate::format::ScanRequirements {
            row_address: true,
            ..Default::default()
        })
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    assert!(!table.is_proven_empty());
    let ordinary = ScanRequest::new(None, crate::plan::Emit::project_all(&int()))
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let plans = table
        .expand_file_plans(&ordinary, &mut io, 2)
        .now_or_never()
        .unwrap_or_else(|| unreachable!())?;
    assert_eq!(
        plans
            .iter()
            .map(|p| p.row_domain().estimated_rows())
            .collect::<Vec<_>>(),
        [3, 5]
    );
    let unplaced = table.expand_file_plans(&request, &mut io, 2).now_or_never();
    assert!(matches!(unplaced, Some(Err(_))));
    let result = table
        .expand_addressed_parts(&[1, 4], &request, &mut io, 2)
        .now_or_never();
    assert!(matches!(result, Some(Err(_))));
    for rows in [0, 5] {
        // A singleton cannot bypass the positional contract by using bulk expansion.
        let file = lazy(Piece { rows, planned: 3 });
        let expanded = file.expand_files(&request, &mut io, 1).now_or_never();
        assert!(matches!(expanded, Some(Err(_))));
    }
    Ok(())
}

#[test]
fn sparse_addresses_match_flattened_rows_across_empty_boundaries() -> VortexResult<()> {
    let leaf = |n| {
        crate::plan::ConstantLeaf::new(vortex_array::scalar::Scalar::from(1_i64), n).into_plan()
    };
    let shape = [0, 4, 0, 0, 1, 2, 0, 5, 0];
    let root = Plan::try_from_partitions(int(), shape.into_iter().map(leaf).collect())?;
    let Plan::Concat(children) = root.as_ref() else {
        unreachable!()
    };
    let oracle: Vec<_> = shape
        .into_iter()
        .enumerate()
        .flat_map(|(index, n)| std::iter::repeat_n(index, n as usize))
        .collect();
    for (row, &index) in oracle.iter().enumerate() {
        assert_eq!(children.partition_index_at_row(row as u64), Some(index));
    }
    assert!(
        children
            .partition_index_at_row(oracle.len() as u64)
            .is_none()
    );
    let parts = children.locate_rows(&[11, 0, 7, 4, 4])?;
    assert_eq!(
        parts
            .into_iter()
            .map(|p| p.parent_row_range)
            .collect::<Vec<_>>(),
        [0..4, 4..5, 7..12]
    );
    assert!(Plan::try_from_partitions(int(), vec![leaf(u64::MAX), leaf(1)]).is_err());
    assert!(Plan::try_from_partitions(DType::Null, vec![leaf(1)]).is_err());
    Ok(())
}

#[derive(Debug, Default)]
struct Registry(AtomicUsize);

impl ObjectBinding for Registry {
    fn bind(&self, scheduler: &Arc<IoScheduler>, object: &ObjectSpec) -> VortexResult<ObjectId> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(scheduler.register(object.clone()))
    }
}

#[test]
fn addressed_children_retain_host_binding_and_absolute_offsets() -> VortexResult<()> {
    let table = concat(vec![
        lazy(Piece {
            rows: 5,
            planned: 5,
        }),
        lazy(Piece {
            rows: 2,
            planned: 2,
        }),
    ]);
    let registry = Arc::new(Registry::default());
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope().with_object_binding(registry.clone());
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&int()))
        .with_requirements(crate::format::ScanRequirements {
            row_address: true,
            ..Default::default()
        })
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let parts = table
        .expand_addressed_parts(&[6], &request, &mut io, 2)
        .now_or_never()
        .unwrap_or_else(|| unreachable!())?;
    assert_eq!(registry.0.load(Ordering::Relaxed), 1);
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].parent_row_range, 5..7);
    Ok(())
}

/// The first file finishes after its successor. Every file advertises the
/// same inaccurate estimate until its footer supplies a physical extent.
#[derive(Debug)]
struct DeferredFile(Piece, Mutex<Option<oneshot::Receiver<()>>>);

impl LazyNode for DeferredFile {
    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Estimated(100)
    }

    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        async move {
            let gate = self.1.lock().take();
            if let Some(gate) = gate {
                gate.await.unwrap_or_else(|_| unreachable!());
            }
            self.0.expand(request, io).await
        }
        .boxed()
    }

    fn expand_parts<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> Option<BoxFuture<'a, VortexResult<Vec<PlanPart>>>> {
        Some(
            async move {
                let plan = self.expand(request, io).await?;
                Ok(vec![PlanPart::whole(plan, self.0.rows)])
            }
            .boxed(),
        )
    }
}

#[derive(Debug, Default)]
struct Catalog(AtomicUsize, Mutex<Option<oneshot::Receiver<()>>>);

impl PartitionSource for Catalog {
    fn partition_count(&self) -> usize {
        3
    }

    fn dtype(&self) -> &DType {
        const { &DType::Primitive(PType::I64, Nullability::NonNullable) }
    }

    fn partition_plan(
        &self,
        index: usize,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        assert!(demand.is_none());
        self.0.fetch_add(1, Ordering::Relaxed);
        let (rows, planned) = [(3, 0), (2, 1), (5, 5)][index];
        let gate = if index == 0 {
            self.1.lock().take()
        } else {
            None
        };
        Ok(lazy(DeferredFile(
            Piece { rows, planned },
            Mutex::new(gate),
        )))
    }
}

#[test]
fn deferred_files_keep_physical_prefixes_across_pruning_and_reordering() -> VortexResult<()> {
    let registry = Arc::new(Registry::default());
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope().with_object_binding(registry.clone());
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&int()))
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let catalog = Arc::new(Catalog::default());
    let table = Plan::from_partition_source(catalog.clone());
    let parts = {
        let (release, gate) = oneshot::channel();
        *catalog.1.lock() = Some(gate);
        let mut pending = Box::pin(table.expand_parts(&request, &mut io, 2));
        assert!(pending.as_mut().now_or_never().is_none());
        assert_eq!(catalog.0.load(Ordering::Relaxed), 2);
        assert_eq!(registry.0.load(Ordering::Relaxed), 1);
        release.send(()).unwrap_or_else(|_| unreachable!());
        pending.now_or_never().unwrap_or_else(|| unreachable!())?
    };
    assert_eq!(registry.0.load(Ordering::Relaxed), 3);
    let placed: Vec<_> = parts
        .iter()
        .map(|p| {
            (
                p.parent_row_range.clone(),
                p.plan.row_domain().estimated_rows(),
            )
        })
        .collect();
    assert_eq!(placed, [(0..3, 0), (3..5, 1), (5..10, 5)]);
    let plan = table
        .expand_files(&request, &mut io, 2)
        .now_or_never()
        .unwrap_or_else(|| unreachable!())?;
    assert_eq!(registry.0.load(Ordering::Relaxed), 6);
    assert_eq!(plan.row_domain().estimated_rows(), 6);
    Ok(())
}

#[derive(Debug)]
struct PlacedFiles {
    prune_first: bool,
}

impl PartitionSource for PlacedFiles {
    fn partition_count(&self) -> usize {
        2
    }

    fn dtype(&self) -> &DType {
        const { &DType::Primitive(PType::I64, Nullability::NonNullable) }
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn partition_plan(&self, index: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        if index == 0 && self.prune_first {
            return Ok(Arc::new(Plan::Empty { dtype: int() }));
        }
        let range = self.partition_row_range(index);
        let rows = range.end - range.start;
        Ok(lazy(Piece {
            rows,
            planned: rows,
        }))
    }
}

impl PartitionRowIndex for PlacedFiles {
    fn row_count(&self) -> u64 {
        5
    }

    fn partition_row_range(&self, index: usize) -> Range<u64> {
        [0..2, 2..5][index].clone()
    }
}

#[test]
fn positions_do_not_imply_files_are_already_open() -> VortexResult<()> {
    let root = Plan::from_partition_source(Arc::new(PlacedFiles { prune_first: false }));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&int()))
        .with_requirements(crate::format::ScanRequirements {
            row_address: true,
            ..Default::default()
        })
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let parts = root
        .expand_parts(&request, &mut io, 2)
        .now_or_never()
        .unwrap_or_else(|| unreachable!())?;
    assert_eq!(
        parts
            .iter()
            .map(|p| p.parent_row_range.clone())
            .collect::<Vec<_>>(),
        [0..2, 2..5]
    );
    assert!(
        parts
            .iter()
            .all(|p| matches!(p.plan.as_ref(), Plan::Leaf(_)))
    );
    let pruned = Plan::from_partition_source(Arc::new(PlacedFiles { prune_first: true }));
    let ordinary = ScanRequest::new(None, crate::plan::Emit::project_all(&int()))
        .for_expansion(crate::compile::EvidenceEvaluator::default_session());
    let kept = pruned
        .expand_parts(&ordinary, &mut io, 2)
        .now_or_never()
        .unwrap_or_else(|| unreachable!())?;
    assert_eq!(kept[0].parent_row_range, 0..2);
    assert!(kept[0].plan.is_proven_empty());
    assert_eq!(kept[1].parent_row_range, 2..5);
    assert!(matches!(
        pruned.expand_files(&request, &mut io, 2).now_or_never(),
        Some(Err(_))
    ));
    Ok(())
}

#[test]
fn inspecting_an_expansion_before_publication_counts_its_pruning_once() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let counts = Arc::new(ZonePruningCounters::default());
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&int()))
        .for_expansion(crate::compile::EvidenceEvaluator::default_session())
        .with_pruned(counts.clone());
    let piece = Piece {
        rows: 3,
        planned: 0,
    };
    let expansion = ExpandedFile::expand(&piece, &request, &mut io)
        .now_or_never()
        .expect("resident expansion")?;
    assert_eq!(expansion.static_zones_pruned, 1);
    assert_eq!(counts.static_zones(), 0);
    assert_eq!(
        expansion.into_plan(&request).row_domain().estimated_rows(),
        0
    );
    assert_eq!(counts.static_zones(), 1);
    Ok(())
}
