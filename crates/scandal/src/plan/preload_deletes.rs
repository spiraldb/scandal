//! Reading a plan's lazy deletes up front, for consumers that apply only the deletes a source
//! preloads: a sorted probe masks each chunk with them before it reads a row.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_error::VortexResult;

use super::{DeleteSource, NodeIo, Plan, PreloadedDeletes, RowSequence, RowSet};
use crate::split::ResolvedDeleteSource;

impl dyn DeleteSource {
    /// Resolve a lazy mask once in the source's own physical row domain.
    pub(crate) async fn preload(
        self: &Arc<Self>,
        row_count: u64,
        io: &mut NodeIo<'_>,
    ) -> VortexResult<Arc<Self>> {
        match self.preloaded() {
            PreloadedDeletes::Lazy => {
                let rows = RowSet::from_range(0..row_count);
                Ok(Arc::new(ResolvedDeleteSource::new(
                    self.fetch_deleted(&rows, io).await?,
                )))
            }
            PreloadedDeletes::Excluded(_) | PreloadedDeletes::Included(_) => Ok(Arc::clone(self)),
        }
    }
}

impl Plan {
    /// The plan with each lazy delete source above its sequences read now and preloaded, so
    /// every delete it holds there reads as [`PreloadedDeletes::Excluded`] or `Included`.
    /// Deletes inside a sequence's children stay as they are: their children are planned only
    /// when materialized.
    pub fn preload_deletes<'a>(
        self: &'a Arc<Self>,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Self>>> {
        async move {
            Ok(match self.as_ref() {
                Self::RowSequence(RowSequence::Stored(children)) => {
                    let mut preloaded = Vec::with_capacity(children.len());
                    for child in children {
                        preloaded.push(child.preload_deletes(io).await?);
                    }
                    Self::try_from_partitions(children.dtype().clone(), preloaded)?
                }
                Self::WithFileMetadata { data, .. } => data.preload_deletes(io).await?,
                Self::Indexed { data, index } => Arc::new(Self::Indexed {
                    data: data.preload_deletes(io).await?,
                    index: Arc::clone(index),
                }),
                Self::Zoned {
                    data,
                    zones: evidence,
                } => Arc::new(Self::Zoned {
                    data: data.preload_deletes(io).await?,
                    zones: Arc::clone(evidence),
                }),
                Self::Selected { data, restriction } => Arc::new(Self::Selected {
                    data: data.preload_deletes(io).await?,
                    restriction: restriction.clone(),
                }),
                Self::Deleted { data, deletes } => {
                    let count = data.require_exact_physical_rows("positional deletes")?;
                    let data = data.preload_deletes(io).await?;
                    let deletes = deletes.preload(count, io).await?;
                    Arc::new(Self::Deleted { data, deletes })
                }
                _ => Arc::clone(self),
            })
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::FutureExt as _;
    use futures::future::BoxFuture;
    use vortex_array::scalar::Scalar;
    use vortex_error::VortexResult;

    use crate::compile::ScanProgram;
    use crate::format::{LayoutRequirements, OrderedScanRequirement};
    use crate::io::{IoLimits, IoScheduler};
    use crate::operator::scan::ScanRequest;
    use crate::plan::combinators::ConstantLeaf;
    use crate::plan::{DeleteSource, FieldId, NodeIo, Plan, PreloadedDeletes, RowSet};

    /// Deletes `deleted`, read only when asked.
    #[derive(Debug)]
    struct LazyDeletes {
        deleted: RowSet,
        fetches: AtomicUsize,
    }

    impl DeleteSource for LazyDeletes {
        fn fetch_deleted<'a>(
            &'a self,
            surviving: &'a RowSet,
            _io: &'a mut NodeIo<'_>,
        ) -> BoxFuture<'a, VortexResult<RowSet>> {
            self.fetches.fetch_add(1, Ordering::Relaxed);
            let deleted = surviving.intersect(&self.deleted);
            async move { Ok(deleted) }.boxed()
        }
    }

    #[test]
    fn ordered_scan_defers_file_deletes_but_probe_fetches_once_before_slicing() -> VortexResult<()>
    {
        let source = Arc::new(LazyDeletes {
            deleted: RowSet::from_indices(vec![1, 5]),
            fetches: AtomicUsize::new(0),
        });
        let chunk = ConstantLeaf::new(Scalar::from(0_i64), 3).into_plan();
        let program = Arc::new(ScanProgram::project_all(chunk.dtype(), None));
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = NodeIo::new(&scope, &mut session);
        for preload_deletes in [false, true] {
            let request = ScanRequest::from(Arc::clone(&program))
                .with_requirements(LayoutRequirements {
                    ordered: Some(OrderedScanRequirement {
                        column: FieldId(0),
                        descending: false,
                        verify_within_zones: false,
                        fine_zones: true,
                    }),
                    preload_deletes,
                    ..LayoutRequirements::default()
                })
                .for_expansion(crate::compile::EvidenceEvaluator::default_session());
            let bound = request
                .bind_file_deletes(Arc::clone(&source) as Arc<dyn DeleteSource>, 6, &mut io)
                .now_or_never()
                .unwrap_or_else(|| unreachable!("in-memory source"))?;
            for (start, local) in [(0, 1), (3, 2)] {
                let plan = Arc::clone(&chunk).with_file_deletes(bound.deletes(), start)?;
                let Plan::Deleted { deletes, .. } = plan.as_ref() else {
                    unreachable!("both chunks contain a delete")
                };
                match deletes.preloaded() {
                    PreloadedDeletes::Lazy => assert!(!preload_deletes),
                    PreloadedDeletes::Excluded(rows) => {
                        assert!(preload_deletes);
                        assert_eq!(rows, &RowSet::from_indices(vec![local]));
                    }
                    PreloadedDeletes::Included(_) => unreachable!("source excludes rows"),
                }
            }
            assert_eq!(
                source.fetches.load(Ordering::Relaxed),
                usize::from(preload_deletes)
            );
        }
        Ok(())
    }

    #[test]
    fn lazy_deletes_read_once_and_preload_beside_preloaded_ones() -> VortexResult<()> {
        let rows = |n| ConstantLeaf::new(Scalar::from(0_i64), n).into_plan();
        let lazy = Arc::new(LazyDeletes {
            deleted: RowSet::from_indices(vec![1, 3]),
            fetches: AtomicUsize::new(0),
        });
        let preloaded = Arc::new(crate::split::ResolvedDeleteSource::new(
            RowSet::from_indices(vec![0]),
        ));
        let dtype = rows(0).dtype().clone();
        let plan = Plan::from_partitions(
            dtype,
            vec![
                Arc::new(Plan::Deleted {
                    data: rows(4),
                    deletes: Arc::clone(&lazy) as Arc<dyn DeleteSource>,
                }),
                Arc::new(Plan::Deleted {
                    data: rows(2),
                    deletes: preloaded,
                }),
            ],
        );

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = NodeIo::new(&scope, &mut session);
        let plan = plan
            .preload_deletes(&mut io)
            .now_or_never()
            .unwrap_or_else(|| unreachable!("the deletes read without waiting"))?;

        let mut deleted = Vec::new();
        for piece in plan.pieces() {
            let Plan::Deleted { deletes, .. } = piece.as_ref() else {
                unreachable!("each piece keeps its deletes")
            };
            let PreloadedDeletes::Excluded(rows) = deletes.preloaded() else {
                unreachable!("every delete preloads")
            };
            deleted.push(rows.clone());
        }
        assert_eq!(
            deleted,
            [
                RowSet::from_indices(vec![1, 3]),
                RowSet::from_indices(vec![0])
            ]
        );
        assert_eq!(lazy.fetches.load(Ordering::Relaxed), 1);
        Ok(())
    }
}
