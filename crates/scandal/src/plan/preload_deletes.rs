//! Resolving delete sources in a shared physical row domain and preloading
//! masks for consumers such as sorted probes.

use std::sync::Arc;

use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream};
use vortex_error::VortexResult;

use super::{DeleteSource, IoContext, PartitionSequence, Plan, PreloadedDeletes, RowSet};
use crate::split::ResolvedDeleteSource;

impl dyn DeleteSource {
    /// Fetch the union of independent delete masks for the same physical rows.
    /// A completed source frees an admission slot even if an earlier source stalls.
    pub async fn fetch_union(
        sources: &[Arc<Self>],
        surviving: &RowSet,
        io: &IoContext<'_>,
    ) -> VortexResult<RowSet> {
        if sources.is_empty() || surviving.is_empty() {
            return Ok(RowSet::empty());
        }
        let width = io.admission_width(None).min(sources.len());
        let mut pending = stream::iter(0..sources.len())
            .map(|index| {
                let scope = io.child_scope();
                async move {
                    let mut session = scope.session();
                    sources[index]
                        .fetch_deleted(surviving, &mut IoContext::new(&scope, &mut session))
                        .await
                }
            })
            .buffer_unordered(width);
        let mut combined = RowSet::empty();
        while let Some(deleted) = pending.try_next().await? {
            combined = io.compute(move |_| Ok(combined.union(&deleted))).await?;
        }
        Ok(combined)
    }

    /// Resolve a lazy mask once in the source's own physical row domain.
    pub(crate) async fn preload(
        self: &Arc<Self>,
        row_count: u64,
        io: &mut IoContext<'_>,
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
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Self>>> {
        async move {
            Ok(match self.as_ref() {
                Self::Concat(PartitionSequence::Stored(children)) => {
                    let mut preloaded = Vec::with_capacity(children.len());
                    for child in children {
                        preloaded.push(child.preload_deletes(io).await?);
                    }
                    Self::try_from_partitions(children.dtype().clone(), preloaded)?
                }
                Self::Indexed { data, index } => {
                    index.with_visibility(data, data.preload_deletes(io).await?)
                }
                Self::Zoned {
                    data,
                    zones: evidence,
                } => {
                    let child = data.preload_deletes(io).await?;
                    match evidence.partition(data) {
                        Some(source) => Arc::new(Self::zoned(child, source.clone())),
                        None => child,
                    }
                }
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
    use crate::format::{OrderedScanRequirement, ScanRequirements};
    use crate::io::{IoLimits, IoScheduler};
    use crate::operator::scan::ScanRequest;
    use crate::plan::combinators::ConstantLeaf;
    use crate::plan::{DeleteSource, FieldOrdinal, IoContext, Plan, PreloadedDeletes, RowSet};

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
            _io: &'a mut IoContext<'_>,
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
            deleted: RowSet::from_indices(vec![1, 5]).unwrap(),
            fetches: AtomicUsize::new(0),
        });
        let chunk = ConstantLeaf::new(Scalar::from(0_i64), 3).into_plan();
        #[cfg(feature = "merge")]
        assert!(
            !Plan::Deleted {
                data: chunk.clone(),
                deletes: source.clone()
            }
            .proves_visible_range(0..1)
        );
        let program = Arc::new(ScanProgram::project_all(chunk.dtype(), None));
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        for preload_deletes in [false, true] {
            let request = ScanRequest::from_program(Arc::clone(&program))
                .with_requirements(ScanRequirements {
                    ordered: Some(OrderedScanRequirement {
                        column: FieldOrdinal(0),
                        descending: false,
                        verify_within_zones: false,
                        fine_zones: true,
                    }),
                    preload_deletes,
                    ..ScanRequirements::default()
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
                        assert_eq!(rows, &RowSet::from_indices(vec![local]).unwrap());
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
            deleted: RowSet::from_indices(vec![1, 3]).unwrap(),
            fetches: AtomicUsize::new(0),
        });
        let preloaded = Arc::new(crate::split::ResolvedDeleteSource::new(
            RowSet::from_indices(vec![0]).unwrap(),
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
        let mut io = IoContext::new(&scope, &mut session);
        let plan = plan
            .preload_deletes(&mut io)
            .now_or_never()
            .unwrap_or_else(|| unreachable!("the deletes read without waiting"))?;

        let mut deleted = Vec::new();
        let Plan::Concat(crate::plan::PartitionSequence::Stored(pieces)) = plan.as_ref() else {
            panic!("preloading changed partition structure")
        };
        for piece in pieces.iter() {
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
                RowSet::from_indices(vec![1, 3]).unwrap(),
                RowSet::from_indices(vec![0]).unwrap()
            ]
        );
        assert_eq!(lazy.fetches.load(Ordering::Relaxed), 1);
        Ok(())
    }
}
