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
        if sources
            .iter()
            .all(|source| matches!(source.preloaded(), PreloadedDeletes::Lazy))
        {
            return Self::fetch_lazy_union(sources, surviving, RowSet::empty(), io).await;
        }

        // Apply resident masks together before admitting any reads.
        let mut pending = sources.to_vec();
        let original = surviving.clone();
        let (remaining, rows, deleted) = io
            .compute(move |_| {
                let mut rows = original.clone();
                pending.retain(|source| {
                    if let Some(visible) = source.preloaded().visible(&rows) {
                        rows = visible;
                        false
                    } else {
                        true
                    }
                });
                let deleted = original.difference(&rows);
                Ok((pending, rows, deleted))
            })
            .await?;
        if remaining.is_empty() || rows.is_empty() {
            return Ok(deleted);
        }
        Self::fetch_lazy_union(&remaining, &rows, deleted, io).await
    }

    async fn fetch_lazy_union(
        sources: &[Arc<Self>],
        surviving: &RowSet,
        mut combined: RowSet,
        io: &IoContext<'_>,
    ) -> VortexResult<RowSet> {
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
                Self::Visibility {
                    data,
                    visibility: super::RowVisibility::Preloaded(restriction),
                } => Arc::new(Self::selected(
                    data.preload_deletes(io).await?,
                    restriction.clone(),
                )),
                Self::Visibility {
                    data,
                    visibility: super::RowVisibility::Deferred(deletes),
                } => {
                    let count = data.require_exact_physical_rows("positional deletes")?;
                    let data = data.preload_deletes(io).await?;
                    let deletes = deletes.preload(count, io).await?;
                    Arc::new(Self::deleted(data, deletes))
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
    use futures::poll;
    use tokio::sync::Notify;
    use vortex_array::scalar::Scalar;
    use vortex_error::VortexResult;

    use crate::compile::ScanProgram;
    use crate::format::{OrderedScanRequirement, ScanRequirements};
    use crate::io::{IoLimits, IoScheduler};
    use crate::kernel::morsel::DEFAULT_WORKERS;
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

    #[derive(Debug)]
    enum Resident {
        Included(RowSet),
        Excluded(RowSet),
    }

    impl DeleteSource for Resident {
        fn preloaded(&self) -> PreloadedDeletes<'_> {
            match self {
                Self::Included(rows) => PreloadedDeletes::Included(rows),
                Self::Excluded(rows) => PreloadedDeletes::Excluded(rows),
            }
        }

        fn fetch_deleted<'a>(
            &'a self,
            _: &'a RowSet,
            _: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<RowSet>> {
            unreachable!("preloaded masks require no fetch")
        }
    }

    #[derive(Debug)]
    struct GatedDeletes {
        ready: Notify,
        rows: RowSet,
    }

    impl DeleteSource for GatedDeletes {
        fn fetch_deleted<'a>(
            &'a self,
            surviving: &'a RowSet,
            _io: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<RowSet>> {
            Box::pin(async move {
                self.ready.notified().await;
                Ok(self.rows.intersect(surviving))
            })
        }
    }

    #[tokio::test]
    async fn delete_union_admits_next_source_while_first_is_blocked() -> VortexResult<()> {
        for (limits, width) in [
            (IoLimits::new(0, 2), 2),
            (IoLimits::unlimited(), DEFAULT_WORKERS),
        ] {
            let scheduler = Arc::new(IoScheduler::new(limits, None));
            let scope = scheduler.scope();
            let mut session = scope.session();
            let io = IoContext::new(&scope, &mut session);
            let gated = |rows| {
                Arc::new(GatedDeletes {
                    ready: Notify::new(),
                    rows,
                })
            };
            let first = gated(RowSet::from_indices(vec![0, 1, 3])?);
            let second = gated(RowSet::from_indices(vec![2, 3])?);
            let last = Arc::new(LazyDeletes {
                deleted: RowSet::from_indices(vec![3, 5, 6])?,
                fetches: AtomicUsize::new(0),
            });
            let mut sources: Vec<Arc<dyn DeleteSource>> =
                vec![Arc::<GatedDeletes>::clone(&first); width - 1];
            sources.push(Arc::<GatedDeletes>::clone(&second));
            sources.push(Arc::clone(&last) as Arc<dyn DeleteSource>);
            let surviving = RowSet::from_range(1..6);
            let mut pending = Box::pin(<dyn DeleteSource>::fetch_union(&sources, &surviving, &io));
            assert!(poll!(&mut pending).is_pending());
            assert_eq!(last.fetches.load(Ordering::Relaxed), 0);
            second.ready.notify_one();
            assert!(poll!(&mut pending).is_pending());
            assert_eq!(last.fetches.load(Ordering::Relaxed), 1);
            first.ready.notify_waiters();
            assert_eq!(pending.await?, RowSet::from_indices(vec![1, 2, 3, 5])?);
        }
        Ok(())
    }

    #[tokio::test]
    async fn resident_masks_prune_lazy_deletes_in_the_surviving_domain() -> VortexResult<()> {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let io = IoContext::new(&scope, &mut session);
        let lazy = Arc::new(LazyDeletes {
            deleted: RowSet::from_range(4..8),
            fetches: AtomicUsize::new(0),
        });
        let sources: [Arc<dyn DeleteSource>; 3] = [
            Arc::clone(&lazy) as Arc<dyn DeleteSource>,
            Arc::new(Resident::Included(RowSet::from_range(2..8))),
            Arc::new(Resident::Excluded(RowSet::from_range(1..3))),
        ];
        let covered = RowSet::from_range(0..3);
        assert_eq!(
            <dyn DeleteSource>::fetch_union(&sources, &covered, &io).await?,
            covered
        );
        assert_eq!(lazy.fetches.load(Ordering::Relaxed), 0);

        let live = RowSet::from_indices(vec![1, 2, 3, 4, 7, 9])?;
        let deleted = <dyn DeleteSource>::fetch_union(&sources, &live, &io).await?;
        assert_eq!(deleted, RowSet::from_indices(vec![1, 2, 4, 7, 9])?);
        assert_eq!(lazy.fetches.load(Ordering::Relaxed), 1);
        Ok(())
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
        assert!(!Plan::deleted(chunk.clone(), source.clone()).proves_visible_range(0..1));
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
                let Plan::Visibility {
                    visibility: crate::plan::RowVisibility::Deferred(deletes),
                    ..
                } = plan.as_ref()
                else {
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
                Arc::new(Plan::deleted(
                    rows(4),
                    Arc::clone(&lazy) as Arc<dyn DeleteSource>,
                )),
                Arc::new(Plan::deleted(rows(2), preloaded)),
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
            let Plan::Visibility {
                visibility: crate::plan::RowVisibility::Deferred(deletes),
                ..
            } = piece.as_ref()
            else {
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
