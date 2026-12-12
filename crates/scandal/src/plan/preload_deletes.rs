//! Reading a plan's lazy deletes up front, for consumers that apply only the deletes a source
//! preloads: a sorted probe masks each chunk with them before it reads a row.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_error::VortexResult;

use super::{DeleteSource, IoCx, Plan, PreloadedDeletes, RowSet};
use crate::split::ResolvedDeleteSource;

impl Plan {
    /// The plan with each lazy delete source above its sequences read now and preloaded, so
    /// every delete it holds there reads as [`PreloadedDeletes::Excluded`] or `Included`.
    /// Deletes inside a sequence's children stay as they are: their children are planned only
    /// when materialized.
    pub fn preload_deletes<'a>(
        self: &'a Arc<Self>,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Self>>> {
        async move {
            Ok(match self.as_ref() {
                Self::Concat {
                    row_count,
                    dtype,
                    children,
                } => {
                    let mut preloaded = Vec::with_capacity(children.len());
                    for child in children {
                        preloaded.push(child.preload_deletes(io).await?);
                    }
                    Arc::new(Self::Concat {
                        row_count: *row_count,
                        dtype: dtype.clone(),
                        children: preloaded,
                    })
                }
                Self::Indexed { data, evidence } => Arc::new(Self::Indexed {
                    data: data.preload_deletes(io).await?,
                    evidence: Arc::clone(evidence),
                }),
                Self::Deleted { data, deletes } => {
                    let data = data.preload_deletes(io).await?;
                    let deletes: Arc<dyn DeleteSource> = match deletes.preloaded() {
                        PreloadedDeletes::Lazy => {
                            let rows = RowSet::from_range(0..data.row_count());
                            Arc::new(ResolvedDeleteSource::new(
                                deletes.fetch_deleted(&rows, io).await?,
                            ))
                        }
                        PreloadedDeletes::Excluded(_) | PreloadedDeletes::Included(_) => {
                            Arc::clone(deletes)
                        }
                    };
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

    use crate::io::{IoLimits, IoScheduler};
    use crate::plan::combinators::ConstantLeaf;
    use crate::plan::{DeleteSource, IoCx, Plan, PreloadedDeletes, RowSet};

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
            _io: &'a mut IoCx<'_>,
        ) -> BoxFuture<'a, VortexResult<RowSet>> {
            self.fetches.fetch_add(1, Ordering::Relaxed);
            let deleted = surviving.intersect(&self.deleted);
            async move { Ok(deleted) }.boxed()
        }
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
        let plan = Plan::concat(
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
        let mut session = scheduler.session(&scope);
        let mut io = IoCx::new(&scheduler, &mut session, Some(&scope));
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
