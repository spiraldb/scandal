//! Delete-source validators and combinators for Iceberg snapshots.

use std::sync::Arc;

use futures::future::BoxFuture;
use scandal::cache::PlanCacheIdentity;
use scandal::io::ObjectIdentity;
use scandal::plan::{DeleteSource, IoContext, PreloadedDeletes, RowSet};
use vortex_error::{VortexResult, vortex_ensure};

/// [`DeleteSource`] wrapper validating that all positional delete ordinals stay strictly within
/// `[0..data_row_count)` (`R7` coordinate-domain invariant for `Plan::Deleted`).
#[derive(Debug)]
pub(super) struct ValidatedDeleteSource {
    inner: Arc<dyn DeleteSource>,
    data_row_count: u64,
}

impl ValidatedDeleteSource {
    fn validate_row_set(rows: &RowSet, data_row_count: u64, context: &str) -> VortexResult<()> {
        if let Some(bounds) = rows.bounds() {
            vortex_ensure!(
                bounds.end <= data_row_count,
                "Iceberg {context} ordinal {} out of bounds for data file row_count {data_row_count}",
                bounds.end.saturating_sub(1)
            );
        }
        Ok(())
    }

    pub(super) fn try_new(
        inner: Arc<dyn DeleteSource>,
        data_row_count: u64,
    ) -> VortexResult<Arc<dyn DeleteSource>> {
        match inner.preloaded() {
            PreloadedDeletes::Lazy => {}
            PreloadedDeletes::Excluded(mask) => {
                Self::validate_row_set(mask, data_row_count, "initial_mask")?;
            }
            PreloadedDeletes::Included(keep) => {
                Self::validate_row_set(keep, data_row_count, "initial_keep")?;
            }
        }
        Ok(Arc::new(Self {
            inner,
            data_row_count,
        }))
    }
}

impl DeleteSource for ValidatedDeleteSource {
    fn preloaded(&self) -> PreloadedDeletes<'_> {
        self.inner.preloaded()
    }

    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        let data_row_count = self.data_row_count;
        Box::pin(async move {
            let deleted = self.inner.fetch_deleted(surviving, io).await?;
            Self::validate_row_set(&deleted, data_row_count, "fetch_deleted")?;
            Ok(deleted)
        })
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        self.inner.cache_digest()
    }
}

/// Composite [`DeleteSource`] combining multiple Iceberg positional delete / Puffin DV sources
/// attached to the same data file (`cache_digest()` folds all inner digests deterministically and
/// fails closed with `None` if `sources` is empty or any inner source returns `None`).
#[derive(Debug)]
pub struct ChainedDeleteSource {
    sources: Vec<Arc<dyn DeleteSource>>,
    preloaded_union: Option<RowSet>,
}

impl ChainedDeleteSource {
    /// Combines `sources` into a single [`ChainedDeleteSource`].
    #[must_use]
    pub fn new(sources: Vec<Arc<dyn DeleteSource>>) -> Self {
        let preloaded_union = if !sources.is_empty()
            && sources
                .iter()
                .all(|s| matches!(s.preloaded(), PreloadedDeletes::Excluded(_)))
        {
            let mut acc = RowSet::empty();
            for s in &sources {
                if let PreloadedDeletes::Excluded(m) = s.preloaded() {
                    acc = acc.union(m);
                }
            }
            Some(acc)
        } else {
            None
        };
        Self {
            sources,
            preloaded_union,
        }
    }
}

impl DeleteSource for ChainedDeleteSource {
    fn preloaded(&self) -> PreloadedDeletes<'_> {
        match &self.preloaded_union {
            Some(mask) => PreloadedDeletes::Excluded(mask),
            None => PreloadedDeletes::Lazy,
        }
    }

    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        if let Some(pre) = &self.preloaded_union {
            let (surviving, pre) = (surviving.clone(), pre.clone());
            return Box::pin(io.compute(move |_| Ok(surviving.intersect(&pre))));
        }
        Box::pin(<dyn DeleteSource>::fetch_union(
            &self.sources,
            surviving,
            io,
        ))
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        let mut iter = self.sources.iter();
        let first = iter.next()?.cache_digest()?;
        if self.sources.len() == 1 {
            return Some(first);
        }
        let mut acc = PlanCacheIdentity::new(
            "iceberg.chained_deletes",
            ObjectIdentity::immutable("iceberg://chained_deletes", "v1"),
            0..u64::try_from(self.sources.len()).unwrap_or(u64::MAX),
        )
        .with_delete_digest(first);
        for src in iter {
            acc = acc.with_delete_digest(src.cache_digest()?);
        }
        Some(acc.fingerprint_bytes())
    }
}
