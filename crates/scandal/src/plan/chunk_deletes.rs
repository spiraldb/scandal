//! [`ChunkDeletes`]: a file's deletes, seen from one chunk of the file's plan.
//!
//! Deletes from outside a file (an Iceberg deletion vector, say) name file rows, but a format
//! that prunes plans only the chunks that survive, each numbering its rows from 0. Wrapping each
//! kept chunk in a [`Plan::Deleted`] over its slice of the file's deletes keeps pruning and
//! deletes independent, and keeps a lazily fetched delete file lazy: nothing is read until a
//! scan reaches a chunk that survived.

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_error::{VortexResult, vortex_err};

use super::{DeleteSource, IoContext, Plan, PreloadedDeletes, RowSet, RowSpan};

/// The deletes of file rows `rows`, numbered from the chunk's first row.
#[derive(Debug)]
pub struct ChunkDeletes {
    file: Arc<dyn DeleteSource>,
    span: RowSpan,
    preloaded: ChunkPreloaded,
}

/// A preloaded file's deletes, already sliced to the chunk.
#[derive(Debug)]
enum ChunkPreloaded {
    Lazy,
    Excluded(RowSet),
    Included(RowSet),
}

impl ChunkDeletes {
    /// The deletes `file` makes among file rows `rows`.
    #[must_use]
    pub fn new(file: Arc<dyn DeleteSource>, rows: Range<u64>) -> Self {
        let span = RowSpan::new(rows);
        let preloaded = match file.preloaded() {
            PreloadedDeletes::Lazy => ChunkPreloaded::Lazy,
            PreloadedDeletes::Excluded(set) => {
                ChunkPreloaded::Excluded(span.selection_to_local(set))
            }
            PreloadedDeletes::Included(set) => {
                ChunkPreloaded::Included(span.selection_to_local(set))
            }
        };
        Self {
            file,
            span,
            preloaded,
        }
    }

    /// Whether the chunk is known to lose no rows, so it needs no wrapping.
    fn deletes_nothing(&self) -> bool {
        match &self.preloaded {
            ChunkPreloaded::Lazy => false,
            ChunkPreloaded::Excluded(deleted) => deleted.is_empty(),
            ChunkPreloaded::Included(kept) => kept.len() == self.span.row_count(),
        }
    }
}

impl RowSpan {
    /// A chunk and a split window have identical physical coordinates.
    /// The parent owns the read and only sees positions within this span.
    pub(crate) fn fetch_deleted<'a>(
        self,
        source: &'a dyn DeleteSource,
        surviving: &RowSet,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        let surviving = surviving.clone();
        Box::pin(async move {
            let parent = io
                .compute(move |_| Ok(self.selection_to_parent(&surviving)))
                .await?;
            if parent.is_empty() {
                return Ok(RowSet::empty());
            }
            let deleted = source.fetch_deleted(&parent, io).await?;
            io.compute(move |_| Ok(self.selection_to_local(&deleted)))
                .await
        })
    }
}

impl DeleteSource for ChunkDeletes {
    fn preloaded(&self) -> PreloadedDeletes<'_> {
        match &self.preloaded {
            ChunkPreloaded::Lazy => PreloadedDeletes::Lazy,
            ChunkPreloaded::Excluded(set) => PreloadedDeletes::Excluded(set),
            ChunkPreloaded::Included(set) => PreloadedDeletes::Included(set),
        }
    }

    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        self.span.fetch_deleted(self.file.as_ref(), surviving, io)
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        let file = self.file.cache_digest()?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"scandal.chunk_deletes.v1");
        hasher.update(&file);
        hasher.update(&self.span.parent_row_range().start.to_le_bytes());
        hasher.update(&self.span.parent_row_range().end.to_le_bytes());
        Some(*hasher.finalize().as_bytes())
    }
}

impl Plan {
    /// This plan of the file rows from `first_row` on, less the rows `deletes` (in file row
    /// ordinals) removes from them.
    ///
    /// Zone evidence stays outermost, so an [`Plan::Zoned`] chunk keeps pruning by its zones
    /// before its deletes are read. A chunk whose preloaded deletes miss it is returned as is.
    /// File deletes require an exact chunk extent that fits in file coordinates.
    pub fn with_file_deletes(
        self: Arc<Self>,
        deletes: Option<&Arc<dyn DeleteSource>>,
        first_row: u64,
    ) -> VortexResult<Arc<Self>> {
        let Some(deletes) = deletes else {
            return Ok(self);
        };
        if let Self::Indexed { data, index } = self.as_ref() {
            let child = Arc::clone(data).with_file_deletes(Some(deletes), first_row)?;
            return Ok(index.with_visibility(data, child));
        }
        if let Self::Zoned {
            data,
            zones: evidence,
        } = self.as_ref()
        {
            let child = Arc::clone(data).with_file_deletes(Some(deletes), first_row)?;
            return Ok(match evidence.partition(data) {
                Some(source) => Arc::new(Self::zoned(child, source.clone())),
                None => child,
            });
        }
        let rows = self.require_exact_physical_rows("file deletes")?;
        if rows == 0 {
            return Ok(self);
        }
        let end = first_row
            .checked_add(rows)
            .ok_or_else(|| vortex_err!("file delete range overflows at {first_row} + {rows}"))?;
        let chunk = ChunkDeletes::new(Arc::clone(deletes), first_row..end);
        if chunk.deletes_nothing() {
            return Ok(self);
        }
        Ok(Arc::new(Self::Deleted {
            data: self,
            deletes: Arc::new(chunk),
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::future::BoxFuture;
    use vortex_array::dtype::DType;
    use vortex_array::scalar::Scalar;
    use vortex_error::VortexResult;

    use crate::format::ExpansionRequest;
    use crate::plan::{ConstantLeaf, DeleteSource, IoContext, LazyNode, Plan, RowSet};
    use crate::split::ResolvedDeleteSource;

    #[derive(Debug)]
    struct DeferredChunk(u64);

    impl LazyNode for DeferredChunk {
        fn row_domain(&self) -> crate::RowDomain {
            crate::RowDomain::Estimated(self.0)
        }

        fn dtype(&self) -> &DType {
            &DType::Null
        }

        fn expand<'a>(
            &'a self,
            _: &'a ExpansionRequest,
            _: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
            unreachable!("binding file deletes cannot expand a chunk")
        }
    }

    #[test]
    fn file_deletes_reject_estimated_and_overflowing_chunk_extents() -> VortexResult<()> {
        let deletes: Arc<dyn DeleteSource> = Arc::new(ResolvedDeleteSource::new(
            RowSet::from_indices(vec![5]).unwrap(),
        ));
        for estimate in [0, 3] {
            let chunk = Arc::new(Plan::Lazy(Arc::new(DeferredChunk(estimate))));
            assert!(
                Arc::clone(&chunk)
                    .with_file_deletes(Some(&deletes), 4)
                    .is_err()
            );
            assert!(Arc::ptr_eq(
                &chunk,
                &Arc::clone(&chunk).with_file_deletes(None, 4)?
            ));
        }
        let chunk = ConstantLeaf::new(Scalar::from(0_i64), 2).into_plan();
        assert!(
            chunk
                .with_file_deletes(Some(&deletes), u64::MAX - 1)
                .is_err()
        );
        Ok(())
    }
}
