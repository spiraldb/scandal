//! [`ChunkDeletes`]: a file's deletes, seen from one chunk of the file's plan.
//!
//! Deletes from outside a file (an Iceberg deletion vector, say) name file rows, but a format
//! that prunes plans only the chunks that survive, each numbering its rows from 0. Wrapping each
//! kept chunk in a [`Plan::Deleted`] over its slice of the file's deletes keeps pruning and
//! deletes independent, and keeps a lazily fetched delete file lazy: nothing is read until a
//! scan reaches a chunk that survived.

use std::ops::Range;
use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use vortex_error::VortexResult;

use super::{DeleteSource, IoCx, Plan, PreloadedDeletes, RowSet};

/// The deletes of file rows `rows`, numbered from the chunk's first row.
#[derive(Debug)]
pub struct ChunkDeletes {
    file: Arc<dyn DeleteSource>,
    rows: Range<u64>,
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
        let preloaded = match file.preloaded() {
            PreloadedDeletes::Lazy => ChunkPreloaded::Lazy,
            PreloadedDeletes::Excluded(set) => ChunkPreloaded::Excluded(Self::slice(set, &rows)),
            PreloadedDeletes::Included(set) => ChunkPreloaded::Included(Self::slice(set, &rows)),
        };
        Self {
            file,
            rows,
            preloaded,
        }
    }

    /// The rows of `set` within `rows`, numbered from `rows.start`.
    fn slice(set: &RowSet, rows: &Range<u64>) -> RowSet {
        set.intersect(&RowSet::from_range(rows.clone()))
            .shifted_back(rows.start)
    }

    /// Whether the chunk is known to lose no rows, so it needs no wrapping.
    fn deletes_nothing(&self) -> bool {
        match &self.preloaded {
            ChunkPreloaded::Lazy => false,
            ChunkPreloaded::Excluded(deleted) => deleted.is_empty(),
            ChunkPreloaded::Included(kept) => kept.len() == self.rows.end - self.rows.start,
        }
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
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        async move {
            let in_file = surviving.shifted_forward(self.rows.start);
            let deleted = self.file.fetch_deleted(&in_file, io).await?;
            Ok(Self::slice(&deleted, &self.rows))
        }
        .boxed()
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        let file = self.file.cache_digest()?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"scandal.chunk_deletes.v1");
        hasher.update(&file);
        hasher.update(&self.rows.start.to_le_bytes());
        hasher.update(&self.rows.end.to_le_bytes());
        Some(*hasher.finalize().as_bytes())
    }
}

impl Plan {
    /// This plan of the file rows from `first_row` on, less the rows `deletes` (in file row
    /// ordinals) removes from them.
    ///
    /// Zone evidence stays outermost, so an [`Plan::Zoned`] chunk keeps pruning by its zones
    /// before its deletes are read. A chunk whose preloaded deletes miss it is returned as is.
    #[must_use]
    pub fn with_file_deletes(
        self: Arc<Self>,
        deletes: Option<&Arc<dyn DeleteSource>>,
        first_row: u64,
    ) -> Arc<Self> {
        let Some(deletes) = deletes else {
            return self;
        };
        if let Self::Indexed { data, index } = self.as_ref() {
            return Arc::new(Self::Indexed {
                data: Arc::clone(data).with_file_deletes(Some(deletes), first_row),
                index: Arc::clone(index),
            });
        }
        if let Self::Zoned {
            data,
            zones: evidence,
        } = self.as_ref()
        {
            return Arc::new(Self::Zoned {
                data: Arc::clone(data).with_file_deletes(Some(deletes), first_row),
                zones: Arc::clone(evidence),
            });
        }
        let rows = self.row_count();
        if rows == 0 {
            return self;
        }
        let chunk = ChunkDeletes::new(Arc::clone(deletes), first_row..first_row + rows);
        if chunk.deletes_nothing() {
            return self;
        }
        Arc::new(Self::Deleted {
            data: self,
            deletes: Arc::new(chunk),
        })
    }
}
