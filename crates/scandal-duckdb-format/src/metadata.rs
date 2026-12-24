//! A metadata block has one physical owner. Deferred operations share
//! parsed segment descriptors, never execution-funded raw fills.

use std::sync::Arc;

use bytes::Bytes;
use scandal::format::{FetchDecode, ResidentBytes};
use scandal::io::{ByteRead, ObjectId, ReadTarget};
use scandal::plan::IoContext;
use vortex_array::ExecutionCtx;
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::catalog::{DuckDbCatalog, DuckDbColumnSegments, DuckDbTableMeta};
use crate::deser::{MAX_RETAINED_BLOCKS, MetaReadError, MetadataBlockStore};

/// Whether the host budget allows retaining reusable metadata across scans.
pub(crate) fn allows_file_retention(io: &IoContext<'_>) -> bool {
    io.scheduler()
        .budget()
        .is_none_or(|b| b.allows_file_retention())
}

/// Whether retained bytes must be detached from the opening transfer grant so
/// a host-reserving budget releases its reservation as soon as opening finishes.
pub(crate) fn detach_retained(io: &IoContext<'_>) -> bool {
    io.scheduler()
        .budget()
        .is_some_and(|b| b.reserves_host_io() && b.allows_file_retention())
}

pub(crate) fn host_bytes(handle: &BufferHandle) -> VortexResult<Bytes> {
    let host = handle
        .as_host_opt()
        .ok_or_else(|| vortex_err!("expected metadata host buffer"))?;
    Ok(Bytes::from_owner(host.clone()))
}

pub(crate) enum Step<T> {
    Need(Vec<i64>),
    Ready(T),
}

pub(crate) trait Cursor: Send + 'static {
    type Output: Send + 'static;

    fn step(&mut self, store: &MetadataBlockStore) -> VortexResult<Step<Self::Output>>;
}

/// Result of one verify-and-advance compute turn. The async driver commits
/// `verified` block deltas to `MetadataBlockStore` only after `.await?`
/// succeeds, so cancelled compute jobs never mutate shared state.
pub(crate) enum BatchStep<C: Cursor> {
    Done {
        verified: Vec<(i64, Bytes)>,
        store: MetadataBlockStore,
        output: C::Output,
    },
    More {
        verified: Vec<(i64, Bytes)>,
        next: Batch<C>,
    },
}

/// One resumable DuckDB metadata read batch. Verifies delivered blocks and
/// advances the cursor in a single `io.compute` turn.
pub(crate) struct Batch<C> {
    object: ObjectId,
    extent: Option<u64>,
    store: MetadataBlockStore,
    cursor: C,
    ids: Vec<i64>,
    targets: Vec<ReadTarget>,
    probe: bool,
    seed: Option<i64>,
    offsets: Vec<u64>,
}

impl<C: Cursor> Batch<C> {
    pub(crate) fn start(
        object: ObjectId,
        extent: Option<u64>,
        store: MetadataBlockStore,
        cursor: C,
        probe: bool,
    ) -> VortexResult<BatchStep<C>> {
        let batch = Self {
            object,
            extent,
            store,
            cursor,
            ids: Vec::new(),
            targets: Vec::new(),
            probe,
            seed: None,
            offsets: Vec::new(),
        };
        let view = batch.store.clone();
        batch.advance_with(&view, Vec::new())
    }

    pub(crate) fn store(&self) -> &MetadataBlockStore {
        &self.store
    }

    /// Optional lookahead directory `(loaded_blocks, block_width, offsets)` for
    /// `BlockLookahead::offer_directory`.
    pub(crate) fn lookahead(&self) -> Option<(usize, u32, &[u64])> {
        (!self.targets.is_empty() && !self.offsets.is_empty()).then(|| {
            let width = self.store.width().ok()?;
            Some((self.store.len(), width, self.offsets.as_slice()))
        })?
    }

    fn missing(store: &MetadataBlockStore, mut ids: Vec<i64>) -> Vec<i64> {
        ids.sort_unstable();
        ids.dedup();
        ids.retain(|&id| !store.contains(id));
        ids
    }

    fn dependencies(&mut self, store: &MetadataBlockStore) -> VortexResult<Step<C::Output>> {
        loop {
            let ids = match self.cursor.step(store)? {
                Step::Ready(output) => return Ok(Step::Ready(output)),
                Step::Need(ids) => ids,
            };
            let missing = Self::missing(store, ids);
            if !missing.is_empty() {
                return Ok(Step::Need(missing));
            }
        }
    }

    // Read the free-list directory only alongside a real dependency. The
    // normal catalog path never waits for the free list or its continuations.
    fn alternatives(&mut self, store: &MetadataBlockStore) -> Option<Vec<u64>> {
        let header = store.header()?;
        let ids = match DuckDbCatalog::read_registered_metadata_blocks(header, store) {
            Ok(ids) => ids,
            Err(MetaReadError::NeedBlock(id)) => {
                if !store.valid_hint(id) {
                    return None;
                }
                if self.ids.contains(&id) {
                    self.probe = true;
                    return None;
                }
                self.seed = Some(id);
                return store.offset(id).ok().map(|offset| vec![offset]);
            }
            Err(MetaReadError::Corrupt(_)) => return None,
        };
        if !ids.iter().all(|&id| store.valid_hint(id)) {
            return None;
        }
        Self::missing(store, ids)
            .into_iter()
            .map(|id| store.offset(id))
            .collect::<VortexResult<_>>()
            .ok()
    }

    fn advance_with(
        mut self,
        view: &MetadataBlockStore,
        mut verified: Vec<(i64, Bytes)>,
    ) -> VortexResult<BatchStep<C>> {
        loop {
            self.ids = match self.dependencies(view)? {
                Step::Ready(output) => {
                    return Ok(BatchStep::Done {
                        verified,
                        store: self.store,
                        output,
                    });
                }
                Step::Need(ids) => ids,
            };
            let Some(image) = view.image() else {
                break;
            };
            for &id in &self.ids {
                view.load_image(id, image)?;
                // Image blocks stay accessible through `self.store`'s retained image.
                let _ = &mut verified;
            }
        }
        let width = view.width()?;
        self.targets.clear();
        for &id in &self.ids {
            self.targets.push(ReadTarget::new(
                self.object,
                ByteRead::range(view.offset(id)?, width),
            ));
        }
        if std::mem::take(&mut self.probe) {
            self.offsets = self.alternatives(view).unwrap_or_default();
        }
        Ok(BatchStep::More {
            verified,
            next: self,
        })
    }
}

impl<C: Cursor> FetchDecode for Batch<C> {
    type Output = BatchStep<C>;

    fn targets(&self) -> &[ReadTarget] {
        &self.targets
    }

    fn extent(&self) -> Option<(ObjectId, u64)> {
        Some((self.object, self.extent?))
    }

    fn decode(
        mut self,
        buffers: Vec<BufferHandle>,
        resident: &ResidentBytes<'_>,
        _: &mut ExecutionCtx,
    ) -> VortexResult<BatchStep<C>> {
        vortex_ensure!(buffers.len() == self.ids.len(), "incomplete metadata read");
        let mut verified = Vec::with_capacity(self.ids.len() + 1);
        for (id, handle) in self.ids.drain(..).zip(buffers) {
            verified.push((id, self.store.verify(id, host_bytes(&handle)?)?));
        }
        if let Some(id) = self.seed.take()
            && let Some(&offset) = self.offsets.first()
            && let Some(buffer) = resident.get(ReadTarget::new(
                self.object,
                ByteRead::range(offset, self.store.width()?),
            ))
            && let Ok(payload) = host_bytes(&buffer).and_then(|bytes| self.store.verify(id, bytes))
        {
            verified.push((id, payload));
            self.probe = true;
        }
        self.offsets.clear();
        self.targets.clear();
        // Advance immediately in the same compute turn against a private overlay
        // so the shared `MetadataBlockStore` is never mutated before acceptance.
        let view = self.store.overlay(&verified);
        self.advance_with(&view, verified)
    }
}

pub(crate) fn commit_verified(
    store: &MetadataBlockStore,
    verified: Vec<(i64, Bytes)>,
    detach: bool,
) {
    for (id, payload) in verified {
        store.insert_retained(id, payload, detach);
    }
}

struct ColumnCursor {
    table: Arc<DuckDbTableMeta>,
    row_group: usize,
    columns: Arc<[usize]>,
    parsed: Vec<(usize, Arc<DuckDbColumnSegments>)>,
}

impl Cursor for ColumnCursor {
    type Output = Vec<(usize, Arc<DuckDbColumnSegments>)>;

    fn step(&mut self, store: &MetadataBlockStore) -> VortexResult<Step<Self::Output>> {
        let mut ids = Vec::new();
        for &col in self.columns.iter() {
            if self.parsed.iter().any(|(done, _)| *done == col) {
                continue;
            }
            match self.table.parse_column_segments(store, self.row_group, col) {
                Ok(Some(segments)) => self.parsed.push((col, segments)),
                Ok(None) => {}
                Err(MetaReadError::NeedBlock(id)) => ids.push(id),
                Err(MetaReadError::Corrupt(e)) => return Err(e),
            }
        }
        if ids.is_empty() {
            Ok(Step::Ready(std::mem::take(&mut self.parsed)))
        } else {
            Ok(Step::Need(ids))
        }
    }
}

impl DuckDbTableMeta {
    /// A continuation owns its private fills until all requested columns
    /// have been parsed, including continuations across metadata blocks.
    pub(crate) async fn resolve_columns(
        self: &Arc<Self>,
        base: &Arc<MetadataBlockStore>,
        object: ObjectId,
        row_group: usize,
        columns: Arc<[usize]>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<()> {
        if columns.is_empty() {
            return Ok(());
        }
        let allows_retention = allows_file_retention(io);
        let use_shared = allows_retention && base.reusable() && base.len() < MAX_RETAINED_BLOCKS;
        let detach = use_shared && detach_retained(io);
        let store = if use_shared {
            base.as_ref().clone()
        } else {
            base.operation()
        };
        let extent = io.scheduler().object_len(object);
        let cursor = ColumnCursor {
            table: Arc::clone(self),
            row_group,
            columns,
            parsed: Vec::new(),
        };
        let mut step = io
            .compute(move |_| Batch::start(object, extent, store, cursor, false))
            .await?;
        loop {
            match step {
                BatchStep::Done {
                    verified,
                    store,
                    output,
                } => {
                    commit_verified(&store, verified, detach);
                    self.publish_column_segments(row_group, output);
                    return Ok(());
                }
                BatchStep::More { verified, next } => {
                    commit_verified(next.store(), verified, detach);
                    step = io.fetch_decode(next).await?;
                }
            }
        }
    }
}
