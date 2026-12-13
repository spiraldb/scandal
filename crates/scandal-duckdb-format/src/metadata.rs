//! A metadata block has one physical owner. Deferred operations share
//! parsed segment descriptors, never execution-funded raw fills.
use bytes::Bytes;
use futures::future::BoxFuture;
use scandal::io::{ByteRead, FetchPriority, FormatBatch, ObjectId, ReadTarget};
use scandal::plan::NodeIo;
use std::sync::Arc;
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::catalog::DuckDbTableMeta;
use crate::deser::{MetaReadError, MetadataBlockStore};
use crate::header::{DEFAULT_BLOCK_HEADER_SIZE, DuckDbChecksum, DuckDbFileHeader};

pub(crate) fn metered(io: &NodeIo<'_>) -> bool {
    io.scheduler()
        .budget()
        .is_some_and(|b| b.reserves_host_io())
}

pub(crate) fn host_bytes(handle: &BufferHandle) -> VortexResult<Bytes> {
    let host = handle
        .as_host_opt()
        .ok_or_else(|| vortex_err!("expected DuckDB host buffer"))?;
    Ok(Bytes::from_owner(host.clone()))
}

pub(crate) struct Block {
    pub(crate) id: i64,
    pub(crate) offset: u64,
    len: u32,
}

impl Block {
    pub(crate) fn missing(
        header: &DuckDbFileHeader,
        store: &MetadataBlockStore,
        mut ids: Vec<i64>,
    ) -> VortexResult<Vec<Self>> {
        ids.sort_unstable();
        ids.dedup();
        let len = u32::try_from(header.active_db.block_alloc_size)
            .map_err(|_| vortex_err!("oversized DuckDB block"))?;
        ids.into_iter()
            .filter(|&id| !store.contains(id))
            .map(|id| {
                let offset = header.active_db.block_file_offset(id)?;
                Ok(Self { id, offset, len })
            })
            .collect()
    }

    pub(crate) fn target(&self, object: ObjectId) -> ReadTarget {
        ReadTarget::new(object, ByteRead::range(self.offset, self.len))
    }

    pub(crate) fn verify(&self, raw: Bytes) -> VortexResult<Bytes> {
        vortex_ensure!(
            raw.len() == self.len as usize && raw.len() >= DEFAULT_BLOCK_HEADER_SIZE,
            "unexpected length for DuckDB block {}",
            self.id
        );
        DuckDbChecksum::verify_block(&raw, self.offset)?;
        Ok(raw.slice(DEFAULT_BLOCK_HEADER_SIZE..))
    }

    pub(crate) fn load(
        &self,
        store: &MetadataBlockStore,
        bytes: &Bytes,
        offset: u64,
    ) -> VortexResult<()> {
        let start =
            usize::try_from(offset).map_err(|_| vortex_err!("DuckDB block offset overflow"))?;
        let end = start
            .checked_add(self.len as usize)
            .filter(|&end| end <= bytes.len())
            .ok_or_else(|| vortex_err!("truncated DuckDB image at block {}", self.id))?;
        store.insert(self.id, self.verify(bytes.slice(start..end))?);
        Ok(())
    }

    pub(crate) fn stage<'s>(
        blocks: Vec<Self>,
        object: ObjectId,
        io: &mut NodeIo<'s>,
    ) -> Pending<'s> {
        debug_assert!(!blocks.is_empty());
        let batch = io.submit_fetch(
            blocks.iter().map(|block| block.target(object)),
            FetchPriority::Pioneer,
        );
        Pending { blocks, batch }
    }
}

pub(crate) struct Pending<'s> {
    blocks: Vec<Block>,
    batch: FormatBatch<'s>,
}

impl Pending<'_> {
    pub(crate) async fn finish(self, store: &MetadataBlockStore) -> VortexResult<()> {
        let handles = self.batch.wait().await?;
        debug_assert_eq!(self.blocks.len(), handles.len());
        for (block, handle) in self.blocks.into_iter().zip(handles) {
            store.insert(block.id, block.verify(host_bytes(&handle)?)?);
        }
        Ok(())
    }
}

impl DuckDbTableMeta {
    /// Stage the first missing blocks synchronously. A continuation owns
    /// its private fills until all requested columns have been parsed.
    pub(crate) fn resolve_columns<'a>(
        &'a self,
        base: &Arc<MetadataBlockStore>,
        object: Option<ObjectId>,
        row_group: usize,
        columns: Vec<usize>,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<()>> {
        let store = if metered(io) {
            base.operation()
        } else {
            base.as_ref().clone()
        };
        let stage =
            move |store: &MetadataBlockStore| -> VortexResult<Option<(Vec<Block>, ObjectId)>> {
                loop {
                    let mut ids = Vec::new();
                    for &col in &columns {
                        match self.load_column_segments(store, row_group, col) {
                            Ok(_) => {}
                            Err(MetaReadError::NeedBlock(id)) => ids.push(id),
                            Err(MetaReadError::Corrupt(e)) => return Err(e),
                        }
                    }
                    if ids.is_empty() {
                        return Ok(None);
                    }
                    let object = object.ok_or_else(|| {
                        vortex_err!("missing prefetched DuckDB metadata block {}", ids[0])
                    })?;
                    let header = store
                        .header()
                        .ok_or_else(|| vortex_err!("missing DuckDB header"))?;
                    let blocks = Block::missing(header, store, ids)?;
                    if !blocks.is_empty() {
                        return Ok(Some((blocks, object)));
                    }
                    // A concurrent fill won between parsing and staging.
                }
            };
        let first = stage(&store).map(|next| next.map(|(blocks, id)| Block::stage(blocks, id, io)));
        Box::pin(async move {
            let mut pending = first?;
            while let Some(batch) = pending {
                batch.finish(&store).await?;
                pending = stage(&store)?.map(|(blocks, id)| Block::stage(blocks, id, io));
            }
            Ok(())
        })
    }
}
