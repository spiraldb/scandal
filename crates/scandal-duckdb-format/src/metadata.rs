//! A metadata block has one physical owner. Deferred operations share
//! parsed segment descriptors, never execution-funded raw fills.
use bytes::Bytes;
use scandal::io::{ByteRead, FetchPriority, ObjectId, ReadTarget};
use scandal::plan::IoContext;
use std::sync::Arc;
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::catalog::DuckDbTableMeta;
use crate::deser::{MetaReadError, MetadataBlockStore};
use crate::header::{DEFAULT_BLOCK_HEADER_SIZE, DuckDbChecksum, DuckDbFileHeader};

pub(crate) fn metered(io: &IoContext<'_>) -> bool {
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
    pub(crate) fn new(header: &DuckDbFileHeader, id: i64) -> VortexResult<Self> {
        let len = u32::try_from(header.active_db.block_alloc_size)
            .map_err(|_| vortex_err!("oversized DuckDB block"))?;
        let offset = header.active_db.block_file_offset(id)?;
        Ok(Self { id, offset, len })
    }

    pub(crate) fn missing(
        header: &DuckDbFileHeader,
        store: &MetadataBlockStore,
        mut ids: Vec<i64>,
    ) -> VortexResult<Vec<Self>> {
        ids.sort_unstable();
        ids.dedup();
        ids.into_iter()
            .filter(|&id| !store.contains(id))
            .map(|id| Self::new(header, id))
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

    pub(crate) fn load(&self, store: &MetadataBlockStore, bytes: &Bytes) -> VortexResult<()> {
        let start = usize::try_from(self.offset)
            .map_err(|_| vortex_err!("DuckDB block offset overflow"))?;
        let end = start
            .checked_add(self.len as usize)
            .filter(|&end| end <= bytes.len())
            .ok_or_else(|| vortex_err!("truncated DuckDB image at block {}", self.id))?;
        store.insert(self.id, self.verify(bytes.slice(start..end))?);
        Ok(())
    }

    /// Keep the batch in the format future. Only complete, verified
    /// payloads can become visible to another operation on this store.
    pub(crate) async fn fetch(
        blocks: Vec<Self>,
        object: ObjectId,
        store: &MetadataBlockStore,
        io: &mut IoContext<'_>,
    ) -> VortexResult<()> {
        debug_assert!(!blocks.is_empty());
        let batch = io.submit_fetch(
            blocks.iter().map(|block| block.target(object)),
            FetchPriority::Pioneer,
        );
        let handles = batch.wait().await?;
        let verified = io
            .compute(move |_| {
                debug_assert_eq!(blocks.len(), handles.len());
                blocks
                    .into_iter()
                    .zip(handles)
                    .map(|(block, handle)| Ok((block.id, block.verify(host_bytes(&handle)?)?)))
                    .collect::<VortexResult<Vec<_>>>()
            })
            .await?;
        for (id, payload) in verified {
            store.insert(id, payload);
        }
        Ok(())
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
        let store = if metered(io) {
            base.operation()
        } else {
            base.as_ref().clone()
        };
        loop {
            let table = Arc::clone(self);
            let inputs = store.clone();
            let requested = Arc::clone(&columns);
            let blocks = io
                .compute(move |_| table.parse_columns(&inputs, row_group, &requested))
                .await?;
            if blocks.is_empty() {
                return Ok(());
            }
            Block::fetch(blocks, object, &store, io).await?;
        }
    }

    fn parse_columns(
        &self,
        store: &MetadataBlockStore,
        row_group: usize,
        columns: &[usize],
    ) -> VortexResult<Vec<Block>> {
        loop {
            let mut ids = Vec::new();
            for &col in columns {
                match self.load_column_segments(store, row_group, col) {
                    Ok(_) => {}
                    Err(MetaReadError::NeedBlock(id)) => ids.push(id),
                    Err(MetaReadError::Corrupt(e)) => return Err(e),
                }
            }
            if ids.is_empty() {
                return Ok(Vec::new());
            }
            let header = store
                .header()
                .ok_or_else(|| vortex_err!("missing DuckDB header"))?;
            let blocks = Block::missing(header, store, ids)?;
            if !blocks.is_empty() {
                return Ok(blocks);
            }
            // A concurrent fill won between parsing and staging.
        }
    }
}
