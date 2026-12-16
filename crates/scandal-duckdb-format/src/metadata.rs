//! A metadata block has one physical owner. Deferred operations share
//! parsed segment descriptors, never execution-funded raw fills.
use bytes::Bytes;
use scandal::io::{ByteRead, FetchPriority, ObjectId, ReadTarget};
use scandal::plan::IoCx;
use std::sync::Arc;
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::catalog::DuckDbTableMeta;
use crate::deser::{MetaReadError, MetadataBlockStore};
use crate::header::{DEFAULT_BLOCK_HEADER_SIZE, DuckDbChecksum, DuckDbFileHeader};

pub(crate) fn metered(io: &IoCx<'_>) -> bool {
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

    /// Keep the batch in the format future. Only complete, verified
    /// payloads can become visible to another operation on this store.
    /// Failed speculative reads and checksums decline the registry.
    /// The ordinary walk retries only required blocks, propagating errors.
    pub(crate) async fn fetch(
        blocks: Vec<Self>,
        object: ObjectId,
        store: &MetadataBlockStore,
        io: &mut IoCx<'_>,
        optional: bool,
    ) -> VortexResult<bool> {
        debug_assert!(!blocks.is_empty());
        let batch = io.submit_fetch(
            blocks.iter().map(|block| block.target(object)),
            FetchPriority::Pioneer,
        );
        let handles = match batch.wait().await {
            Ok(handles) => handles,
            Err(_) if optional => return Ok(false),
            Err(error) => return Err(error),
        };
        let verified = io
            .compute(move |_| {
                debug_assert_eq!(blocks.len(), handles.len());
                let mut payloads = Vec::with_capacity(blocks.len());
                for (block, handle) in blocks.into_iter().zip(handles) {
                    let raw = host_bytes(&handle)?;
                    vortex_ensure!(
                        raw.len() == block.len as usize,
                        "short DuckDB metadata read"
                    );
                    match block.verify(raw) {
                        Ok(payload) => payloads.push((block.id, payload)),
                        Err(_) if optional => return Ok(None),
                        Err(e) => return Err(e),
                    }
                }
                Ok(Some(payloads))
            })
            .await?;
        let Some(verified) = verified else {
            return Ok(false);
        };
        for (id, payload) in verified {
            store.insert(id, payload);
        }
        Ok(true)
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
        io: &mut IoCx<'_>,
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
            Block::fetch(blocks, object, &store, io, false).await?;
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
