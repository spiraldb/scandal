//! A shared block keeps its identity even when a metadata continuation discovers it.
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::catalog::BlockRegistry;
use crate::deser::{MetaReadError, MetaResult};
use crate::{DuckDbFileHeader, MetadataBlockStore};
use scandal::plan::{Buffer, Cell, Plan, Span, Step};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

pub(crate) struct Blocks {
    object: u32,
    store: MetadataBlockStore,
    shared: BTreeMap<i64, Cell<ByteBuffer>>,
}

impl Blocks {
    pub fn new(
        object: u32,
        header: DuckDbFileHeader,
        registry: BlockRegistry,
    ) -> VortexResult<Self> {
        let mut blocks = Self {
            object,
            store: MetadataBlockStore::with_header(header),
            shared: BTreeMap::default(),
        };
        for id in registry.metadata.into_iter().chain(registry.shared) {
            let cell = blocks.shared_block(id)?;
            blocks.shared.insert(id, cell);
        }
        Ok(blocks)
    }

    /// One block can serve columns in different groups. Only a dependency asks for it.
    pub fn holding(&self, plan: Plan) -> Plan {
        self.shared
            .values()
            .fold(plan, |plan, block| plan.holding(block))
    }

    pub fn weight(&self) -> usize {
        self.shared.len() * 256
    }

    pub fn shared_block(&self, id: i64) -> VortexResult<Cell<ByteBuffer>> {
        if let Some(cell) = self.shared.get(&id) {
            return Ok(cell.clone());
        }
        Self::verified(self.object, &self.store, id)
    }

    pub fn verified(
        object: u32,
        store: &MetadataBlockStore,
        id: i64,
    ) -> VortexResult<Cell<ByteBuffer>> {
        let span = span(object, store, id)?;
        Ok(Cell::keyed_range(
            span,
            (id, span.offset, span.len),
            |bytes, &(id, offset, len)| {
                let block = ByteBuffer::from(MetadataBlockStore::verify_at(
                    id,
                    offset,
                    len,
                    bytes.clone().into_bytes(),
                )?);
                let weight = block.len();
                Ok(Step::Ready(block, weight))
            },
        ))
    }
}

pub(crate) fn span(object: u32, store: &MetadataBlockStore, id: i64) -> VortexResult<Span> {
    Ok(Span {
        object,
        offset: store.offset(id)?,
        len: store.width()?,
    })
}

/// Reconstruct the mapping from inputs to block numbers by following the stream's pointers.
/// The store and any cursor belong to this invocation alone.
pub(crate) fn read<'a, T>(
    store: &MetadataBlockStore,
    inputs: &mut impl Iterator<Item = Buffer<Arc<ByteBuffer>, &'a ByteBuffer>>,
    mut parse: impl FnMut() -> MetaResult<T>,
) -> MetaResult<T> {
    loop {
        let id = match parse() {
            Err(MetaReadError::NeedBlock(id)) => id,
            result => return result,
        };
        let bytes = match inputs.next() {
            Some(Buffer::Shared(block)) => block.as_ref().clone().into_bytes(),
            Some(Buffer::Read(raw)) => store.verify(id, raw.clone().into_bytes())?,
            None => return Err(MetaReadError::NeedBlock(id)),
        };
        store.insert(id, bytes);
    }
}
