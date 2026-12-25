//! The metadata blocks of a file.

use rustc_hash::FxHashMap;
use scandal_duckdb_format::{DuckDbCatalog, DuckDbFileHeader, MetaBlockPointer, MetadataBlockStore};
use scandal_next::plan::{Buffer, Cell, Handles, Span, Step};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

/// What the free list says about the blocks, with one cell for each that has several users.
pub(crate) struct Blocks {
    pub header: DuckDbFileHeader,
    object: u32,
    /// Blocks of metadata, in the order of the file.
    metadata: Vec<i64>,
    /// The checksum covers a block, so each is read and checked as a whole.
    shared: FxHashMap<i64, Cell<ByteBuffer>>,
}

impl Blocks {
    /// `known` are cells of blocks that exist already.
    pub fn read(object: u32, header: DuckDbFileHeader, known: FxHashMap<i64, Cell<ByteBuffer>>) -> VortexResult<Cell<Self>> {
        let start = MetaBlockPointer::new(header.active_db.free_list, 0);
        let first = if start.is_valid() { vec![known[&start.block_id()].clone()] } else { vec![] };
        Ok(Cell::read(first, move |inputs| {
            let blocks = Self { header: header.clone(), object, metadata: vec![], shared: known.clone() };
            let store = blocks.store();
            if let Some(missing) = follow(&store, start, inputs)? {
                return Ok(Step::More(vec![blocks.shared_block(missing)?]));
            }
            let registry = DuckDbCatalog::read_block_registry(&header, &store).map_err(corrupt)?;
            let mut blocks = blocks;
            for &id in registry.metadata.iter().chain(&registry.shared) {
                if !blocks.shared.contains_key(&id) {
                    let cell = blocks.shared_block(id)?;
                    blocks.shared.insert(id, cell);
                }
            }
            blocks.metadata = registry.metadata;
            blocks.metadata.sort_unstable();
            let weight = blocks.shared.len() * 256;
            Ok(Step::Ready(blocks, weight))
        }))
    }

    pub fn store(&self) -> MetadataBlockStore { MetadataBlockStore::with_header(self.header.clone()) }

    /// A block for another user. The same cell for everybody if the file says that there are several.
    pub fn shared_block(&self, id: i64) -> VortexResult<Cell<ByteBuffer>> {
        self.shared.get(&id).map_or_else(|| block(self.object, &self.header, id), |cell| Ok(cell.clone()))
    }

    /// The bytes of a block, unless it has several users.
    pub fn block(&self, id: i64) -> VortexResult<Buffer<Cell<ByteBuffer>>> {
        self.shared.get(&id).map_or_else(
            || span(self.object, &self.header, id).map(Buffer::Read),
            |cell| Ok(Buffer::Shared(cell.clone())),
        )
    }

    /// Blocks of metadata after `id`. A stream mostly fills one after the other.
    pub fn after(&self, id: i64) -> impl Iterator<Item = i64> + '_ {
        self.metadata[self.metadata.partition_point(|&other| other <= id)..].iter().copied()
    }
}

/// Adds the inputs to a store, as far as the stream from `start` goes. Each sub-block names
/// the next one, so this parses nothing. Returns the first block that is not there.
pub(crate) fn follow(store: &MetadataBlockStore, start: MetaBlockPointer, mut inputs: Handles<'_, Cell<ByteBuffer>>) -> VortexResult<Option<i64>> {
    loop {
        let mut missing = vec![];
        store.collect_chain_missing(start, &mut missing)?;
        let Some(&id) = missing.first() else { return Ok(None) };
        let Some(block) = inputs.next() else { return Ok(Some(id)) };
        store.insert(id, block.as_ref().clone().into_bytes());
    }
}

/// For streams that are there as a whole.
pub(crate) fn corrupt(error: scandal_duckdb_format::deser::MetaReadError) -> vortex_error::VortexError {
    use scandal_duckdb_format::deser::MetaReadError::*;
    match error {
        Corrupt(error) => error,
        NeedBlock(id) => vortex_error::vortex_err!("DuckDB metadata block {id} is not where its stream says"),
    }
}

fn span(object: u32, header: &DuckDbFileHeader, id: i64) -> VortexResult<Span> {
    let store = MetadataBlockStore::with_header(header.clone());
    Ok(Span { object, offset: store.offset(id)?, len: store.width()? })
}

/// A block without its checksum.
pub(crate) fn block(object: u32, header: &DuckDbFileHeader, id: i64) -> VortexResult<Cell<ByteBuffer>> {
    let store = MetadataBlockStore::with_header(header.clone());
    Ok(Cell::read(span(object, header, id)?, move |bytes| {
        let block = check(&store, id, bytes)?;
        let weight = block.len();
        Ok(Step::Ready(block, weight))
    }))
}

pub(crate) fn check(store: &MetadataBlockStore, id: i64, raw: &ByteBuffer) -> VortexResult<ByteBuffer> {
    store.verify(id, raw.clone().into_bytes()).map(ByteBuffer::from)
}
