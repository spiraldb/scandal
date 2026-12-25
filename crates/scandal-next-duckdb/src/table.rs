//! From the header of a file to the row groups of one table.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal_duckdb_format::catalog::DirectoryCursor;
use scandal_duckdb_format::deser::MetaReadError;
use scandal_duckdb_format::{
    DuckDbCatalog, DuckDbFileHeader, DuckDbTableMeta, MetaBlockPointer, MetadataBlockStore,
};
use scandal_next::plan::{Cell, Input, Inputs, Need, Plan, Span, Step};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexExpect, VortexResult, vortex_bail};
use vortex_session::VortexSession;

use crate::file::File;

/// What every part of a table's plan can use without a read.
pub(crate) struct Table {
    pub meta: DuckDbTableMeta,
    pub session: VortexSession,
    object: u32,
    /// The metadata blocks that were read to get here.
    store: MetadataBlockStore,
    /// Blocks with more than one user. The checksum covers a block, so each is read and checked as a whole.
    shared: FxHashMap<i64, Cell<ByteBuffer>>,
}

/// The plan of one table, named `table` or `schema.table`. The plan has only what is in the
/// file, so a host first checks each of [`wal_paths`](crate::wal_paths) with
/// [`ensure_checkpointed`](crate::ensure_checkpointed).
pub fn open(object: u32, table: &str, session: &VortexSession) -> Cell<Arc<Plan>> {
    let (name, session) = (table.to_owned(), session.clone());
    let header = Span { object, offset: 0, len: DuckDbFileHeader::PREFIX_BYTES as u32 };
    Cell::new(vec![Need::Bytes(header)], move |inputs| {
        let header = DuckDbFileHeader::parse_prefix(inputs.bytes(0))?;
        let store = MetadataBlockStore::with_header(header.clone());
        let roots = [header.active_db.meta_block, header.active_db.free_list];
        let mut roots: Vec<_> = roots.map(|root| MetaBlockPointer::new(root, 0)).into_iter().filter(MetaBlockPointer::is_valid).collect();
        roots.dedup_by_key(|root| root.block_id());
        let need = |id| block(object, &store, id).map(|cell| Need::Value(cell.erase()));
        if inputs.len() == 1 && !roots.is_empty() {
            return Ok(Step::More(roots.iter().map(|root| need(root.block_id())).collect::<VortexResult<_>>()?));
        }
        for (at, root) in roots.iter().enumerate() {
            store.insert(root.block_id(), inputs.value::<ByteBuffer>(at + 1).as_ref().clone().into_bytes());
        }
        let mut arrived = 1 + roots.len();
        let mut catalog = None;
        let mut directory = DirectoryCursor::default();
        directory.defer_deletes = true;
        let read = read(&store, inputs, &mut arrived, |store| {
            let catalog = match &mut catalog {
                Some(catalog) => catalog,
                None => {
                    let mut entries = DuckDbCatalog::entries(header.clone(), store)?;
                    entries.select_table(&name).map_err(MetaReadError::Corrupt)?;
                    catalog.insert(entries)
                }
            };
            directory.populate(catalog, store)?;
            DuckDbCatalog::read_block_registry(&header, store)
        })?;
        let registry = match read {
            Ok(registry) => registry,
            Err(missing) => return Ok(Step::More(vec![need(missing)?])),
        };
        let mut shared = FxHashMap::default();
        for id in registry.metadata.into_iter().chain(registry.shared).filter(|&id| !store.contains(id)) {
            shared.insert(id, block(object, &store, id)?);
        }
        let meta = catalog.vortex_expect("read with the directory").tables.swap_remove(0);
        let weight = store.len() * store.width()? as usize;
        let table = Table { meta, session: session.clone(), object, store, shared };
        Ok(Step::Ready(File::plan(Arc::new(table))?, weight))
    })
}

/// Runs `read` until it misses a block that has not arrived, which is then the error. Blocks arrive in
/// the order in which `read` misses them.
fn read<T>(
    store: &MetadataBlockStore,
    inputs: &Inputs,
    arrived: &mut usize,
    mut read: impl FnMut(&MetadataBlockStore) -> Result<T, MetaReadError>,
) -> VortexResult<Result<T, i64>> {
    loop {
        match read(store) {
            Ok(value) => return Ok(Ok(value)),
            Err(MetaReadError::Corrupt(error)) => return Err(error),
            Err(MetaReadError::NeedBlock(id)) if *arrived == inputs.len() => return Ok(Err(id)),
            Err(MetaReadError::NeedBlock(id)) => {
                store.insert(id, inputs.value::<ByteBuffer>(*arrived).as_ref().clone().into_bytes());
                *arrived += 1;
            }
        }
    }
}

fn span(object: u32, store: &MetadataBlockStore, id: i64) -> VortexResult<Span> {
    Ok(Span { object, offset: store.offset(id)?, len: store.width()? })
}

fn check(store: &MetadataBlockStore, id: i64, raw: &ByteBuffer) -> VortexResult<ByteBuffer> {
    store.verify(id, raw.clone().into_bytes()).map(ByteBuffer::from)
}

/// A block without its checksum.
fn block(object: u32, store: &MetadataBlockStore, id: i64) -> VortexResult<Cell<ByteBuffer>> {
    let Some(header) = store.header().cloned() else { vortex_bail!("a DuckDB block without a header") };
    Ok(Cell::new(vec![Need::Bytes(span(object, store, id)?)], move |inputs| {
        let store = MetadataBlockStore::with_header(header.clone());
        let block = check(&store, id, inputs.bytes(0))?;
        let weight = block.len();
        Ok(Step::Ready(block, weight))
    }))
}

impl Table {
    /// A block for another user. The same cell for everybody if the file says that there are several.
    pub fn shared_block(&self, id: i64) -> VortexResult<Cell<ByteBuffer>> {
        self.shared.get(&id).map_or_else(|| block(self.object, &self.store, id), |cell| Ok(cell.clone()))
    }

    /// A data block that only one leaf of this column uses.
    pub fn block(&self, id: i64) -> VortexResult<Need> {
        self.shared.get(&id).map_or_else(
            || span(self.object, &self.store, id).map(Need::Bytes),
            |cell| Ok(Need::Value(cell.erase())),
        )
    }

    /// The payload of block `id`, which came as input `i`.
    pub fn payload(&self, id: i64, inputs: &Inputs, i: usize) -> VortexResult<ByteBuffer> {
        match &inputs.0[i] {
            Input::Bytes(raw) => check(&self.store, id, raw),
            Input::Value(_) => Ok(inputs.value::<ByteBuffer>(i).as_ref().clone()),
        }
    }

    /// A value parsed from the metadata stream at `start`, with the bytes it keeps.
    pub fn metadata<T: Send + Sync + 'static>(
        self: &Arc<Self>,
        start: MetaBlockPointer,
        parse: impl Fn(&Table, &MetadataBlockStore) -> Result<(T, usize), MetaReadError> + Send + Sync + 'static,
    ) -> VortexResult<Cell<T>> {
        let table = Arc::clone(self);
        let need = |table: &Table, id| table.shared_block(id).map(|cell| Need::Value(cell.erase()));
        let id = start.block_id();
        let first = if self.store.contains(id) { vec![] } else { vec![need(self, id)?] };
        Ok(Cell::new(first, move |inputs| {
            let store = table.store.overlay(&[]);
            Ok(match read(&store, inputs, &mut 0, |store| parse(&table, store))? {
                Ok((value, weight)) => Step::Ready(value, weight),
                Err(missing) => Step::More(vec![need(&table, missing)?]),
            })
        }))
    }
}
