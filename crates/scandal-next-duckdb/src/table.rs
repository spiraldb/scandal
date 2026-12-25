//! From the header of a file to the row groups of one table.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal_duckdb_format::deser::MetaReadError;
use scandal_duckdb_format::{DuckDbCatalog, DuckDbFileHeader, DuckDbRowGroupMeta, DuckDbTableMeta, MetaBlockPointer, MetadataBlockStore};
use scandal_next::plan::{Cell, Handles, Plan, Span, Step};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::blocks::{Blocks, block, check, corrupt, follow};
use crate::directory::{self, Part};
use crate::file;

/// What every part of a table's plan can use without a read.
pub(crate) struct Table {
    pub meta: DuckDbTableMeta,
    pub session: VortexSession,
    pub blocks: Arc<Blocks>,
    /// The metadata blocks that were read to get here, and what holds them.
    store: MetadataBlockStore,
    _catalog: Arc<Arc<Entry>>,
    parts: Vec<Arc<Part>>,
}

/// What is known of a table before its directory has been read.
struct Entry {
    blocks: Arc<Blocks>,
    /// Without its row groups.
    table: Arc<DuckDbTableMeta>,
    /// The blocks of the catalog, and what holds them.
    store: MetadataBlockStore,
    _held: Vec<Arc<ByteBuffer>>,
    directory: Option<Cell<Part>>,
}

/// The plan of one table, named `table` or `schema.table`. The plan has only what is in the
/// file, so a host first checks each of [`wal_paths`](crate::wal_paths) with
/// [`ensure_checkpointed`](crate::ensure_checkpointed).
pub fn open(object: u32, table: &str, session: &VortexSession) -> Cell<Arc<Plan>> {
    let (name, session) = (table.to_owned(), session.clone());
    let header = Span { object, offset: 0, len: DuckDbFileHeader::PREFIX_BYTES as u32 };
    let catalog = Cell::read((header, None::<Cell<Entry>>), move |(bytes, catalog)| {
        let Some(catalog) = catalog else {
            let header = DuckDbFileHeader::parse_prefix(bytes)?;
            return Ok(Step::More(entry(object, header, name.clone())?));
        };
        Ok(Step::Ready(catalog, 0))
    });
    Cell::read((catalog, Vec::<Cell<Part>>::new()), move |(catalog, parts)| {
        let entry = catalog.as_ref();
        let next = parts.clone().next_back().map_or_else(|| entry.directory.clone(), |part| part.next.clone());
        if let Some(next) = next {
            return Ok(Step::More(vec![next]));
        }
        let mut meta = entry.table.as_ref().clone();
        let parts: Vec<_> = parts.collect();
        for part in &parts {
            entry.store.insert(part.block.0, part.block.1.as_ref().clone().into_bytes());
            meta.row_groups.extend_from_slice(&part.groups);
        }
        let weight = meta.row_groups.len() * size_of::<DuckDbRowGroupMeta>();
        let (blocks, store) = (Arc::clone(&entry.blocks), entry.store.clone());
        let table = Table { meta, session: session.clone(), blocks, store, _catalog: catalog, parts };
        Ok(Step::Ready(file::plan(Arc::new(table))?, weight))
    })
}

/// The catalog has a stream of its own, so all of it is read before it is parsed.
fn entry(object: u32, header: DuckDbFileHeader, name: String) -> VortexResult<Cell<Entry>> {
    let mut known = FxHashMap::default();
    let start = MetaBlockPointer::new(header.active_db.meta_block, 0);
    for root in [start, MetaBlockPointer::new(header.active_db.free_list, 0)].iter().filter(|root| root.is_valid()) {
        known.insert(root.block_id(), block(object, &header, root.block_id())?);
    }
    let first = known.get(&start.block_id()).cloned().into_iter().collect::<Vec<_>>();
    let blocks = Blocks::read(object, header, known)?;
    Ok(Cell::read((blocks, first), move |(blocks, inputs)| {
        let store = blocks.store();
        if let Some(missing) = follow(&store, start, inputs.clone())? {
            return Ok(Step::More(vec![blocks.shared_block(missing)?]));
        }
        let mut catalog = DuckDbCatalog::entries(blocks.header.clone(), &store).map_err(corrupt)?;
        catalog.select_table(&name)?;
        let table = Arc::new(catalog.tables.swap_remove(0));
        let directory = directory::first(Arc::clone(&blocks), Arc::clone(&table))?;
        let held = inputs.collect();
        Ok(Step::Ready(Entry { blocks, table, store, _held: held, directory }, size_of::<Entry>()))
    }))
}

/// Runs `read` until it misses a block that has not arrived, which is then the error. Blocks arrive in
/// the order in which `read` misses them.
fn read<T>(
    store: &MetadataBlockStore,
    mut inputs: Handles<'_, Cell<ByteBuffer>>,
    mut read: impl FnMut(&MetadataBlockStore) -> Result<T, MetaReadError>,
) -> VortexResult<Result<T, i64>> {
    loop {
        match read(store) {
            Ok(value) => return Ok(Ok(value)),
            Err(MetaReadError::Corrupt(error)) => return Err(error),
            Err(MetaReadError::NeedBlock(id)) => {
                let Some(block) = inputs.next() else { return Ok(Err(id)) };
                store.insert(id, block.as_ref().clone().into_bytes());
            }
        }
    }
}

impl Table {
    pub fn statistics(&self, column: usize) -> Option<&scandal_duckdb_format::DuckDbStats> {
        self.parts.iter().find_map(|part| part.stats.get(column))?.as_ref()
    }

    /// The payload of a block that nobody has checked yet.
    pub fn check(&self, id: i64, raw: &ByteBuffer) -> VortexResult<ByteBuffer> { check(&self.store, id, raw) }

    /// A value parsed from the metadata stream at `start`, with the bytes it keeps.
    pub fn metadata<T: Send + Sync + 'static>(
        self: &Arc<Self>,
        start: MetaBlockPointer,
        parse: impl Fn(&Table, &MetadataBlockStore) -> Result<(T, usize), MetaReadError> + Send + Sync + 'static,
    ) -> VortexResult<Cell<T>> {
        let table = Arc::clone(self);
        let need = |table: &Table, id| table.blocks.shared_block(id);
        let id = start.block_id();
        let first = if self.store.contains(id) { vec![] } else { vec![need(self, id)?] };
        Ok(Cell::read(first, move |inputs| {
            let store = table.store.overlay(&[]);
            Ok(match read(&store, inputs, |store| parse(&table, store))? {
                Ok((value, weight)) => Step::Ready(value, weight),
                Err(missing) => Step::More(vec![need(&table, missing)?]),
            })
        }))
    }
}
