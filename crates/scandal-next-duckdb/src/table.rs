//! From the header of a file to the row groups of one table.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal_duckdb_format::deser::MetaReadError;
use scandal_duckdb_format::{DuckDbCatalog, DuckDbFileHeader, DuckDbTableMeta, MetaBlockPointer, MetadataBlockStore};
use scandal_next::plan::{Cell, Input, Inputs, Need, Plan, Span, Step};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::blocks::{Blocks, block, check, corrupt, follow};
use crate::directory::{self, Part};
use crate::file::File;

/// What every part of a table's plan can use without a read.
pub(crate) struct Table {
    pub meta: DuckDbTableMeta,
    pub session: VortexSession,
    pub blocks: Arc<Blocks>,
    /// The metadata blocks that were read to get here.
    store: MetadataBlockStore,
}

/// What is known of a table before its directory has been read.
struct Entry {
    blocks: Arc<Blocks>,
    /// Without its row groups.
    table: Arc<DuckDbTableMeta>,
    /// The blocks of the catalog.
    store: MetadataBlockStore,
    directory: Option<Cell<Part>>,
}

/// The plan of one table, named `table` or `schema.table`. The plan has only what is in the
/// file, so a host first checks each of [`wal_paths`](crate::wal_paths) with
/// [`ensure_checkpointed`](crate::ensure_checkpointed).
pub fn open(object: u32, table: &str, session: &VortexSession) -> Cell<Arc<Plan>> {
    let (name, session) = (table.to_owned(), session.clone());
    let header = Span { object, offset: 0, len: DuckDbFileHeader::PREFIX_BYTES as u32 };
    Cell::new(vec![Need::Bytes(header)], move |inputs| {
        if inputs.len() == 1 {
            let header = DuckDbFileHeader::parse_prefix(inputs.bytes(0))?;
            return Ok(Step::More(vec![Need::Value(entry(object, header, name.clone())?.erase())]));
        }
        // Then come the parts of the directory, each of which has the next one.
        let entry = inputs.value::<Entry>(1);
        let next = match inputs.len() {
            2 => entry.directory.clone(),
            parts => inputs.value::<Part>(parts - 1).next.clone(),
        };
        if let Some(next) = next {
            return Ok(Step::More(vec![Need::Value(next.erase())]));
        }
        let mut meta = entry.table.as_ref().clone();
        for part in 2..inputs.len() {
            let part = inputs.value::<Part>(part);
            entry.store.insert(part.block.0, part.block.1.clone().into_bytes());
            meta.row_groups.extend_from_slice(&part.groups);
        }
        let weight = entry.store.len() * entry.store.width()? as usize;
        let table = Table { meta, session: session.clone(), blocks: Arc::clone(&entry.blocks), store: entry.store.clone() };
        Ok(Step::Ready(File::plan(Arc::new(table))?, weight))
    })
}

/// The catalog has a stream of its own, so all of it is read before it is parsed.
fn entry(object: u32, header: DuckDbFileHeader, name: String) -> VortexResult<Cell<Entry>> {
    let mut known = FxHashMap::default();
    let start = MetaBlockPointer::new(header.active_db.meta_block, 0);
    for root in [start, MetaBlockPointer::new(header.active_db.free_list, 0)].iter().filter(|root| root.is_valid()) {
        known.insert(root.block_id(), block(object, &header, root.block_id())?);
    }
    let first = known.get(&start.block_id()).map(|cell| Need::Value(cell.erase()));
    let blocks = Blocks::read(object, header, known)?;
    Ok(Cell::new([Need::Value(blocks.erase())].into_iter().chain(first).collect(), move |inputs| {
        let blocks = inputs.value::<Blocks>(0);
        let store = blocks.store();
        if let Some(missing) = follow(&store, start, inputs, 1)? {
            return Ok(Step::More(vec![blocks.need(missing)?]));
        }
        let mut catalog = DuckDbCatalog::entries(blocks.header.clone(), &store).map_err(corrupt)?;
        catalog.select_table(&name)?;
        let table = Arc::new(catalog.tables.swap_remove(0));
        let directory = directory::first(Arc::clone(&blocks), Arc::clone(&table))?;
        let weight = store.len() * store.width()? as usize;
        Ok(Step::Ready(Entry { blocks, table, store, directory }, weight))
    }))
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

impl Table {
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
        let need = |table: &Table, id| table.blocks.need(id);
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
