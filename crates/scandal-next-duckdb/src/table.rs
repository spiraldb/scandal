//! From the header of a file to the row groups of one table.
use std::sync::Arc;

use crate::catalog::{BlockRegistry, DirectoryCursor};
use crate::deser::{MetaReadError, MetaResult};
use crate::{
    DuckDbCatalog, DuckDbFileHeader, DuckDbRowGroupMeta, DuckDbStats, DuckDbTableMeta,
    MetaBlockPointer, MetadataBlockStore,
};
use scandal_next::plan::{Buffer, Cell, Plan, Span, Step};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::blocks::{Blocks, read, span};
use crate::file;
use vortex_buffer::ByteBuffer;

pub(crate) struct Table {
    pub meta: DuckDbTableMeta,
    pub session: VortexSession,
    pub blocks: Blocks,
    store: MetadataBlockStore,
    stats: Vec<Option<DuckDbStats>>,
}

/// Shared by every table of a revision. Object numbers and sessions belong to the bind.
struct Catalog {
    entries: DuckDbCatalog,
    registry: BlockRegistry,
    store: MetadataBlockStore,
}

/// The plan of one table, named `table` or `schema.table`. The plan has only what is in the
/// file, so a host first checks each of [`wal_paths`](crate::wal_paths) with
/// [`ensure_checkpointed`](crate::ensure_checkpointed).
#[expect(
    clippy::cast_possible_truncation,
    reason = "The fixed file prefix is smaller than a block."
)]
pub fn open(object: u32, table: &str, session: &VortexSession) -> Cell<Arc<Plan>> {
    let (name, session) = (table.to_owned(), session.clone());
    let prefix = Span {
        object,
        offset: 0,
        len: DuckDbFileHeader::PREFIX_BYTES as u32,
    };
    let catalog = Cell::read((prefix, Vec::<Span>::new()), move |(bytes, inputs)| {
        let header = DuckDbFileHeader::parse_prefix(bytes)?;
        let store = MetadataBlockStore::with_header(header.clone());
        let mut inputs = inputs.map(Buffer::Read);
        let mut parse = || {
            let registry = read(&store, &mut inputs, || {
                DuckDbCatalog::read_block_registry(&header, &store)
            })?;
            let entries = read(&store, &mut inputs, || {
                DuckDbCatalog::entries(header.clone(), &store)
            })?;
            Ok((registry, entries))
        };
        let (registry, entries) = match parse() {
            Err(MetaReadError::NeedBlock(id)) => {
                return Ok(Step::More(vec![span(object, &store, id)?]));
            }
            Err(MetaReadError::Corrupt(error)) => return Err(error),
            Ok(data) => data,
        };
        let weight = bytes.len()
            + store.len() * store.width()? as usize
            + (registry.metadata.len() + registry.shared.len()) * size_of::<i64>()
            + entries.tables.len() * size_of::<DuckDbTableMeta>();
        Ok(Step::Ready(
            Catalog {
                entries,
                registry,
                store,
            },
            weight,
        ))
    })
    .keyed_range::<Catalog>(prefix, 0);
    Cell::read(
        (catalog, Vec::<Cell<ByteBuffer>>::new()),
        move |(catalog, inputs)| {
            let mut meta = catalog.entries.table(&name)?.clone();
            let store = catalog.store.overlay(&[]);
            let mut stats = Vec::new();
            if meta.table_pointer.is_valid() {
                let mut cursor = DirectoryCursor::default();
                let mut inputs = inputs.map(Buffer::Shared);
                match read(&store, &mut inputs, || {
                    cursor.read_table(
                        meta.table_pointer,
                        &meta.columns,
                        &store,
                        &mut stats,
                        &mut meta.row_groups,
                    )
                }) {
                    Err(MetaReadError::NeedBlock(id)) => {
                        return Ok(Step::More(vec![Blocks::verified(object, &store, id)?]));
                    }
                    Err(MetaReadError::Corrupt(error)) => return Err(error),
                    Ok(()) => {}
                }
            }
            let mut registry = catalog.registry.clone();
            registry.metadata.retain(|id| !store.contains(*id));
            let blocks = Blocks::new(object, store.file_header()?.clone(), registry)?;
            let pointers: usize = meta
                .row_groups
                .iter()
                .map(|group| group.column_pointers.len())
                .sum();
            let weight = blocks.weight()
                + store.len() * store.width()? as usize
                + meta.row_groups.len() * size_of::<DuckDbRowGroupMeta>()
                + pointers * size_of::<MetaBlockPointer>()
                + stats.len() * size_of::<Option<DuckDbStats>>();
            let table = Table {
                meta,
                session: session.clone(),
                blocks,
                store,
                stats,
            };
            Ok(Step::Ready(file::plan(Arc::new(table))?, weight))
        },
    )
}

impl Table {
    pub fn statistics(&self, column: usize) -> Option<&DuckDbStats> {
        self.stats.get(column)?.as_ref()
    }

    pub fn metadata<T: Send + Sync + 'static>(
        self: &Arc<Self>,
        start: MetaBlockPointer,
        parse: impl Fn(&Table, &MetadataBlockStore) -> MetaResult<(T, usize)> + Send + Sync + 'static,
    ) -> VortexResult<Cell<T>> {
        let table = Arc::clone(self);
        let id = start.block_id();
        let first = if self.store.contains(id) {
            vec![]
        } else {
            vec![self.blocks.shared_block(id)?]
        };
        Ok(Cell::read(first, move |inputs| {
            let mut inputs = inputs.map(Buffer::Shared);
            let store = table.store.overlay(&[]);
            Ok(match read(&store, &mut inputs, || parse(&table, &store)) {
                Ok((value, weight)) => Step::Ready(value, weight),
                Err(MetaReadError::NeedBlock(id)) => {
                    Step::More(vec![table.blocks.shared_block(id)?])
                }
                Err(MetaReadError::Corrupt(error)) => return Err(error),
            })
        }))
    }
}
