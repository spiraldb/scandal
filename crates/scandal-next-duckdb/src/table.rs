//! From the header of a file to the row groups of one table.
use std::sync::Arc;

use scandal_duckdb_format::catalog::DirectoryCursor;
use scandal_duckdb_format::deser::{MetaReadError, MetaResult};
use scandal_duckdb_format::{
    DuckDbCatalog, DuckDbFileHeader, DuckDbRowGroupMeta, DuckDbStats, DuckDbTableMeta,
    MetaBlockPointer, MetadataBlockStore,
};
use scandal_next::plan::{Buffer, Cell, Plan, Span, Step};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::blocks::{Blocks, read, span};
use crate::file;

pub(crate) struct Table {
    pub meta: DuckDbTableMeta,
    pub session: VortexSession,
    pub blocks: Blocks,
    store: MetadataBlockStore,
    stats: Vec<Option<DuckDbStats>>,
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
    Cell::read((prefix, Vec::<Span>::new()), move |(bytes, inputs)| {
        let header = DuckDbFileHeader::parse_prefix(bytes)?;
        let store = MetadataBlockStore::with_header(header.clone());
        let mut inputs = inputs.map(Buffer::Read);
        let mut parse = || {
            let registry = read(&store, &mut inputs, || {
                DuckDbCatalog::read_block_registry(&header, &store)
            })?;
            let mut catalog = read(&store, &mut inputs, || {
                DuckDbCatalog::entries(header.clone(), &store)
            })?;
            catalog.select_table(&name)?;
            let mut meta = catalog.tables.swap_remove(0);
            let mut stats = Vec::new();
            if meta.table_pointer.is_valid() {
                let mut cursor = DirectoryCursor::default();
                cursor.defer_deletes = true;
                read(&store, &mut inputs, || {
                    cursor.read_table(
                        meta.table_pointer,
                        &meta.columns,
                        &store,
                        &mut stats,
                        &mut meta.row_groups,
                    )
                })?;
            }
            Ok((registry, meta, stats))
        };
        let (mut registry, meta, stats) = match parse() {
            Err(MetaReadError::NeedBlock(id)) => {
                return Ok(Step::More(vec![span(object, &store, id)?]));
            }
            Err(MetaReadError::Corrupt(error)) => return Err(error),
            Ok(data) => data,
        };
        // Blocks already supplying the catalog or directory are available in every overlay.
        registry.metadata.retain(|id| !store.contains(*id));
        let blocks = Blocks::new(object, header, registry)?;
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
    })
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
            vec![Buffer::Shared(self.blocks.shared_block(id)?)]
        };
        Ok(Cell::read(first, move |mut inputs| {
            let store = table.store.overlay(&[]);
            Ok(match read(&store, &mut inputs, || parse(&table, &store)) {
                Ok((value, weight)) => Step::Ready(value, weight),
                Err(MetaReadError::NeedBlock(id)) => {
                    Step::More(vec![table.blocks.continuation(id)?])
                }
                Err(MetaReadError::Corrupt(error)) => return Err(error),
            })
        }))
    }
}
