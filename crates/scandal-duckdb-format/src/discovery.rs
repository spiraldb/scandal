//! One catalog walk for resident images, cached probes and incremental scan opens.

use std::sync::Arc;

use bytes::Bytes;
use scandal::budget::PinnedKind;
use scandal::format::{FetchDecode, ResidentBytes};
use scandal::io::{ByteRead, FetchPriority, ObjectId, ReadTarget};
use scandal::operator::probe::ProbeCache;
use scandal::plan::IoContext;
use scandal::plan::traits::{BlockLookahead, OpeningBlocks};
use vortex_error::{VortexResult, vortex_err};

use crate::catalog::{DirectoryCursor, DuckDbCatalog};
use crate::deser::{MetaBlockPointer, MetaReadError, MetaResult, MetadataBlockStore};
use crate::header::{BLOCK_START, DEFAULT_BLOCK_ALLOC_SIZE, DuckDbFileHeader};
use crate::lazy::DuckDbOpenOptions;
use crate::metadata::{
    Batch, BatchStep, Cursor, Step, allows_file_retention, commit_verified, detach_retained,
    host_bytes,
};
use crate::plan::DuckDbDatabase;

#[derive(Default)]
struct CatalogCursor {
    table: Option<String>,
    catalog: Option<DuckDbCatalog>,
    directory: DirectoryCursor,
    seed_registry: bool,
    seeded: bool,
}

impl CatalogCursor {
    fn new(eager: bool, table: Option<String>) -> Self {
        Self {
            table,
            catalog: None,
            directory: DirectoryCursor::default(),
            seed_registry: eager,
            seeded: false,
        }
    }

    fn parse(&mut self, store: &MetadataBlockStore) -> MetaResult<()> {
        let catalog = match &mut self.catalog {
            Some(catalog) => catalog,
            None => {
                let mut catalog = DuckDbCatalog::entries(store.file_header()?.clone(), store)?;
                if let Some(table) = &self.table {
                    catalog.select_table(table)?;
                }
                self.catalog.insert(catalog)
            }
        };
        self.directory.populate(catalog, store)
    }
}

impl Cursor for CatalogCursor {
    type Output = DuckDbCatalog;

    fn step(&mut self, store: &MetadataBlockStore) -> VortexResult<Step<DuckDbCatalog>> {
        if self.seed_registry {
            let header = store.file_header()?;
            if !header.active_db.has_meta_block() {
                self.seed_registry = false;
            } else if !self.seeded {
                self.seeded = true;
                let db = &header.active_db;
                let ids: Vec<i64> = [db.free_list, db.meta_block]
                    .into_iter()
                    .map(|v| MetaBlockPointer::new(v, 0))
                    .filter(MetaBlockPointer::is_valid)
                    .map(|ptr| ptr.block_id())
                    .collect();
                if !ids.is_empty() {
                    return Ok(Step::Need(ids));
                }
            } else {
                match DuckDbCatalog::read_registered_metadata_blocks(header, store) {
                    Ok(ids) => {
                        self.seed_registry = false;
                        if !ids.is_empty() {
                            return Ok(Step::Need(ids));
                        }
                    }
                    Err(MetaReadError::NeedBlock(id)) => return Ok(Step::Need(vec![id])),
                    Err(MetaReadError::Corrupt(e)) => return Err(e),
                }
            }
        }
        match self.parse(store) {
            Ok(()) => {
                let catalog = self
                    .catalog
                    .take()
                    .ok_or_else(|| vortex_err!("missing parsed DuckDB catalog"))?;
                Ok(Step::Ready(catalog))
            }
            Err(MetaReadError::NeedBlock(id)) => Ok(Step::Need(vec![id])),
            Err(MetaReadError::Corrupt(e)) => Err(e),
        }
    }
}

enum Source<'a> {
    Cache(&'a ProbeCache),
    Storage(BlockLookahead<'a>),
}

fn new_store(header: DuckDbFileHeader, allows_retention: bool) -> MetadataBlockStore {
    if allows_retention {
        MetadataBlockStore::with_header(header)
    } else {
        MetadataBlockStore::execution(header)
    }
}

async fn drive_discovery(
    object: ObjectId,
    header: DuckDbFileHeader,
    options: DuckDbOpenOptions,
    table: Option<String>,
    io: &mut IoContext<'_>,
    mut source: Source<'_>,
) -> VortexResult<DuckDbDatabase> {
    let allows_retention = allows_file_retention(io);
    let detach = detach_retained(io);
    let store = new_store(header, allows_retention);
    let probe = matches!(source, Source::Storage(_))
        && options.lazy_row_groups
        && table.is_some()
        && io.prefer_parallel_discovery(object);
    let extent = io.scheduler().object_len(object);
    let cursor = CatalogCursor::new(!options.lazy_row_groups, table);
    let mut step = io
        .compute(move |_| Batch::start(object, extent, store, cursor, probe))
        .await?;
    loop {
        match step {
            BatchStep::Done {
                verified,
                store,
                output: catalog,
            } => {
                commit_verified(&store, verified, detach);
                return Ok(DuckDbDatabase::from_raw_parts(
                    object,
                    Arc::new(catalog),
                    Arc::new(store),
                    options,
                )
                .bind_registry(io));
            }
            BatchStep::More { verified, next } => {
                commit_verified(next.store(), verified, detach);
                step = match &mut source {
                    Source::Storage(lookahead) => {
                        if let Some((loaded, width, offsets)) = next.lookahead() {
                            lookahead.offer_directory(
                                io,
                                loaded,
                                u64::from(width),
                                offsets.iter().copied(),
                            );
                        }
                        io.fetch_decode(next).await?
                    }
                    Source::Cache(cache) => {
                        let extent = next.extent();
                        if let Some((id, len)) = extent {
                            io.check_footer_extent(id, len)?;
                        }
                        let targets = next.targets().to_vec();
                        let priority = next.priority();
                        let retain = next.retain();
                        let scheduler = Arc::clone(io.scheduler());
                        let next_step = cache
                            .decode_pinned(
                                io,
                                &targets,
                                PinnedKind::Footer,
                                priority,
                                retain,
                                move |buffers, ctx| {
                                    next.decode(buffers, &ResidentBytes::new(&scheduler), ctx)
                                },
                            )
                            .await?;
                        if let Some((id, len)) = extent {
                            io.check_footer_extent(id, len)?;
                        }
                        next_step
                    }
                };
            }
        }
    }
}

pub(crate) fn from_image(
    object: ObjectId,
    bytes: &Bytes,
    options: DuckDbOpenOptions,
    table: Option<String>,
) -> VortexResult<DuckDbDatabase> {
    // Fetching an image cannot turn unrelated blocks into dependencies.
    let mut store = MetadataBlockStore::with_header(DuckDbFileHeader::parse_prefix(bytes)?);
    store.retain_image(bytes.clone());
    let cursor = CatalogCursor::new(!options.lazy_row_groups, table);
    let BatchStep::Done {
        store,
        output: catalog,
        ..
    } = Batch::start(object, None, store, cursor, false)?
    else {
        return Err(vortex_err!("incomplete DuckDB image"));
    };
    Ok(DuckDbDatabase::from_raw_parts(
        object,
        Arc::new(catalog),
        Arc::new(store),
        options,
    ))
}

impl DuckDbDatabase {
    /// Reuse only verified reads from this scheduler's structural cache.
    pub async fn open_cached(
        object: ObjectId,
        cache: &ProbeCache,
        options: DuckDbOpenOptions,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        let target = header_target(object);
        let header = cache
            .decode_pinned(
                io,
                &[target],
                PinnedKind::Footer,
                FetchPriority::Pioneer,
                false,
                |mut buffers, _| {
                    let handle = buffers
                        .pop()
                        .ok_or_else(|| vortex_err!("missing DuckDB header"))?;
                    DuckDbFileHeader::parse_prefix(&host_bytes(&handle)?)
                },
            )
            .await?;
        drive_discovery(object, header, options, None, io, Source::Cache(cache)).await
    }
}

fn header_bytes() -> u32 {
    u32::try_from(BLOCK_START).unwrap_or(12_288)
}

fn header_target(object: ObjectId) -> ReadTarget {
    ReadTarget::new(object, ByteRead::range(0, header_bytes()))
}

impl DuckDbDatabase {
    fn bind_registry(mut self, io: &IoContext<'_>) -> Self {
        self.registry = Some(Arc::downgrade(io.scheduler()));
        self
    }

    /// Stage the initial reads immediately, including when called by a lazy
    /// expansion. A metered open releases the header before the first
    /// metadata request so discovery can fit under a one-block ceiling.
    pub fn open_with_options<'a>(
        object: ObjectId,
        options: DuckDbOpenOptions,
        io: &'a mut IoContext<'_>,
    ) -> impl Future<Output = VortexResult<Self>> + Send + 'a {
        Self::open_catalog(object, options, None, io)
    }

    pub(crate) fn open_catalog<'a>(
        object: ObjectId,
        options: DuckDbOpenOptions,
        table: Option<String>,
        io: &'a mut IoContext<'_>,
    ) -> impl Future<Output = VortexResult<Self>> + Send + 'a {
        let opening = io.read_opening_blocks(
            object,
            header_bytes(),
            DEFAULT_BLOCK_ALLOC_SIZE,
            options.small_file_single_get_limit,
            options.speculative_tail_blocks,
        );
        async move {
            let (bytes, mut lookahead) = match opening.await? {
                OpeningBlocks::Image(bytes) => {
                    let db = io
                        .compute(move |_| from_image(object, &bytes.into_bytes(), options, table))
                        .await?;
                    return Ok(db.bind_registry(io));
                }
                OpeningBlocks::Header { bytes, lookahead } => (bytes, lookahead),
            };
            let header = io
                .compute(move |_| DuckDbFileHeader::parse_prefix(&bytes))
                .await?;
            lookahead.bind_width(header.active_db.block_alloc_size);
            drive_discovery(
                object,
                header,
                options,
                table,
                io,
                Source::Storage(lookahead),
            )
            .await
        }
    }
}
