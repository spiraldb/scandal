//! One catalog walk for resident images, cached probes and incremental scan opens.
use std::sync::Arc;

use bytes::Bytes;
use scandal::budget::PinnedKind;
use scandal::io::{ByteRead, ObjectId, ReadTarget};
use scandal::operator::probe::ProbeCache;
use scandal::plan::IoContext;
use scandal::plan::traits::{BlockLookahead, OpeningBlocks};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::catalog::{DirectoryCursor, DuckDbCatalog};
use crate::deser::{MetaBlockPointer, MetaReadError, MetadataBlockStore};
use crate::header::{BLOCK_START, DEFAULT_BLOCK_ALLOC_SIZE, DuckDbFileHeader};
use crate::lazy::DuckDbOpenOptions;
use crate::metadata::{Block, host_bytes, metered};
use crate::plan::DuckDbDatabase;

enum Phase {
    Seed,
    Registered,
    Catalog,
    Directories {
        catalog: Box<DuckDbCatalog>,
        cursor: DirectoryCursor,
    },
}

struct Discovery {
    header: DuckDbFileHeader,
    store: MetadataBlockStore,
    phase: Phase,
    table: Option<String>,
}

enum RegistryInput {
    Resident,
    Verify(Block, ByteBuffer),
}

enum Registry {
    Seed(Block),
    Entries(Vec<Block>),
}

enum Step {
    Need(Vec<Block>),
    Ready(DuckDbCatalog),
}

impl Discovery {
    fn new(header: DuckDbFileHeader, eager: bool, paid: bool, table: Option<String>) -> Self {
        let store = if paid {
            MetadataBlockStore::execution(header.clone())
        } else {
            MetadataBlockStore::with_header(header.clone())
        };
        let phase = if eager && header.active_db.has_meta_block() {
            Phase::Seed
        } else {
            Phase::Catalog
        };
        Self {
            header,
            store,
            phase,
            table,
        }
    }

    // The registry describes a parallel alternative to following each
    // pointer. Only the registry can be optional, never catalog traversal.
    fn advance(&mut self) -> VortexResult<Step> {
        loop {
            let ids = match &mut self.phase {
                Phase::Seed => {
                    self.phase = Phase::Registered;
                    let db = &self.header.active_db;
                    [db.free_list, db.meta_block]
                        .into_iter()
                        .map(|v| MetaBlockPointer::new(v, 0))
                        .filter(MetaBlockPointer::is_valid)
                        .map(|ptr| ptr.block_id())
                        .collect()
                }
                Phase::Registered => {
                    match DuckDbCatalog::read_registered_metadata_blocks(&self.header, &self.store)
                    {
                        Ok(ids) => {
                            self.phase = Phase::Catalog;
                            ids
                        }
                        Err(MetaReadError::NeedBlock(id)) => vec![id],
                        Err(MetaReadError::Corrupt(e)) => return Err(e),
                    }
                }
                Phase::Catalog => match DuckDbCatalog::entries(self.header.clone(), &self.store) {
                    Ok(mut catalog) => {
                        if let Some(table) = &self.table {
                            catalog.select_table(table)?;
                        }
                        self.phase = Phase::Directories {
                            catalog: Box::new(catalog),
                            cursor: DirectoryCursor::default(),
                        };
                        continue;
                    }
                    Err(MetaReadError::NeedBlock(id)) => vec![id],
                    Err(MetaReadError::Corrupt(e)) => return Err(e),
                },
                Phase::Directories { catalog, cursor } => {
                    match cursor.populate(catalog, &self.store) {
                        Ok(()) => {
                            return Ok(Step::Ready(DuckDbCatalog {
                                header: self.header.clone(),
                                tables: std::mem::take(&mut catalog.tables),
                            }));
                        }
                        Err(MetaReadError::NeedBlock(id)) => vec![id],
                        Err(MetaReadError::Corrupt(e)) => return Err(e),
                    }
                }
            };
            let missing = Block::missing(&self.header, &self.store, ids)?;
            if let Some(bytes) = self.store.image() {
                for block in missing {
                    block.load(&self.store, bytes)?;
                }
            } else if !missing.is_empty() {
                return Ok(Step::Need(missing));
            }
        }
    }

    // Read a directory only alongside a real dependency. The normal catalog
    // path never has to wait for the free list or any of its continuations.
    fn registry(&self, input: RegistryInput) -> Option<Registry> {
        if let RegistryInput::Verify(block, bytes) = input {
            self.store
                .insert(block.id, block.verify(bytes.into_bytes()).ok()?);
        }
        let (ids, seed) =
            match DuckDbCatalog::read_registered_metadata_blocks(&self.header, &self.store) {
                Ok(ids) => (ids, false),
                Err(MetaReadError::NeedBlock(id)) => (vec![id], true),
                Err(MetaReadError::Corrupt(_)) => return None,
            };
        if ids
            .iter()
            .any(|&id| u64::try_from(id).map_or(true, |v| v >= self.header.active_db.block_count))
        {
            return None;
        }
        let mut blocks = Block::missing(&self.header, &self.store, ids).ok()?;
        if seed {
            blocks.pop().map(Registry::Seed)
        } else {
            Some(Registry::Entries(blocks))
        }
    }

    fn finish(
        self,
        object: ObjectId,
        options: DuckDbOpenOptions,
        catalog: DuckDbCatalog,
    ) -> DuckDbDatabase {
        DuckDbDatabase::from_raw_parts(object, Arc::new(catalog), Arc::new(self.store), options)
    }

    async fn drive(
        mut self,
        object: ObjectId,
        options: DuckDbOpenOptions,
        io: &mut IoContext<'_>,
        mut source: Source<'_>,
    ) -> VortexResult<DuckDbDatabase> {
        let mut probe = (options.lazy_row_groups
            && self.table.is_some()
            && io.prefer_parallel_discovery(object))
        .then_some(RegistryInput::Resident);

        loop {
            let (next, step, offer) = io
                .compute(move |_| {
                    let step = self.advance()?;
                    let offer = match step {
                        Step::Need(_) => probe.and_then(|input| self.registry(input)),
                        Step::Ready(_) => None,
                    };
                    Ok((self, step, offer))
                })
                .await?;
            self = next;
            let blocks = match step {
                Step::Ready(catalog) => {
                    return Ok(self.finish(object, options, catalog).bind_registry(io));
                }
                Step::Need(blocks) => blocks,
            };
            probe = None;
            let width = self.header.active_db.block_alloc_size;
            let loaded = self.store.len();
            match &mut source {
                Source::Cache(cache) => {
                    let targets = blocks.iter().map(|b| b.target(object)).collect::<Vec<_>>();
                    let bytes = cache
                        .read_pinned(io, &targets, PinnedKind::ZoneMap, |index, handle| {
                            blocks[index].verify(host_bytes(handle)?)
                        })
                        .await?;
                    for (block, payload) in blocks.into_iter().zip(bytes) {
                        self.store.insert(block.id, payload);
                    }
                }
                Source::Storage(lookahead) => {
                    let seed = match offer {
                        Some(Registry::Entries(entries)) => {
                            lookahead.offer_directory(
                                io,
                                loaded,
                                width,
                                entries.iter().map(|b| b.offset),
                            );
                            None
                        }
                        Some(Registry::Seed(block)) if blocks.iter().any(|b| b.id == block.id) => {
                            probe = Some(RegistryInput::Resident);
                            None
                        }
                        Some(Registry::Seed(block)) => {
                            lookahead.offer_directory(
                                io,
                                loaded,
                                width,
                                std::iter::once(block.offset),
                            );
                            Some(block)
                        }
                        None => None,
                    };
                    Block::fetch(blocks, object, &self.store, io).await?;
                    if let Some(block) = seed
                        && let Some(bytes) = lookahead.resident(block.target(object))
                    {
                        probe = Some(RegistryInput::Verify(block, bytes));
                    }
                }
            }
        }
    }
}

enum Source<'a> {
    Cache(&'a ProbeCache),
    Storage(BlockLookahead<'a>),
}

pub(crate) fn from_image(
    object: ObjectId,
    bytes: &Bytes,
    options: DuckDbOpenOptions,
    table: Option<String>,
) -> VortexResult<DuckDbDatabase> {
    // Fetching an image cannot turn unrelated blocks into dependencies.
    let mut open = Discovery::new(
        DuckDbFileHeader::parse_prefix(bytes)?,
        !options.lazy_row_groups,
        false,
        table,
    );
    open.store.retain_image(bytes.clone());
    let Step::Ready(catalog) = open.advance()? else {
        return Err(vortex_err!("incomplete DuckDB image"));
    };
    Ok(open.finish(object, options, catalog))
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
        let mut headers = cache
            .read_pinned(io, &[target], PinnedKind::Footer, |_, handle| {
                DuckDbFileHeader::parse_prefix(&host_bytes(handle)?)
            })
            .await?;
        let header = headers
            .pop()
            .ok_or_else(|| vortex_err!("missing DuckDB header"))?;
        Discovery::new(header, !options.lazy_row_groups, metered(io), None)
            .drive(object, options, io, Source::Cache(cache))
            .await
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
            Discovery::new(header, !options.lazy_row_groups, metered(io), table)
                .drive(object, options, io, Source::Storage(lookahead))
                .await
        }
    }
}
