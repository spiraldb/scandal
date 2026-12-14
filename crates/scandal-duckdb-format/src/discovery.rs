//! One catalog walk for resident images, cached probes and incremental scan opens.
use std::sync::Arc;

use bytes::Bytes;
use scandal::budget::PinnedKind;
use scandal::io::{ByteRead, FetchPriority, ObjectId, ReadTarget};
use scandal::operator::probe::ProbeCache;
use scandal::plan::IoCx;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::catalog::DuckDbCatalog;
use crate::deser::{MetaBlockPointer, MetaReadError, MetadataBlockStore};
use crate::header::{BLOCK_START, DEFAULT_BLOCK_ALLOC_SIZE, DuckDbFileHeader};
use crate::lazy::DuckDbOpenOptions;
use crate::metadata::{Block, host_bytes, metered};
use crate::plan::DuckDbDatabase;

enum Phase {
    Seed,
    Registered,
    Catalog,
}

struct Discovery {
    header: DuckDbFileHeader,
    store: MetadataBlockStore,
    phase: Phase,
}

enum Step {
    Need(Vec<Block>),
    Ready(DuckDbCatalog),
}

impl Discovery {
    fn new(header: DuckDbFileHeader, eager: bool, paid: bool) -> Self {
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
        }
    }

    // Only this walk decides which blocks are required. Deferred opens let
    // the catalog parser request the root and any continuations directly.
    fn advance(&mut self, tail: Option<(u64, &Bytes)>) -> VortexResult<Step> {
        loop {
            let ids = match self.phase {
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
                Phase::Catalog => match DuckDbCatalog::parse(self.header.clone(), &self.store) {
                    Ok(catalog) => return Ok(Step::Ready(catalog)),
                    Err(MetaReadError::NeedBlock(id)) => vec![id],
                    Err(MetaReadError::Corrupt(e)) => return Err(e),
                },
            };
            let mut missing = Vec::new();
            for block in Block::missing(&self.header, &self.store, ids)? {
                if let Some((offset, bytes)) = tail
                    && let Some(idx) = block.offset.checked_sub(offset)
                {
                    block.load(&self.store, bytes, idx)?;
                } else {
                    missing.push(block);
                }
            }
            if !missing.is_empty() {
                return Ok(Step::Need(missing));
            }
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
        io: &mut IoCx<'_>,
        source: Source<'_>,
    ) -> VortexResult<DuckDbDatabase> {
        loop {
            // Keep parsing through all resident blocks in one job, including
            // checksums for any new block discovered in the speculative tail.
            let tail = match &source {
                Source::Cache(_) => None,
                Source::Storage(tail) => tail.clone(),
            };
            let (next, step) = io
                .compute(move |_| {
                    let step = self.advance(tail.as_ref().map(|(off, bytes)| (*off, bytes)))?;
                    Ok((self, step))
                })
                .await?;
            self = next;
            let blocks = match step {
                Step::Ready(catalog) => {
                    return Ok(self.finish(object, options, catalog).bind_registry(io));
                }
                Step::Need(blocks) => blocks,
            };
            match &source {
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
                Source::Storage(_) => {
                    Block::fetch(blocks, object, &self.store, io).await?;
                }
            }
        }
    }
}

enum Source<'a> {
    Cache(&'a ProbeCache),
    Storage(Option<(u64, Bytes)>),
}

pub(crate) fn from_image(
    object: ObjectId,
    bytes: &Bytes,
    options: DuckDbOpenOptions,
) -> VortexResult<DuckDbDatabase> {
    // All registered blocks are already resident even for a deferred plan.
    let mut open = Discovery::new(DuckDbFileHeader::parse_prefix(bytes)?, true, false);
    let Step::Ready(catalog) = open.advance(Some((0, bytes)))? else {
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
        io: &mut IoCx<'_>,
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
        Discovery::new(header, !options.defers_columns(), metered(io))
            .drive(object, options, io, Source::Cache(cache))
            .await
    }
}

fn header_target(object: ObjectId) -> ReadTarget {
    ReadTarget::new(
        object,
        ByteRead::range(0, u32::try_from(BLOCK_START).unwrap_or(12_288)),
    )
}

impl DuckDbDatabase {
    fn bind_registry(mut self, io: &IoCx<'_>) -> Self {
        self.registry = Some(Arc::downgrade(io.scheduler()));
        self
    }

    /// Stage the initial reads immediately, including when called by a lazy
    /// expansion. A metered open releases the header before the first
    /// metadata request so discovery can fit under a one-block ceiling.
    pub fn open_with_options<'a>(
        object: ObjectId,
        options: DuckDbOpenOptions,
        io: &'a mut IoCx<'_>,
    ) -> impl Future<Output = VortexResult<Self>> + Send + 'a {
        let known = if metered(io) {
            None
        } else {
            io.scheduler().object_len(object)
        };
        let whole = known
            .filter(|&len| len >= BLOCK_START && len <= options.small_file_single_get_limit)
            .and_then(|len| u32::try_from(len).ok());
        let first = whole.map_or_else(
            || header_target(object),
            |len| ReadTarget::new(object, ByteRead::range(0, len)),
        );
        let tail = known.filter(|_| whole.is_none()).and_then(|len| {
            let bytes = len.checked_sub(BLOCK_START)?;
            if !bytes.is_multiple_of(DEFAULT_BLOCK_ALLOC_SIZE) {
                return None;
            }
            let count =
                (options.speculative_tail_blocks as u64).min(bytes / DEFAULT_BLOCK_ALLOC_SIZE);
            let size = count * DEFAULT_BLOCK_ALLOC_SIZE;
            let size = u32::try_from(size).ok().filter(|&n| n > 0)?;
            Some((len - u64::from(size), size))
        });
        let targets = std::iter::once(first)
            .chain(tail.map(|(off, len)| ReadTarget::new(object, ByteRead::range(off, len))));
        let batch = io.submit_fetch(targets, FetchPriority::Pioneer);
        async move {
            let (header, tail) = {
                let handles = batch.wait().await?;
                let bytes = host_bytes(&handles[0])?;
                if let Some(len) = whole {
                    vortex_ensure!(bytes.len() == len as usize, "short whole-file DuckDB read");
                    let db = io
                        .compute(move |_| from_image(object, &bytes, options))
                        .await?;
                    return Ok(db.bind_registry(io));
                }
                let header = io
                    .compute(move |_| DuckDbFileHeader::parse_prefix(&bytes))
                    .await?;
                let tail = if let Some((off, len)) = tail
                    && header.active_db.block_alloc_size == DEFAULT_BLOCK_ALLOC_SIZE
                {
                    let bytes = host_bytes(&handles[1])?;
                    vortex_ensure!(bytes.len() == len as usize, "short DuckDB tail");
                    Some((off, bytes))
                } else {
                    None
                };
                (header, tail)
            };
            Discovery::new(header, !options.defers_columns(), metered(io))
                .drive(object, options, io, Source::Storage(tail))
                .await
        }
    }
}
