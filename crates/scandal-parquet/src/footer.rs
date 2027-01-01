//! From the end of a file to its plan.

pub(crate) mod compact;
mod groups;
mod index;
#[cfg(test)]
mod tests;

use arc_swap::ArcSwapWeak;
use std::any::Any;
use std::ops::Range;
use std::sync::{Arc, OnceLock};
use vortex_buffer::ByteBuffer;

use crate::ParquetSchemaMap;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::{ColumnChunkMetaData, FooterTail, ParquetMetaData, RowGroupMetaData};
use scandal::condition::ZoneTable;
use scandal::plan::{Cell, Plan, Span, Step};
use vortex_array::memory::MemorySessionExt;
use vortex_error::{VortexExpect, VortexResult, vortex_err};
use vortex_session::{SessionExt, SessionVar, VortexSession};

use crate::file::File;

/// What every part of a file's plan can use without a read.
pub(crate) struct Footer {
    pub object: u32,
    pub len: u64,
    pub parsed: Arc<Parsed>,
    pub session: VortexSession,
    pub dtype: vortex_array::dtype::DType,
    pub schema: Arc<ParquetSchemaMap>,
}

type Zones = Arc<[OnceLock<Cell<ZoneTable>>]>;

struct Trailer {
    parsed: Arc<Parsed>,
    payload: Option<(u64, ByteBuffer)>,
    zones: OnceLock<Zones>,
}

pub(crate) struct Parsed {
    pub index: Option<index::Index>,
    pub metadata: Arc<ParquetMetaData>,
    schema: OnceLock<VortexResult<Arc<ParquetSchemaMap>>>,
    pub groups: Arc<[usize]>,
    pub row_ends: Arc<[u64]>,
    fallback: OnceLock<VortexResult<ParquetMetaData>>,
    columns: Vec<OnceLock<VortexResult<index::Column>>>,
    metadata_start: u64,
    boundaries: OnceLock<Option<Vec<u64>>>,
}

// Borrow only from an indexed footer still held by the engine.
#[derive(Debug, Default)]
struct Peer {
    footer: ArcSwapWeak<Parsed>,
    statistics: OnceLock<VortexSession>,
}

impl SessionVar for Peer {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

impl Peer {
    fn borrow(&self) -> Option<Arc<Parsed>> {
        self.footer.load().upgrade()
    }

    fn bind<'a>(&self, parsed: &'a Arc<Parsed>) -> VortexResult<&'a Arc<ParquetSchemaMap>> {
        let schema = parsed
            .schema
            .get_or_init(|| {
                let file = parsed.metadata.file_metadata();
                if let Some(peer) = self.borrow()
                    && std::ptr::eq(
                        file.schema_descr(),
                        peer.metadata.file_metadata().schema_descr(),
                    )
                    && file.key_value_metadata()
                        == peer.metadata.file_metadata().key_value_metadata()
                {
                    return Ok(peer.schema().for_writer(&parsed.metadata));
                }
                ParquetSchemaMap::try_new(&parsed.metadata, ArrowReaderOptions::new()).map(Arc::new)
            })
            .as_ref()
            .map_err(Clone::clone)?;
        if parsed.index.is_some()
            && schema.plain()
            && !self
                .borrow()
                .is_some_and(|p| Arc::ptr_eq(p.schema().arrow_schema(), schema.arrow_schema()))
        {
            self.footer.store(Arc::downgrade(parsed));
        }
        Ok(schema)
    }
}

impl Parsed {
    fn schema(&self) -> &Arc<ParquetSchemaMap> {
        self.schema
            .get()
            .and_then(|result| result.as_ref().ok())
            .vortex_expect("published schema")
    }

    fn new(
        metadata: ParquetMetaData,
        index: Option<index::Index>,
        metadata_start: u64,
    ) -> VortexResult<Arc<Self>> {
        let file = metadata.file_metadata();
        let mut groups = vec![];
        let mut row_ends = vec![];
        let mut rows = 0;
        let count = index
            .as_ref()
            .map_or_else(|| metadata.num_row_groups(), |i| i.rows.len());
        for ordinal in 0..count {
            let n = u64::try_from(match &index {
                Some(index) => index.rows[ordinal],
                None => metadata.row_group(ordinal).num_rows(),
            })
            .map_err(|_| vortex_err!("negative Parquet row count"))?;
            if n > 0 {
                rows += n;
                row_ends.push(rows);
                groups.push(ordinal);
            }
        }
        let parsed = Arc::new(Parsed {
            columns: index
                .iter()
                .flat_map(|_| file.schema_descr().columns())
                .map(|_| OnceLock::new())
                .collect(),
            metadata: Arc::new(metadata),
            index,
            schema: OnceLock::new(),
            groups: groups.into(),
            row_ends: row_ends.into(),
            fallback: OnceLock::new(),
            metadata_start,
            boundaries: OnceLock::new(),
        });
        Ok(parsed)
    }
}

impl std::ops::Deref for Footer {
    type Target = Parsed;
    fn deref(&self) -> &Parsed {
        &self.parsed
    }
}

impl Footer {
    // Only fields with a session-independent Arrow interpretation share
    // statistics. Their converter needs storage, never the host runtime.
    pub fn statistics(self: &Arc<Self>) -> Arc<Self> {
        if !self.schema.plain() {
            return Arc::clone(self);
        }
        Arc::new(Self {
            object: 0,
            len: self.len,
            parsed: Arc::clone(&self.parsed),
            dtype: self.dtype.clone(),
            schema: Arc::clone(&self.schema),
            session: self
                .session
                .get::<Peer>()
                .statistics
                .get_or_init(|| {
                    let session = VortexSession::empty().with_allocator(self.session.allocator());
                    scandal::session::register_scan_plugins(&session);
                    session
                })
                .clone(),
        })
    }

    pub fn projected(&self, leaf: usize) -> usize {
        if self.index.is_some() { 0 } else { leaf }
    }

    pub fn group(&self, group: usize, leaf: usize) -> VortexResult<&RowGroupMetaData> {
        let Some(index) = &self.index else {
            return Ok(self.metadata.row_group(group));
        };
        let schema = self.metadata.file_metadata().schema_descr();
        let column = self.columns[leaf]
            .get_or_init(|| index.column(schema, leaf))
            .as_ref()
            .map_err(Clone::clone)?;
        index.group(column, schema, group, leaf, &self.fallback)
    }

    pub fn column(&self, group: usize, leaf: usize) -> VortexResult<&ColumnChunkMetaData> {
        Ok(self.group(group, leaf)?.column(self.projected(leaf)))
    }

    /// A filter without a length ends no later than the next physical section.
    /// Build this directory only for files that need it, from resident metadata.
    pub fn next_section(&self, start: u64) -> Option<u64> {
        let offsets = self
            .boundaries
            .get_or_init(|| {
                let mut offsets = vec![self.metadata_start];
                if let Some(index) = &self.index {
                    index.boundaries(&mut offsets)?;
                } else {
                    for column in self.metadata.row_groups().iter().flat_map(|g| g.columns()) {
                        for offset in [
                            column.dictionary_page_offset(),
                            Some(column.data_page_offset()),
                            column.index_page_offset(),
                            column.offset_index_offset(),
                            column.column_index_offset(),
                            column.bloom_filter_offset(),
                        ]
                        .into_iter()
                        .flatten()
                        {
                            offsets.push(u64::try_from(offset).ok()?);
                        }
                    }
                }
                offsets.sort_unstable();
                Some(offsets)
            })
            .as_ref()?;
        offsets
            .get(offsets.partition_point(|&at| at <= start))
            .copied()
    }

    pub fn need(&self, range: &Range<u64>) -> VortexResult<Span> {
        let len = u32::try_from(range.end - range.start)
            .map_err(|_| vortex_err!("Parquet byte range {range:?} is over 4 GiB"))?;
        Ok(Span {
            object: self.object,
            offset: range.start,
            len,
        })
    }
}

/// The plan of one file of `len` bytes.
pub fn open(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    open_file(Span::trailer(object, len), session, None, false, File::plan)
}

/// Open a narrower schema using physical Parquet leaf ordinals, in file order.
/// Include filter inputs as well as outputs. Query paths are relative to the
/// resulting schema. This can project struct children inside repeated fields,
/// where a scan path cannot descend. Maps require both key and value.
pub fn open_projected(
    object: u32,
    len: u64,
    session: &VortexSession,
    leaves: Vec<usize>,
) -> Cell<Arc<Plan>> {
    open_file(
        Span::trailer(object, len),
        session,
        Some(leaves),
        false,
        File::plan,
    )
}

/// Bind the physical file to a table while the footer and field IDs are available.
pub fn open_with(
    object: u32,
    len: u64,
    session: &VortexSession,
    bind: impl Fn(Arc<File>) -> VortexResult<Plan> + Send + Sync + 'static,
) -> Cell<Arc<Plan>> {
    open_tail_with(Span::trailer(object, len), session, bind)
}

/// Bind a table from a suffix priced across its data files.
pub fn open_tail_with(
    tail: Span,
    session: &VortexSession,
    bind: impl Fn(Arc<File>) -> VortexResult<Plan> + Send + Sync + 'static,
) -> Cell<Arc<Plan>> {
    open_file(tail, session, None, true, bind)
}

/// Parse the selected suffix, retaining any bytes before the metadata.
pub fn open_tail(tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
    open_file(tail, session, None, false, File::plan)
}

fn open_file(
    tail: Span,
    session: &VortexSession,
    leaves: Option<Vec<usize>>,
    full: bool,
    bind: impl Fn(Arc<File>) -> VortexResult<Plan> + Send + Sync + 'static,
) -> Cell<Arc<Plan>> {
    let object = tail.object;
    let len = tail.offset + u64::from(tail.len);
    crate::pages::vortex_page::initialize_session(session);
    let session = session.clone();
    let parsed = Cell::keyed(
        tail,
        (len, full),
        |(last, mut inputs), &(len, full), intern| {
            let prefix = inputs.next();
            let start = len - last.len() as u64;
            let end = last
                .len()
                .checked_sub(8)
                .ok_or_else(|| vortex_err!("short Parquet trailer"))?;
            let trailer = FooterTail::try_from(&last[end..]).map_err(|e| vortex_err!("{e}"))?;
            if trailer.is_encrypted_footer() {
                return Err(vortex_err!("encrypted Parquet footer"));
            }
            let size = trailer.metadata_length();
            let bytes: ByteBuffer = if let Some(rest) = prefix {
                [&rest[..], &last[..end]].concat().into()
            } else if size <= end {
                last.slice_unaligned(end - size..end)
            } else {
                let missing = u32::try_from(size - end)?;
                let offset = start
                    .checked_sub(u64::from(missing))
                    .ok_or_else(|| vortex_err!("short Parquet file"))?;
                return Ok(Step::More(vec![Span {
                    object: 0,
                    offset,
                    len: missing,
                }]));
            };
            let payload = end.saturating_sub(size);
            let (metadata, index) = match groups::decode(&bytes, full, &intern) {
                Some(parsed) => parsed,
                None => (
                    groups::legacy(&bytes).map_err(|e| vortex_err!("{e}"))?,
                    None,
                ),
            };
            let weight =
                metadata.memory_size() + payload + index.as_ref().map_or(0, index::Index::weight);
            Ok(Step::Ready(
                Trailer {
                    parsed: Parsed::new(metadata, index, len - 8 - size as u64)?,
                    payload: (payload > 0).then(|| (start, last.slice_unaligned(..payload))),
                    zones: OnceLock::new(),
                },
                weight,
            ))
        },
    );
    Cell::read(parsed, move |trailer| {
        let parsed = &trailer.parsed;
        let schema = session.get::<Peer>().bind(parsed)?;
        let footer = Footer {
            dtype: schema.vortex_dtype(&session)?,
            schema: Arc::clone(schema),
            object,
            len,
            parsed: Arc::clone(parsed),
            session: session.clone(),
        };
        let make =
            || -> Zones { vec![OnceLock::new(); schema.arrow_schema().fields().len()].into() };
        let zones = if schema.plain() {
            Arc::clone(trailer.zones.get_or_init(make))
        } else {
            make()
        };
        let mut plan = bind(File::new(Arc::new(footer), leaves.as_deref(), zones)?)?;
        if let Some((start, bytes)) = &trailer.payload {
            plan = plan.holding_bytes(object, *start, bytes.clone());
        }
        Ok(Step::Ready(Arc::new(plan), 0))
    })
}
