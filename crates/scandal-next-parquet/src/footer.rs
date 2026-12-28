//! From the end of a file to its plan.

mod compact;
mod groups;

use scandal_next::condition::ZoneTable;
use std::ops::Range;
use std::sync::{Arc, OnceLock};
use vortex_buffer::ByteBuffer;

use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::{FooterTail, ParquetMetaData};
use scandal_next::plan::{Cell, Plan, Span, Step};
use scandal_parquet::ParquetSchemaMap;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::file::File;

/// What every part of a file's plan can use without a read.
pub(crate) struct Footer {
    pub object: u32,
    pub len: u64,
    pub parsed: Arc<Parsed>,
    pub session: VortexSession,
}

pub(crate) struct Parsed {
    pub metadata: Arc<ParquetMetaData>,
    pub schema: ParquetSchemaMap,
    pub zones: Arc<[OnceLock<Arc<ZoneTable>>]>,
    payload: Option<ByteBuffer>,
}

impl std::ops::Deref for Footer {
    type Target = Parsed;
    fn deref(&self) -> &Parsed {
        &self.parsed
    }
}

impl Footer {
    pub fn ordinal(&self, group: usize, leaf: usize) -> usize {
        group * self.metadata.file_metadata().schema_descr().num_columns() + leaf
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
    open_with(object, len, session, File::plan)
}

/// Lists of scalars and structs of scalars as offsets and independent element
/// columns. For whole lists use [`open`].
pub fn open_apart(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    open_file(object, len, session, None, true, File::plan)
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
    open_file(object, len, session, Some(leaves), false, File::plan)
}

/// Bind the physical file to a table while the footer and field IDs are available.
pub fn open_with(
    object: u32,
    len: u64,
    session: &VortexSession,
    bind: impl Fn(Arc<File>) -> VortexResult<Plan> + Send + Sync + 'static,
) -> Cell<Arc<Plan>> {
    open_file(object, len, session, None, false, bind)
}

fn open_file(
    object: u32,
    len: u64,
    session: &VortexSession,
    leaves: Option<Vec<usize>>,
    apart: bool,
    bind: impl Fn(Arc<File>) -> VortexResult<Plan> + Send + Sync + 'static,
) -> Cell<Arc<Plan>> {
    scandal_parquet::pages::vortex_page::register_parquet_page_kernels(session);
    let session = session.clone();
    let decode = session.clone();
    let parsed = Cell::read(
        (Span::trailer(object, len), None::<Span>),
        move |(last, prefix)| {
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
            let whole;
            let bytes = if let Some(rest) = prefix {
                whole = [&rest[..], &last[..end]].concat();
                &whole[..]
            } else if size <= end {
                &last[end - size..end]
            } else {
                let missing = u32::try_from(size - end)?;
                let offset = start
                    .checked_sub(u64::from(missing))
                    .ok_or_else(|| vortex_err!("short Parquet file"))?;
                return Ok(Step::More(Span {
                    object,
                    offset,
                    len: missing,
                }));
            };
            let metadata = Arc::new(
                groups::decode(bytes)
                    .map(Ok)
                    .unwrap_or_else(|| groups::legacy(bytes))
                    .map_err(|e| vortex_err!("{e}"))?,
            );
            // Only bytes before the Thrift metadata can serve subsequent reads.
            let payload = end.saturating_sub(size);
            let weight = metadata.memory_size() + payload;
            let schema = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &decode)?;
            Ok(Step::Ready(
                Parsed {
                    zones: vec![OnceLock::new(); schema.arrow_schema().fields().len()].into(),
                    metadata,
                    schema,
                    payload: (payload > 0).then(|| ByteBuffer::copy_from(&last[..payload])),
                },
                weight,
            ))
        },
    )
    .keyed::<Parsed>(object, len, 0);
    Cell::read(parsed, move |parsed| {
        let footer = Footer {
            object,
            len,
            parsed: Arc::clone(&parsed),
            session: session.clone(),
        };
        let mut plan = bind(File::new(Arc::new(footer), leaves.as_deref(), apart)?)?;
        if let Some(bytes) = &parsed.payload {
            plan = plan.holding_bytes(object, Span::trailer(object, len).offset, bytes.clone());
        }
        Ok(Step::Ready(Arc::new(plan), 0))
    })
}
