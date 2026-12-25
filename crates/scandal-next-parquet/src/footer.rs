//! From the end of a file to its plan.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::DecodeResult;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder};
use scandal_next::plan::{Bound, Buffer, Cell, Plan, Span, Step};
use scandal_parquet::ParquetSchemaMap;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::file::File;

/// What every part of a file's plan can use without a read.
pub(crate) struct Footer {
    pub object: u32,
    pub len: u64,
    pub metadata: Arc<ParquetMetaData>,
    pub schema: ParquetSchemaMap,
    pub session: VortexSession,
    /// The end of the file, which usually holds the page indexes too.
    tail: (u64, Bytes),
}

impl Footer {
    /// The bytes of `range`, for [`taken`]. What came with the footer is not read again.
    pub fn need(&self, range: &Range<u64>) -> VortexResult<Buffer<Cell<Bytes>>> {
        if let Some(bytes) = self.resident(range) {
            return Ok(Buffer::Shared(Cell::ready(bytes)));
        }
        let len = u32::try_from(range.end - range.start)
            .map_err(|_| vortex_err!("Parquet byte range {range:?} is over 4 GiB"))?;
        Ok(Buffer::Read(Span { object: self.object, offset: range.start, len }))
    }

    fn resident(&self, range: &Range<u64>) -> Option<Bytes> {
        let (start, bytes) = &self.tail;
        let from = usize::try_from(range.start.checked_sub(*start)?).ok()?;
        let to = usize::try_from(range.end.checked_sub(*start)?).ok()?;
        (from <= to && to <= bytes.len()).then(|| bytes.slice(from..to))
    }
}

/// The bytes of an input that was asked for with [`Footer::need`].
pub(crate) fn taken(input: Bound<'_, Buffer<Cell<Bytes>>>) -> Bytes {
    match input {
        Buffer::Read(bytes) => bytes.clone().into_bytes(),
        Buffer::Shared(bytes) => Bytes::clone(&bytes),
    }
}

/// How much of the end to read at once. Larger files have larger footers.
fn tail_len(len: u64) -> u64 {
    const MIB: u64 = 1 << 20;
    let tail = if len >= 256 * MIB {
        4 * MIB
    } else if len >= 16 * MIB {
        MIB / 2
    } else {
        MIB / 16
    };
    tail.min(len)
}

/// The plan of one file of `len` bytes.
pub fn open(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    open_with(object, len, session, File::plan)
}

/// Open a narrower schema using physical Parquet leaf ordinals, in file order.
/// Include filter inputs as well as outputs. Query paths are relative to the
/// resulting schema. This can project struct children inside repeated fields,
/// where a scan path cannot descend. Maps require both key and value.
pub fn open_projected(object: u32, len: u64, session: &VortexSession, leaves: Vec<usize>) -> Cell<Arc<Plan>> {
    open_file(object, len, session, Some(leaves), File::plan)
}

/// Bind the physical file to a table while the footer and field IDs are available.
pub fn open_with(
    object: u32, len: u64, session: &VortexSession,
    bind: impl Fn(Arc<File>) -> VortexResult<Arc<Plan>> + Send + Sync + 'static,
) -> Cell<Arc<Plan>> {
    open_file(object, len, session, None, bind)
}

fn open_file(
    object: u32, len: u64, session: &VortexSession, leaves: Option<Vec<usize>>,
    bind: impl Fn(Arc<File>) -> VortexResult<Arc<Plan>> + Send + Sync + 'static,
) -> Cell<Arc<Plan>> {
    let session = session.clone();
    let tail = len - tail_len(len)..len;
    let first = Span { object, offset: tail.start, len: (len - tail.start) as u32 };
    Cell::read((first, None::<Span>), move |(last, prefix)| {
        let err = |e| vortex_err!("{e}");
        let mut decoder = ParquetMetaDataPushDecoder::try_new(len)
            .map_err(err)?
            .with_page_index_policy(PageIndexPolicy::Skip);
        let last = last.clone().into_bytes();
        decoder.push_range(tail.clone(), last.clone()).map_err(err)?;
        if let Some(rest) = prefix {
            // The footer is contiguous, so the only thing ever missing is what precedes the tail.
            let rest = rest.clone().into_bytes();
            let whole = [&rest[..], &last[..]].concat();
            decoder.clear_all_ranges();
            decoder.push_range(len - whole.len() as u64..len, whole.into()).map_err(err)?;
        }
        let metadata = match decoder.try_decode().map_err(err)? {
            DecodeResult::Data(metadata) => Arc::new(metadata),
            DecodeResult::NeedsData(ranges) if prefix.is_none() => {
                let start = ranges.iter().map(|r| r.start).min().unwrap_or(0);
                let missing = Span { object, offset: start, len: u32::try_from(tail.start - start)? };
                return Ok(Step::More(missing));
            }
            _ => return Err(vortex_err!("Parquet footer is incomplete")),
        };
        let weight = metadata.memory_size() + last.len();
        let schema = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
        let footer = Footer { object, len, metadata, schema, session: session.clone(), tail: (tail.start, last) };
        Ok(Step::Ready(bind(File::new(Arc::new(footer), leaves.as_deref())?)?, weight))
    })
}
