//! From the end of a file to its plan.

use std::ops::Range;
use std::sync::Arc;

use parquet::DecodeResult;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder};
use scandal_next::plan::{Cell, Plan, Span, Step};
use scandal_parquet::ParquetSchemaMap;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::file::File;
use crate::precision::Precision;

/// What every part of a file's plan can use without a read.
pub(crate) struct Footer {
    pub object: u32,
    pub len: u64,
    pub metadata: Arc<ParquetMetaData>,
    pub schema: ParquetSchemaMap,
    pub precision: Vec<Vec<Precision>>,
    pub session: VortexSession,
}

impl Footer {
    pub fn need(&self, range: &Range<u64>) -> VortexResult<Span> {
        let len = u32::try_from(range.end - range.start)
            .map_err(|_| vortex_err!("Parquet byte range {range:?} is over 4 GiB"))?;
        Ok(Span { object: self.object, offset: range.start, len })
    }
}

/// The plan of one file of `len` bytes.
pub fn open(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    open_with(object, len, session, File::plan)
}

/// The plan of [`open`] with lists of plain values as their offsets and their elements, for a
/// frontier on the seam. The present engine reads a list whole and takes the plan of [`open`];
/// this goes when that engine does, and `open` then gives these plans.
pub fn open_apart(object: u32, len: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    open_file(object, len, session, None, true, File::plan)
}

/// Open a narrower schema using physical Parquet leaf ordinals, in file order.
/// Include filter inputs as well as outputs. Query paths are relative to the
/// resulting schema. This can project struct children inside repeated fields,
/// where a scan path cannot descend. Maps require both key and value.
pub fn open_projected(object: u32, len: u64, session: &VortexSession, leaves: Vec<usize>) -> Cell<Arc<Plan>> {
    open_file(object, len, session, Some(leaves), false, File::plan)
}

/// Bind the physical file to a table while the footer and field IDs are available.
pub fn open_with(
    object: u32, len: u64, session: &VortexSession,
    bind: impl Fn(Arc<File>) -> VortexResult<Plan> + Send + Sync + 'static,
) -> Cell<Arc<Plan>> {
    open_file(object, len, session, None, false, bind)
}

fn open_file(
    object: u32, len: u64, session: &VortexSession, leaves: Option<Vec<usize>>, apart: bool,
    bind: impl Fn(Arc<File>) -> VortexResult<Plan> + Send + Sync + 'static,
) -> Cell<Arc<Plan>> {
    let session = session.clone();
    let first = Span::footer(object, len);
    let tail = first.offset..len;
    Cell::read((first, None::<Span>), move |(last, prefix)| {
        let err = |e| vortex_err!("{e}");
        let mut decoder = ParquetMetaDataPushDecoder::try_new(len)
            .map_err(err)?
            .with_page_index_policy(PageIndexPolicy::Skip);
        let last = last.clone().into_bytes();
        decoder.push_range(tail.clone(), last.clone()).map_err(err)?;
        let mut footer_bytes = last.clone();
        if let Some(rest) = prefix {
            // The footer is contiguous, so the only thing ever missing is what precedes the tail.
            let rest = rest.clone().into_bytes();
            let whole = [&rest[..], &last[..]].concat();
            decoder.clear_all_ranges();
            footer_bytes = whole.into();
            decoder.push_range(len - footer_bytes.len() as u64..len, footer_bytes.clone()).map_err(err)?;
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
        let precision = Precision::footer(&footer_bytes).unwrap_or_default();
        let weight = metadata.memory_size() + last.len()
            + precision.iter().map(|v| size_of_val(v) + size_of_val(v.as_slice())).sum::<usize>();
        let schema = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
        let footer = Footer { object, len, metadata, schema, precision, session: session.clone() };
        let plan = bind(File::new(Arc::new(footer), leaves.as_deref(), apart)?)?;
        Ok(Step::Ready(Arc::new(plan.holding_bytes(object, tail.start, last.into())), weight))
    })
}
