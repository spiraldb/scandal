//! Keep positional file statistics in their verified buffer. The upstream
//! footer constructor otherwise resolves every field type to read them.
use std::sync::{Arc, OnceLock};

use vortex_array::ArrayId;
use vortex_array::dtype::DType;
use vortex_array::flatbuffers::FlatBuffer;
use vortex_array::scalar::Scalar;
use vortex_array::stats::StatsSet;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_file::flatbuffers::footer as fb;
use vortex_file::{
    DeserializeStep, EOF_SIZE, FileStatistics, Footer, MAGIC_BYTES, SegmentSpec, VERSION,
};
use vortex_layout::layouts::file_stats::{AggregateStat, AggregateStats};
use vortex_layout::{LayoutId, layout_from_flatbuffer_with_options};
use vortex_session::VortexSession;
use vortex_session::registry::ReadContext;

pub(super) struct Columns {
    bytes: ByteBuffer,
    fields: Box<[OnceLock<Option<AggregateStats>>]>,
}

impl Columns {
    fn table(&self) -> fb::FileStatistics<'_> {
        // SAFETY: constructed only after root::<FileStatistics> verified this
        // exact immutable slice. Neither offsets nor bytes can change.
        unsafe { flatbuffers::root_unchecked::<fb::FileStatistics>(&self.bytes) }
    }

    pub fn sorted(&self) -> impl Iterator<Item = usize> + '_ {
        self.table()
            .field_stats()
            .into_iter()
            .flat_map(|fields| fields.iter())
            .enumerate()
            .filter_map(|(i, f)| {
                (f.is_sorted() == Some(true) || f.is_strict_sorted() == Some(true)).then_some(i)
            })
    }

    pub fn get(&self, i: usize, dtype: &DType, session: &VortexSession) -> Option<&AggregateStats> {
        self.fields
            .get(i)?
            .get_or_init(|| {
                let field = self.table().field_stats()?.get(i);
                let set = StatsSet::from_flatbuffer(&field, dtype, session).ok()?;
                Some(AggregateStats::new(
                    set.iter()
                        .filter_map(|(stat, value)| {
                            let ty = stat.dtype(dtype)?;
                            let scalar = value
                                .clone()
                                .map(|v| Scalar::try_new(ty.clone(), Some(v)))
                                .transpose()
                                .ok()?;
                            Some(AggregateStat::from_value(stat.aggregate_fn()?, scalar))
                        })
                        .collect(),
                ))
            })
            .as_ref()
    }
}

pub(super) fn read(
    tail: &ByteBuffer,
    len: u64,
    session: VortexSession,
) -> VortexResult<(DeserializeStep, Option<Columns>, usize)> {
    let end = tail
        .len()
        .checked_sub(EOF_SIZE)
        .ok_or_else(|| vortex_err!("short trailer"))?;
    let eof = &tail[end..];
    vortex_ensure!(
        eof[4..] == MAGIC_BYTES && u16::from_le_bytes([eof[0], eof[1]]) == VERSION,
        "invalid Vortex trailer"
    );
    let start = end
        .checked_sub(u16::from_le_bytes([eof[2], eof[3]]) as usize)
        .ok_or_else(|| vortex_err!("short postscript"))?;
    let ps = flatbuffers::root::<fb::Postscript>(&tail[start..end])?;
    // The upstream reader validates user-defined metadata keys and ranges.
    if ps.metadata().is_some_and(|m| !m.is_empty()) {
        let step = Footer::deserializer(tail.clone(), session)
            .with_size(len)
            .deserialize()?;
        let weight = match &step {
            DeserializeStep::Done(f) => f.approx_byte_size().unwrap_or_default(),
            _ => 0,
        };
        return Ok((step, None, weight));
    }
    let dtype = ps.dtype().ok_or_else(|| vortex_err!("missing dtype"))?;
    let layout = ps.layout().ok_or_else(|| vortex_err!("missing layout"))?;
    let footer = ps.footer().ok_or_else(|| vortex_err!("missing footer"))?;
    let base = len
        .checked_sub(tail.len() as u64)
        .ok_or_else(|| vortex_err!("oversize trailer"))?;
    let mut offset = base;
    for s in [Some(dtype), Some(layout), Some(footer), ps.statistics()]
        .into_iter()
        .flatten()
    {
        Alignment::try_from_untrusted_exponent(s.alignment_exponent())?;
        offset = offset.min(s.offset());
    }
    if offset < base {
        return Ok((
            DeserializeStep::NeedMoreData {
                offset,
                len: usize::try_from(base - offset)?,
            },
            None,
            0,
        ));
    }
    let bytes = |s: fb::PostscriptSegment<'_>| -> VortexResult<ByteBuffer> {
        let start = usize::try_from(s.offset() - base)?;
        let end = start
            .checked_add(s.length() as usize)
            .filter(|&e| e <= tail.len())
            .ok_or_else(|| vortex_err!("segment outside file"))?;
        Ok(tail.slice_unaligned(start..end))
    };
    let dtype = DType::from_flatbuffer(FlatBuffer::align_from(bytes(dtype)?), &session)?;
    let raw = bytes(footer)?;
    let fb = flatbuffers::root::<fb::Footer>(&raw)?;
    let arrays = ReadContext::new(
        fb.array_specs()
            .into_iter()
            .flat_map(|v| v.iter())
            .map(|s| ArrayId::new(s.id()))
            .collect::<Arc<[_]>>(),
    );
    let layouts = ReadContext::new(
        fb.layout_specs()
            .into_iter()
            .flat_map(|v| v.iter())
            .map(|s| LayoutId::new(s.id()))
            .collect::<Arc<[_]>>(),
    );
    let layout = bytes(layout)?;
    let weight = layout.len() + raw.len();
    let root = layout_from_flatbuffer_with_options(
        FlatBuffer::align_from(layout),
        &dtype,
        &layouts,
        &arrays,
        &session,
        session.allows_unknown(),
    )?;
    let segments = fb
        .segment_specs()
        .ok_or_else(|| vortex_err!("missing segments"))?
        .iter()
        .map(SegmentSpec::try_from)
        .collect::<VortexResult<Vec<_>>>()?;
    vortex_ensure!(
        segments.is_sorted_by_key(|s| s.offset),
        "unordered segments"
    );
    let mut columns = None;
    let stats = ps.statistics().and_then(|s| {
        let data = bytes(s).ok()?;
        let table = flatbuffers::root::<fb::FileStatistics>(&data).ok()?;
        if table.entry_sets().is_none()
            && let DType::Struct(fields, _) = &dtype
        {
            let n = table.field_stats()?.len();
            if n == fields.nfields() {
                columns = Some(Columns {
                    bytes: data,
                    fields: (0..n).map(|_| OnceLock::new()).collect(),
                });
            }
            return None;
        }
        FileStatistics::from_flatbuffer(&table, &dtype, &session).ok()
    });
    Ok((
        DeserializeStep::Done(Footer::new(root, segments.into(), stats, arrays)),
        columns,
        weight,
    ))
}

#[cfg(test)]
mod tests;
