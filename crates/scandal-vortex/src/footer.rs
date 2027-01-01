//! Keep positional file statistics in their verified buffer. The upstream
//! footer constructor otherwise resolves every field type to read them.
pub(crate) mod binding;
mod partials;
use std::sync::{Arc, OnceLock};

use scandal::plan::{FieldOrdinal, Span, Step};
use vortex_array::ArrayId;
use vortex_array::dtype::DType;
use vortex_array::flatbuffers::FlatBuffer;
use vortex_array::scalar::Scalar;
use vortex_array::stats::StatsSet;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_file::flatbuffers::footer as fb;
use vortex_file::{EOF_SIZE, Footer, MAGIC_BYTES, SegmentSpec, VERSION};
use vortex_layout::layouts::file_stats::{AggregateStat, AggregateStats};
use vortex_layout::{LayoutId, layout_from_flatbuffer_with_options};
use vortex_session::VortexSession;
use vortex_session::registry::ReadContext;

pub(super) struct Columns {
    bytes: ByteBuffer,
    partials: Option<partials::Partials>,
    fields: Box<[OnceLock<Option<AggregateStats>>]>,
}

impl Columns {
    fn table(&self) -> fb::FileStatistics<'_> {
        // SAFETY: constructed only after root::<FileStatistics> verified this
        // exact immutable slice. Neither offsets nor bytes can change.
        unsafe { flatbuffers::root_unchecked::<fb::FileStatistics>(&self.bytes) }
    }

    pub fn nested(
        &self,
        path: &[FieldOrdinal],
        root: &DType,
        session: &VortexSession,
    ) -> Option<(AggregateStats, DType)> {
        let partials = self.partials.as_ref()?;
        let mut dtype = root.clone();
        for field in path {
            if dtype.is_nullable() {
                return None;
            }
            dtype = dtype.as_struct_fields_opt()?.field_by_index(field.0)?;
        }
        Some((partials.decode(self.table(), path, &dtype, session)?, dtype))
    }

    pub fn sorted(&self, i: usize, dtype: &DType, session: &VortexSession) -> bool {
        if i >= self.fields.len() {
            return false;
        }
        if self.partials.is_none() {
            return self.table().field_stats().is_some_and(|fields| {
                let f = fields.get(i);
                f.is_sorted() == Some(true) || f.is_strict_sorted() == Some(true)
            });
        }
        dtype
            .as_struct_fields()
            .field_by_index(i)
            .and_then(|ty| self.get(i, &ty, session))
            .is_some_and(|a| {
                a.iter().any(|e| {
                    e.aggregate_fn()
                        .is::<vortex_array::aggregate_fn::fns::is_sorted::IsSorted>()
                        && e.value()
                            .as_ref()
                            .as_exact()
                            .and_then(|v| v.as_bool_opt()?.value())
                            == Some(true)
                })
            })
    }

    pub fn get(&self, i: usize, dtype: &DType, session: &VortexSession) -> Option<&AggregateStats> {
        self.fields
            .get(i)?
            .get_or_init(|| {
                if let Some(p) = &self.partials {
                    return p.decode(self.table(), &[FieldOrdinal(i)], dtype, session);
                }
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

/// Physical metadata. Layout plugins, extension types and aggregate
/// decoders are selected by the session opening this file.
pub(super) struct Parsed {
    pub tail: ByteBuffer,
    schema: FlatBuffer,
    plain: Option<DType>,
    layout: FlatBuffer,
    arrays: ReadContext,
    layouts: ReadContext,
    segments: Arc<[SegmentSpec]>,
    statistics: Option<ByteBuffer>,
    binding: arc_swap::ArcSwapOption<binding::Binding>,
}

pub(super) fn read(tail: ByteBuffer, len: u64) -> VortexResult<Step<Parsed, Vec<Span>>> {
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
    // The scan does not expose user metadata. Still enforce the V1 key,
    // alignment and segment bounds checks before accepting the file.
    if let Some(meta) = ps.metadata() {
        vortex_ensure!(meta.len() <= 16, "too many metadata entries");
        for (i, m) in meta.iter().enumerate() {
            let key = m.key();
            vortex_ensure!(
                (1..=64).contains(&key.len()) && meta.iter().take(i).all(|p| p.key() != key),
                "invalid metadata key"
            );
            let seg = m.segment();
            let align = Alignment::try_from_untrusted_exponent(seg.alignment_exponent())?;
            vortex_ensure!(
                align.is_offset_aligned(usize::try_from(seg.offset())?)
                    && seg
                        .offset()
                        .checked_add(u64::from(seg.length()))
                        .is_some_and(|e| e <= len),
                "invalid metadata segment"
            );
        }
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
        return Ok(Step::More(vec![Span {
            object: 0,
            offset,
            len: u32::try_from(base - offset)?,
        }]));
    }
    let bytes = |s: fb::PostscriptSegment<'_>| -> VortexResult<ByteBuffer> {
        let start = usize::try_from(s.offset() - base)?;
        let end = start
            .checked_add(s.length() as usize)
            .filter(|&e| e <= tail.len())
            .ok_or_else(|| vortex_err!("segment outside file"))?;
        Ok(tail.slice_unaligned(start..end))
    };
    let schema = FlatBuffer::align_from(bytes(dtype)?);
    let plain = DType::from_flatbuffer(schema.clone(), &VortexSession::empty()).ok();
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
    let weight = tail.len() + layout.len() + raw.len();
    let statistics = ps.statistics().and_then(|s| bytes(s).ok());
    Ok(Step::Ready(
        Parsed {
            tail,
            schema,
            plain,
            layout: FlatBuffer::align_from(layout),
            arrays,
            layouts,
            segments: segments.into(),
            statistics,
            binding: Default::default(),
        },
        weight,
    ))
}

#[cfg(test)]
thread_local! {
    static BINDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl Parsed {
    pub fn bind(&self, session: &VortexSession) -> VortexResult<(Footer, Option<Columns>)> {
        #[cfg(test)]
        BINDS.set(BINDS.get() + 1);
        let dtype = match &self.plain {
            Some(dtype) => dtype.clone(),
            None => DType::from_flatbuffer(self.schema.clone(), session)?,
        };
        let root = layout_from_flatbuffer_with_options(
            self.layout.clone(),
            &dtype,
            &self.layouts,
            &self.arrays,
            session,
            session.allows_unknown(),
        )?;
        let columns = self.statistics.clone().and_then(|data| {
            let table = flatbuffers::root::<fb::FileStatistics>(&data).ok()?;
            let n = dtype.as_struct_fields_opt()?.nfields();
            let partials = if table.entry_sets().is_some() {
                // SAFETY: DType::from_flatbuffer verified this same immutable schema.
                let view = unsafe {
                    flatbuffers::root_unchecked::<vortex_array::flatbuffers::dtype::DType>(
                        &self.schema,
                    )
                };
                Some(partials::Partials::index(table, view, session)?)
            } else {
                if table.field_stats()?.len() != n {
                    return None;
                }
                None
            };
            Some(Columns {
                bytes: data,
                partials,
                fields: (0..n).map(|_| OnceLock::new()).collect(),
            })
        });
        Ok((
            Footer::new(root, Arc::clone(&self.segments), None, self.arrays.clone()),
            columns,
        ))
    }
}

#[cfg(test)]
mod tests;
