//! Vortex footer dependencies beyond the opening tail.

use std::ops::ControlFlow;

use vortex_array::ExecutionCtx;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::{DeserializeStep, Footer, FooterDeserializer};
use vortex_session::VortexSession;

use scandal::format::{FetchDecode, ResidentBytes};
use scandal::io::{ByteRead, ObjectId, ReadTarget};

pub(super) struct FooterRead {
    target: ReadTarget,
    size: u64,
    input: FooterInput,
}

enum FooterInput {
    Prefix(Box<FooterDeserializer>),
    Replace(VortexSession),
}

type Step = ControlFlow<(Footer, ByteBuffer), FooterRead>;

impl FooterRead {
    pub(super) fn start(
        object: ObjectId,
        size: u64,
        tail: ByteBuffer,
        session: VortexSession,
        replace: bool,
    ) -> VortexResult<Step> {
        let decoder = Footer::deserializer(tail, session.clone()).with_size(size);
        Self::advance(object, size, decoder, replace.then_some(session))
    }

    fn advance(
        object: ObjectId,
        size: u64,
        mut decoder: FooterDeserializer,
        replace: Option<VortexSession>,
    ) -> VortexResult<Step> {
        match decoder.deserialize()? {
            DeserializeStep::NeedMoreData { offset, len } => {
                let (bytes, input) = if let Some(session) = replace {
                    // prefix_data allocates a second complete tail. Drop the
                    // first grant before requesting a contiguous replacement.
                    let bytes = size
                        .checked_sub(offset)
                        .filter(|&n| n > decoder.buffer().len() as u64)
                        .and_then(|n| u32::try_from(n).ok())
                        .ok_or_else(|| vortex_err!("invalid extended footer range"))?;
                    (bytes, FooterInput::Replace(session))
                } else {
                    let bytes = u32::try_from(len)
                        .map_err(|e| vortex_err!("footer prefix len overflow: {e}"))?;
                    (bytes, FooterInput::Prefix(Box::new(decoder)))
                };
                Ok(ControlFlow::Continue(Self {
                    target: ReadTarget::new(object, ByteRead::range(offset, bytes)),
                    size,
                    input,
                }))
            }
            DeserializeStep::NeedFileSize => {
                vortex_bail!("FooterDeserializer requested file_size after with_size")
            }
            DeserializeStep::Done(footer) => {
                for (idx, spec) in footer.segment_map().iter().enumerate() {
                    let end = spec
                        .offset
                        .checked_add(u64::from(spec.length))
                        .ok_or_else(|| vortex_err!("SegmentId({idx}) range overflowed u64"))?;
                    if end > size {
                        vortex_bail!(
                            "SegmentId({idx}) range {}..{end} exceeds Vortex file size {size}",
                            spec.offset
                        );
                    }
                }
                Ok(ControlFlow::Break((footer, decoder.buffer().clone())))
            }
        }
    }
}

impl FetchDecode for FooterRead {
    type Output = Step;

    fn targets(&self) -> &[ReadTarget] {
        std::slice::from_ref(&self.target)
    }

    fn extent(&self) -> Option<(ObjectId, u64)> {
        Some((self.target.object, self.size))
    }

    fn decode(
        self,
        buffers: Vec<BufferHandle>,
        _: &ResidentBytes<'_>,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Step> {
        let bytes = buffers
            .first()
            .and_then(|handle| handle.as_host_opt().cloned())
            .ok_or_else(|| vortex_err!("expected host buffer for Vortex footer read"))?;
        match self.input {
            FooterInput::Prefix(mut decoder) => {
                decoder.prefix_data(bytes);
                Self::advance(self.target.object, self.size, *decoder, None)
            }
            FooterInput::Replace(session) => {
                Self::start(self.target.object, self.size, bytes, session, true)
            }
        }
    }
}
