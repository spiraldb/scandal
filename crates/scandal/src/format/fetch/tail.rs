//! Exact slices of a retained suffix and any missing prefix.

use std::ops::Range;

use bytes::{Bytes, BytesMut};
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::io::{ByteRead, ObjectId, ReadTarget};

/// The retained suffix of a metadata region, in object coordinates.
/// Rebind the object when a reusable file enters a new execution.
#[derive(Debug, Clone)]
pub struct RetainedTail {
    object: ObjectId,
    start: u64,
    bytes: Bytes,
}

impl RetainedTail {
    /// Retain a suffix starting at `start` in `object` coordinates.
    #[must_use]
    pub fn new(object: ObjectId, start: u64, bytes: Bytes) -> Self {
        Self {
            object,
            start,
            bytes,
        }
    }

    /// First object offset covered by the retained suffix.
    #[must_use]
    pub fn start(&self) -> u64 {
        self.start
    }

    /// The byte range strictly before the retained suffix, if any. Reject
    /// requests outside the declared region before issuing an unrelated read.
    pub fn missing_range(&self, range: Range<u64>) -> VortexResult<Option<Range<u64>>> {
        vortex_ensure!(
            range.start <= range.end
                && range.end.saturating_sub(self.start) <= self.bytes.len() as u64,
            "metadata range outside retained extent"
        );
        let end = self.start.min(range.end);
        if end <= range.start {
            return Ok(None);
        }
        Ok(Some(range.start..end))
    }

    /// The part strictly before the suffix as a single [`ReadTarget`], if any.
    pub fn missing(&self, range: Range<u64>) -> VortexResult<Option<ReadTarget>> {
        let Some(missing) = self.missing_range(range)? else {
            return Ok(None);
        };
        Ok(Some(ReadTarget::new(
            self.object,
            ByteRead::range(missing.start, u32::try_from(missing.end - missing.start)?),
        )))
    }

    /// Consume one buffer per missing prefix in declaration order.
    /// Only a range crossing the boundary needs a contiguous copy.
    pub fn resolve(
        &self,
        range: Range<u64>,
        buffers: &mut impl Iterator<Item = BufferHandle>,
    ) -> VortexResult<Bytes> {
        let missing = self.missing_range(range.clone())?;
        let start = usize::try_from(range.start.saturating_sub(self.start))?;
        let end = usize::try_from(range.end.saturating_sub(self.start))?;
        let tail = self.bytes.slice(start..end);
        let Some(missing) = missing else {
            return Ok(tail);
        };
        let prefix = buffers
            .next()
            .ok_or_else(|| vortex_err!("missing metadata prefix"))?
            .try_into_host_sync()?
            .into_bytes();
        vortex_ensure!(
            prefix.len() as u64 == missing.end - missing.start,
            "incorrect metadata prefix length"
        );
        if tail.is_empty() {
            return Ok(prefix);
        }
        let mut bytes = BytesMut::with_capacity(usize::try_from(range.end - range.start)?);
        bytes.extend_from_slice(&prefix);
        bytes.extend_from_slice(&tail);
        Ok(bytes.freeze())
    }
}
