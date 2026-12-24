//! First reads for footer discovery and bound opens.

use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::FileFormat;
use crate::io::{ByteRead, FetchPriority, IoScheduler, ObjectId, PhysicalReadResult, ReadTarget};
use crate::plan::IoContext;

/// How the metadata at the end of a file relates to its extent.
#[derive(Clone, Copy, Debug)]
pub enum FooterLayout {
    /// The footer describes repeated units and grows with the file.
    SizeScaled,
    /// Use the transfer estimate, covering at least the fixed trailer.
    Transfer {
        /// Bytes required to parse the trailer.
        minimum: u32,
    },
}

impl FooterLayout {
    /// Default window for compact files with size-scaled metadata.
    pub const SMALL_FILE_TAIL: u32 = 64 * 1024;

    fn window(
        self,
        size: Option<u64>,
        explicit: Option<u32>,
        estimate: impl FnOnce() -> u32,
    ) -> u32 {
        let bytes = match self {
            Self::Transfer { minimum } => explicit.unwrap_or_else(estimate).max(minimum),
            Self::SizeScaled => explicit.unwrap_or_else(|| match size {
                Some(n) if n >= 256 << 20 => 4 << 20,
                Some(n) if n >= 16 << 20 => 512 << 10,
                Some(_) => Self::SMALL_FILE_TAIL,
                None => estimate(),
            }),
        };
        size.and_then(|n| u32::try_from(n).ok())
            .map_or(bytes, |n| bytes.min(n))
    }
}

#[derive(Clone, Copy)]
enum Extent {
    // A listing can bound the reservation but cannot locate the end of a revision.
    Hint(Option<u64>),
    Verified(u64),
}

impl Extent {
    fn read(
        self,
        layout: FooterLayout,
        explicit: Option<u32>,
        estimate: impl FnOnce(Option<u64>) -> u32,
    ) -> ByteRead {
        let size = match self {
            Self::Hint(size) => size,
            Self::Verified(end) => Some(end),
        };
        let len = layout.window(size, explicit, || estimate(size));
        match self {
            Self::Verified(end) => ByteRead::range(end - u64::from(len), len),
            Self::Hint(_) => ByteRead::suffix(len.max(1)),
        }
    }
}

impl IoContext<'_> {
    /// Probe an isolated discovery route. The host verifies the response
    /// metadata before forwarding bytes with [`Self::set_opening_tail`].
    /// `None` asks the host to resolve the descriptor another way.
    pub async fn read_opening_tail(
        &mut self,
        id: ObjectId,
        format: &dyn FileFormat,
        size: Option<u64>,
    ) -> VortexResult<Option<ByteBuffer>> {
        let Some(layout) = format.footer_layout() else {
            return Ok(None);
        };
        self.fetch_tail(id, layout, Extent::Hint(size), None)
            .await
            .map(Some)
    }

    /// Check that decoder offsets refer to the same end as the registered
    /// object. A range response can establish the length for the first time.
    pub fn check_footer_extent(&self, id: ObjectId, expected: u64) -> VortexResult<()> {
        self.scheduler().check_footer_extent(id, expected)
    }

    /// Start a bound open, consuming a matching forwarded suffix once.
    /// Pass only a verified length. Without one the suffix response establishes it.
    pub async fn read_footer_tail(
        &mut self,
        id: ObjectId,
        layout: FooterLayout,
        verified_size: Option<u64>,
        explicit: Option<u32>,
    ) -> VortexResult<ByteBuffer> {
        let end = verified_size.or_else(|| self.scheduler().object_len(id));
        if let Some(size) = end {
            self.check_footer_extent(id, size)?;
        }
        if let Some(bytes) = self.take_opening_tail(id) {
            return Ok(bytes);
        }
        let bytes = self
            .fetch_tail(
                id,
                layout,
                end.map_or(Extent::Hint(None), Extent::Verified),
                explicit,
            )
            .await?;
        if let Some(size) = end {
            self.check_footer_extent(id, size)?;
        }
        Ok(bytes)
    }

    async fn fetch_tail(
        &mut self,
        id: ObjectId,
        layout: FooterLayout,
        extent: Extent,
        explicit: Option<u32>,
    ) -> VortexResult<ByteBuffer> {
        let read = extent.read(layout, explicit, |size| {
            self.scheduler().recommended_footer_tail_bytes(id, size)
        });
        let handles = self
            .submit_fetch([ReadTarget::new(id, read)], FetchPriority::Pioneer)
            .wait()
            .await?;
        let bytes = handles
            .first()
            .and_then(|tail| tail.as_host_opt().cloned())
            .ok_or_else(|| vortex_err!("missing host buffer for footer tail"))?;
        if let ByteRead::Range { len_bytes: len, .. } = read {
            vortex_ensure!(
                bytes.len() as u64 == u64::from(len),
                "unexpected footer range length"
            );
        }
        Ok(bytes)
    }
}

impl IoScheduler {
    pub(crate) fn check_footer_extent(&self, id: ObjectId, expected: u64) -> VortexResult<()> {
        if self.object_len(id).is_some_and(|size| size != expected) {
            return Err(PhysicalReadResult::object_conflict(
                "footer extent disagrees with bound object length",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{ByteRead, Extent, FooterLayout, IoContext};
    use crate::host::{HostIoDriver, MemoryObjectDriver};
    use crate::io::PhysicalReadResult;
    use crate::io::{IoLimits, IoScheduler, ObjectSpec};
    use futures::FutureExt;
    use std::sync::Arc;
    use vortex_buffer::ByteBuffer;
    use vortex_error::{VortexResult, vortex_err};

    #[test]
    fn a_stale_extent_cannot_rebase_or_consume_forwarded_bytes() -> VortexResult<()> {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let id = scheduler.register(ObjectSpec::nvme("bound", Some(1000)));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        io.set_opening_tail(id, ByteBuffer::zeroed(64))?;
        for end in [900, 1000] {
            let tail = io
                .read_footer_tail(id, FooterLayout::SizeScaled, Some(end), None)
                .now_or_never()
                .ok_or_else(|| vortex_err!("unexpected transfer"))?;
            if end == 900 {
                assert!(tail.is_err());
            } else {
                assert_eq!(tail?.len(), 64);
            }
        }
        assert!(!scheduler.has_pending_io());
        Ok(())
    }

    #[test]
    fn a_range_response_cannot_publish_a_prefix_as_the_footer() -> VortexResult<()> {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let id = scheduler.register(ObjectSpec::nvme("unknown", None));
        let driver = MemoryObjectDriver::new();
        driver.insert(id, vec![0; 1000].into());
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let mut read =
            std::pin::pin!(io.read_footer_tail(id, FooterLayout::SizeScaled, Some(900), None));
        assert!(read.as_mut().now_or_never().is_none());
        assert_eq!(driver.drive_sync(&scheduler, 1)?, 1);
        let result = read
            .now_or_never()
            .ok_or_else(|| vortex_err!("stalled range"))?;
        assert!(result.as_ref().is_err_and(PhysicalReadResult::conflicts));
        Ok(())
    }

    #[test]
    fn hints_bound_suffixes_but_only_verified_lengths_locate_ranges() {
        for (end, len) in [
            (7_u64, 7_u32),
            ((16 << 20) - 1, 64 << 10),
            (16 << 20, 512 << 10),
            ((256 << 20) - 1, 512 << 10),
            (256 << 20, 4 << 20),
            (1 << 36, 4 << 20),
        ] {
            let read = |extent: Extent| extent.read(FooterLayout::SizeScaled, None, |_| 123);
            assert_eq!(read(Extent::Hint(Some(end))), ByteRead::suffix(len));
            assert_eq!(
                read(Extent::Verified(end)),
                ByteRead::range(end - u64::from(len), len)
            );
        }
        assert_eq!(
            Extent::Hint(None).read(FooterLayout::SizeScaled, None, |_| 123),
            ByteRead::suffix(123)
        );
        let layout = FooterLayout::Transfer { minimum: 8 };
        assert_eq!(
            Extent::Verified(40).read(layout, Some(1), |_| 123),
            ByteRead::range(32, 8)
        );
        assert_eq!(
            Extent::Hint(Some(4)).read(layout, Some(16), |_| 123),
            ByteRead::suffix(4)
        );
    }
}
