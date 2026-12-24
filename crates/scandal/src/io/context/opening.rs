//! Initial access to a header followed by fixed-size physical blocks.
use super::IoContext;
use crate::io::IoScope;
use crate::io::scheduler::ReadAheadLease;
use crate::io::{ByteRead, FetchPriority, IoIntent, IoRequest, ObjectId, ReadHint, ReadTarget};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

/// A complete image needs no further reads. A header leaves physical
/// pointers to follow while the scheduler keeps likely inputs available.
pub enum OpeningBlocks<'a> {
    Image(ByteBuffer),
    Header {
        bytes: ByteBuffer,
        lookahead: BlockLookahead<'a>,
    },
}

/// Optional blocks are tied to the discovery scope, never to the cached plan.
pub struct BlockLookahead<'a> {
    scope: &'a IoScope,
    object: ObjectId,
    interests: Vec<ReadAheadLease>,
    reserved: usize,
    bound_width: u64,
    credit_width: u64,
}

impl BlockLookahead<'_> {
    /// Withdraw incompatible guesses. They may still be in flight, so
    /// their credit cannot be spent again by a later offer.
    pub fn bind_width(&mut self, width: u64) {
        if self.bound_width != width {
            self.interests.clear();
            self.bound_width = width;
            self.credit_width = self.credit_width.max(width);
        }
    }

    /// Offer the physical locations in a directory. The next required
    /// fetch publishes both together. Tail blocks and successive offers
    /// share a single allowance, even if a previous offer is still in flight.
    pub fn offer_directory(
        &mut self,
        io: &mut IoContext<'_>,
        loaded: usize,
        width: u64,
        offsets: impl ExactSizeIterator<Item = u64>,
    ) {
        if !std::ptr::eq(self.scope, io.scope)
            || !io.prefer_parallel_discovery(self.object)
            || !io.admit_directory_batch(loaded.saturating_add(offsets.len()), width)
        {
            return;
        }
        let capacity = io.lookahead_slots(self.object, self.credit_width.max(width));
        let count = offsets.len().min(capacity.saturating_sub(self.reserved));
        let Ok(width @ 1..) = u32::try_from(width) else {
            return;
        };
        if count > 0 {
            // Entries beyond the active allowance may ride an adjacent
            // transfer. They cannot occupy another physical slot.
            self.interests.push(io.stage_blocks(
                count,
                offsets.map(|start| ReadTarget::new(self.object, ByteRead::range(start, width))),
            ));
            self.reserved += count;
        }
    }

    /// A missed, declined or late offer never holds up a required dependency.
    pub fn resident(&self, target: ReadTarget) -> Option<ByteBuffer> {
        self.interests
            .iter()
            .flat_map(ReadAheadLease::ready)
            .find(|((key, _), _)| *key == target)?
            .1
            .as_host_opt()
            .cloned()
    }
}

impl<'a> IoContext<'a> {
    // Keep one physical slot and one block of credit free for a pointer
    // that turns out to be outside the directory. Coalescing can shrink
    // this footprint but cannot be assumed before dispatch.
    fn lookahead_slots(&self, object: ObjectId, width: u64) -> usize {
        let limits = self.scheduler().limits();
        let Some(spec) = self.scheduler().object_spec(object) else {
            return 0;
        };
        let slots = limits.concurrency.min(spec.concurrency);
        let credit = if limits.in_flight_bytes == 0 {
            slots
        } else {
            let Ok(width) = usize::try_from(width) else {
                return 0;
            };
            limits
                .in_flight_bytes
                .checked_div(width)
                .unwrap_or_default()
        };
        slots.min(credit).saturating_sub(1)
    }

    fn stage_blocks(
        &mut self,
        count: usize,
        targets: impl Iterator<Item = ReadTarget>,
    ) -> ReadAheadLease {
        let requests: Vec<_> = targets
            .map(|target| IoRequest::new(target, IoIntent::Hint(ReadHint::Prefetch)))
            .collect();
        ReadAheadLease::stage_with_hints(self.scope.scheduler(), self.session, &requests, count)
    }

    /// Start discovery synchronously. Only an explicitly sized whole image
    /// replaces the header. A tail block has no completion slot until the
    /// decoder actually requests that block through ordinary demand.
    pub fn read_opening_blocks(
        &mut self,
        object: ObjectId,
        header_bytes: u32,
        block_bytes: u64,
        whole_limit: u64,
        tail_blocks: usize,
    ) -> impl Future<Output = VortexResult<OpeningBlocks<'a>>> + Send + 'a + use<'a> {
        let scheduler = self.scope.scheduler();
        let extent = scheduler
            .object_len(object)
            .filter(|&len| len >= u64::from(header_bytes))
            .filter(|_| !scheduler.budget().is_some_and(|b| b.reserves_host_io()));
        let whole = extent
            .filter(|&len| len <= whole_limit)
            .and_then(|n| u32::try_from(n).ok());
        let lookahead = extent
            .filter(|_| whole.is_none() && tail_blocks > 0 && block_bytes > 0)
            .and_then(|len| {
                let payload = len - u64::from(header_bytes);
                let width = block_bytes;
                let block_bytes = u32::try_from(width).ok()?;
                if payload == 0 || !payload.is_multiple_of(width) {
                    return None;
                }
                let count = tail_blocks
                    .min(usize::try_from(payload / width).ok()?)
                    .min(self.lookahead_slots(object, width.max(u64::from(header_bytes))));
                if count == 0 || !self.admit_directory_batch(count, width) {
                    return None;
                }
                Some((
                    count,
                    self.stage_blocks(
                        count,
                        (1..=count).map(|i| {
                            let read = ByteRead::range(len - i as u64 * width, block_bytes);
                            ReadTarget::new(object, read)
                        }),
                    ),
                ))
            });
        let first = ReadTarget::new(object, ByteRead::range(0, whole.unwrap_or(header_bytes)));
        let read = self.submit_fetch([first], FetchPriority::Pioneer);
        let scope = self.scope;
        async move {
            let buffers = read.wait().await?;
            let bytes = buffers
                .first()
                .and_then(|h| h.as_host_opt())
                .cloned()
                .ok_or_else(|| vortex_err!("missing opening block bytes"))?;
            Ok(if whole.is_some() {
                OpeningBlocks::Image(bytes)
            } else {
                let mut blocks = BlockLookahead {
                    scope,
                    object,
                    interests: Vec::new(),
                    reserved: 0,
                    bound_width: block_bytes,
                    credit_width: block_bytes,
                };
                if let Some((count, lease)) = lookahead {
                    blocks.interests.push(lease);
                    blocks.reserved = count;
                }
                OpeningBlocks::Header {
                    bytes,
                    lookahead: blocks,
                }
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ByteRead, FetchPriority, IoContext, OpeningBlocks, ReadTarget};
    use crate::host::{HostIoDriver, MemoryObjectDriver};
    use crate::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
    use futures::FutureExt;
    use std::sync::Arc;
    use vortex_error::{VortexResult, vortex_err};

    #[test]
    fn rebinding_smaller_blocks_preserves_directory_and_credit_limit() -> VortexResult<()> {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::new(64, 8), None));
        let object = scheduler.register(
            ObjectSpec::new(ObjectIdentity::named("directory"), 8, None, Some(136))
                .with_rtt_ns(30_000_000),
        );
        let driver = MemoryObjectDriver::new();
        driver.insert(object, vec![0; 136].into());
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let opening = io.read_opening_blocks(object, 8, 32, 0, 0);
        driver.drive_sync(&scheduler, 1)?;
        let OpeningBlocks::Header { mut lookahead, .. } = opening
            .now_or_never()
            .ok_or_else(|| vortex_err!("missing header"))??
        else {
            return Err(vortex_err!("unexpected image"));
        };
        lookahead.bind_width(16);
        lookahead.offer_directory(&mut io, 0, 16, [40].into_iter());
        lookahead.bind_width(16);
        lookahead.offer_directory(&mut io, 1, 16, [88].into_iter());
        let _required = io.submit_fetch(
            [ReadTarget::new(object, ByteRead::range(8, 16))],
            FetchPriority::Pioneer,
        );
        // Only one directory block fits alongside demand at the original width.
        assert_eq!(scheduler.resource_snapshot().queued_logical_reads, 2);
        Ok(())
    }

    #[test]
    fn stalled_tail_and_new_directory_share_the_same_allowance() -> VortexResult<()> {
        for (limits, slots) in [
            (IoLimits::object_storage(), 2),
            (IoLimits::new(64, 16), 16),
            (IoLimits::new(0, 2), 16),
        ] {
            let scheduler = Arc::new(IoScheduler::new(limits, None));
            let object = scheduler.register(
                ObjectSpec::new(ObjectIdentity::named("two"), slots, None, Some(136))
                    .with_rtt_ns(30_000_000),
            );
            let driver = MemoryObjectDriver::new();
            driver.insert(object, vec![0; 136].into());
            let scope = scheduler.scope();
            let mut session = scope.session();
            let mut io = IoContext::new(&scope, &mut session);
            let opening = io.read_opening_blocks(object, 8, 32, 0, 1);
            let mut stalled = None;
            for (read, ack) in scheduler.issue_reads(None, 2) {
                if matches!(read.read, ByteRead::Range { byte_offset: 0, .. }) {
                    ack.complete(
                        driver
                            .execute_read_sync(&read)
                            .ok_or_else(|| vortex_err!("missing header"))?,
                    );
                } else {
                    stalled = Some(ack);
                }
            }
            let stalled = stalled.ok_or_else(|| vortex_err!("expected speculative tail"))?;
            let OpeningBlocks::Header { mut lookahead, .. } = opening
                .now_or_never()
                .ok_or_else(|| vortex_err!("header waited for tail"))??
            else {
                return Err(vortex_err!("unexpected image"));
            };
            lookahead.offer_directory(&mut io, 0, 32, [40].into_iter());
            let required = io.submit_fetch(
                [ReadTarget::new(object, ByteRead::range(8, 32))],
                FetchPriority::Pioneer,
            );
            assert_eq!(scheduler.resource_snapshot().queued_logical_reads, 1);
            assert_eq!(driver.drive_sync(&scheduler, 1)?, 1);
            assert_eq!(
                required
                    .wait()
                    .now_or_never()
                    .ok_or_else(|| vortex_err!("stalled pointer"))??
                    .len(),
                1
            );
            drop(lookahead);
            stalled.complete(Err(Arc::new(vortex_err!("late response"))));
            assert!(!scheduler.has_pending_io());
        }
        Ok(())
    }
}
