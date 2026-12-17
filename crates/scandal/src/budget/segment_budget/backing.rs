//! Move the original grant into the byte allocation. Aliases keep the
//! accounting pool alive without keeping the scheduler or waiters alive.

use std::sync::{Arc, Weak};

use crate::sync::CallbackPanicGuard;
use bytes::Bytes;
use vortex_buffer::{Alignment, ByteBuffer};

use super::{ActiveBytesPermit, HostMemoryAccountant, Pool, ResidentBytesPermit, SegmentPools};

pub(super) struct HostPool {
    pub(super) pool: Pool,
    pub(super) accountant: Option<Arc<dyn HostMemoryAccountant>>,
}

impl HostPool {
    pub(super) fn new(
        capacity: usize,
        accountant: Option<Arc<dyn HostMemoryAccountant>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            pool: Pool::new(capacity),
            accountant,
        })
    }

    pub(super) fn release(&self, bytes: usize, is_resident: bool) {
        self.pool
            .release(bytes, is_resident, self.accountant.as_deref(), false);
    }
}

impl Drop for HostPool {
    fn drop(&mut self) {
        if let Some(host) = &self.accountant {
            let rem = self.pool.reported();
            if rem > 0 {
                host.shrink(rem);
            }
        }
    }
}

// Drop the actual allocation before its charge, including on a foreign
// thread long after the originating execution has gone away.
struct HostBufferOwner {
    bytes: ByteBuffer,
    credit: Option<BackingBytesPermit>,
}

struct BackingBytesPermit {
    host: Arc<HostPool>,
    budget: Weak<SegmentPools>,
    bytes: usize,
}

impl Drop for BackingBytesPermit {
    fn drop(&mut self) {
        if self.bytes == 0 {
            return;
        }
        let _callbacks = CallbackPanicGuard::enter();
        self.host.release(self.bytes, true);
        if let Some(pools) = self.budget.upgrade() {
            let _ = pools.queue.notify_all();
        }
    }
}

impl Drop for HostBufferOwner {
    fn drop(&mut self) {
        // A foreign owner can re-enter admission from its destructor.
        // Keep this refund visible until both allocation and credit go.
        let _callbacks = CallbackPanicGuard::enter();
        let _turn = if let Some(mut credit) = self.credit.take() {
            let pools = credit.budget.upgrade();
            if let Some(ref pools) = pools {
                pools
                    .host
                    .pool
                    .release(credit.bytes, true, pools.host.accountant.as_deref(), true);
                let _ = pools.queue.notify_all();
                credit.bytes = 0;
            }
            drop(credit);
            pools.map(super::InputProgressGuard)
        } else {
            None
        };
        let bytes = std::mem::take(&mut self.bytes);
        let _ = CallbackPanicGuard::invoke(|| drop(bytes));
    }
}

impl AsRef<[u8]> for HostBufferOwner {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

/// Foreign allocations can also arrive on unmetered reads. Route the
/// last destructor through the same callback boundary as a paid owner.
pub(crate) fn guard_host(bytes: ByteBuffer) -> ByteBuffer {
    let alignment = bytes.alignment();
    ByteBuffer::from_bytes_aligned(
        Bytes::from_owner(HostBufferOwner {
            bytes,
            credit: None,
        }),
        alignment,
    )
}

impl HostBufferOwner {
    fn attach(bytes: ByteBuffer, pools: &Arc<SegmentPools>, charge: usize) -> ByteBuffer {
        debug_assert!(!bytes.is_empty() && bytes.len() <= charge);
        let alignment = bytes.alignment();
        let owner = Self {
            bytes,
            credit: Some(BackingBytesPermit {
                host: Arc::clone(&pools.host),
                budget: Arc::downgrade(pools),
                bytes: charge,
            }),
        };
        ByteBuffer::from_bytes_aligned(Bytes::from_owner(owner), alignment)
    }
}

/// Hold one alias until fan-out has settled all failures. A synchronous
/// consumer can drop every other alias before completion returns.
#[must_use]
pub(crate) struct PublicationGuard {
    pin: Option<ByteBuffer>,
    pools: Arc<SegmentPools>,
    bytes: usize,
}

impl Drop for PublicationGuard {
    fn drop(&mut self) {
        self.pools.host.pool.publish(self.bytes);
        drop(self.pin.take());
        let _ = self.pools.queue.notify_all();
    }
}

/// A grant covers useful bytes plus the allocator's ordinary alignment
/// allowance. A view or an opaque foreign owner can hide arbitrary capacity.
/// Only native unique Vortex storage has an inspectable allocation size.
/// Return the retired owner separately because its destructor can reenter.
pub(crate) fn import_host(
    bytes: ByteBuffer,
    alignment: Alignment,
) -> (ByteBuffer, Option<ByteBuffer>) {
    let allowance = alignment.max(Alignment::DEFAULT_ALIGNMENT).as_usize();
    let foreign = if bytes.backing_capacity() <= bytes.len().saturating_add(allowance) {
        match bytes.try_into_mut() {
            Ok(owned) => return (owned.freeze(), None),
            Err(view) => view,
        }
    } else {
        bytes
    };
    (
        ByteBuffer::copy_from_aligned(foreign.as_slice(), alignment),
        Some(foreign),
    )
}

impl ActiveBytesPermit {
    pub(crate) fn publish(mut self, bytes: ByteBuffer) -> (ByteBuffer, PublicationGuard) {
        debug_assert!(self.placement.is_host());
        let charge = std::mem::take(&mut self.bytes);
        let buffer = HostBufferOwner::attach(bytes, &self.pools, charge);
        let publication = PublicationGuard {
            pin: Some(buffer.clone()),
            pools: Arc::clone(&self.pools),
            bytes: charge,
        };
        (buffer, publication)
    }
}

impl ResidentBytesPermit {
    /// Attach a grant to an independently owned cache payload. Import
    /// shared, oversized or foreign views into the reserved allocation.
    /// The grant counts payload bytes. Vortex alignment padding is separate.
    pub fn attach_host(self, bytes: ByteBuffer) -> vortex_error::VortexResult<ByteBuffer> {
        if !self.placement.is_host() || bytes.len() != self.bytes || bytes.is_empty() {
            return Err(vortex_error::vortex_err!(
                "cache grant does not match host allocation"
            ));
        }
        let alignment = bytes.alignment().min(Alignment::DEFAULT_ALIGNMENT);
        let (owned, retired) = import_host(bytes, alignment);
        drop(retired);
        Ok(self.attach(owned))
    }

    pub(crate) fn attach(mut self, bytes: ByteBuffer) -> ByteBuffer {
        debug_assert!(self.placement.is_host());
        HostBufferOwner::attach(bytes, &self.pools, std::mem::take(&mut self.bytes))
    }
}
