//! 1-RTT coalesced ORC `StripeFooter + IndexStreams` read descriptor.

use vortex_buffer::Alignment;

use scandal::io::{ByteRead, IoIntent, IoRequest, IoRequestId, ObjectId, Priority, ReadTarget};

/// ORC stripe metadata layout for 1-RTT coalesced `StripeFooter + IndexStreams` reads.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct OrcStripeLayout {
    pub object: ObjectId,
    pub index_offset: u64,
    pub index_len: u32,
    pub footer_offset: u64,
    pub footer_len: u32,
}

impl OrcStripeLayout {
    /// Emits `IndexStreams` and `StripeFooter` `IoRequest`s together so `IoScheduler`
    /// coalesces them into 1 `PhysicalRead` on S3 (`CoalesceConfig::object_store()`).
    pub fn emit_1rtt_metadata_reads(&self, base_req_id: u64, out: &mut Vec<IoRequest>) {
        out.push(IoRequest {
            request_id: IoRequestId(base_req_id),
            target: ReadTarget {
                object: self.object,
                read: ByteRead::Range {
                    offset: self.index_offset,
                    len: self.index_len,
                    alignment: Alignment::new(1),
                },
            },
            intent: IoIntent::Fetch(Priority::Pioneer),
        });
        out.push(IoRequest {
            request_id: IoRequestId(base_req_id + 1),
            target: ReadTarget {
                object: self.object,
                read: ByteRead::Range {
                    offset: self.footer_offset,
                    len: self.footer_len,
                    alignment: Alignment::new(1),
                },
            },
            intent: IoIntent::Fetch(Priority::Pioneer),
        });
    }
}
