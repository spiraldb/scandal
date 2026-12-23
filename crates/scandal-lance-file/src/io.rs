//! Translate Lance's owned read futures into coalesced Scandal demand batches.

use bytes::Bytes;
use futures::future::BoxFuture;
use lance_encoding::EncodingsIo;
use scandal::{
    io::{ByteRead, FetchPriority, IoScope, ObjectId, ReadBatcher, ReadTarget},
    plan::IoContext,
};
use std::ops::Range;
use vortex_error::{VortexResult, vortex_ensure};

#[derive(Debug)]
pub(crate) struct Reads {
    batcher: ReadBatcher,
    object: ObjectId,
    limit: u64,
}

impl Reads {
    pub(crate) fn new(scope: IoScope, object: ObjectId, limit: u64) -> Self {
        Self {
            batcher: ReadBatcher::new(scope),
            object,
            limit,
        }
    }
}

fn target(object: ObjectId, limit: u64, range: &Range<u64>) -> VortexResult<ReadTarget> {
    vortex_ensure!(
        range.start < range.end && range.end <= limit,
        "Invalid Lance range {range:?} with limit {limit}"
    );
    let len = u32::try_from(range.end - range.start)?;
    Ok(ReadTarget::new(object, ByteRead::range(range.start, len)))
}

impl EncodingsIo for Reads {
    fn submit_request(
        &self,
        ranges: Vec<Range<u64>>,
        _: u64,
    ) -> BoxFuture<'static, lance_core::Result<Vec<Bytes>>> {
        let mut req_targets = Vec::with_capacity(ranges.len());
        for range in &ranges {
            if range.start == range.end {
                continue;
            }
            match target(self.object, self.limit, range) {
                Ok(read) => req_targets.push(read),
                Err(error) => {
                    return Box::pin(async move { Err(lance_core::Error::io(error.to_string())) });
                }
            }
        }
        if req_targets.is_empty() {
            let len = ranges.len();
            return Box::pin(async move { Ok(vec![Bytes::new(); len]) });
        }

        let request = self.batcher.stage(req_targets);
        Box::pin(async move {
            let mut slice = request
                .await
                .map_err(|e| lance_core::Error::io(e.to_string()))?;
            ranges
                .into_iter()
                .map(|range| {
                    if range.is_empty() {
                        return Ok(Bytes::new());
                    }
                    let buffer = slice
                        .next()
                        .ok_or_else(|| lance_core::Error::io("Missing Lance page"))?;
                    buffer
                        .try_into_host_sync()
                        .map(|b| b.into_bytes())
                        .map_err(|e| lance_core::Error::io(e.to_string()))
                })
                .collect()
        })
    }
}

pub(crate) async fn fetch(
    io: &mut IoContext<'_>,
    object: ObjectId,
    limit: u64,
    ranges: &[Range<u64>],
) -> VortexResult<Vec<Bytes>> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let targets = ranges
        .iter()
        .map(|r| target(object, limit, r))
        .collect::<VortexResult<Vec<_>>>()?;
    io.submit_fetch(targets, FetchPriority::Normal)
        .wait()
        .await?
        .into_iter()
        .map(|buffer| {
            let bytes = buffer.try_into_host_sync()?.into_bytes();
            vortex_ensure!(!bytes.is_empty(), "Empty Lance metadata response");
            Ok(bytes)
        })
        .collect()
}
