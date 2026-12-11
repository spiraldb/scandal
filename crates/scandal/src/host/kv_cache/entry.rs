// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! The self-describing record that durable tiers (local disk, object store) store per entry:
//! a fixed header carrying the key, an absolute expiry and a checksum, then the value.
//!
//! The expiry travels with the bytes, so a reader enforces it even when the store has no
//! lifecycle rule, and the checksum turns a torn or corrupted record into a miss.

use std::time::{SystemTime, UNIX_EPOCH};

use vortex_buffer::ByteBuffer;

use crate::cache::CacheKey;

const MAGIC: &[u8; 4] = b"SKV1";

/// Header length: magic, key (33), expiry (8), value length (8), BLAKE3 of the value (32).
pub(crate) const HEADER_LEN: usize = 4 + 33 + 8 + 8 + 32;

/// Seconds since the Unix epoch, from the host's clock.
pub type NowSecs = std::sync::Arc<dyn Fn() -> u64 + Send + Sync>;

/// The system clock as a [`NowSecs`].
#[must_use]
pub fn system_clock() -> NowSecs {
    std::sync::Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    })
}

/// The absolute expiry for an entry written at `now` with `ttl_secs`; `0` never expires.
#[must_use]
pub(crate) fn expiry_for(now: u64, ttl_secs: Option<u64>) -> u64 {
    ttl_secs.map_or(0, |ttl| now.saturating_add(ttl.max(1)))
}

/// Returns `true` iff an entry with `expires_at` is past its lifetime at `now`.
#[inline]
#[must_use]
pub(crate) fn is_expired(expires_at: u64, now: u64) -> bool {
    expires_at != 0 && expires_at <= now
}

/// The fixed-size header of a stored entry.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct EntryHeader {
    pub key: CacheKey,
    pub expires_at: u64,
    pub value_len: u64,
    checksum: [u8; 32],
}

impl EntryHeader {
    /// Parses a header, or `None` if the bytes are not one.
    pub fn parse(bytes: &[u8]) -> Option<Self> {
        let bytes = bytes.get(..HEADER_LEN)?;
        if &bytes[..4] != MAGIC {
            return None;
        }
        let mut key_bytes = [0u8; 33];
        key_bytes.copy_from_slice(&bytes[4..37]);
        let key = CacheKey::from_bytes(&key_bytes)?;
        let expires_at = u64::from_le_bytes(bytes[37..45].try_into().ok()?);
        let value_len = u64::from_le_bytes(bytes[45..53].try_into().ok()?);
        let mut checksum = [0u8; 32];
        checksum.copy_from_slice(&bytes[53..85]);
        Some(Self {
            key,
            expires_at,
            value_len,
            checksum,
        })
    }

    /// Total bytes of the record: header plus value.
    pub fn record_len(&self) -> u64 {
        HEADER_LEN as u64 + self.value_len
    }
}

/// Encodes `value` under `key` with an absolute `expires_at` (`0` = never).
pub(crate) fn encode(key: CacheKey, value: &[u8], expires_at: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN + value.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&key.as_bytes());
    out.extend_from_slice(&expires_at.to_le_bytes());
    out.extend_from_slice(&(value.len() as u64).to_le_bytes());
    out.extend_from_slice(blake3::hash(value).as_bytes());
    out.extend_from_slice(value);
    out
}

/// Why a stored record was not served.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum Rejected {
    /// Not a record, a record for another key, or a value that fails its checksum.
    Corrupt,
    /// A valid record past its expiry.
    Expired,
}

/// Decodes a whole record for `key` at `now`, verifying key, length, checksum and expiry.
pub(crate) fn decode(key: CacheKey, record: &[u8], now: u64) -> Result<ByteBuffer, Rejected> {
    let header = EntryHeader::parse(record).ok_or(Rejected::Corrupt)?;
    if header.key != key || header.record_len() != record.len() as u64 {
        return Err(Rejected::Corrupt);
    }
    if is_expired(header.expires_at, now) {
        return Err(Rejected::Expired);
    }
    let value = &record[HEADER_LEN..];
    if blake3::hash(value).as_bytes() != &header.checksum {
        return Err(Rejected::Corrupt);
    }
    Ok(ByteBuffer::from(value.to_vec()))
}
