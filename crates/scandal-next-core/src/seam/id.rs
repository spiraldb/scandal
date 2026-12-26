//! Identities. All are plain values: comparing, hashing and copying one touches no memory that
//! another worker writes.

use std::fmt::{self, Debug};
use std::ops::Range;

/// One step of a 128-bit digest. For a fixed word it is a bijection of the state.
fn mix(state: u128, word: u64) -> u128 {
    let x = state ^ u128::from(word);
    let x = (x ^ (x >> 67)).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835);
    let x = (x ^ (x >> 59)).wrapping_mul(0xD6E8_FEB8_6659_FD93_C2B2_AE3D_27D4_EB4F);
    x ^ (x >> 64)
}

/// The length, then the bytes eight at a time. Not cryptographic: the names of one scan come
/// from one table, and a table that forges a collision confuses only its own scan.
#[inline]
fn digest(seed: u128, bytes: &[u8]) -> u128 {
    let mut state = mix(seed, u64::try_from(bytes.len()).unwrap_or(u64::MAX));
    for chunk in bytes.chunks(8) {
        let mut word = [0; 8];
        word[..chunk.len()].copy_from_slice(chunk);
        state = mix(state, u64::from_le_bytes(word));
    }
    state
}

/// One revision of one object, as a digest of its [`Name`]: bytes of two revisions never mix.
/// Spans carry it, and the core compares nothing else. Made by whoever knows the name: the host
/// for the files it lists, a format for the files that a recipe finds.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Source(u128);

impl Source {
    #[inline]
    pub fn new(object: &[u8], revision: &[u8]) -> Self {
        Self(digest(digest(0x5a, object), revision))
    }
}

/// What a device needs to read a source. A read keeps its own and lends it to the device.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Name<'a> {
    pub object: &'a [u8],
    pub revision: &'a [u8],
}

impl Name<'_> {
    #[inline]
    pub fn source(&self) -> Source {
        Source::new(self.object, self.revision)
    }
}

impl Debug for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "source {:032x}", self.0)
    }
}

/// Bytes of a source.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Span {
    pub source: Source,
    pub bytes: Range<u64>,
}

impl Span {
    pub fn new(source: Source, bytes: Range<u64>) -> Self {
        Self { source, bytes }
    }

    pub fn len(&self) -> u64 {
        self.bytes.end.saturating_sub(self.bytes.start)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
